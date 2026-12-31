#  Copyright (c) ZenML GmbH 2026. All Rights Reserved.
#
#  Licensed under the Apache License, Version 2.0 (the "License");
"""Session transcript extraction and evaluator code diff helpers."""

import difflib
import json
from collections.abc import Sequence
from typing import Any

from kitaru.api_models.v1.base import JsonValue
from kitaru.api_models.v1.evaluator import EvaluatorVersionResponse
from kitaru.api_models.v1.plugin import PackagePluginSource, ScriptPluginSource
from kitaru.api_models.v1.session import SessionDetailResponse
from kitaru.api_models.v1.session_node import (
    NodeStatus,
    NodeType,
    SessionNodeResponse,
)
from kitaru.json_pointer import resolve_json_pointer
from kitaru.mcp.redaction import redact, redact_data

MAX_DIFF_BYTES = 64 * 1024
MAX_FIELD_CHARS = 4000


def build_session_transcript(
    session: SessionDetailResponse,
    nodes: Sequence[SessionNodeResponse],
    *,
    truncated: bool = False,
) -> dict[str, JsonValue]:
    """Build a structured session transcript matching the Kitaru calibration pane.

    Redacts secret keys and credential-shaped values before flattening nested
    payloads to text, preserves non-text session outputs in `output`, and
    carries session and tool failure messages explicitly.
    """
    safe_inputs = redact_data(session.inputs)
    safe_outputs = redact_data(session.outputs)
    user_text = _extract_text(safe_inputs, session.input_text_selector)
    if user_text is None:
        user_text = _summarize_payload(safe_inputs)

    steps: list[dict[str, JsonValue]] = []
    redacted_nodes: list[tuple[SessionNodeResponse, Any, Any, str | None]] = []
    for node in nodes:
        node_inputs = redact_data(node.inputs)
        node_outputs = redact_data(node.outputs)
        node_error = redact(node.error) if node.error else None
        redacted_nodes.append((node, node_inputs, node_outputs, node_error))
        if node.node_type is not NodeType.TOOL_CALL:
            continue
        output_map = _payload_to_values(node_outputs)
        if node_error:
            output_map["error"] = _clip(node_error)
        steps.append(
            {
                "name": node.tool_name or node.name,
                "args": _format_call_args(node_inputs),
                "output": output_map,
                "failed": node.status is NodeStatus.FAILED,
            }
        )

    agent_text = _extract_text(safe_outputs, session.output_text_selector)
    if agent_text is None and not truncated:
        agent_text = _get_last_model_reply(redacted_nodes)

    # A plain string output is already shown in the Agent turn; structured or
    # non-text outputs stay in Output so reviewers see every returned field.
    output_values: dict[str, JsonValue] = (
        {} if isinstance(safe_outputs, str) else _payload_to_values(safe_outputs)
    )

    failure = redact(session.error) if session.error else None
    if not failure:
        for node, _, _, node_error in reversed(redacted_nodes):
            if node.status is NodeStatus.FAILED and node_error:
                failure = node_error
                break

    transcript: dict[str, JsonValue] = {
        "steps": steps,
        "output": output_values,
    }
    if user_text:
        transcript["user"] = _clip(user_text)
    if agent_text:
        transcript["agent"] = _clip(agent_text)
    if failure:
        transcript["failure"] = _clip(failure)
    return transcript


def build_version_diff(
    target: EvaluatorVersionResponse,
    base: EvaluatorVersionResponse | None,
    target_source_text: str | None,
    base_source_text: str | None,
) -> dict[str, JsonValue]:
    """Build a bounded unified diff between an evaluator version and its base."""
    path = _get_source_filename(target)
    entrypoint_changed = bool(
        base is not None and target.source.entrypoint != base.source.entrypoint
    )
    if isinstance(target.source, PackagePluginSource):
        base_req = (
            base.source.requirement
            if base is not None and isinstance(base.source, PackagePluginSource)
            else ""
        )
        target_req = target.source.requirement
        lines = list(
            difflib.unified_diff(
                [f"{base_req}\n"] if base_req else [],
                [f"{target_req}\n"],
                fromfile=f"v{base.version} requirement" if base else "previous",
                tofile=f"v{target.version} requirement",
                n=2,
            )
        )
        return _pack_diff(
            path,
            lines,
            base,
            target,
            content_changed=base_req != target_req,
            entrypoint_changed=entrypoint_changed,
        )

    before_lines = (base_source_text or "").splitlines(keepends=True)
    after_lines = (target_source_text or "").splitlines(keepends=True)
    lines = list(
        difflib.unified_diff(
            before_lines,
            after_lines,
            fromfile=f"a/{path} (v{base.version})" if base else f"a/{path}",
            tofile=f"b/{path} (v{target.version})",
            n=3,
        )
    )
    return _pack_diff(
        path,
        lines,
        base,
        target,
        content_changed=(base_source_text or "") != (target_source_text or ""),
        entrypoint_changed=entrypoint_changed,
    )


def _pack_diff(
    path: str,
    lines: list[str],
    base: EvaluatorVersionResponse | None,
    target: EvaluatorVersionResponse,
    *,
    content_changed: bool,
    entrypoint_changed: bool,
) -> dict[str, JsonValue]:
    # Only the first two lines of unified_diff output are file headers; code
    # lines starting with `++` or `--` still count as real additions/deletions.
    body_lines = lines[2:] if len(lines) >= 2 else lines
    added = sum(1 for line in body_lines if line.startswith("+"))
    removed = sum(1 for line in body_lines if line.startswith("-"))
    raw = "".join(lines)
    truncated = False
    if len(raw.encode("utf-8")) > MAX_DIFF_BYTES:
        raw = raw.encode("utf-8")[:MAX_DIFF_BYTES].decode("utf-8", errors="ignore")
        raw = f"{raw}\n... (diff truncated)\n"
        truncated = True
    return {
        "path": path,
        "base_version": base.version if base is not None else None,
        "target_version": target.version,
        "base_entrypoint": base.source.entrypoint if base is not None else None,
        "target_entrypoint": target.source.entrypoint,
        "entrypoint_changed": entrypoint_changed,
        "added": added,
        "removed": removed,
        "has_changes": bool(added or removed or content_changed or entrypoint_changed),
        "truncated": truncated,
        "diff": raw,
    }


def _get_source_filename(version: EvaluatorVersionResponse) -> str:
    if isinstance(version.source, ScriptPluginSource):
        raw_path = version.source.entrypoint.split(":", 1)[0]
        if raw_path.endswith(".py"):
            return raw_path.rsplit("/", 1)[-1] or "evaluator.py"
        return raw_path or "evaluator.py"
    return version.source.entrypoint or "package"


def _extract_text(payload: Any, selector: str | None) -> str | None:
    if payload is None:
        return None
    if selector:
        found, value = resolve_json_pointer(payload, selector)
        if found and isinstance(value, str) and value.strip():
            return value
    if isinstance(payload, str) and payload.strip():
        return payload
    if isinstance(payload, dict):
        for key in ("text", "content", "message", "prompt", "query", "input", "output"):
            candidate = payload.get(key)
            if isinstance(candidate, str) and candidate.strip():
                return candidate
    return None


def _get_last_model_reply(
    nodes: Sequence[tuple[SessionNodeResponse, Any, Any, str | None]],
) -> str | None:
    for node, _, node_outputs, _ in reversed(nodes):
        if node.node_type is not NodeType.LLM_CALL:
            continue
        reply = _extract_text(node_outputs, node.output_text_selector)
        if reply:
            return reply
    return None


def _has_payload(payload: Any) -> bool:
    if payload is None:
        return False
    if isinstance(payload, str):
        return bool(payload.strip())
    if isinstance(payload, (dict, list)):
        return bool(payload)
    return True


def _summarize_payload(payload: Any) -> str | None:
    if not _has_payload(payload):
        return None
    if isinstance(payload, str):
        return payload
    try:
        return json.dumps(payload, ensure_ascii=False, sort_keys=True)
    except TypeError:
        return str(payload)


def _payload_to_values(payload: Any) -> dict[str, JsonValue]:
    if not _has_payload(payload):
        return {}
    if not isinstance(payload, dict):
        summary = _summarize_payload(payload)
        return {"output": _clip(summary)} if summary is not None else {}
    values: dict[str, JsonValue] = {}
    for key, value in payload.items():
        if isinstance(value, str):
            values[str(key)] = _clip(value)
        else:
            rendered = _summarize_payload(value)
            values[str(key)] = _clip(rendered if rendered is not None else "null")
    return values


def _format_call_args(payload: Any) -> str:
    if not _has_payload(payload):
        return ""
    if isinstance(payload, dict):
        parts = []
        for key, value in list(payload.items())[:8]:
            rendered = (
                value
                if isinstance(value, str)
                else json.dumps(value, ensure_ascii=False, sort_keys=True)
            )
            parts.append(f"{key}={rendered}")
        return _clip(", ".join(parts), limit=240)
    summary = _summarize_payload(payload)
    return _clip(summary or "", limit=240)


def _clip(text: str, *, limit: int = MAX_FIELD_CHARS) -> str:
    if len(text) <= limit:
        return text
    return f"{text[: limit - 1]}…"
