#  Copyright (c) ZenML GmbH 2026. All Rights Reserved.
#
#  Licensed under the Apache License, Version 2.0 (the "License");
#  you may not use this file except in compliance with the License.
#  You may obtain a copy of the License at
#
#       https://www.apache.org/licenses/LICENSE-2.0
#
#  Unless required by applicable law or agreed to in writing, software
#  distributed under the License is distributed on an "AS IS" BASIS,
#  WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
#  See the License for the specific language governing permissions and
#  limitations under the License.
# /// script
# requires-python = ">=3.11"
# dependencies = []
# ///
"""LangSmith run-export importer plugin."""

import json
import re
from collections import defaultdict
from collections.abc import AsyncIterator, Iterator
from contextlib import aclosing
from dataclasses import dataclass
from datetime import UTC, datetime
from decimal import Decimal, InvalidOperation
from typing import Any

from pydantic_core import PydanticSerializationError

from kitaru.api_models.v1.imports import ImportFailure
from kitaru.api_models.v1.session import SessionStatus, TokenUsage
from kitaru.api_models.v1.session_node import NodeStatus, NodeType
from kitaru.task.importer import ImportedNode, ImportedSession

_MAX_NESTED_DEPTH = 64
_CACHE_WRITE_DETAIL_KEYS = (
    "cache_creation",
    "ephemeral_5m_input_tokens",
    "ephemeral_1h_input_tokens",
)
_DEFAULT_JOIN_PATHS = (
    "extra.metadata.thread_id",
    "extra.metadata.session_id",
    "extra.metadata.conversation_id",
    "metadata.thread_id",
    "metadata.session_id",
    "metadata.conversation_id",
    "thread_id",
)
_METADATA_KEYS = {
    "assistant_id",
    "conversation_id",
    "environment",
    "graph_id",
    "langgraph_checkpoint_ns",
    "langgraph_node",
    "revision_id",
    "session_id",
    "thread_id",
    "user_id",
}


_FRAMEWORK_PATTERNS = (
    (re.compile(r"pydantic[._ -]?ai", re.IGNORECASE), "pydantic-ai"),
    (re.compile(r"langgraph", re.IGNORECASE), "langgraph"),
    (re.compile(r"openai[._ -]?agents?", re.IGNORECASE), "openai-agents"),
    (re.compile(r"google[._ -]?adk", re.IGNORECASE), "google-adk"),
    (
        re.compile(r"claude[._ -]?agent[._ -]?sdk|claudeagentsdk", re.IGNORECASE),
        "claude-agent-sdk",
    ),
)


@dataclass(frozen=True, slots=True)
class _TextMatch:
    """Text selected from a provider payload."""

    selector: str
    text: str


def _child_selector(selector: str, key: str | int) -> str:
    """Append a child token to an RFC 6901 JSON Pointer."""
    token = str(key).replace("~", "~0").replace("/", "~1")
    return f"{selector}/{token}"


def _role(value: dict[str, Any]) -> str | None:
    """Return a normalized message role."""
    candidates = [
        value.get("role"),
        value.get("type"),
        value.get("part_kind"),
        value.get("kind"),
    ]
    event_name = value.get("event.name")
    if isinstance(event_name, str):
        candidates.append(event_name.removeprefix("gen_ai.").removesuffix(".message"))
    identifier = value.get("id")
    if isinstance(identifier, list) and identifier:
        candidates.append(identifier[-1])
    for candidate in candidates:
        if not isinstance(candidate, str):
            continue
        normalized = candidate.lower().replace("_", "-")
        if normalized in {"user", "human", "humanmessage", "user-prompt"}:
            return "user"
        if normalized in {"system", "systemmessage", "system-prompt"}:
            return "system"
        if normalized in {
            "assistant",
            "ai",
            "aimessage",
            "model",
            "response",
            "model-response",
        }:
            return "assistant"
    return None


def _content_match(
    value: Any, selector: str = "", depth: int = 0, *, visible_output_only: bool = False
) -> _TextMatch | None:
    """Return one scalar text value and its selector."""
    if depth > 8:
        return None
    if isinstance(value, str):
        text = value.strip()
        return _TextMatch(selector, text) if text else None
    if isinstance(value, list):
        matches = [
            match
            for index, item in enumerate(value)
            if (
                match := _content_match(
                    item,
                    _child_selector(selector, index),
                    depth + 1,
                    visible_output_only=visible_output_only,
                )
            )
            is not None
        ]
        return matches[-1] if matches else None
    if not isinstance(value, dict):
        return None
    if visible_output_only:
        kind = next(
            (
                candidate.lower().replace("_", "-")
                for key in ("type", "part_kind", "kind", "event.name")
                if isinstance((candidate := value.get(key)), str)
            ),
            None,
        )
        if value.get("thought") is True or kind in {
            "reasoning",
            "redacted-thinking",
            "thinking",
            "tool-call",
            "tool-use",
            "function-call",
        }:
            return None
    for key in ("text", "content", "parts", "kwargs", "data"):
        if key in value and (
            match := _content_match(
                value[key],
                _child_selector(selector, key),
                depth + 1,
                visible_output_only=visible_output_only,
            )
        ):
            return match
    return None


def _message_matches(
    value: Any,
    target_role: str,
    selector: str = "",
    depth: int = 0,
    *,
    visible_output_only: bool = False,
) -> list[_TextMatch]:
    """Return text matches for one nested message role."""
    if depth > 12:
        return []
    if isinstance(value, list):
        return [
            match
            for index, item in enumerate(value)
            for match in _message_matches(
                item,
                target_role,
                _child_selector(selector, index),
                depth + 1,
                visible_output_only=visible_output_only,
            )
        ]
    if not isinstance(value, dict):
        return []
    if _role(value) == target_role:
        for key in ("content", "text", "parts", "kwargs", "data"):
            if key in value and (
                match := _content_match(
                    value[key],
                    _child_selector(selector, key),
                    depth + 1,
                    visible_output_only=visible_output_only,
                )
            ):
                return [match]
    matches: list[_TextMatch] = []
    for key, child in value.items():
        matches.extend(
            _message_matches(
                child,
                target_role,
                _child_selector(selector, key),
                depth + 1,
                visible_output_only=visible_output_only,
            )
        )
    return matches


def _input_text_selector(value: Any) -> str | None:
    """Return the primary user input selector."""
    messages = _message_matches(value, "user")
    if messages:
        return messages[-1].selector
    if isinstance(value, str):
        return "" if value.strip() else None
    if isinstance(value, dict):
        for key in ("prompt", "query", "question", "user_input", "message"):
            if key in value and (
                match := _content_match(value[key], _child_selector("", key))
            ):
                return match.selector
    return None


def _output_text_selector(value: Any) -> str | None:
    """Return the primary assistant output selector."""
    messages = _message_matches(value, "assistant", visible_output_only=True)
    if messages:
        return messages[-1].selector
    if isinstance(value, str):
        return "" if value.strip() else None
    if isinstance(value, dict):
        for key in ("answer", "result", "response", "output", "text", "content"):
            if key in value and (
                match := _content_match(
                    value[key],
                    _child_selector("", key),
                    visible_output_only=True,
                )
            ):
                return match.selector
    return None


def _system_prompt_match(value: Any) -> _TextMatch | None:
    """Return the latest system prompt and its selector."""
    messages = _message_matches(value, "system")
    if messages:
        return messages[-1]
    found: list[_TextMatch] = []

    def _collect(item: Any, selector: str = "", depth: int = 0) -> None:
        if depth > 12:
            return
        if isinstance(item, list):
            for index, child in enumerate(item):
                _collect(child, _child_selector(selector, index), depth + 1)
            return
        if not isinstance(item, dict):
            return
        for key in ("system_prompt", "system_instruction", "instructions"):
            if key in item and (
                match := _content_match(
                    item[key], _child_selector(selector, key), depth + 1
                )
            ):
                found.append(match)
        for key, child in item.items():
            _collect(child, _child_selector(selector, key), depth + 1)

    _collect(value)
    return found[-1] if found else None


def _reasoning_selectors(value: Any) -> list[str]:
    """Return the JSON Pointers selecting visible reasoning in a provider payload."""
    found: list[str] = []

    def _collect(item: Any, selector: str = "", depth: int = 0) -> None:
        if depth > 12:
            return
        if isinstance(item, list):
            for index, child in enumerate(item):
                _collect(child, _child_selector(selector, index), depth + 1)
            return
        if not isinstance(item, dict):
            return
        kind_value = item.get("type") or item.get("part_kind")
        kind = str(kind_value).lower().replace("_", "-") if kind_value else ""
        if kind in {"reasoning", "reasoning-content", "thinking", "thought"}:
            for key in ("text", "content", "summary"):
                if key in item and (
                    match := _content_match(
                        item[key], _child_selector(selector, key), depth + 1
                    )
                ):
                    found.append(match.selector)
        for key in ("reasoning", "reasoning_content", "thinking", "thought"):
            if key in item and (
                match := _content_match(
                    item[key], _child_selector(selector, key), depth + 1
                )
            ):
                found.append(match.selector)
        for key, child in item.items():
            _collect(child, _child_selector(selector, key), depth + 1)

    _collect(value)
    return found


def _detect_framework(value: Any) -> str | None:
    """Detect one supported framework from provider metadata."""
    evidence: list[str] = []

    def _collect(item: Any, depth: int = 0) -> None:
        if depth > 8 or len(evidence) >= 500:
            return
        if isinstance(item, dict):
            for key, child in item.items():
                evidence.append(str(key))
                _collect(child, depth + 1)
        elif isinstance(item, list):
            for child in item[:100]:
                _collect(child, depth + 1)
        elif isinstance(item, str):
            evidence.append(item)

    _collect(value)
    joined = "\n".join(evidence)
    matches = {
        framework
        for pattern, framework in _FRAMEWORK_PATTERNS
        if pattern.search(joined)
    }
    return next(iter(matches)) if len(matches) == 1 else None


def _populate_node_fields(nodes: list[ImportedNode]) -> None:
    """Populate normalized node fields."""
    for node in nodes:
        node.input_text_selector = _input_text_selector(node.inputs)
        node.output_text_selector = _output_text_selector(node.outputs)
        if node.node_type is NodeType.LLM_CALL:
            system_prompt = _system_prompt_match(node.inputs)
            node.system_prompt_selector = (
                system_prompt.selector if system_prompt is not None else None
            )
            node.reasoning_selectors = _reasoning_selectors(node.outputs)


class InvalidImport(ValueError):
    """Raised when a LangSmith payload cannot be normalized."""


def _safe_failure_text(value: str) -> str:
    """Escape lone surrogates so failure diagnostics remain JSON serializable."""
    return value.encode("utf-8", errors="backslashreplace").decode("utf-8")


@dataclass(frozen=True, slots=True)
class _Turn:
    """One LangSmith trace within a grouped session."""

    trace_id: str
    inputs: Any
    outputs: Any
    started_at: datetime | None
    ended_at: datetime | None


def _decode_json(value: Any) -> Any:
    """Decode JSON-encoded export fields while preserving ordinary strings."""
    if not isinstance(value, str):
        return value
    stripped = value.strip()
    if not stripped or stripped[0] not in '[{"':
        return value
    try:
        return json.loads(stripped)
    except RecursionError as exc:
        raise InvalidImport(
            "Embedded JSON exceeds the supported nesting depth"
        ) from exc
    except json.JSONDecodeError:
        return value
    except ValueError as exc:
        raise InvalidImport("Embedded JSON contains an invalid value") from exc


def _dict(value: Any) -> dict[str, Any]:
    """Return a decoded dictionary or an empty dictionary."""
    decoded = _decode_json(value)
    return decoded if isinstance(decoded, dict) else {}


def _datetime(value: Any) -> datetime | None:
    """Parse an ISO or Unix timestamp as an aware datetime."""
    if value in (None, ""):
        return None
    if isinstance(value, datetime):
        return value if value.tzinfo else value.replace(tzinfo=UTC)
    if isinstance(value, (int, float)):
        try:
            return datetime.fromtimestamp(value, tz=UTC)
        except (OverflowError, OSError, ValueError):
            return None
    if not isinstance(value, str):
        return None
    try:
        parsed = datetime.fromisoformat(value.strip().replace("Z", "+00:00"))
    except ValueError:
        return None
    return parsed if parsed.tzinfo else parsed.replace(tzinfo=UTC)


def _integer(value: Any) -> int | None:
    """Parse one integer value."""
    if value in (None, ""):
        return None
    try:
        parsed = int(value)
    except (TypeError, ValueError, OverflowError) as exc:
        raise InvalidImport("Token count must be a nonnegative integer") from exc
    if parsed < 0 or (isinstance(value, float) and value < 0):
        raise InvalidImport("Token count must be a nonnegative integer")
    return parsed


def _decimal(value: Any) -> Decimal | None:
    """Parse a finite, nonnegative cost."""
    if value is None or value == "":
        return None
    try:
        parsed = Decimal(str(value))
    except (InvalidOperation, ValueError) as exc:
        raise InvalidImport("Cost must be a finite, nonnegative number") from exc
    if not parsed.is_finite() or parsed < 0:
        raise InvalidImport("Cost must be a finite, nonnegative number")
    return parsed


def _parse_records(content: bytes) -> list[dict[str, Any]]:
    """Parse JSON, JSONL, and LangSmith run-query envelopes."""
    try:
        text = content.decode("utf-8")
    except UnicodeDecodeError as exc:
        raise InvalidImport("Import file must be UTF-8 JSON or JSONL") from exc
    if not text.strip():
        raise InvalidImport("Import file contains no JSON records")
    try:
        decoded = json.loads(text)
    except RecursionError as exc:
        raise InvalidImport("JSON exceeds the supported nesting depth") from exc
    except ValueError:
        records: list[dict[str, Any]] = []
        for line_number, line in enumerate(text.splitlines(), start=1):
            if not line.strip():
                continue
            try:
                item = json.loads(line)
            except (ValueError, RecursionError) as exc:
                raise InvalidImport(f"Line {line_number} is not valid JSON") from exc
            if not isinstance(item, dict):
                raise InvalidImport(
                    f"Line {line_number} must be a JSON object"
                ) from None
            records.append(item)
    else:
        if isinstance(decoded, list):
            records = decoded
        elif isinstance(decoded, dict):
            enclosed = decoded.get("runs", decoded.get("data"))
            records = enclosed if isinstance(enclosed, list) else [decoded]
        else:
            raise InvalidImport("LangSmith JSON must contain an object or object array")
        if not all(isinstance(item, dict) for item in records):
            raise InvalidImport("Every LangSmith run must be a JSON object")
    if not records:
        raise InvalidImport("Import file contains no LangSmith runs")
    return records


def _path_value(value: Any, path: str) -> Any:
    """Resolve a dotted path or JSON pointer against one run record."""
    if not path.strip():
        raise InvalidImport("join_on must be a non-empty path")
    if path.startswith("/"):
        for token in path[1:].split("/"):
            if re.search(r"~(?:[^01]|$)", token):
                raise InvalidImport("join_on contains an invalid JSON Pointer escape")
        parts = [
            part.replace("~1", "/").replace("~0", "~") for part in path[1:].split("/")
        ]
    else:
        parts = path.split(".")
    current = value
    for part in parts:
        current = _decode_json(current)
        if isinstance(current, dict) and part in current:
            current = current[part]
            continue
        if isinstance(current, list):
            if re.fullmatch(r"0|[1-9][0-9]*", part) is None:
                return None
            try:
                current = current[int(part)]
            except (IndexError, ValueError):
                return None
            continue
        return None
    return _decode_json(current)


def _trace_id(record: dict[str, Any]) -> str:
    """Return the stable trace identifier for one run."""
    value = record.get("trace_id") or record.get("traceId")
    if value in (None, "") and record.get("is_root") is True:
        value = record.get("id")
    if value in (None, ""):
        raise InvalidImport("A LangSmith run has no trace id")
    return str(value)


def _run_id(record: dict[str, Any]) -> str:
    """Return the stable run identifier."""
    value = record.get("id") or record.get("run_id")
    if value in (None, ""):
        raise InvalidImport("A LangSmith run has no run id")
    return str(value)


def _get_parent_run_id(record: dict[str, Any]) -> str | None:
    """Return the direct parent run identifier from v1 or v2 run payloads."""
    parent = record.get("parent_run_id")
    if parent not in (None, ""):
        return str(parent)
    parents = record.get("parent_run_ids")
    if isinstance(parents, list):
        for candidate in reversed(parents):
            if candidate not in (None, ""):
                return str(candidate)
    return None


def _normalize_identity(value: Any, field: str) -> str | None:
    """Validate and trim a project identity without coercing other types."""
    if value is None:
        return None
    if not isinstance(value, str):
        raise InvalidImport(f"{field} must be a string")
    return value.strip() or None


def _get_project_identities(records: list[dict[str, Any]]) -> set[str]:
    """Prefer embedded project IDs over names, validating both kinds."""
    project_ids: set[str] = set()
    project_names: set[str] = set()
    for record in records:
        for field in ("session_id", "project_id"):
            if identity := _normalize_identity(record.get(field), field):
                project_ids.add(identity)
        for field in ("session_name", "project_name"):
            if identity := _normalize_identity(record.get(field), field):
                project_names.add(identity)
    return project_ids or project_names


def _get_source_instance(projects: set[str], params: dict[str, Any]) -> str:
    """Resolve explicit identity, its provider alias, then embedded identity."""
    selected = _normalize_identity(params.get("source_instance"), "source_instance")
    alias = _normalize_identity(params.get("project_name"), "project_name")
    source = selected or alias or next(iter(projects), None)
    if source is None:
        raise InvalidImport(
            "LangSmith export has no project identity; provide source_instance "
            "or project_name in import params, for example "
            '--params \'{"source_instance":"my-project"}\'.'
        )
    return source


def _default_join_match(record: dict[str, Any]) -> tuple[str, str] | None:
    """Return the value and path of the first default join path that resolves."""
    for path in _DEFAULT_JOIN_PATHS:
        value = _path_value(record, path)
        if value not in (None, ""):
            return str(value), path
    return None


def get_default_join_value(record: dict[str, Any]) -> str | None:
    """Resolve the session grouping value from the default join paths."""
    match = _default_join_match(record)
    return match[0] if match is not None else None


def _join_value(
    record: dict[str, Any], params: dict[str, Any], trace_id: str
) -> tuple[str, str, bool]:
    """Resolve the session grouping value, path, and fallback status."""
    selected = params.get("join_on")
    if selected is not None:
        if not isinstance(selected, str):
            raise InvalidImport("join_on must be a dotted path or JSON pointer")
        value = _path_value(record, selected)
        if value in (None, ""):
            raise InvalidImport(
                f"Trace '{trace_id}' has no value at join_on path '{selected}'"
            )
        if isinstance(value, dict | list):
            raise InvalidImport(
                f"Trace '{trace_id}' has a non-scalar value at join_on path "
                f"'{selected}'"
            )
        return str(value), selected, False
    match = _default_join_match(record)
    if match is not None:
        value, path = match
        return value, path, False
    return trace_id, "trace_id", True


def _started_at(record: dict[str, Any]) -> datetime | None:
    """Return one run start time."""
    return _datetime(record.get("start_time") or record.get("startTime"))


def _ended_at(record: dict[str, Any]) -> datetime | None:
    """Return one run end time."""
    return _datetime(record.get("end_time") or record.get("endTime"))


def _node_type(record: dict[str, Any]) -> tuple[NodeType, str | None]:
    """Map a LangSmith run type to a Kitaru node type."""
    run_type = str(record.get("run_type") or record.get("runType") or "").lower()
    if run_type in {"llm", "chat_model"}:
        return NodeType.LLM_CALL, None
    if run_type == "tool":
        return NodeType.TOOL_CALL, str(record.get("name") or "tool")
    return NodeType.SPAN, None


def _node_status(record: dict[str, Any]) -> NodeStatus:
    """Map LangSmith status and error fields."""
    if record.get("error") not in (None, ""):
        return NodeStatus.FAILED
    status = str(record.get("status") or "").lower()
    if status in {"error", "failed", "failure"}:
        return NodeStatus.FAILED
    if status in {"pending", "running", "in_progress"}:
        return NodeStatus.IN_PROGRESS
    return NodeStatus.COMPLETED


def _invocation(record: dict[str, Any]) -> dict[str, Any]:
    """Return model invocation parameters from common LangSmith locations."""
    extra = _dict(record.get("extra"))
    invocation = _dict(extra.get("invocation_params"))
    if invocation:
        return invocation
    return _dict(_dict(record.get("serialized")).get("kwargs"))


def _run_metadata(record: dict[str, Any]) -> dict[str, Any]:
    """Return decoded metadata stored under a LangSmith run's extra field."""
    extra = _dict(record.get("extra"))
    return _dict(extra.get("metadata")) or _dict(record.get("metadata"))


def _get_first_nonempty(*values: Any) -> Any:
    """Select the first populated value, preserving explicit zero counts."""
    return next((value for value in values if value not in (None, "")), None)


def _tokens(record: dict[str, Any]) -> TokenUsage | None:
    """Map token counts from bulk exports and SDK run payloads."""
    extra = _dict(record.get("extra"))
    outputs = _dict(record.get("outputs"))
    llm_output = _dict(outputs.get("llm_output"))
    usage = (
        _dict(extra.get("token_usage"))
        or _dict(llm_output.get("token_usage"))
        or _dict(outputs.get("usage_metadata"))
    )
    # Anthropic's lifetime split zeroes or drops the `cache_creation` detail.
    details = _dict(usage.get("input_token_details"))
    writes = [_integer(details.get(key)) for key in _CACHE_WRITE_DETAIL_KEYS]
    candidates = {
        "input_tokens": (
            record.get("prompt_tokens"),
            usage.get("prompt_tokens"),
            usage.get("input_tokens"),
        ),
        "output_tokens": (
            record.get("completion_tokens"),
            usage.get("completion_tokens"),
            usage.get("output_tokens"),
        ),
        "cached_input_tokens": (
            usage.get("cache_read_input_tokens"),
            usage.get("cached_input_tokens"),
        ),
        "cache_write_input_tokens": (
            usage.get("cache_creation_input_tokens"),
            None if all(c is None for c in writes) else sum(c or 0 for c in writes),
        ),
    }
    counts = {
        name: _integer(_get_first_nonempty(*values))
        for name, values in candidates.items()
    }
    return None if set(counts.values()) == {None} else TokenUsage(**counts)


def _model_fields(record: dict[str, Any]) -> tuple[str | None, str | None, str | None]:
    """Return requested model, resolved model, and provider."""
    invocation = _invocation(record)
    metadata = _run_metadata(record)
    requested = (
        invocation.get("model")
        or invocation.get("model_name")
        or metadata.get("ls_model_name")
    )
    model = metadata.get("ls_model_name") or requested
    provider = metadata.get("ls_provider") or invocation.get("provider")
    return (
        str(requested) if requested not in (None, "") else None,
        str(model) if model not in (None, "") else None,
        str(provider) if provider not in (None, "") else None,
    )


def _metadata(record: dict[str, Any]) -> dict[str, Any]:
    """Return bounded provider metadata for filtering and debugging."""
    selected: dict[str, Any] = {}
    metadata = _run_metadata(record)
    for key in _METADATA_KEYS:
        if metadata.get(key) not in (None, ""):
            selected[f"langsmith.{key}"] = metadata[key]
    if "langsmith.thread_id" not in selected and record.get("thread_id") not in (
        None,
        "",
    ):
        selected["langsmith.thread_id"] = record["thread_id"]
    if record.get("reference_example_id") not in (None, ""):
        selected["langsmith.reference_example_id"] = record["reference_example_id"]
    return selected


def _contains_tool_activity(value: Any, depth: int = 0) -> bool:
    """Detect tool activity within a bounded container and decoding depth."""
    if depth > _MAX_NESTED_DEPTH:
        raise InvalidImport("Tool payload exceeds the supported nesting depth of 64")
    decoded = _decode_json(value)
    if decoded is not value:
        return _contains_tool_activity(decoded, depth + 1)
    if isinstance(value, dict):
        if any(key in value for key in ("tool_calls", "toolCalls")):
            return True
        return any(_contains_tool_activity(item, depth + 1) for item in value.values())
    if isinstance(value, list):
        return any(_contains_tool_activity(item, depth + 1) for item in value)
    return False


def _build_node_tree(
    nodes_with_parents: list[tuple[ImportedNode, str | None]],
) -> list[ImportedNode]:
    """Build and validate one imported node forest."""
    external_ids = [node.external_id for node, _ in nodes_with_parents]
    if any(value is None for value in external_ids):
        raise InvalidImport("The imported node graph contains a missing external id")
    if len(external_ids) != len(set(external_ids)):
        raise InvalidImport("The imported node graph contains duplicate external ids")
    converted = {
        node.external_id: node
        for node, _ in nodes_with_parents
        if node.external_id is not None
    }
    parents = {
        node.external_id: parent
        for node, parent in nodes_with_parents
        if node.external_id is not None and parent in converted
    }
    depths: dict[str, int] = {}
    for external_id in converted:
        chain: list[str] = []
        seen: set[str] = set()
        current: str | None = external_id
        while current is not None and current not in depths:
            if current in seen:
                raise InvalidImport("The imported node graph contains a parent cycle")
            seen.add(current)
            chain.append(current)
            if len(chain) > _MAX_NESTED_DEPTH:
                raise InvalidImport(
                    "The imported node graph exceeds the maximum depth of 64"
                )
            current = parents.get(current)
        depth = depths[current] if current is not None else 0
        for node_id in reversed(chain):
            depth += 1
            if depth > _MAX_NESTED_DEPTH:
                raise InvalidImport(
                    "The imported node graph exceeds the maximum depth of 64"
                )
            depths[node_id] = depth
    roots: list[ImportedNode] = []
    for node, parent in nodes_with_parents:
        if parent in converted:
            converted[parent].children.append(node)
        else:
            roots.append(node)
    if nodes_with_parents and not roots:
        raise InvalidImport("The imported node graph contains no root node")
    return roots


class LangSmithRunImporter:
    """Parse LangSmith run-query and bulk-export JSON records."""

    def parse(
        self, content: bytes, params: dict[str, Any]
    ) -> list[ImportedSession | ImportFailure]:
        """Parse one LangSmith JSON or JSONL payload."""
        records = _parse_records(content)
        file_framework = _detect_framework(
            [
                {
                    "extra": record.get("extra"),
                    "name": record.get("name"),
                    "run_type": record.get("run_type"),
                    "tags": record.get("tags"),
                }
                for record in records
            ]
        )
        trace_records: dict[str, dict[str, dict[str, Any]]] = defaultdict(dict)
        failures: list[ImportFailure] = []
        duplicate_traces: set[str] = set()
        for line, record in enumerate(records, start=1):
            try:
                trace_id = _trace_id(record)
                run_id = _run_id(record)
            except InvalidImport as exc:
                failures.append(
                    ImportFailure(
                        line=line, external_id=None, error=_safe_failure_text(str(exc))
                    )
                )
                continue
            if run_id in trace_records[trace_id]:
                duplicate_traces.add(trace_id)
            else:
                trace_records[trace_id][run_id] = record

        grouped: dict[tuple[str, str], list[tuple[str, list[dict[str, Any]]]]] = (
            defaultdict(list)
        )
        join_paths: dict[tuple[str, str], set[str]] = defaultdict(set)
        fallback_groups: set[tuple[str, str]] = set()
        # trace_records preserves the payload's run order, so iterating it
        # directly groups traces in first-appearance order.
        for trace_id, by_run_id in trace_records.items():
            rows = list(by_run_id.values())
            try:
                if trace_id in duplicate_traces:
                    raise InvalidImport(
                        f"Trace '{trace_id}' contains duplicate run ids"
                    )
                roots = self._get_roots(rows, trace_id)
                source_instances = _get_project_identities(rows)
                if len(source_instances) > 1:
                    raise InvalidImport(
                        f"Trace '{trace_id}' contains conflicting project identities"
                    )
                source_instance = _get_source_instance(source_instances, params)
                join_values = {_join_value(row, params, trace_id) for row in roots}
                values = {value for value, _, _ in join_values}
                if len(values) != 1:
                    raise InvalidImport(
                        f"Trace '{trace_id}' contains conflicting session identifiers"
                    )
                source_id = next(iter(values))
                key = (source_instance, source_id)
                grouped[key].append((trace_id, rows))
                join_paths[key].update(path for _, path, _ in join_values)
                if any(fallback for _, _, fallback in join_values):
                    fallback_groups.add(key)
            except InvalidImport as exc:
                failures.append(
                    ImportFailure(
                        line=len(failures) + 1,
                        external_id=_safe_failure_text(trace_id),
                        error=_safe_failure_text(str(exc)),
                    )
                )

        sessions: list[ImportedSession] = []
        # grouped preserves the order each session key first appeared while
        # grouping traces, so ingestion follows payload order.
        for key, traces in grouped.items():
            try:
                projects = _get_project_identities(
                    [row for _, rows in traces for row in rows]
                )
                if len(projects) > 1:
                    raise InvalidImport(
                        f"Session '{key[1]}' contains conflicting project identities"
                    )
                session = self._parse_session(
                    key[0],
                    key[1],
                    traces,
                    join_paths=join_paths[key],
                    trace_fallback=key in fallback_groups,
                    file_framework=file_framework,
                )
                try:
                    session.model_dump_json()
                except PydanticSerializationError as exc:
                    raise InvalidImport(f"Session cannot be serialized: {exc}") from exc
                sessions.append(session)
            except InvalidImport as exc:
                failures.append(
                    ImportFailure(
                        line=len(failures) + 1,
                        external_id=_safe_failure_text(key[1]),
                        error=_safe_failure_text(str(exc)),
                    )
                )
        return [*sessions, *failures]

    def _get_roots(
        self, records: list[dict[str, Any]], trace_id: str
    ) -> list[dict[str, Any]]:
        """Return root runs in stable order."""
        ids = {_run_id(record) for record in records}
        roots = [
            record
            for record in records
            if record.get("is_root") is True
            or (parent_id := _get_parent_run_id(record)) is None
            or parent_id == _run_id(record)
            or parent_id not in ids
        ]
        if not roots:
            raise InvalidImport(f"Trace '{trace_id}' contains no root run")
        return sorted(
            roots,
            key=lambda record: (
                _started_at(record) or datetime.min.replace(tzinfo=UTC),
                _run_id(record),
            ),
        )

    def _parse_session(
        self,
        source_instance: str,
        source_id: str,
        traces: list[tuple[str, list[dict[str, Any]]]],
        *,
        join_paths: set[str],
        trace_fallback: bool,
        file_framework: str | None,
    ) -> ImportedSession:
        """Normalize one grouped LangSmith session."""
        warnings: list[str] = []
        if trace_fallback:
            warnings.append("No LangSmith thread metadata found; grouped by trace id")
        turns: list[_Turn] = []
        roots_by_trace: dict[str, dict[str, Any]] = {}
        nodes_with_parents: list[tuple[ImportedNode, str | None]] = []
        graph_complete = True
        tags: set[str] = set()
        users: set[str] = set()
        for trace_id, records in traces:
            roots = self._get_roots(records, trace_id)
            if len(roots) != 1:
                warnings.append(f"Trace '{trace_id}' has {len(roots)} root runs")
                graph_complete = False
            root = roots[0]
            roots_by_trace[trace_id] = root
            turns.append(
                _Turn(
                    trace_id=trace_id,
                    inputs=_decode_json(root.get("inputs")),
                    outputs=_decode_json(root.get("outputs")),
                    started_at=min(
                        (value for row in records if (value := _started_at(row))),
                        default=None,
                    ),
                    ended_at=max(
                        (value for row in records if (value := _ended_at(row))),
                        default=None,
                    ),
                )
            )
            ids = {_run_id(record) for record in records}
            ordered = sorted(
                records,
                key=lambda record: (
                    str(record.get("dotted_order") or ""),
                    _started_at(record) or datetime.min.replace(tzinfo=UTC),
                    _run_id(record),
                ),
            )
            for record in ordered:
                run_id = _run_id(record)
                parent_id = _get_parent_run_id(record)
                if parent_id == run_id:
                    parent_id = None
                if parent_id and parent_id not in ids:
                    warnings.append(f"Run '{run_id}' references a missing parent")
                    graph_complete = False
                parent_external_id = (
                    f"{trace_id}:{parent_id}" if parent_id in ids else None
                )
                node_type, tool_name = _node_type(record)
                status = _node_status(record)
                requested_model, model, provider = _model_fields(record)
                metadata = _run_metadata(record)
                if metadata.get("user_id") not in (None, ""):
                    users.add(str(metadata["user_id"]))
                raw_tags = record.get("tags")
                if isinstance(raw_tags, list):
                    tags.update(str(tag) for tag in raw_tags)
                nodes_with_parents.append(
                    (
                        ImportedNode(
                            external_id=f"{trace_id}:{run_id}",
                            trace_id=trace_id,
                            node_type=node_type,
                            name=str(
                                record.get("name") or record.get("run_type") or "run"
                            ),
                            status=status,
                            error=(
                                str(record.get("error"))
                                if status is NodeStatus.FAILED
                                and record.get("error") not in (None, "")
                                else None
                            ),
                            started_at=_started_at(record),
                            ended_at=_ended_at(record),
                            inputs=_decode_json(record.get("inputs")),
                            outputs=_decode_json(record.get("outputs")),
                            requested_model=requested_model,
                            model=model,
                            model_provider=provider,
                            tokens=_tokens(record),
                            cost=_decimal(record.get("total_cost")),
                            model_params=_invocation(record) or None,
                            tool_name=tool_name,
                            attributes={
                                "langsmith.run_type": record.get("run_type"),
                                "langsmith.status": record.get("status"),
                                "langsmith.tags": raw_tags
                                if isinstance(raw_tags, list)
                                else [],
                            },
                            metadata=_metadata(record),
                            children=[],
                        ),
                        parent_external_id,
                    )
                )

        turns.sort(
            key=lambda turn: (
                turn.started_at or datetime.min.replace(tzinfo=UTC),
                turn.trace_id,
            )
        )
        nodes_with_parents.sort(
            key=lambda item: (
                item[0].started_at or datetime.min.replace(tzinfo=UTC),
                item[0].external_id or "",
            )
        )
        nodes = [node for node, _ in nodes_with_parents]
        _populate_node_fields(nodes)
        llm_nodes = [node for node in nodes if node.node_type is NodeType.LLM_CALL]
        tool_nodes = [node for node in nodes if node.node_type is NodeType.TOOL_CALL]
        if (
            any(_contains_tool_activity(node.outputs) for node in llm_nodes)
            and not tool_nodes
        ):
            warnings.append(
                "Model output contains tool calls but no explicit tool runs"
            )
            graph_complete = False
        latest_turn = turns[-1]
        latest_root = roots_by_trace[latest_turn.trace_id]
        root_status = _node_status(latest_root)
        session_status = (
            SessionStatus.FAILED
            if root_status is NodeStatus.FAILED
            else SessionStatus.COMPLETED
        )
        session_error = (
            str(latest_root.get("error"))
            if session_status is SessionStatus.FAILED
            and latest_root.get("error") not in (None, "")
            else None
        )
        inputs = {
            "schema_version": 1,
            "turns": [
                {
                    "source_trace_id": turn.trace_id,
                    "inputs": turn.inputs,
                    "outputs": turn.outputs,
                }
                for turn in turns
            ],
        }
        metadata = {
            "langsmith.project_id": source_instance,
            "langsmith.thread_id": source_id,
            "langsmith.trace_ids": [turn.trace_id for turn in turns],
            "langsmith.join_paths": sorted(join_paths),
            "langsmith.tags": sorted(tags),
            "langsmith.user_ids": sorted(users),
            "source_trace_count": len(turns),
            "source_completeness": "full" if graph_complete else "partial",
            "normalization_warnings": warnings,
        }
        framework = (
            _detect_framework(
                [
                    {
                        "extra": record.get("extra"),
                        "name": record.get("name"),
                        "run_type": record.get("run_type"),
                        "tags": record.get("tags"),
                    }
                    for _, rows in traces
                    for record in rows
                ]
            )
            or file_framework
        )
        return ImportedSession(
            external_id=f"{source_instance}:{source_id}",
            name=str(latest_root.get("name") or source_id),
            status=session_status,
            inputs=inputs,
            outputs=(
                latest_turn.outputs
                if latest_turn.outputs is not None
                else next(
                    (
                        node.outputs
                        for node in reversed(nodes)
                        if node.outputs is not None
                    ),
                    None,
                )
            ),
            error=session_error,
            started_at=min(
                (turn.started_at for turn in turns if turn.started_at), default=None
            ),
            ended_at=max(
                (turn.ended_at for turn in turns if turn.ended_at), default=None
            ),
            metadata=metadata,
            framework=framework,
            nodes=_build_node_tree(nodes_with_parents),
        )

    async def fetch(self, query: dict[str, Any]) -> AsyncIterator[bytes]:
        """Fetch parser payloads from the LangSmith API."""
        from .api import fetch

        async with aclosing(fetch(query)) as payloads:
            async for payload in payloads:
                yield payload


importer = LangSmithRunImporter()


def parse(
    content: bytes,
    params: dict[str, Any],
) -> Iterator[ImportedSession | ImportFailure]:
    """Parse LangSmith JSON through the worker importer contract."""
    yield from LangSmithRunImporter().parse(content, params)
