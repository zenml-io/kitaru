#  Copyright (c) ZenML GmbH 2026. All Rights Reserved.
#
#  Licensed under the Apache License, Version 2.0 (the "License");
#  you may not use this file except in compliance with the License.
#  You may obtain a copy of the License at:
#
#       https://www.apache.org/licenses/LICENSE-2.0
#
#  Unless required by applicable law or agreed to in writing, software
#  distributed under the License is distributed on an "AS IS" BASIS,
#  WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express
#  or implied. See the License for the specific language governing
#  permissions and limitations under the License.
"""Validation helpers for ATIF v2.0 payloads, content parts, actions, and metrics."""

import re
from datetime import datetime
from typing import Any

from ._common import (
    MAX_DEPTH,
    get_list,
    get_object,
    get_string,
    get_timestamp,
    parse_nonneg_int,
    validate_finite_number,
    validate_number,
)

V2_SCHEMA_RE = re.compile(r"^ATIF-v2\.\d+$")
_CONTENT_TYPES = frozenset(
    {"text", "reasoning", "data", "image", "audio", "video", "document", "action"}
)
_OUTPUT_CONTENT_TYPES = _CONTENT_TYPES - {"action"}
_MEDIA_TYPES = frozenset({"image", "audio", "video", "document"})
_PAYLOAD_KEYS = ("text", "reasoning", "data", "source", "action_id")
_ACTION_EXECUTORS = frozenset({"client", "environment", "provider", "external"})
_APPROVAL_DECISIONS = frozenset({"approved", "rejected", "timeout"})
_APPROVAL_AUTHORITIES = frozenset({"user", "agent", "policy"})
_SHA256_URN_RE = re.compile(r"^urn:sha256:[0-9a-f]{64}$")


def validate_extensions(value: Any, label: str = "extensions") -> None:
    """Validate an ATIF v2.0 extensions namespace map."""
    if value is None:
        return
    mapping = get_object(value, label)
    for key, payload in mapping.items():
        get_string(key, f"{label} key")
        get_object(payload, f"{label}[{key}]")


def validate_time_interval(
    start_raw: Any, end_raw: Any, label: str
) -> tuple[datetime | None, datetime | None]:
    """Validate RFC 3339 aware start/end timestamps and their ordering."""
    started_at = get_timestamp(start_raw, require_aware=True)
    ended_at = get_timestamp(end_raw, require_aware=True)
    if started_at is not None and ended_at is not None and ended_at < started_at:
        raise ValueError(f"{label} end_time precedes start_time")
    return started_at, ended_at


def validate_error_info(value: Any, label: str) -> dict[str, Any] | None:
    """Validate an ATIF v2.0 ErrorInfo object."""
    if value is None:
        return None
    info = get_object(value, label)
    for key in ("code", "message"):
        if info.get(key) is not None and not isinstance(info[key], str):
            raise ValueError(f"{label}.{key} must be a string")
    validate_extensions(info.get("extensions"), f"{label}.extensions")
    return info


def validate_token_accounting(
    metrics: dict[str, Any], *, prefix: str, label: str
) -> dict[str, int]:
    """Validate token counts and ATIF v2.0 inclusive token accounting invariants."""
    keys = (
        ("input_tokens", "input_tokens"),
        ("output_tokens", "output_tokens"),
        ("cache_read_tokens", "cached_input_tokens"),
        ("cache_write_tokens", "cache_write_input_tokens"),
        ("reasoning_tokens", "reasoning_tokens"),
    )
    parsed: dict[str, int] = {}
    raw_counts: dict[str, int | None] = {}
    for source_key, target_key in keys:
        field_name = prefix + source_key
        value = metrics.get(field_name)
        if value is not None:
            count = parse_nonneg_int(value, f"{label}.{field_name}", allow_string=True)
            parsed[target_key] = count
            raw_counts[source_key] = count
        else:
            raw_counts[source_key] = None

    input_tokens = raw_counts["input_tokens"]
    cache_read = raw_counts["cache_read_tokens"]
    cache_write = raw_counts["cache_write_tokens"]
    if cache_read is not None or cache_write is not None:
        if input_tokens is None:
            raise ValueError(
                f"{label} requires {prefix}input_tokens when cache tokens are set"
            )
        if (cache_read or 0) + (cache_write or 0) > input_tokens:
            raise ValueError(
                f"{label} cache_read_tokens + cache_write_tokens cannot exceed "
                f"{prefix}input_tokens"
            )

    output_tokens = raw_counts["output_tokens"]
    reasoning_tokens = raw_counts["reasoning_tokens"]
    if reasoning_tokens is not None:
        if output_tokens is None:
            raise ValueError(
                f"{label} requires {prefix}output_tokens when reasoning_tokens is set"
            )
        if reasoning_tokens > output_tokens:
            raise ValueError(
                f"{label} reasoning_tokens cannot exceed {prefix}output_tokens"
            )
    return parsed


def _validate_granular_usage(value: Any, label: str) -> None:
    if value is None:
        return
    for item in get_list(value, label):
        entry = get_object(item, f"{label} entry")
        if entry.get("model_name") is not None and not isinstance(
            entry["model_name"], str
        ):
            raise ValueError(f"{label}.model_name must be a string")
        if entry.get("modality") is not None:
            get_string(entry["modality"], f"{label}.modality")
        validate_token_accounting(entry, prefix="", label=label)
        if entry.get("cost_usd") is not None:
            validate_number(entry["cost_usd"], f"{label}.cost_usd")


def validate_metrics(
    value: Any, *, final: bool = False, label: str = "metrics"
) -> dict[str, int]:
    """Validate ATIF v2.0 StepMetrics or FinalMetrics."""
    metrics = get_object(value, label)
    prefix = "total_" if final else ""
    parsed = validate_token_accounting(metrics, prefix=prefix, label=label)
    cost_key = prefix + "cost_usd"
    if metrics.get(cost_key) is not None:
        validate_number(metrics[cost_key], f"{label}.{cost_key}")
    if metrics.get("cost_source") is not None:
        get_string(metrics["cost_source"], f"{label}.cost_source")
    if final:
        for int_key in ("total_steps", "total_llm_calls"):
            if metrics.get(int_key) is not None:
                parse_nonneg_int(
                    metrics[int_key], f"{label}.{int_key}", allow_string=True
                )
        if metrics.get("total_duration_ms") is not None:
            validate_number(metrics["total_duration_ms"], f"{label}.total_duration_ms")
    else:
        if metrics.get("retry_count") is not None:
            parse_nonneg_int(
                metrics["retry_count"], f"{label}.retry_count", allow_string=True
            )
        for num_key in ("time_to_first_token_ms", "duration_ms"):
            if metrics.get(num_key) is not None:
                validate_number(metrics[num_key], f"{label}.{num_key}")
        if metrics.get("response_id") is not None and not isinstance(
            metrics["response_id"], str
        ):
            raise ValueError(f"{label}.response_id must be a string")
        for token_key in ("prompt_token_ids", "completion_token_ids"):
            if metrics.get(token_key) is not None:
                for token in get_list(metrics[token_key], f"{label}.{token_key}"):
                    parse_nonneg_int(token, f"{label}.{token_key}", allow_string=True)
        if metrics.get("logprobs") is not None:
            for number in get_list(metrics["logprobs"], f"{label}.logprobs"):
                validate_finite_number(number, f"{label}.logprobs")
    _validate_granular_usage(metrics.get("granular"), f"{label}.granular")
    validate_extensions(metrics.get("extensions"), f"{label}.extensions")
    return parsed


def validate_model_metadata(value: Any, label: str) -> dict[str, Any] | None:
    """Validate ATIF v2.0 ModelMetadata."""
    if value is None:
        return None
    model = get_object(value, label)
    for key in ("name", "provider", "version", "reasoning_effort", "identifier"):
        if model.get(key) is not None and not isinstance(model[key], str):
            raise ValueError(f"{label}.{key} must be a string")
    if model.get("reasoning_budget") is not None:
        validate_number(model["reasoning_budget"], f"{label}.reasoning_budget")
    if model.get("context_window_tokens") is not None:
        parse_nonneg_int(
            model["context_window_tokens"],
            f"{label}.context_window_tokens",
            allow_string=True,
        )
    if model.get("parameters") is not None:
        get_object(model["parameters"], f"{label}.parameters")
    validate_extensions(model.get("extensions"), f"{label}.extensions")
    return model


def _validate_media_source(value: Any, label: str) -> None:
    source = get_object(value, label)
    get_string(source.get("media_type"), f"{label}.media_type")
    digest = source.get("digest")
    uri = source.get("uri")
    if digest is None and uri is None:
        raise ValueError(f"{label} requires digest or uri")
    if digest is not None:
        digest_str = get_string(digest, f"{label}.digest")
        if not _SHA256_URN_RE.fullmatch(digest_str):
            raise ValueError(f"{label}.digest must match urn:sha256:<64-hex>")
    if uri is not None:
        get_string(uri, f"{label}.uri")
    if source.get("size_bytes") is not None:
        parse_nonneg_int(source["size_bytes"], f"{label}.size_bytes", allow_string=True)
    if source.get("filename") is not None and not isinstance(source["filename"], str):
        raise ValueError(f"{label}.filename must be a string")
    if source.get("duration_sec") is not None:
        validate_number(source["duration_sec"], f"{label}.duration_sec")


def _validate_content_parts(
    value: Any, label: str, *, allow_action: bool
) -> list[dict[str, Any]]:
    if value is None:
        return []
    allowed_types = _CONTENT_TYPES if allow_action else _OUTPUT_CONTENT_TYPES
    parts: list[dict[str, Any]] = []
    for raw_part in get_list(value, label):
        part = get_object(raw_part, f"{label} part")
        kind = part.get("type")
        if not isinstance(kind, str) or kind not in allowed_types:
            raise ValueError(f"{label} part has unsupported type")
        populated = [key for key in _PAYLOAD_KEYS if part.get(key) is not None]
        if len(populated) != 1:
            raise ValueError(
                f"{label} part must populate exactly one payload field matching type"
            )
        payload_key = populated[0]
        if kind == "text":
            if payload_key != "text" or not isinstance(part["text"], str):
                raise ValueError(f"{label} text part requires a string text payload")
        elif kind == "reasoning":
            if payload_key != "reasoning":
                raise ValueError(f"{label} reasoning part requires reasoning payload")
            reasoning = get_object(part["reasoning"], f"{label}.reasoning")
            if reasoning.get("text") is not None and not isinstance(
                reasoning["text"], str
            ):
                raise ValueError(f"{label}.reasoning.text must be a string")
            if reasoning.get("summarized") is not None and not isinstance(
                reasoning["summarized"], bool
            ):
                raise ValueError(f"{label}.reasoning.summarized must be a boolean")
            if reasoning.get("signature") is not None and not isinstance(
                reasoning["signature"], str
            ):
                raise ValueError(f"{label}.reasoning.signature must be a string")
        elif kind == "data":
            if payload_key != "data":
                raise ValueError(f"{label} data part requires data payload")
            get_object(part["data"], f"{label}.data")
        elif kind in _MEDIA_TYPES:
            if payload_key != "source":
                raise ValueError(f"{label} {kind} part requires source payload")
            _validate_media_source(part["source"], f"{label}.source")
        elif kind == "action":
            if payload_key != "action_id":
                raise ValueError(f"{label} action part requires action_id payload")
            get_string(part["action_id"], f"{label}.action_id")
        validate_extensions(part.get("extensions"), f"{label}.extensions")
        parts.append(part)
    return parts


def _validate_approval(value: Any, label: str) -> None:
    if value is None:
        return
    approval = get_object(value, label)
    if approval.get("decision") not in _APPROVAL_DECISIONS:
        raise ValueError(f"{label}.decision must be approved, rejected, or timeout")
    if approval.get("authority") not in _APPROVAL_AUTHORITIES:
        raise ValueError(f"{label}.authority must be user, agent, or policy")
    for key in ("reason", "reviewer"):
        if approval.get(key) is not None and not isinstance(approval[key], str):
            raise ValueError(f"{label}.{key} must be a string")
    if approval.get("decision_time") is not None:
        get_timestamp(approval["decision_time"], require_aware=True)
    validate_extensions(approval.get("extensions"), f"{label}.extensions")


def _validate_action(value: Any, seen_action_ids: set[str]) -> dict[str, Any]:
    action = get_object(value, "action")
    action_id = get_string(action.get("action_id"), "action.action_id")
    if action_id in seen_action_ids:
        raise ValueError(f"action_id '{action_id}' must be unique within a trajectory")
    seen_action_ids.add(action_id)
    get_string(action.get("name"), "action.name")
    if action.get("type") is not None:
        get_string(action["type"], "action.type")
    if action.get("parent_action_id") is not None:
        parent_action_id = get_string(
            action["parent_action_id"], "action.parent_action_id"
        )
        if parent_action_id == action_id:
            raise ValueError("action.parent_action_id cannot reference itself")
    if (
        action.get("executor") is not None
        and action["executor"] not in _ACTION_EXECUTORS
    ):
        raise ValueError(
            "action.executor must be client, environment, provider, or external"
        )
    if action.get("arguments") is not None:
        get_object(action["arguments"], "action.arguments")
    if action.get("errored") is not None and not isinstance(action["errored"], bool):
        raise ValueError("action.errored must be a boolean")
    validate_error_info(action.get("error"), "action.error")
    _validate_approval(action.get("approval"), "action.approval")
    if action.get("output") is not None:
        _validate_content_parts(action["output"], "action.output", allow_action=False)
    if action.get("canonical") is not None:
        get_object(action["canonical"], "action.canonical")
    validate_model_metadata(action.get("model"), "action.model")
    if action.get("metrics") is not None:
        validate_metrics(action["metrics"], final=False, label="action.metrics")
    validate_time_interval(action.get("start_time"), action.get("end_time"), "action")
    validate_extensions(action.get("extensions"), "action.extensions")
    return action


def get_v1_compat_llm_count(step: dict[str, Any]) -> int | None:
    """Return validated com.harborframework.v1 llm_call_count when present."""
    extensions = step.get("extensions")
    if not isinstance(extensions, dict):
        return None
    v1_ext = extensions.get("com.harborframework.v1")
    if not isinstance(v1_ext, dict):
        return None
    raw_count = v1_ext.get("llm_call_count")
    if raw_count is None:
        return None
    return parse_nonneg_int(
        raw_count,
        "step.extensions['com.harborframework.v1'].llm_call_count",
        allow_string=True,
    )


def validate_step(value: Any, seen_action_ids: set[str]) -> dict[str, Any]:
    """Validate one consolidated ATIF v2.0 Step payload."""
    step = get_object(value, "step")
    parse_nonneg_int(step.get("step_id"), "step.step_id", allow_string=True, minimum=1)
    if step.get("source") not in {"system", "user", "agent"}:
        raise ValueError("step.source must be system, user, or agent")
    if step.get("agent_name") is not None:
        get_string(step["agent_name"], "step.agent_name")
    if step.get("original_trajectory_id") is not None:
        get_string(step["original_trajectory_id"], "step.original_trajectory_id")
    if step.get("original_trajectory_reason") is not None:
        get_string(
            step["original_trajectory_reason"], "step.original_trajectory_reason"
        )
    validate_time_interval(step.get("start_time"), step.get("end_time"), "step")
    validate_model_metadata(step.get("model"), "step.model")
    if step.get("compaction") is not None:
        compaction = get_object(step["compaction"], "step.compaction")
        for int_key, min_val in (
            ("step_id_start", 1),
            ("step_id_end", 1),
            ("tokens_before", 0),
            ("tokens_after", 0),
        ):
            if compaction.get(int_key) is not None:
                parse_nonneg_int(
                    compaction[int_key],
                    f"step.compaction.{int_key}",
                    allow_string=True,
                    minimum=min_val,
                )
        validate_extensions(compaction.get("extensions"), "step.compaction.extensions")
    _validate_content_parts(step.get("content"), "step.content", allow_action=True)
    step_actions: list[dict[str, Any]] = []
    if step.get("actions") is not None:
        for raw_action in get_list(step["actions"], "step.actions"):
            step_actions.append(_validate_action(raw_action, seen_action_ids))
    # Reject cycles and excessive nesting depth among parent_action_id links in O(n).
    step_action_parents = {
        action["action_id"]: action.get("parent_action_id") for action in step_actions
    }
    action_depths: dict[str, int] = {}
    for start_id in step_action_parents:
        if start_id in action_depths:
            continue
        trail: list[str] = []
        trail_index: dict[str, int] = {}
        cursor: str | None = start_id
        base_depth = 0
        while cursor is not None and cursor in step_action_parents:
            if cursor in action_depths:
                base_depth = action_depths[cursor]
                break
            if cursor in trail_index:
                raise ValueError("step.actions contains a parent_action_id cycle")
            trail_index[cursor] = len(trail)
            trail.append(cursor)
            cursor = step_action_parents[cursor]
        for offset, node_id in enumerate(reversed(trail), 1):
            depth = base_depth + offset
            if depth > MAX_DEPTH:
                raise ValueError(
                    f"step.actions parent_action_id nesting exceeds {MAX_DEPTH} levels"
                )
            action_depths[node_id] = depth
    if step.get("citations") is not None:
        for citation in get_list(step["citations"], "step.citations"):
            get_object(citation, "step.citations entry")
    validate_error_info(step.get("error"), "step.error")
    if step.get("stop_reason") is not None:
        get_string(step["stop_reason"], "step.stop_reason")
    if step.get("metrics") is not None:
        validate_metrics(step["metrics"], final=False, label="step.metrics")
    validate_extensions(step.get("extensions"), "step.extensions")
    get_v1_compat_llm_count(step)
    return step


def validate_trajectory_payload(value: Any) -> dict[str, Any]:
    """Validate one consolidated ATIF v2.0 Trajectory payload."""
    trajectory = get_object(value, "trajectory")
    agent = get_object(trajectory.get("agent"), "trajectory.agent")
    get_string(agent.get("name"), "trajectory.agent.name")
    if agent.get("version") is not None and not isinstance(agent["version"], str):
        raise ValueError("trajectory.agent.version must be a string")
    if agent.get("role") is not None and not isinstance(agent["role"], str):
        raise ValueError("trajectory.agent.role must be a string")
    validate_model_metadata(agent.get("model"), "trajectory.agent.model")
    validate_extensions(agent.get("extensions"), "trajectory.agent.extensions")

    for key in (
        "parent_trajectory_id",
        "parent_reason",
        "parent_event_id",
        "parent_action_id",
        "status",
    ):
        if trajectory.get(key) is not None:
            get_string(trajectory[key], f"trajectory.{key}")
    if trajectory.get("title") is not None and not isinstance(trajectory["title"], str):
        raise ValueError("trajectory.title must be a string")
    if trajectory.get("parent_steps_excluded") is not None and not isinstance(
        trajectory["parent_steps_excluded"], bool
    ):
        raise ValueError("trajectory.parent_steps_excluded must be a boolean")
    for int_key, min_val in (
        ("parent_step_id", 1),
        ("step_count", 0),
        ("first_step_id", 1),
        ("trajectory_depth", 0),
    ):
        if trajectory.get(int_key) is not None:
            parse_nonneg_int(
                trajectory[int_key],
                f"trajectory.{int_key}",
                allow_string=True,
                minimum=min_val,
            )
    validate_time_interval(
        trajectory.get("start_time"), trajectory.get("end_time"), "trajectory"
    )
    validate_error_info(trajectory.get("error"), "trajectory.error")
    if trajectory.get("final_metrics") is not None:
        validate_metrics(
            trajectory["final_metrics"], final=True, label="trajectory.final_metrics"
        )
    if trajectory.get("environments") is not None:
        for env in get_list(trajectory["environments"], "trajectory.environments"):
            get_object(env, "trajectory.environments entry")
    validate_extensions(trajectory.get("extensions"), "trajectory.extensions")
    return trajectory


def validate_session_payload(value: Any) -> dict[str, Any]:
    """Validate one consolidated ATIF v2.0 Session payload."""
    session = get_object(value, "session")
    if session.get("title") is not None and not isinstance(session["title"], str):
        raise ValueError("session.title must be a string")
    validate_time_interval(
        session.get("start_time"), session.get("end_time"), "session"
    )
    if session.get("final_metrics") is not None:
        validate_metrics(
            session["final_metrics"], final=True, label="session.final_metrics"
        )
    if session.get("tags") is not None:
        for tag in get_list(session["tags"], "session.tags"):
            if not isinstance(tag, str):
                raise ValueError("session.tags entries must be strings")
    validate_extensions(session.get("extensions"), "session.extensions")
    return session
