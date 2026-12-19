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
"""Shared validation and normalization helpers for ATIF importers."""

import hashlib
import json
import math
import re
from datetime import datetime
from typing import Any, NoReturn

from kitaru.api_models.v1.imports import ImportFailure
from kitaru.api_models.v1.session import SessionCreateRequest
from kitaru.task.importer import ImportedSession, flatten_nodes

MAX_DEPTH = 32
_DECIMAL_INT_RE = re.compile(r"^[0-9]+$")


def reject_json_constant(value: str) -> NoReturn:
    """Reject non-standard JSON numeric constants such as NaN and Infinity."""
    raise ValueError(f"Unsupported JSON constant: {value}")


def parse_finite_float(value: str) -> float:
    """Parse a JSON float while rejecting values that overflow to infinity."""
    parsed = float(value)
    if not math.isfinite(parsed):
        raise ValueError(f"Out of range float value: {value}")
    return parsed


def load_json_strict(text: str) -> Any:
    """Decode JSON while rejecting NaN, Infinity, and overflowing float literals."""
    return json.loads(
        text,
        parse_constant=reject_json_constant,
        parse_float=parse_finite_float,
    )


def split_ndjson_lines(text: str) -> list[str]:
    """Split NDJSON on physical LF boundaries only, preserving Unicode separators."""
    lines = [line.removesuffix("\r") for line in text.split("\n")]
    while lines and not lines[-1].strip():
        lines.pop()
    return lines


def get_object(value: Any, label: str) -> dict[str, Any]:
    """Return a JSON object or raise ValueError."""
    if not isinstance(value, dict):
        raise ValueError(f"{label} must be an object")
    return value


def get_list(value: Any, label: str) -> list[Any]:
    """Return a JSON array or raise ValueError."""
    if not isinstance(value, list):
        raise ValueError(f"{label} must be an array")
    return value


def get_string(value: Any, label: str) -> str:
    """Return a nonempty string or raise ValueError."""
    if not isinstance(value, str) or not value.strip():
        raise ValueError(f"{label} must be a nonempty string")
    return value


def validate_number(value: Any, label: str, *, integer: bool = False) -> None:
    """Validate a finite nonnegative JSON number without overflowing on big ints."""
    if isinstance(value, bool):
        raise ValueError(f"{label} must be a number")
    if isinstance(value, int):
        if value < 0:
            raise ValueError(f"{label} must be finite and nonnegative")
        return
    if isinstance(value, float):
        if integer:
            raise ValueError(f"{label} must be an integer")
        if not math.isfinite(value) or value < 0:
            raise ValueError(f"{label} must be finite and nonnegative")
        return
    raise ValueError(f"{label} must be a number")


def parse_nonneg_int(
    value: Any, label: str, *, allow_string: bool = False, minimum: int = 0
) -> int:
    """Parse a nonnegative integer, optionally accepting protojson decimal strings."""
    if isinstance(value, bool):
        raise ValueError(f"{label} must be an integer")
    if isinstance(value, int):
        parsed = value
    elif allow_string and isinstance(value, str) and _DECIMAL_INT_RE.fullmatch(value):
        parsed = int(value)
    else:
        raise ValueError(f"{label} must be an integer")
    if parsed < minimum:
        raise ValueError(f"{label} must be >= {minimum}")
    return parsed


def validate_finite_number(value: Any, label: str) -> None:
    """Validate any finite JSON number (including negative values such as logprobs)."""
    if isinstance(value, bool):
        raise ValueError(f"{label} must contain finite numbers")
    if isinstance(value, int):
        return
    if isinstance(value, float) and math.isfinite(value):
        return
    raise ValueError(f"{label} must contain finite numbers")


def get_timestamp(value: Any, *, require_aware: bool = False) -> datetime | None:
    """Parse an ISO 8601 / RFC 3339 timestamp string (including lowercase t/z)."""
    if value is None:
        return None
    raw = get_string(value, "timestamp")
    normalized = raw
    if normalized.endswith(("Z", "z")):
        normalized = normalized[:-1] + "+00:00"
    if len(normalized) > 10 and normalized[10] == "t":
        normalized = normalized[:10] + "T" + normalized[11:]
    try:
        timestamp = datetime.fromisoformat(normalized)
    except ValueError:
        raise ValueError("timestamp must be ISO 8601") from None
    if timestamp.tzinfo is None:
        if require_aware:
            raise ValueError("timestamp must include an explicit timezone offset")
        # ATIF v1 permits naive times. Preserve them in metadata without inventing UTC.
        return None
    return timestamp


def get_argument_selector(arguments: dict[str, Any]) -> str | None:
    """Select a named text input, or the sole scalar text argument."""
    keys = ["command", "query", "input", "text", "prompt", "code"]
    if len(arguments) == 1:
        keys.extend(arguments)
    for key in keys:
        if isinstance(arguments.get(key), str):
            return "/" + key.replace("~", "~0").replace("/", "~1")
    return None


def get_subagent_id(value: str | None) -> str | None:
    """Fit native subagent identity storage while retaining raw IDs in metadata."""
    if value is not None and len(value) > 255:
        return "sha256:" + hashlib.sha256(value.encode("utf-8")).hexdigest()
    return value


def format_external_id(identity: str, namespace: str | None) -> str:
    """Encode an identity with an optional namespace without separator collisions."""
    return (
        json.dumps([namespace, identity], ensure_ascii=True, separators=(",", ":"))
        if namespace is not None
        else identity
    )


def format_v2_external_id(
    trajectory_id: str,
    *,
    source_id: str | None = None,
    namespace: str | None = None,
) -> str:
    """Derive a stable, collision-free external ID for an ATIF v2.0 trajectory."""
    identity = (
        json.dumps([source_id, trajectory_id], ensure_ascii=True, separators=(",", ":"))
        if source_id is not None
        else trajectory_id
    )
    return format_external_id(identity, namespace)


def parse_harbor_result(
    harbor: dict[str, Any],
) -> tuple[datetime | None, datetime | None, str | None]:
    """Extract agent execution interval and exception error from a Harbor result."""
    error = None
    started_at = ended_at = None
    if harbor.get("agent_execution") is not None:
        execution = get_object(harbor["agent_execution"], "agent_execution")
        started_at = get_timestamp(execution.get("started_at"))
        ended_at = get_timestamp(execution.get("finished_at"))
        if started_at is not None and ended_at is not None and ended_at < started_at:
            raise ValueError("agent_execution finished_at precedes started_at")
    exception = harbor.get("exception_info")
    if exception is not None:
        exception = get_object(exception, "harbor_result.exception_info")
        error = (
            exception.get("exception_message")
            or exception.get("exception_type")
            or "Harbor reported an exception"
        )
        if not isinstance(error, str):
            raise ValueError("Harbor exception message/type must be a string")
    return started_at, ended_at, error


def validate_session_export(session: ImportedSession) -> None:
    """Validate that an ImportedSession serializes cleanly for Kitaru ingestion."""
    SessionCreateRequest.model_validate(
        session.model_dump(exclude={"nodes"})
        | {"origin": "imported", "imported_from": "atif"}
    ).model_dump_json().encode("utf-8")
    for request in flatten_nodes(session.nodes):
        request.model_dump_json().encode("utf-8")
    session.model_dump_json().encode("utf-8")


def sanitize_text(text: str) -> str:
    """Replace unpaired surrogates so text always encodes cleanly as UTF-8."""
    return text.encode("utf-8", errors="backslashreplace").decode("utf-8")


def sanitize_error(prefix: str, exc: Exception) -> str:
    """Format an error string guaranteed to encode cleanly as UTF-8."""
    return sanitize_text(f"{prefix}: {exc}")


def make_import_failure(
    line: int, error: str, *, external_id: str | None = None
) -> ImportFailure:
    """Construct an ImportFailure with UTF-8-safe error text and external ID."""
    return ImportFailure(
        line=line,
        external_id=sanitize_text(external_id) if external_id is not None else None,
        error=sanitize_text(error),
    )
