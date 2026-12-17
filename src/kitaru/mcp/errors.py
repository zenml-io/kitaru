#  Copyright (c) ZenML GmbH 2026. All Rights Reserved.
#
#  Licensed under the Apache License, Version 2.0 (the "License");
"""Canonical MCP results and stable redacted exception mapping."""

import json
import math
from collections.abc import Mapping
from dataclasses import dataclass
from typing import cast

import httpx
from mcp.types import CallToolResult, TextContent
from pydantic import ValidationError

from kitaru.api_models.v1.base import JsonValue
from kitaru.client.exceptions import (
    APIError,
    TokenGrantError,
    parse_mastra_replay_refusal,
)
from kitaru.mcp.connection import ConnectionConfigurationError
from kitaru.mcp.models.common import ToolError, ToolResult
from kitaru.mcp.redaction import redact, redact_data
from kitaru.mcp.references import ReferenceResolutionError

_MAX_REMOTE_DETAIL_KEYS = 16
_MAX_REMOTE_DETAIL_ITEMS = 64
_MAX_REMOTE_DETAIL_NODES = 256
_MAX_REMOTE_DETAIL_CHARS = 200
_MAX_REMOTE_DETAIL_DEPTH = 4
_MAX_REMOTE_DETAIL_BYTES = 4096


@dataclass(slots=True)
class MCPToolError(Exception):
    """Expected handler failure with stable MCP semantics."""

    code: str
    message: str
    retryable: bool = False
    details: dict[str, JsonValue] | None = None
    recovery: str | None = None

    def __post_init__(self) -> None:
        """Initialize the `Exception` base with the error message."""
        Exception.__init__(self, self.message)


@dataclass(slots=True)
class MCPOutputValidationError(Exception):
    """Pydantic failure produced after validated tool arguments entered a handler."""

    validation_error: ValidationError

    def __post_init__(self) -> None:
        """Initialize the `Exception` base with a fixed validation message."""
        Exception.__init__(self, "MCP handler output validation failed")


def success_result(
    result_type: type[ToolResult],
    data: JsonValue,
    *,
    warnings: list[str] | None = None,
    links: Mapping[str, str] | None = None,
) -> ToolResult:
    """Build a versioned success envelope."""
    if warnings is None and links is None:
        return result_type(ok=True, data=data)
    values: dict[str, object] = {"ok": True, "data": data}
    if warnings:
        values["warnings"] = warnings
    if links:
        values["links"] = dict(links)
    return result_type.model_validate(values)


def error_result(result_type: type[ToolResult], error: BaseException) -> ToolResult:
    """Map an expected or unexpected exception to a bounded envelope."""
    mapped = map_exception(error)
    return result_type(
        ok=False,
        error=ToolError(
            code=mapped.code,
            message=redact(mapped.message),
            retryable=mapped.retryable,
            details=cast(dict[str, JsonValue] | None, redact_data(mapped.details)),
            recovery=redact(mapped.recovery) if mapped.recovery else None,
        ),
    )


def protocol_result(
    envelope: ToolResult, text: str | None = None, *, mask_credentials: bool = True
) -> CallToolResult:
    """Render redacted canonical JSON as structured content and as text.

    Args:
        envelope: The result envelope.
        text: Summary to send as the text content of a successful result in
            place of the JSON, for tools whose view renders the structured data.
        mask_credentials: Mask credential-shaped strings in the result's
            data; off only for a successful result whose data comes from the
            user's own files. Everything else in the envelope, error results,
            and the text summary are always masked.

    Returns:
        The protocol result.
    """
    if mask_credentials or not envelope.ok:
        structured = redact_data(envelope)
    else:
        # Only the data comes from the user's own files; the rest of the
        # envelope comes from Kitaru and is masked as always.
        structured = redact_data(envelope.model_copy(update={"data": None}))
        if isinstance(structured, dict):
            structured["data"] = envelope.model_dump(mode="json")["data"]
    if not isinstance(structured, dict):
        # Whole-model normalization can fail before yielding any safe fields.
        structured = {
            "schema_version": "1",
            "ok": False,
            "data": None,
            "warnings": [],
            "error": {
                "code": "internal_error",
                "message": "The MCP result could not be serialized.",
                "retryable": False,
                "details": None,
                "recovery": None,
            },
        }
    if text is None or not structured["ok"]:
        text = json.dumps(structured, sort_keys=True, separators=(",", ":"))
    else:
        text = redact(text)
    return CallToolResult(
        content=[TextContent(type="text", text=text)],
        structured_content=structured,
        is_error=not structured["ok"],
    )


def map_exception(error: BaseException) -> MCPToolError:
    """Map client, validation, transport, and local failures."""
    if isinstance(error, MCPToolError):
        return error
    if isinstance(error, MCPOutputValidationError):
        return MCPToolError(
            "internal_error", "The Kitaru response failed MCP output validation."
        )
    if isinstance(error, ConnectionConfigurationError):
        return MCPToolError(
            error.kind,
            error.message,
            details=_details(error.details),
            recovery=error.hint,
        )
    if isinstance(error, ReferenceResolutionError):
        return MCPToolError(error.code, error.message, details=error.details)
    if isinstance(error, ValidationError):
        details: dict[str, JsonValue] = {
            "issues": [
                {
                    "type": issue["type"],
                    "location": [str(part) for part in issue["loc"]],
                    "message": issue["msg"],
                }
                for issue in error.errors(include_input=False, include_url=False)[:10]
            ]
        }
        return MCPToolError(
            "invalid_arguments", "Tool arguments are invalid.", details=details
        )
    if isinstance(error, APIError):
        status = error.status_code
        code, retryable = {
            400: ("invalid_arguments", False),
            401: ("authentication_failed", False),
            403: ("permission_denied", False),
            404: ("not_found", False),
            409: ("conflict", False),
            422: ("invalid_arguments", False),
            429: ("rate_limited", True),
        }.get(status, ("remote_failed", status >= 500))
        messages = {
            "invalid_arguments": "The Kitaru server rejected the request arguments.",
            "authentication_failed": "The Kitaru server rejected the credential.",
            "permission_denied": "The Kitaru server denied this operation.",
            "not_found": "The requested Kitaru resource was not found.",
            "conflict": "The Kitaru operation conflicts with current remote state.",
            "rate_limited": "The Kitaru server rate limited the request.",
            "remote_failed": "The Kitaru server failed the request.",
        }
        return MCPToolError(
            code,
            messages[code],
            retryable=retryable,
            details=_extract_api_error_details(error),
        )
    if isinstance(error, httpx.TimeoutException):
        return MCPToolError("timeout", "The Kitaru request timed out.", retryable=True)
    if isinstance(error, httpx.TransportError):
        return MCPToolError(
            "network_error", "The Kitaru server could not be reached.", retryable=True
        )
    if isinstance(error, TimeoutError):
        return MCPToolError("timeout", "The MCP tool timed out.", retryable=True)
    return MCPToolError("internal_error", "The MCP tool failed unexpectedly.")


def _extract_api_error_details(error: APIError) -> dict[str, JsonValue] | None:
    """Extract bounded, redacted structured details from safe API errors."""
    status = error.status_code
    if status == 409:
        refusal = parse_mastra_replay_refusal(error.detail)
        return dict(refusal) if refusal is not None else None
    if isinstance(error, TokenGrantError):
        return None
    if status not in {400, 404, 422}:
        return None

    raw: dict[str, object] = {}
    if error.code:
        raw["reason"] = error.code
    if error.details:
        for key, value in error.details.items():
            if key == "reason" and "reason" in raw:
                continue
            raw[key] = value
    if not raw:
        return None

    # Bound structure while keeping keys untruncated so credential-name
    # classification sees trailing suffixes such as `_password`, then redact,
    # then cap string lengths and total serialized size.
    prepared = _prepare_remote_value(raw, depth=0, budget=[_MAX_REMOTE_DETAIL_NODES])
    redacted = redact_data(prepared)
    if not isinstance(redacted, dict):
        return None
    truncated = _truncate_remote_value(redacted)
    if not isinstance(truncated, dict) or not truncated:
        return None
    return _fit_details_budget(truncated)


def _sanitize_utf8(value: str) -> str:
    """Replace lone Unicode surrogates so JSON/UTF-8 serialization cannot fail."""
    return value.encode("utf-8", errors="replace").decode("utf-8")


def _truncate_string(value: str) -> str:
    """Cap a redacted, UTF-8-safe string to the remote detail character limit."""
    if len(value) > _MAX_REMOTE_DETAIL_CHARS:
        return value[: _MAX_REMOTE_DETAIL_CHARS - 3] + "..."
    return value


def _prepare_remote_value(value: object, *, depth: int, budget: list[int]) -> JsonValue:
    """Cap container sizes and depth and sanitize UTF-8 before redaction."""
    if budget[0] <= 0:
        return "..."
    budget[0] -= 1
    if value is None or isinstance(value, (bool, int)):
        return value
    if isinstance(value, float):
        return value if math.isfinite(value) else str(value)
    if isinstance(value, str):
        return _sanitize_utf8(value)
    if depth >= _MAX_REMOTE_DETAIL_DEPTH:
        return "..."
    if isinstance(value, list):
        return [
            _prepare_remote_value(item, depth=depth + 1, budget=budget)
            for item in value[:_MAX_REMOTE_DETAIL_ITEMS]
        ]
    if isinstance(value, Mapping):
        prepared: dict[str, JsonValue] = {}
        for index, (raw_key, raw_item) in enumerate(value.items()):
            if index >= _MAX_REMOTE_DETAIL_KEYS:
                break
            prepared[_sanitize_utf8(str(raw_key))] = _prepare_remote_value(
                raw_item, depth=depth + 1, budget=budget
            )
        return prepared
    return _sanitize_utf8(str(value))


def _truncate_remote_value(value: object) -> JsonValue:
    """Cap string and key lengths after credential redaction has run."""
    if value is None or isinstance(value, (bool, int, float)):
        return value
    if isinstance(value, str):
        return _truncate_string(_sanitize_utf8(value))
    if isinstance(value, list):
        return [_truncate_remote_value(item) for item in value]
    if isinstance(value, Mapping):
        return {
            _truncate_string(_sanitize_utf8(str(key))): _truncate_remote_value(item)
            for key, item in value.items()
        }
    return _truncate_string(_sanitize_utf8(str(value)))


def _serialized_size(value: object) -> int:
    """Return the compact UTF-8 JSON byte length of ``value``."""
    return len(
        json.dumps(value, separators=(",", ":"), ensure_ascii=False).encode("utf-8")
    )


def _fit_details_budget(details: dict[str, JsonValue]) -> dict[str, JsonValue]:
    """Keep top-level detail entries within the aggregate serialized byte cap."""
    if _serialized_size(details) <= _MAX_REMOTE_DETAIL_BYTES:
        return details
    fitted: dict[str, JsonValue] = {}
    for key, value in details.items():
        candidate = {**fitted, key: value}
        if _serialized_size({**candidate, "truncated": True}) <= (
            _MAX_REMOTE_DETAIL_BYTES
        ):
            fitted[key] = value
    fitted["truncated"] = True
    return fitted


def _details(value: object) -> dict[str, JsonValue] | None:
    return cast(dict[str, JsonValue], value) if isinstance(value, dict) else None
