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
"""Bounded payload capture helpers for OpenAI Agents recording."""

import math
from itertools import islice
from typing import Any

from agents import ModelResponse, ToolCallItem
from openai.types.responses import (
    ResponseFunctionToolCall,
    ResponseOutputMessage,
    ResponseOutputRefusal,
    ResponseOutputText,
    ResponseReasoningItem,
)

from kitaru.api_models.v1.session import TokenUsage

from .inputs import contains_capture_marker, parse_tool_arguments

MAX_STRING_BYTES = 16 * 1024
MAX_DEPTH = 8
MAX_COLLECTION_ITEMS = 100


def capture_value(value: Any, *, depth: int = 0) -> Any:
    """Capture an arbitrary value into a bounded JSON-compatible payload."""
    if isinstance(value, float) and not math.isfinite(value):
        return {"_kitaru_unsupported_type": "non_finite_float"}
    if value is None or isinstance(value, bool | int | float):
        return value
    if isinstance(value, str):
        bounded_value = value[:MAX_STRING_BYTES]
        encoded = bounded_value.encode("utf-8")
        if len(encoded) <= MAX_STRING_BYTES:
            if len(value) == len(bounded_value):
                return value
            return {
                "value": bounded_value,
                "_kitaru_truncated": {
                    "reason": "max_characters",
                    "original_characters": len(value),
                },
            }
        shortened = encoded[:MAX_STRING_BYTES].decode("utf-8", errors="ignore")
        return {
            "value": shortened,
            "_kitaru_truncated": {
                "reason": "max_bytes",
                "original_characters": len(value),
            },
        }
    if depth >= MAX_DEPTH:
        return {"_kitaru_truncated": {"reason": "max_depth"}}
    if isinstance(value, dict):
        captured: dict[str, Any] = {}
        omitted = 0
        for key, item in islice(value.items(), MAX_COLLECTION_ITEMS):
            if not isinstance(key, str):
                omitted += 1
                continue
            captured[key] = capture_value(item, depth=depth + 1)
        omitted += max(0, len(value) - MAX_COLLECTION_ITEMS)
        if omitted:
            captured["_kitaru_truncated"] = {
                "reason": "max_items_or_non_string_keys",
                "omitted": omitted,
            }
        return captured
    if isinstance(value, list | tuple):
        captured = [
            capture_value(item, depth=depth + 1)
            for item in value[:MAX_COLLECTION_ITEMS]
        ]
        if len(value) > MAX_COLLECTION_ITEMS:
            captured.append(
                {
                    "_kitaru_truncated": {
                        "reason": "max_items",
                        "omitted": len(value) - MAX_COLLECTION_ITEMS,
                    }
                }
            )
        return captured
    value_type = type(value)
    return {
        "_kitaru_unsupported_type": (
            f"{value_type.__module__}.{value_type.__qualname__}"
        )
    }


def capture_error(error: BaseException) -> str:
    """Capture an exception into a bounded error string."""
    text = f"{type(error).__name__}: {error}"
    captured = capture_value(text)
    if isinstance(captured, str):
        return captured
    return captured["value"]


def _get_text_pointer(pointer: str, captured: Any) -> str:
    """Point at a captured string, inside its truncation wrapper when it has one."""
    return f"{pointer}/value" if isinstance(captured, dict) else pointer


def capture_model_response(
    response: ModelResponse,
) -> tuple[Any, str | None, list[str]]:
    """Capture model output items and pointers to their reply and reasoning text.

    One pointer selects one string, so a response whose reply is spread over
    several text or refusal parts gets no reply pointer rather than a pointer
    to only part of it.
    """
    output: list[Any] = []
    text_selectors: list[str] = []
    reasoning_selectors: list[str] = []
    for item in response.output[:MAX_COLLECTION_ITEMS]:
        if isinstance(item, ResponseReasoningItem):
            # Encrypted reasoning is opaque to readers and can be large.
            summary = [capture_value(part.text) for part in item.summary]
            content = [capture_value(part.text) for part in item.content or []]
            index = len(output)
            reasoning_selectors.extend(
                _get_text_pointer(f"/{index}/{key}/{position}", text)
                for key, texts in (("summary", summary), ("content", content))
                for position, text in enumerate(texts)
            )
            output.append(
                {
                    "id": item.id,
                    "type": "reasoning",
                    "summary": summary,
                    "content": content,
                }
            )
            continue
        if not isinstance(item, ResponseOutputMessage):
            output.append({"type": get_raw_type(item) or type(item).__name__})
            continue
        content: list[Any] = []
        for part in item.content[:MAX_COLLECTION_ITEMS]:
            if isinstance(part, ResponseOutputText):
                key, text = "text", capture_value(part.text)
            elif isinstance(part, ResponseOutputRefusal):
                key, text = "refusal", capture_value(part.refusal)
            else:
                content.append({"type": type(part).__name__})
                continue
            pointer = f"/{len(output)}/content/{len(content)}/{key}"
            text_selectors.append(_get_text_pointer(pointer, text))
            content.append({"type": part.type, key: text})
        output.append(
            {
                "id": item.id,
                "type": "message",
                "role": item.role,
                "status": item.status,
                "content": content,
            }
        )
        if len(item.content) > MAX_COLLECTION_ITEMS:
            content.append(
                {
                    "_kitaru_truncated": {
                        "reason": "max_items",
                        "omitted": len(item.content) - MAX_COLLECTION_ITEMS,
                    }
                }
            )
    if len(response.output) > MAX_COLLECTION_ITEMS:
        output.append(
            {
                "_kitaru_truncated": {
                    "reason": "max_items",
                    "omitted": len(response.output) - MAX_COLLECTION_ITEMS,
                }
            }
        )
    text_selector = text_selectors[0] if len(text_selectors) == 1 else None
    return output, text_selector, reasoning_selectors


def capture_usage(response: ModelResponse) -> TokenUsage:
    """Capture token usage counts from a model response."""
    usage = response.usage
    return TokenUsage(
        input_tokens=usage.input_tokens,
        output_tokens=usage.output_tokens,
        cached_input_tokens=usage.input_tokens_details.cached_tokens,
        # OpenAI Python before 2.45 has no `cache_write_tokens` attribute, so a
        # dump reads the count wherever the installed version keeps it.
        cache_write_input_tokens=usage.input_tokens_details.model_dump().get(
            "cache_write_tokens"
        ),
        reasoning_tokens=usage.output_tokens_details.reasoning_tokens,
    )


def capture_tool_input(item: ToolCallItem) -> tuple[Any, dict[str, str]]:
    """Capture tool call arguments and capture-loss attributes."""
    raw = item.raw_item
    if isinstance(raw, ResponseFunctionToolCall):
        try:
            arguments = parse_tool_arguments(raw.arguments)
        except RecursionError:
            return None, {"kitaru.tool_arguments": "capture_loss"}
        except (ValueError, TypeError):
            return None, {"kitaru.tool_arguments": "invalid_json"}
        try:
            captured = capture_value(arguments)
        except UnicodeEncodeError:
            return None, {"kitaru.tool_arguments": "capture_loss"}
        if contains_capture_marker(captured):
            return None, {"kitaru.tool_arguments": "capture_loss"}
        return captured, {}
    if isinstance(raw, dict):
        return (
            {
                key: capture_value(raw[key])
                for key in ("arguments", "action", "query")
                if key in raw
            },
            {},
        )
    arguments = getattr(raw, "arguments", None)
    return (
        ({"arguments": capture_value(arguments)} if arguments is not None else None),
        {},
    )


def get_raw_id(value: Any) -> str | None:
    """Read a string call or item identifier from a raw OpenAI object."""
    if isinstance(value, dict):
        raw_id = value.get("call_id") or value.get("id")
    else:
        raw_id = getattr(value, "call_id", None) or getattr(value, "id", None)
    return raw_id if isinstance(raw_id, str) else None


def get_raw_type(value: Any) -> str | None:
    """Read a string item type from a raw OpenAI object."""
    if isinstance(value, dict):
        raw_type = value.get("type")
    else:
        raw_type = getattr(value, "type", None)
    return raw_type if isinstance(raw_type, str) else None
