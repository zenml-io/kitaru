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
"""Tool call cache key derivation and replay miss formatting."""

import hashlib
import json
from collections.abc import Collection
from typing import Any

from kitaru.redaction import redact_data

# Show enough of the called arguments to explain a history miss without
# flooding logs or stored error strings.
MISS_ARGS_PREVIEW_CHARS = 500


def compute_tool_cache_key(
    tool_name: str, inputs: Any, ignore_args: Collection[str] = ()
) -> str | None:
    """Compute the cache key for a tool call.

    Args:
        tool_name: Tool name.
        inputs: Tool call inputs.
        ignore_args: Top-level argument names left out of the key, so calls
            that differ only in them share a key.

    Raises:
        TypeError: ``ignore_args`` is passed as a bare string or bytes instead
            of a collection of argument names.

    Returns:
        SHA-256 hex digest over the tool name and canonical JSON inputs, or
        None when the inputs cannot be canonicalized.
    """
    if isinstance(ignore_args, (str, bytes)):
        raise TypeError("ignore_args must be a collection of argument names")
    if inputs is None:
        # We cannot compute a useful cache key in this case
        return None
    if ignore_args and isinstance(inputs, dict):
        ignored = frozenset(ignore_args)
        inputs = {name: value for name, value in inputs.items() if name not in ignored}
    try:
        canonical = json.dumps(
            inputs, sort_keys=True, separators=(",", ":"), allow_nan=False
        )
    except (TypeError, ValueError):
        return None
    digest = hashlib.sha256()
    digest.update(tool_name.encode("utf-8"))
    digest.update(b"\x00")
    digest.update(canonical.encode("utf-8"))
    return digest.hexdigest()


def format_tool_policy_miss_message(
    policy_type: str,
    tool_name: str,
    arguments: Any = None,
    *,
    include_arguments: bool = False,
) -> str:
    """Build the error message for a tool-policy miss.

    When ``include_arguments`` is true, the arguments are passed through
    ``redact_data`` first so credentials never land in exceptions, logs, or
    persisted node/session errors.

    Args:
        policy_type: Policy kind that missed (such as ``"history"`` or ``"static"``).
        tool_name: Name of the tool that missed.
        arguments: Tool call arguments to preview when ``include_arguments`` is true.
        include_arguments: Whether to append a bounded, redacted argument preview.

    Returns:
        Human-readable miss error message.
    """
    message = f"No {policy_type} result for tool '{tool_name}'"
    if not include_arguments:
        return message
    try:
        called = json.dumps(redact_data(arguments), sort_keys=True, ensure_ascii=False)
    except (TypeError, ValueError):
        return message
    if len(called) > MISS_ARGS_PREVIEW_CHARS:
        called = f"{called[:MISS_ARGS_PREVIEW_CHARS]}..."
    return f"{message} called with {called}"
