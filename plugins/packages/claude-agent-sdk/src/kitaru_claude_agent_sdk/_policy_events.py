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
"""Replay tool-policy event matching for Claude Agent SDK recording."""

from typing import Any

from kitaru.api_models.v1.session_node import SessionNodeCreateRequest


def pop_tool_policy_event(
    policy_events: dict[str, list[dict[str, Any]]],
    tool_cache_keys: dict[str, str],
    cache_key: str | None,
    node: SessionNodeCreateRequest | None,
    *,
    tool_id: str | None = None,
) -> dict[str, Any] | None:
    """Pop the next policy event unless this node already recorded one for this key.

    Args:
        policy_events: Queued replay policy events keyed by tool cache key.
        tool_cache_keys: Latest known cache key per tool use id.
        cache_key: Cache key for the current tool invocation.
        node: Existing tool-call node when one has already been created.
        tool_id: Tool use id when updating ``tool_cache_keys`` alongside lookup.

    Returns:
        Next queued policy event, or ``None`` when no new event applies.
    """
    if cache_key is None:
        return None
    changed = tool_id is not None and tool_cache_keys.get(tool_id) != cache_key
    if tool_id is not None:
        tool_cache_keys[tool_id] = cache_key
    if node is not None and "replay" in node.attributes and not changed:
        return None
    events = policy_events.get(cache_key, [])
    return events.pop(0) if events else None


def apply_tool_policy_event(
    tool_nodes: dict[str, SessionNodeCreateRequest],
    tool_cache_keys: dict[str, str],
    policy_events: dict[str, list[dict[str, Any]]],
    *,
    tool_name: str,
    cache_key: str,
    event: dict[str, Any],
) -> SessionNodeCreateRequest | None:
    """Attach a replay event to an unlabeled matching node or queue it."""
    for tool_id, node in tool_nodes.items():
        if (
            node.tool_name == tool_name
            and tool_cache_keys.get(tool_id) == cache_key
            and "replay" not in node.attributes
        ):
            updated = node.model_copy(
                update={"attributes": {**dict(node.attributes), "replay": event}}
            )
            tool_nodes[tool_id] = updated
            return updated
    policy_events.setdefault(cache_key, []).append(event)
    return None
