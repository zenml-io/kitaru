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
"""Replay tool-policy errors and history lookup helper for PydanticAI."""

import uuid
from collections.abc import Sequence

from kitaru.api_models.v1.replay import ToolLookupMatch, ToolLookupRequest
from kitaru.client import KitaruAPIClient


class ToolPolicyError(RuntimeError):
    """Raised when a replay tool policy cannot be applied."""


class ToolPolicyMissError(ToolPolicyError):
    """Raised when a replay tool lookup misses with fail behavior."""


async def lookup_history_match(
    client: KitaruAPIClient,
    replay_id: uuid.UUID,
    tool_name: str,
    cache_key: str,
    occurrence: int | None,
    ignore_args: Sequence[str] = (),
) -> ToolLookupMatch | None:
    """Query the Kitaru server for a matching recorded tool call."""
    request = (
        ToolLookupRequest(
            tool_name=tool_name,
            cache_key=cache_key,
            occurrence=occurrence,
            ignored_args=list(ignore_args),
        )
        if ignore_args
        else ToolLookupRequest(
            tool_name=tool_name, cache_key=cache_key, occurrence=occurrence
        )
    )
    response = await client.replays.tool_lookup(replay_id, request)
    if "match" not in response.model_fields_set:
        raise ToolPolicyError(
            "Kitaru server tool lookup response does not include "
            "'match'; upgrade the server before using history replay"
        )
    return response.match
