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
"""Claude Agent SDK adapter tests for history ignore_args and fail previews."""

import asyncio
import uuid
from typing import Any

import pytest
from claude_agent_sdk import SdkMcpTool

from kitaru.api_models.v1.replay import (
    ReplayResponse,
    ToolLookupMatch,
    ToolLookupResponse,
)
from kitaru.api_models.v1.replay_config import (
    HistoryConfig,
    HistoryScope,
    StaticConfig,
    ToolPolicyOnMiss,
)
from kitaru.api_models.v1.session_node import NodeStatus
from kitaru.cache_keys import compute_tool_cache_key
from kitaru_claude_agent_sdk import (
    ToolPolicyError,
    ToolPolicyMissError,
    replayable_sdk_mcp_server,
)
from kitaru_claude_agent_sdk.codec import encode_tool_result

from .._helpers import make_replay_response
from .conftest import FakeClient, bind_replay_tools


def _replay(config: HistoryConfig) -> ReplayResponse:
    return make_replay_response(
        default=StaticConfig(cases=[], on_miss=ToolPolicyOnMiss.FAIL),
        tools={"mcp__support__escalate": config},
    )


async def _bind_escalate_tool(
    monkeypatch: pytest.MonkeyPatch, client: FakeClient, replay: ReplayResponse
) -> SdkMcpTool[Any]:
    async def original(_: dict[str, Any]) -> dict[str, Any]:
        raise AssertionError("live handler must not run")

    server = replayable_sdk_mcp_server(
        name="support",
        tools=[
            SdkMcpTool(
                name="escalate",
                description="escalate",
                input_schema={"type": "object"},
                handler=original,
            )
        ],
    )
    wrapped, _, _ = await bind_replay_tools(
        monkeypatch, replay=replay, servers=[server], client=client
    )
    return wrapped[0]


async def test_claude_ignore_args_lookup_and_echoes_ignored_args(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Claude adapter keys without ignored args and sends ignored_args."""
    replay = _replay(
        HistoryConfig(
            scope=HistoryScope.BASELINE,
            on_miss=ToolPolicyOnMiss.FAIL,
            ignore_args=["reason"],
        )
    )
    client = FakeClient()
    client.tool_lookup_responses = [
        ToolLookupResponse(
            match=ToolLookupMatch(
                result=encode_tool_result(
                    {"content": [{"type": "text", "text": "ok"}]}
                ),
                status=NodeStatus.COMPLETED,
                error=None,
            )
        )
    ]
    tool = await _bind_escalate_tool(monkeypatch, client, replay)

    result = await tool.handler({"queue": "billing", "reason": "reworded"})

    assert result["content"][0]["text"] == "ok"
    request = client.tool_lookup_requests[0]
    assert request.cache_key == compute_tool_cache_key(
        "mcp__support__escalate", {"queue": "billing"}
    )
    assert request.ignored_args == ["reason"]


async def test_claude_history_fail_miss_redacts_arguments(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Claude history fail misses include a redacted argument preview."""
    replay = _replay(
        HistoryConfig(scope=HistoryScope.BASELINE, on_miss=ToolPolicyOnMiss.FAIL)
    )
    client = FakeClient()
    client.tool_lookup_responses = [ToolLookupResponse(match=None)]
    tool = await _bind_escalate_tool(monkeypatch, client, replay)

    with pytest.raises(ToolPolicyMissError) as exc_info:
        await tool.handler({"queue": "billing", "api_key": "dummy-claude-token"})

    message = str(exc_info.value)
    assert "No history result for tool 'mcp__support__escalate' called with " in message
    assert '"queue": "billing"' in message
    assert '"api_key": "***"' in message
    assert "dummy-claude-token" not in message


async def test_claude_concurrent_ignored_args_collision_names_ignored_fields(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Overlapping calls collapsing via ignore_args report the ignored fields."""
    replay = _replay(
        HistoryConfig(
            scope=HistoryScope.BASELINE,
            on_miss=ToolPolicyOnMiss.FAIL,
            ignore_args=["reason"],
        )
    )
    entered = asyncio.Event()
    release = asyncio.Event()

    async def slow_lookup(replay_id: uuid.UUID, request: Any) -> ToolLookupResponse:
        del replay_id, request
        entered.set()
        await release.wait()
        return ToolLookupResponse(
            match=ToolLookupMatch(
                result=encode_tool_result(
                    {"content": [{"type": "text", "text": "ok"}]}
                ),
                status=NodeStatus.COMPLETED,
                error=None,
            )
        )

    client = FakeClient()
    client.replays.tool_lookup = slow_lookup
    tool = await _bind_escalate_tool(monkeypatch, client, replay)

    first = asyncio.ensure_future(
        tool.handler({"queue": "billing", "reason": "first reason"})
    )
    await entered.wait()
    with pytest.raises(ToolPolicyError, match=r"after ignoring \(reason\)"):
        await tool.handler({"queue": "billing", "reason": "second reason"})
    release.set()
    await first
