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
from collections.abc import AsyncIterator
from datetime import UTC, datetime
from typing import Any

import pytest
from claude_agent_sdk import ClaudeAgentOptions, ResultMessage, SdkMcpTool

import kitaru_claude_agent_sdk.runner as runner_module
from kitaru.api_models.v1.replay import (
    BaselineEvaluationMode,
    ReplayResponse,
    ReplayStatus,
    ToolLookupMatch,
    ToolLookupResponse,
)
from kitaru.api_models.v1.replay_config import (
    HistoryConfig,
    HistoryScope,
    StaticConfig,
    ToolPolicy,
    ToolPolicyOnMiss,
)
from kitaru.api_models.v1.session_node import NodeStatus
from kitaru.cache_keys import compute_tool_cache_key
from kitaru_claude_agent_sdk import (
    KitaruClaudeRunner,
    ToolPolicyError,
    ToolPolicyMissError,
    replayable_sdk_mcp_server,
)
from kitaru_claude_agent_sdk.codec import encode_tool_result

from .conftest import FakeClient


def _terminal() -> ResultMessage:
    return ResultMessage(
        subtype="success",
        duration_ms=1,
        duration_api_ms=1,
        is_error=False,
        num_turns=1,
        session_id="session-1",
        total_cost_usd=0,
        usage={},
        result="done",
        uuid="result-1",
    )


def _replay(config: HistoryConfig) -> ReplayResponse:
    now = datetime.now(UTC)
    return ReplayResponse(
        id=uuid.uuid4(),
        job_id=uuid.uuid4(),
        experiment_run_id=None,
        baseline_session_id=uuid.uuid4(),
        result_session_id=None,
        override=None,
        tool_policy=ToolPolicy(
            default=StaticConfig(cases=[], on_miss=ToolPolicyOnMiss.FAIL),
            tools={"mcp__support__escalate": config},
        ),
        evaluators=[],
        evaluate_baselines=False,
        baseline_evaluation_mode=BaselineEvaluationMode.NONE,
        status=ReplayStatus.PENDING,
        error=None,
        created=now,
        updated=now,
    )


async def _bind_wrapped_tool(
    monkeypatch: pytest.MonkeyPatch, client: FakeClient, replay: ReplayResponse
) -> SdkMcpTool[Any]:
    async def original(_: dict[str, Any]) -> dict[str, Any]:
        raise AssertionError("live handler must not run")

    client.replay = replay
    monkeypatch.setattr(
        runner_module.recording_module, "KitaruAPIClient", lambda: client
    )
    monkeypatch.setenv("KITARU_REPLAY_ID", str(replay.id))
    wrapped: list[SdkMcpTool[Any]] = []

    def factory(**kwargs: Any) -> dict[str, Any]:
        wrapped.extend(kwargs["tools"])
        return {"type": "sdk", "name": kwargs["name"], "instance": object()}

    async def query(**_: Any) -> AsyncIterator[ResultMessage]:
        yield _terminal()

    monkeypatch.setattr(runner_module, "create_sdk_mcp_server", factory)
    monkeypatch.setattr(runner_module, "sdk_query", query)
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
    await anext(
        KitaruClaudeRunner(agent_id=uuid.uuid4()).query(
            prompt="hello",
            options=ClaudeAgentOptions(tools=[]),
            replayable_servers=[server],
        )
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
    tool = await _bind_wrapped_tool(monkeypatch, client, replay)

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
    tool = await _bind_wrapped_tool(monkeypatch, client, replay)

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
    client.replays.tool_lookup = slow_lookup  # type: ignore[method-assign]
    tool = await _bind_wrapped_tool(monkeypatch, client, replay)

    first = asyncio.ensure_future(
        tool.handler({"queue": "billing", "reason": "first reason"})
    )
    await entered.wait()
    with pytest.raises(ToolPolicyError, match=r"after ignoring \(reason\)"):
        await tool.handler({"queue": "billing", "reason": "second reason"})
    release.set()
    await first
