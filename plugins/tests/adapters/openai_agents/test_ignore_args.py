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
"""OpenAI Agents adapter tests for history ignore_args and redacted fail previews."""

import json
import uuid
from datetime import UTC, datetime
from types import SimpleNamespace
from typing import Any, cast

import pytest
from agents import Agent, FunctionTool, RunConfig

from kitaru.api_models.v1.replay import (
    BaselineEvaluationMode,
    ReplayResponse,
    ReplayStatus,
    ToolLookupMatch,
    ToolLookupRequest,
    ToolLookupResponse,
)
from kitaru.api_models.v1.replay_config import (
    HistoryConfig,
    HistoryScope,
    PassthroughConfig,
    ToolPolicy,
    ToolPolicyOnMiss,
)
from kitaru.api_models.v1.session_node import NodeStatus
from kitaru.cache_keys import compute_tool_cache_key
from kitaru.client import KitaruAPIClient
from kitaru_openai_agents.replay import ToolPolicyMissError, prepare_replay


def _replay(history: HistoryConfig) -> ReplayResponse:
    now = datetime.now(UTC)
    return ReplayResponse(
        id=uuid.uuid4(),
        job_id=uuid.uuid4(),
        experiment_run_id=None,
        baseline_session_id=uuid.uuid4(),
        result_session_id=None,
        override=None,
        tool_policy=ToolPolicy(
            default=PassthroughConfig(), tools={"escalate": history}
        ),
        evaluators=[],
        evaluate_baselines=False,
        baseline_evaluation_mode=BaselineEvaluationMode.NONE,
        status=ReplayStatus.PENDING,
        error=None,
        created=now,
        updated=now,
    )


def _tool() -> FunctionTool:
    async def on_invoke(ctx: Any, args_json: str) -> Any:
        del ctx, args_json
        raise AssertionError("live tool must not run")

    return FunctionTool(
        name="escalate",
        description="escalate",
        params_json_schema={"type": "object"},
        on_invoke_tool=on_invoke,
    )


async def test_openai_agents_ignore_args_lookup_and_echoes_ignored_args() -> None:
    """OpenAI Agents hashes without ignored args and sends ignored_args."""
    lookups: list[ToolLookupRequest] = []

    async def tool_lookup(
        replay_id: uuid.UUID, request: ToolLookupRequest
    ) -> ToolLookupResponse:
        del replay_id
        lookups.append(request)
        return ToolLookupResponse(
            match=ToolLookupMatch(
                result="ticket-9", status=NodeStatus.COMPLETED, error=None
            )
        )

    client = cast(
        KitaruAPIClient,
        SimpleNamespace(replays=SimpleNamespace(tool_lookup=tool_lookup)),
    )
    agent = Agent(name="support", tools=[_tool()])
    prepared = prepare_replay(
        agent,
        "help",
        RunConfig(),
        _replay(
            HistoryConfig(
                scope=HistoryScope.BASELINE,
                on_miss=ToolPolicyOnMiss.FAIL,
                ignore_args=["reason"],
            )
        ),
        client=client,
    )
    wrapped_tool = cast(FunctionTool, prepared.starting_agent.tools[0])
    result = await wrapped_tool.on_invoke_tool(
        cast(Any, None), json.dumps({"queue": "billing", "reason": "reworded"})
    )
    assert result == "ticket-9"
    assert len(lookups) == 1
    assert lookups[0].cache_key == compute_tool_cache_key(
        "escalate", {"queue": "billing"}
    )
    assert lookups[0].ignored_args == ["reason"]


async def test_openai_agents_history_fail_miss_redacts_arguments() -> None:
    """OpenAI Agents history fail misses include a redacted argument preview."""

    async def tool_lookup(
        replay_id: uuid.UUID, request: ToolLookupRequest
    ) -> ToolLookupResponse:
        del replay_id, request
        return ToolLookupResponse(match=None)

    client = cast(
        KitaruAPIClient,
        SimpleNamespace(replays=SimpleNamespace(tool_lookup=tool_lookup)),
    )
    agent = Agent(name="support", tools=[_tool()])
    prepared = prepare_replay(
        agent,
        "help",
        RunConfig(),
        _replay(
            HistoryConfig(scope=HistoryScope.BASELINE, on_miss=ToolPolicyOnMiss.FAIL)
        ),
        client=client,
    )
    wrapped_tool = cast(FunctionTool, prepared.starting_agent.tools[0])
    with pytest.raises(ToolPolicyMissError) as exc_info:
        await wrapped_tool.on_invoke_tool(
            cast(Any, None),
            json.dumps({"queue": "billing", "api_key": "dummy-openai-token"}),
        )

    message = str(exc_info.value)
    assert "No history result for tool 'escalate' called with " in message
    assert '"queue": "billing"' in message
    assert '"api_key": "***"' in message
    assert "dummy-openai-token" not in message
