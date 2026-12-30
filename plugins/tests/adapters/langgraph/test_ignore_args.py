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
"""LangGraph adapter tests for history ignore_args and redacted fail previews."""

import asyncio
from typing import Any, cast

import pytest
from langchain.agents.middleware.types import ToolCallRequest
from langchain_core.messages import ToolMessage

from kitaru.api_models.v1.replay import (
    ToolLookupMatch,
    ToolLookupResponse,
)
from kitaru.api_models.v1.replay_config import (
    HistoryConfig,
    HistoryScope,
    ToolPolicy,
    ToolPolicyOnMiss,
)
from kitaru.api_models.v1.session_node import NodeStatus
from kitaru.cache_keys import compute_tool_cache_key
from kitaru_langgraph import ToolPolicyMissError
from kitaru_langgraph.codec import encode_tool_outcome
from kitaru_langgraph.langchain import KitaruLangGraphMiddleware
from kitaru_langgraph.recording import _ACTIVE_INVOCATION

from .fixtures import ReplayRecorderStub


def _request(args: dict[str, Any]) -> ToolCallRequest:
    return ToolCallRequest(
        tool_call={
            "name": "escalate",
            "args": args,
            "id": "call-1",
            "type": "tool_call",
        },
        tool=None,
        state={},
        runtime=cast(Any, None),
    )


async def test_langgraph_history_lookup_strips_ignored_args_and_echoes_field() -> None:
    """LangGraph hashes without ignored args and sends ignored_args to the server."""
    encoded = encode_tool_outcome(
        ToolMessage(content="ticket-1", name="escalate", tool_call_id="call-1")
    )
    policy = ToolPolicy(
        default=HistoryConfig(
            scope=HistoryScope.BASELINE,
            on_miss=ToolPolicyOnMiss.FAIL,
            ignore_args=["reason"],
        )
    )
    recorder = ReplayRecorderStub(
        policy=policy,
        lookup_response=ToolLookupResponse(
            match=ToolLookupMatch(
                result=encoded, status=NodeStatus.COMPLETED, error=None
            )
        ),
    )
    middleware = KitaruLangGraphMiddleware(requested_model=None)
    token = _ACTIVE_INVOCATION.set(cast(Any, recorder))
    try:

        async def live(_: ToolCallRequest) -> ToolMessage:
            raise AssertionError("live tool must not run")

        result = await middleware.awrap_tool_call(
            _request({"queue": "billing", "reason": "different wording"}), live
        )
    finally:
        _ACTIVE_INVOCATION.reset(token)

    assert isinstance(result, ToolMessage)
    assert result.content == "ticket-1"
    assert len(recorder.lookups) == 1
    assert recorder.lookups[0].cache_key == compute_tool_cache_key(
        "escalate", {"queue": "billing"}
    )
    assert recorder.lookups[0].ignored_args == ["reason"]


@pytest.mark.parametrize("sync", [False, True], ids=["async", "sync"])
async def test_langgraph_history_fail_miss_redacts_arguments(sync: bool) -> None:
    """LangGraph history fail misses redact credentials in sync and async paths."""
    policy = ToolPolicy(
        default=HistoryConfig(
            scope=HistoryScope.BASELINE, on_miss=ToolPolicyOnMiss.FAIL
        )
    )
    recorder = ReplayRecorderStub(
        policy=policy, lookup_response=ToolLookupResponse(match=None)
    )
    middleware = KitaruLangGraphMiddleware(requested_model=None)
    req = _request({"queue": "billing", "api_key": "dummy-langgraph-token"})
    token = _ACTIVE_INVOCATION.set(cast(Any, recorder))
    try:
        with pytest.raises(ToolPolicyMissError) as exc_info:
            if sync:

                def sync_live(_: ToolCallRequest) -> ToolMessage:
                    raise AssertionError("live")

                await asyncio.to_thread(middleware.wrap_tool_call, req, sync_live)
            else:

                async def async_live(_: ToolCallRequest) -> ToolMessage:
                    raise AssertionError("live")

                await middleware.awrap_tool_call(req, async_live)
    finally:
        _ACTIVE_INVOCATION.reset(token)

    message = str(exc_info.value)
    assert "No history result for tool 'escalate' called with " in message
    assert '"queue": "billing"' in message
    assert '"api_key": "***"' in message
    assert "dummy-langgraph-token" not in message
