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
"""PydanticAI adapter tests for history ignore_args and redacted fail previews."""

import uuid
from datetime import UTC, datetime
from typing import Any, ClassVar

import pytest
from pydantic_ai import Agent
from pydantic_ai.messages import ModelMessage, ModelResponse, TextPart, ToolCallPart
from pydantic_ai.models.function import AgentInfo, FunctionModel

import kitaru_pydantic_ai.capability as capability_module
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
    StaticConfig,
    ToolPolicy,
    ToolPolicyOnMiss,
)
from kitaru.api_models.v1.session import (
    SessionCreateRequest,
    SessionUpdateRequest,
)
from kitaru.api_models.v1.session_node import NodeStatus, SessionNodeBatchRequest
from kitaru.cache_keys import compute_tool_cache_key
from kitaru_pydantic_ai import KitaruAgent, ToolPolicyMissError


class _FakeSessions:
    def __init__(self, session_id: uuid.UUID) -> None:
        self._session_id = session_id
        self.ingested_batches: list[SessionNodeBatchRequest] = []
        self.updates: list[SessionUpdateRequest] = []

    async def create(self, request: SessionCreateRequest) -> Any:
        del request
        return type("_Session", (), {"id": self._session_id})()

    async def ingest_nodes(
        self, session_id: uuid.UUID, batch: SessionNodeBatchRequest
    ) -> list[Any]:
        del session_id
        self.ingested_batches.append(batch)
        return []

    async def update(
        self, session_id: uuid.UUID, request: SessionUpdateRequest
    ) -> None:
        del session_id
        self.updates.append(request)


class _FakeReplays:
    def __init__(self, replay: ReplayResponse, response: ToolLookupResponse) -> None:
        self._replay = replay
        self._response = response
        self.lookups: list[tuple[uuid.UUID, ToolLookupRequest]] = []

    async def get(self, replay_id: uuid.UUID) -> ReplayResponse:
        del replay_id
        return self._replay

    async def tool_lookup(
        self, replay_id: uuid.UUID, request: ToolLookupRequest
    ) -> ToolLookupResponse:
        self.lookups.append((replay_id, request))
        return self._response


class _FakeClient:
    instances: ClassVar[list["_FakeClient"]] = []
    next_replay: ClassVar[ReplayResponse | None] = None
    next_lookup_response: ClassVar[ToolLookupResponse] = ToolLookupResponse(match=None)

    def __init__(self, **kwargs: Any) -> None:
        del kwargs
        assert self.next_replay is not None
        self.sessions = _FakeSessions(uuid.uuid4())
        self.replays = _FakeReplays(self.next_replay, self.next_lookup_response)
        self.instances.append(self)

    async def close(self) -> None:
        return None


def _install_replay(
    monkeypatch: pytest.MonkeyPatch,
    policy: Any,
    lookup_response: ToolLookupResponse | None = None,
) -> None:
    now = datetime.now(UTC)
    replay = ReplayResponse(
        id=uuid.uuid4(),
        job_id=uuid.uuid4(),
        experiment_run_id=None,
        baseline_session_id=uuid.uuid4(),
        result_session_id=None,
        override=None,
        tool_policy=ToolPolicy(default=policy, tools={}),
        evaluators=[],
        evaluate_baselines=False,
        baseline_evaluation_mode=BaselineEvaluationMode.NONE,
        status=ReplayStatus.PENDING,
        error=None,
        created=now,
        updated=now,
    )
    _FakeClient.instances.clear()
    _FakeClient.next_replay = replay
    _FakeClient.next_lookup_response = lookup_response or ToolLookupResponse(match=None)
    monkeypatch.setattr(capability_module, "KitaruAPIClient", _FakeClient)
    monkeypatch.setenv("KITARU_REPLAY_ID", str(replay.id))
    monkeypatch.delenv("KITARU_TASK_ID", raising=False)


def _weather_agent(real_calls: list[dict[str, Any]]) -> Agent[None, str]:
    def model_fn(messages: list[ModelMessage], info: AgentInfo) -> ModelResponse:
        del info
        if len(messages) == 1:
            return ModelResponse(
                parts=[
                    ToolCallPart(
                        "lookup",
                        {"city": "Paris", "units": "metric"},
                        tool_call_id="call-1",
                    )
                ]
            )
        return ModelResponse(parts=[TextPart("done")])

    inner: Agent[None, str] = Agent(FunctionModel(model_fn))

    @inner.tool_plain
    def lookup(city: str, units: str) -> dict[str, Any]:
        real_calls.append({"city": city, "units": units})
        return {"source": "live"}

    return inner


async def test_history_policy_looks_up_without_ignored_args(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A history lookup keys the call without ignored args and sends ignored_args."""
    real_calls: list[dict[str, Any]] = []
    _install_replay(
        monkeypatch,
        HistoryConfig(
            scope=HistoryScope.BASELINE,
            on_miss=ToolPolicyOnMiss.FAIL,
            ignore_args=["units"],
        ),
        ToolLookupResponse(
            match=ToolLookupMatch(
                result={"source": "history"}, status=NodeStatus.COMPLETED, error=None
            )
        ),
    )
    agent = KitaruAgent(_weather_agent(real_calls), agent_id=uuid.uuid4())

    await agent.run("weather")

    lookup = _FakeClient.instances[0].replays.lookups[0][1]
    assert lookup.cache_key == compute_tool_cache_key("lookup", {"city": "Paris"})
    assert lookup.ignored_args == ["units"]
    assert real_calls == []


async def test_history_fail_miss_redacts_secrets_in_error_and_persisted_nodes(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A failing history miss redacts credentials before raising or storing errors."""

    def model_fn(messages: list[ModelMessage], info: AgentInfo) -> ModelResponse:
        del info
        if len(messages) == 1:
            return ModelResponse(
                parts=[
                    ToolCallPart(
                        "charge",
                        {"amount": 100, "api_key": "dummy-credential-value"},
                        tool_call_id="call-1",
                    )
                ]
            )
        return ModelResponse(parts=[TextPart("done")])

    inner: Agent[None, str] = Agent(FunctionModel(model_fn))

    @inner.tool_plain
    def charge(amount: int, api_key: str) -> dict[str, Any]:
        del amount, api_key
        raise AssertionError("live tool must not run")

    _install_replay(
        monkeypatch,
        HistoryConfig(scope=HistoryScope.BASELINE, on_miss=ToolPolicyOnMiss.FAIL),
    )
    agent = KitaruAgent(inner, agent_id=uuid.uuid4())

    with pytest.raises(ToolPolicyMissError) as exc_info:
        await agent.run("charge")

    error_text = str(exc_info.value)
    assert "No history result for tool 'charge' called with " in error_text
    assert '"amount": 100' in error_text
    assert '"api_key": "***"' in error_text
    assert "dummy-credential-value" not in error_text

    client = _FakeClient.instances[0]
    persisted_errors = [
        node.error
        for batch in client.sessions.ingested_batches
        for node in batch.nodes
        if node.error
    ]
    assert persisted_errors
    assert all("dummy-credential-value" not in text for text in persisted_errors)
    assert all(
        "dummy-credential-value" not in (update.error or "")
        for update in client.sessions.updates
    )


async def test_static_fail_miss_keeps_bare_message(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Static fail misses do not append an argument preview."""
    _install_replay(
        monkeypatch,
        StaticConfig(cases=[], on_miss=ToolPolicyOnMiss.FAIL),
    )
    agent = KitaruAgent(_weather_agent([]), agent_id=uuid.uuid4())

    with pytest.raises(
        ToolPolicyMissError, match=r"^No static result for tool 'lookup'$"
    ):
        await agent.run("weather")
