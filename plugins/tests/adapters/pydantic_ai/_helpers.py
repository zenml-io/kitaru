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
"""Shared fake Kitaru API client and replay fixtures for PydanticAI adapter tests."""

import json
import uuid
from dataclasses import dataclass
from types import SimpleNamespace
from typing import Any, ClassVar

import pytest

import kitaru_pydantic_ai.capability as capability_module
from kitaru.api_models.v1.replay import ReplayResponse, ToolLookupResponse
from kitaru.api_models.v1.replay_config import ReplayOverride
from kitaru.api_models.v1.task import AgentTaskDetails

from .._helpers import make_replay_response


class FakeSessions:
    """Session API fake recording writes and injecting bounded errors."""

    def __init__(self, client: "FakeClient") -> None:
        self._client = client
        self.created: list[Any] = []
        self.updated: list[tuple[uuid.UUID, Any]] = []
        self.node_batches: list[tuple[uuid.UUID, Any]] = []

    async def create(self, request: Any) -> Any:
        self.created.append(request)
        self._client.events.append("session:create")
        return SimpleNamespace(id=self._client.session_id)

    async def update(self, session_id: uuid.UUID, request: Any) -> Any:
        if self._client.update_error is not None:
            raise self._client.update_error
        self.updated.append((session_id, request))
        self._client.events.append("session:update")
        return None

    async def ingest_nodes(self, session_id: uuid.UUID, request: Any) -> list[Any]:
        if self._client.ingest_error is not None and (
            self._client.ingest_error_after is None
            or len(self.node_batches) >= self._client.ingest_error_after
        ):
            raise self._client.ingest_error
        self.node_batches.append((session_id, request))
        self._client.events.append("nodes:upsert")
        return []


class FakeTasks:
    """Task API fake returning the scripted task inputs."""

    def __init__(self, client: "FakeClient") -> None:
        self._client = client

    async def get_spec(self, task_id: uuid.UUID) -> Any:
        assert task_id == self._client.task_id
        return SimpleNamespace(details=AgentTaskDetails(inputs=self._client.inputs))


class FakeReplays:
    """Replay API fake returning scripted replays and tool lookups."""

    def __init__(self, client: "FakeClient") -> None:
        self._client = client
        self.lookups: list[tuple[uuid.UUID, Any]] = []

    async def get(self, replay_id: uuid.UUID) -> ReplayResponse:
        assert self._client.replay is not None
        assert replay_id == self._client.replay.id
        return self._client.replay

    async def tool_lookup(self, replay_id: uuid.UUID, request: Any) -> Any:
        self.lookups.append((replay_id, request))
        if self._client.lookup_responses:
            return self._client.lookup_responses.pop(0)
        return self._client.lookup_response


@dataclass
class ReplayFixture:
    """Canonical task and replay state used by adapter tests."""

    task_id: uuid.UUID
    replay: ReplayResponse
    inputs: Any


class FakeClient:
    """Resource-shaped fake Kitaru API client for PydanticAI adapter tests."""

    instances: ClassVar[list["FakeClient"]] = []
    next_fixture: ClassVar[ReplayFixture | None] = None
    next_lookup_response: ClassVar[ToolLookupResponse] = ToolLookupResponse(match=None)
    next_lookup_responses: ClassVar[list[ToolLookupResponse] | None] = None
    next_ingest_error: ClassVar[BaseException | None] = None
    next_ingest_error_after: ClassVar[int | None] = None
    next_update_error: ClassVar[BaseException | None] = None

    def __init__(self, **kwargs: Any) -> None:
        self.kwargs = kwargs
        self.session_id = uuid.uuid4()
        fixture = type(self).next_fixture
        self.task_id = fixture.task_id if fixture else None
        self.replay = fixture.replay if fixture else None
        self.inputs = fixture.inputs if fixture else None
        self.lookup_response = type(self).next_lookup_response
        self.lookup_responses = list(type(self).next_lookup_responses or [])
        self.ingest_error = type(self).next_ingest_error
        self.ingest_error_after = type(self).next_ingest_error_after
        self.update_error = type(self).next_update_error
        self.events: list[str] = []
        self.sessions = FakeSessions(self)
        self.tasks = FakeTasks(self)
        self.replays = FakeReplays(self)
        self.closed = False
        type(self).instances.append(self)

    async def close(self) -> None:
        self.closed = True
        self.events.append("client:close")


def install_fake_client(monkeypatch: pytest.MonkeyPatch) -> None:
    """Clear Kitaru env vars, reset FakeClient state, and patch KitaruAPIClient."""
    for name in (
        "KITARU_API_KEY",
        "KITARU_API_TOKEN",
        "KITARU_API_URL",
        "KITARU_AGENT_ID",
        "KITARU_TASK_ID",
        "KITARU_TASK_INPUTS",
        "KITARU_SESSION_NAME",
        "KITARU_REPLAY_ID",
    ):
        monkeypatch.delenv(name, raising=False)
    FakeClient.instances.clear()
    FakeClient.next_fixture = None
    FakeClient.next_lookup_response = ToolLookupResponse(match=None)
    FakeClient.next_lookup_responses = None
    FakeClient.next_ingest_error = None
    FakeClient.next_ingest_error_after = None
    FakeClient.next_update_error = None
    monkeypatch.setattr(capability_module, "KitaruAPIClient", FakeClient)


def replay_spec(
    policy: Any,
    *,
    inputs: Any = "replayed prompt",
    override: ReplayOverride | None = None,
    tools: dict[str, Any] | None = None,
) -> ReplayFixture:
    """Build a canonical task and replay fixture."""
    return ReplayFixture(
        task_id=uuid.uuid4(),
        inputs=inputs,
        replay=make_replay_response(
            override=override,
            default=policy,
            tools=tools,
        ),
    )


def set_replay(monkeypatch: pytest.MonkeyPatch, spec: ReplayFixture) -> None:
    """Configure FakeClient and worker task/replay environment variables."""
    FakeClient.next_fixture = spec
    monkeypatch.setenv("KITARU_TASK_ID", str(spec.task_id))
    monkeypatch.setenv("KITARU_TASK_INPUTS", json.dumps(spec.inputs))
    monkeypatch.setenv("KITARU_REPLAY_ID", str(spec.replay.id))


def nodes(client: FakeClient) -> list[Any]:
    """Flatten all persisted node batches from a fake client."""
    return [node for _, batch in client.sessions.node_batches for node in batch.nodes]
