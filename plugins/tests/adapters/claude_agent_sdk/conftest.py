#  Copyright (c) ZenML GmbH 2026. All Rights Reserved.
#
#  Licensed under the Apache License, Version 2.0 (the "License");
"""Provider-free Kitaru client fixtures for Claude adapter tests."""

import uuid
from collections.abc import AsyncIterator, Iterator
from types import SimpleNamespace
from typing import Any, cast

import pytest
from claude_agent_sdk import ClaudeAgentOptions, ResultMessage, SdkMcpTool

import kitaru_claude_agent_sdk.recording as recording_module
import kitaru_claude_agent_sdk.runner as runner_module
from kitaru.api_models.v1.replay import ReplayResponse
from kitaru.api_models.v1.task import AgentTaskDetails
from kitaru.client import KitaruAPIClient
from kitaru_claude_agent_sdk import KitaruClaudeRunner
from kitaru_claude_agent_sdk.recording import InvocationRecorder


class FakeSessions:
    """Capture session writes and inject bounded persistence failures."""

    def __init__(self, client: "FakeClient") -> None:
        self.client = client
        self.created: list[Any] = []
        self.updated: list[tuple[uuid.UUID, Any]] = []
        self.node_batches: list[tuple[uuid.UUID, Any]] = []

    async def create(self, request: Any) -> Any:
        self.created.append(request)
        return SimpleNamespace(id=self.client.session_id)

    async def ingest_nodes(self, session_id: uuid.UUID, request: Any) -> list[Any]:
        if self.client.ingest_error is not None:
            error = self.client.ingest_error
            self.client.ingest_error = None
            raise error
        self.node_batches.append((session_id, request))
        return []

    async def update(self, session_id: uuid.UUID, request: Any) -> None:
        self.updated.append((session_id, request))
        if self.client.update_error is not None:
            raise self.client.update_error


class FakeClient:
    """Small resource-shaped Kitaru API client."""

    def __init__(self) -> None:
        self.session_id = uuid.uuid4()
        self.sessions = FakeSessions(self)
        self.ingest_error: BaseException | None = None
        self.update_error: BaseException | None = None
        self.close_count = 0
        self.task_inputs: Any = "task input"
        self.replay: Any = None
        self.tool_lookup_requests: list[Any] = []
        self.tool_lookup_responses: list[Any] = []
        self.tasks = SimpleNamespace(get_spec=self._get_task)
        self.replays = SimpleNamespace(
            get=self._get_replay, tool_lookup=self._tool_lookup
        )

    async def _get_task(self, _: uuid.UUID) -> Any:
        return SimpleNamespace(details=AgentTaskDetails(inputs=self.task_inputs))

    async def _get_replay(self, _: uuid.UUID) -> Any:
        return self.replay

    async def _tool_lookup(self, _: uuid.UUID, request: Any) -> Any:
        self.tool_lookup_requests.append(request)
        return self.tool_lookup_responses.pop(0)

    async def close(self) -> None:
        self.close_count += 1


@pytest.fixture
def fake_client() -> FakeClient:
    """Create one isolated fake Kitaru client."""
    return FakeClient()


@pytest.fixture(autouse=True)
def isolate_environment(monkeypatch: pytest.MonkeyPatch) -> Iterator[None]:
    """Keep task/replay process inputs out of provider-free tests."""
    for name in ("KITARU_TASK_ID", "KITARU_TASK_INPUTS", "KITARU_REPLAY_ID"):
        monkeypatch.delenv(name, raising=False)
    monkeypatch.setattr(recording_module, "KitaruAPIClient", FakeClient)
    yield


def nodes(client: FakeClient) -> list[Any]:
    """Flatten all persisted node batches."""
    return [node for _, batch in client.sessions.node_batches for node in batch.nodes]


def terminal_result() -> ResultMessage:
    """Build a minimal successful ResultMessage for replay tests."""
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


async def start_recorder(
    client: FakeClient, prompt: str = "hello"
) -> InvocationRecorder:
    """Start an InvocationRecorder backed by a fake client."""
    return await InvocationRecorder.start(
        client=cast(KitaruAPIClient, client),
        inputs=prompt,
        agent_id=uuid.uuid4(),
        agent_version_id=None,
        session_name=None,
        replay=False,
        safe_options={"model": "claude-test", "permission_mode": "default"},
    )


async def bind_replay_tools(
    monkeypatch: pytest.MonkeyPatch,
    *,
    replay: ReplayResponse,
    servers: list[Any],
    client: FakeClient | None = None,
    options: ClaudeAgentOptions | None = None,
) -> tuple[list[SdkMcpTool[Any]], FakeClient, ClaudeAgentOptions]:
    """Bind replayable SDK MCP servers through KitaruClaudeRunner."""
    active_client = client or FakeClient()
    active_client.replay = replay
    monkeypatch.setattr(
        runner_module.recording_module, "KitaruAPIClient", lambda: active_client
    )
    monkeypatch.setenv("KITARU_REPLAY_ID", str(replay.id))
    captured_tools: list[SdkMcpTool[Any]] = []

    def fake_server_factory(**kwargs: Any) -> dict[str, Any]:
        captured_tools.extend(kwargs["tools"])
        return {"type": "sdk", "name": kwargs["name"], "instance": object()}

    async def fake_query(**_: Any) -> AsyncIterator[ResultMessage]:
        yield terminal_result()

    monkeypatch.setattr(runner_module, "create_sdk_mcp_server", fake_server_factory)
    monkeypatch.setattr(runner_module, "sdk_query", fake_query)
    supplied_options = options or ClaudeAgentOptions(tools=[])
    await anext(
        KitaruClaudeRunner(agent_id=uuid.uuid4()).query(
            prompt="hello",
            options=supplied_options,
            replayable_servers=servers,
        )
    )
    return captured_tools, active_client, supplied_options
