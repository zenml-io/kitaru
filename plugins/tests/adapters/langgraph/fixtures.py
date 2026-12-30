"""Shared deterministic fixtures for the LangGraph adapter."""

import asyncio
import uuid
from collections.abc import Sequence
from types import SimpleNamespace
from typing import Any, ClassVar, overload

import pytest
from langchain_core.language_models.fake_chat_models import FakeMessagesListChatModel

import kitaru_langgraph.recording as recording_module
from kitaru.api_models.v1.replay import ToolLookupRequest, ToolLookupResponse
from kitaru.api_models.v1.replay_config import ReplayOverride
from kitaru_langgraph.capture import CapturePolicy


class FakeSessions:
    """Record session calls and inject bounded failures."""

    def __init__(self, client: "FakeClient") -> None:
        self.client = client
        self.created: list[Any] = []
        self.updated: list[tuple[uuid.UUID, Any]] = []
        self.node_batches: list[tuple[uuid.UUID, Any]] = []

    async def create(self, request: Any) -> Any:
        self.created.append(request)
        return SimpleNamespace(id=self.client.session_id)

    async def update(self, session_id: uuid.UUID, request: Any) -> Any:
        self.updated.append((session_id, request))
        return None

    async def ingest_nodes(self, session_id: uuid.UUID, request: Any) -> list[Any]:
        self.client.ingest_count += 1
        if (
            self.client.ingest_error_at is not None
            and self.client.ingest_count == self.client.ingest_error_at
        ):
            raise RuntimeError("sentinel recording failure")
        self.node_batches.append((session_id, request))
        return []


class FakeClient:
    """Small resource-shaped Kitaru API client."""

    instances: ClassVar[list["FakeClient"]] = []
    next_ingest_error_at: ClassVar[int | None] = None
    next_replay: ClassVar[Any | None] = None

    def __init__(self, **_: Any) -> None:
        self.session_id = uuid.uuid4()
        self.ingest_error_at = type(self).next_ingest_error_at
        self.ingest_count = 0
        self.sessions = FakeSessions(self)
        self.replay = type(self).next_replay
        self.replays = SimpleNamespace(get=self._get_replay)
        self.tasks = SimpleNamespace(get_spec=self._get_task)
        self.closed = False
        type(self).instances.append(self)

    async def _get_replay(self, _: uuid.UUID) -> Any:
        assert self.replay is not None
        return self.replay

    async def _get_task(self, _: uuid.UUID) -> Any:
        raise AssertionError("unexpected task lookup")

    async def close(self) -> None:
        self.closed = True


class TrackingSequence(Sequence[int]):
    """Large lazy sequence that records every accessed index."""

    def __init__(self) -> None:
        self.accessed: list[int] = []

    def __len__(self) -> int:
        return 1_000_000

    @overload
    def __getitem__(self, index: int) -> int: ...

    @overload
    def __getitem__(self, index: slice) -> Sequence[int]: ...

    def __getitem__(self, index: int | slice) -> int | Sequence[int]:
        if isinstance(index, slice):
            return []
        self.accessed.append(index)
        return index


class ToolCallingFakeModel(FakeMessagesListChatModel):
    """Allow agent factories to bind tools to a deterministic fake model."""

    def bind_tools(self, tools: Any, **kwargs: Any) -> Any:
        return self


class SyncBridge:
    """Minimal sync-to-async bridge for middleware replay unit tests."""

    def run(self, coroutine: Any) -> Any:
        return asyncio.run(coroutine)


class ReplayRecorderStub:
    """Minimal active-invocation recorder stub for middleware replay tests."""

    def __init__(
        self,
        *,
        override: ReplayOverride | None = None,
        policy: Any = None,
        lookup_response: ToolLookupResponse | None = None,
    ) -> None:
        self.override = override
        self.policy = CapturePolicy()
        self.replay = (
            SimpleNamespace(id=uuid.uuid4(), tool_policy=policy)
            if policy is not None
            else None
        )
        self.recorded: list[dict[str, Any]] = []
        self.lookups: list[ToolLookupRequest] = []
        self.history_occurrences: dict[str, int] = {}
        self.history_locks: dict[str, asyncio.Lock] = {}
        self.sync_bridge = SyncBridge()
        self._lookup_response = lookup_response
        self.client = SimpleNamespace(replays=SimpleNamespace(tool_lookup=self._lookup))

    async def _lookup(
        self, replay_id: uuid.UUID, request: ToolLookupRequest
    ) -> ToolLookupResponse:
        del replay_id
        if self._lookup_response is None:
            raise AssertionError("unexpected lookup")
        self.lookups.append(request)
        return self._lookup_response

    async def record_tool_substitution(self, **kwargs: Any) -> None:
        self.recorded.append(kwargs)


@pytest.fixture(autouse=True)
def fake_client(monkeypatch: pytest.MonkeyPatch) -> type[FakeClient]:
    """Install a clean fake client for every adapter test."""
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
    FakeClient.next_ingest_error_at = None
    FakeClient.next_replay = None
    monkeypatch.setattr(recording_module, "KitaruAPIClient", FakeClient)
    return FakeClient
