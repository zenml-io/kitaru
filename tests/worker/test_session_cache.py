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
"""Authorization, concurrency, and eviction for evaluator session reuse."""

import asyncio
import uuid
from datetime import timedelta

import pytest
from fakes import (
    FakeKitaruAPIClient,
    FakeSessionsResource,
    as_client,
    make_session_response,
)

from kitaru.api_models.v1.session import SessionDetailResponse
from kitaru.api_models.v1.session_node import SessionWithNodesResponse
from kitaru.api_models.v1.tag import TagResponse
from kitaru.client.exceptions import AuthorizationError
from kitaru.worker.session_cache import SessionCache


class _Sessions(FakeSessionsResource):
    def __init__(self) -> None:
        super().__init__()
        self.header = SessionDetailResponse(
            **make_session_response().model_dump(), inputs="q", outputs="a"
        )
        self.downloads: list[uuid.UUID] = []
        self.probes: list[uuid.UUID] = []

    async def get(
        self, session_id: uuid.UUID, *, include_payloads: bool
    ) -> SessionDetailResponse:
        assert not include_payloads
        self.probes.append(session_id)
        return self.header.model_copy(
            update={"id": session_id, "inputs": None, "outputs": None}
        )

    async def get_with_nodes(self, session_id: uuid.UUID) -> SessionWithNodesResponse:
        self.downloads.append(session_id)
        await asyncio.sleep(0)
        return SessionWithNodesResponse(
            session=self.header.model_copy(update={"id": session_id}), nodes=[]
        )


async def test_concurrent_fills_and_revalidation() -> None:
    fake = FakeKitaruAPIClient()
    sessions = _Sessions()
    fake.sessions = sessions
    cache = SessionCache()
    session_id = sessions.header.id

    async def read_burst() -> SessionDetailResponse:
        values = await asyncio.gather(
            *(cache.get(as_client(fake), session_id) for _ in range(8))
        )
        assert len(set(values)) == 1
        return SessionWithNodesResponse.model_validate_json(values[0]).session

    assert await read_burst() == sessions.header
    assert sessions.downloads == [session_id]
    assert sessions.probes == [session_id] * 7
    sessions.header.updated += timedelta(seconds=1)
    sessions.header.outputs = "replacement"
    assert (await read_burst()).outputs == "replacement"
    assert sessions.downloads == [session_id] * 2

    # Tag links do not change the session's timestamp.
    sessions.header.tags = [
        TagResponse(
            id=uuid.uuid4(),
            name="reviewed",
            owner_id=sessions.header.owner_id,
            created=sessions.header.created,
            updated=sessions.header.updated,
        )
    ]
    assert (await read_burst()).tags == sessions.header.tags
    assert sessions.downloads == [session_id] * 3


async def test_rejected_fill_does_not_block_an_authorized_waiter(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    fake = FakeKitaruAPIClient()
    sessions = _Sessions()
    fake.sessions = sessions
    cache = SessionCache()
    session_id = sessions.header.id
    started = asyncio.Event()
    release = asyncio.Event()
    denied = FakeKitaruAPIClient()

    async def reject(requested: uuid.UUID) -> None:
        started.set()
        await release.wait()
        raise AuthorizationError(403, "denied")

    monkeypatch.setattr(denied.sessions, "get_with_nodes", reject)
    async with asyncio.timeout(5):
        first = asyncio.create_task(cache.get(as_client(denied), session_id))
        await started.wait()
        second = asyncio.create_task(cache.get(as_client(fake), session_id))
        other = uuid.uuid4()
        await cache.get(as_client(fake), other)
        release.set()
        with pytest.raises(AuthorizationError):
            await first
        await second
    assert sessions.downloads == [other, session_id]


async def test_eviction_and_oversize_bypass() -> None:
    fake = FakeKitaruAPIClient()
    sessions = _Sessions()
    fake.sessions = sessions
    first, second, third = (uuid.uuid4() for _ in range(3))
    size = len(
        SessionWithNodesResponse(session=sessions.header, nodes=[])
        .model_dump_json()
        .encode()
    )
    cache = SessionCache(max_bytes=2 * size)
    for session_id in (first, second, first, third, first, second):
        await cache.get(as_client(fake), session_id)
    assert sessions.downloads == [first, second, third, second]
    oversized = uuid.uuid4()
    sessions.header.outputs = "x" * (size * 3)
    for _ in range(2):
        data = await cache.get(as_client(fake), oversized)
        assert len(data) > 2 * size
    assert sessions.downloads[-2:] == [oversized, oversized]


async def test_session_cache_is_scoped_to_the_worker_and_server() -> None:
    fake = FakeKitaruAPIClient()
    sessions = _Sessions()
    fake.sessions = sessions
    session_id = sessions.header.id
    cache = SessionCache()
    await cache.get(as_client(fake), session_id)
    fake.base_url = "https://another-workspace.example.com"
    sessions.header.outputs = "other workspace"
    data = await cache.get(as_client(fake), session_id)
    assert (
        SessionWithNodesResponse.model_validate_json(data).session.outputs
        == "other workspace"
    )
    await SessionCache().get(as_client(fake), session_id)
    assert sessions.downloads == [session_id] * 3
