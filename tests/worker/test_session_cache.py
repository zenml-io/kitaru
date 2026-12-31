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
import json
import uuid
from datetime import timedelta

import httpx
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
from kitaru.client.api_client import KitaruAPIClient
from kitaru.client.exceptions import AuthorizationError, NotFoundError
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


@pytest.mark.parametrize("max_bytes", [1, 1024 * 1024], ids=["oversized", "retained"])
async def test_concurrent_fills_and_revalidation(max_bytes: int) -> None:
    fake = FakeKitaruAPIClient()
    sessions = _Sessions()
    fake.sessions = sessions
    cache = SessionCache(max_bytes=max_bytes)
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


async def test_new_token_counters_survive_the_download_and_probe() -> None:
    session = make_session_response()
    header = session.model_dump(mode="json")
    header.update(tokens={"new_counter": 1}, inputs=None, outputs=None)
    full = json.dumps({"session": header, "nodes": []}).encode()
    reads = []

    def respond(request: httpx.Request) -> httpx.Response:
        reads.append(request.url.path)
        if request.url.path.endswith("/full"):
            return httpx.Response(200, content=full)
        return httpx.Response(200, json=header)

    cache = SessionCache()
    async with KitaruAPIClient(
        base_url="https://example.com", api_key="task"
    ) as client:
        client._http = httpx.AsyncClient(
            base_url=client.base_url, transport=httpx.MockTransport(respond)
        )
        for _ in range(2):
            assert await cache.get(client, session.id) == full
    path = f"/api/v1/sessions/{session.id}"
    assert reads == [f"{path}/full", path]


async def test_oversized_waiters_must_still_have_access_to_the_same_revision() -> None:
    session = make_session_response()
    initial = {**session.model_dump(mode="json"), "inputs": None, "outputs": "old"}
    updated = (session.updated + timedelta(seconds=1)).isoformat()
    latest = {**initial, "updated": updated, "outputs": "new"}
    started = asyncio.Event()
    release = asyncio.Event()

    async def respond(request: httpx.Request) -> httpx.Response:
        token = request.headers["Authorization"]
        if token == "Bearer first":
            started.set()
            await release.wait()
            return httpx.Response(200, json={"session": initial, "nodes": []})
        if token == "Bearer deleted":
            return httpx.Response(404, json={"detail": "deleted"})
        if request.url.path.endswith("/full"):
            return httpx.Response(200, json={"session": latest, "nodes": []})
        release.set()
        return httpx.Response(200, json={**latest, "outputs": None})

    cache = SessionCache(max_bytes=1)
    async with (
        asyncio.timeout(5),
        KitaruAPIClient(base_url="https://example.com", api_key="first") as client,
    ):
        client._http = httpx.AsyncClient(
            base_url=client.base_url, transport=httpx.MockTransport(respond)
        )
        first = asyncio.create_task(cache.get(client, session.id))
        await started.wait()
        with pytest.raises(NotFoundError):
            await cache.get(client.with_token("deleted"), session.id)
        second = await cache.get(client.with_token("second"), session.id)
        assert json.loads(await first)["session"] == initial
        assert json.loads(second)["session"] == latest


@pytest.mark.parametrize("cancel", [True, False], ids=["canceled", "rejected"])
async def test_failed_fill_does_not_block_an_authorized_waiter(
    monkeypatch: pytest.MonkeyPatch,
    cancel: bool,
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
        if cancel:
            first.cancel()
        else:
            release.set()
        with pytest.raises(asyncio.CancelledError if cancel else AuthorizationError):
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
