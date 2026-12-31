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
"""Gzip request handling for trace uploads."""

import asyncio
import gzip
import uuid
from collections.abc import AsyncIterator

import httpx
import pytest
from starlette.requests import Request
from starlette.responses import Response
from starlette.types import Message, Receive, Scope, Send

from conftest import base_asgi_scope, db_settings, lifespan_client, local_settings
from kitaru.server.adapters.rest.ingest_compression import IngestCompressionMiddleware
from kitaru.server.api.app import create_app
from kitaru.transport import IDEMPOTENCY_KEY_HEADER

_INGEST = "/api/v1/sessions/ingest"
_HEADERS = {"Content-Type": "application/json", "Content-Encoding": "gzip"}


async def test_gzip_and_plain_ingest_share_idempotency() -> None:
    """Fingerprint the decoded JSON and retain every byte of the input."""
    async with lifespan_client(db_settings()) as client:
        agent = (await client.post("/api/v1/agents", json={"name": "gzip"})).json()
        session = {
            "agent_id": agent["id"],
            "origin": "recorded",
            "inputs": "é" * 40_000,
            "outputs": None,
        }
        request = client.build_request(
            "POST",
            _INGEST,
            json={"session": session, "nodes": []},
            headers={IDEMPOTENCY_KEY_HEADER: str(uuid.uuid4())},
        )
        compressed = gzip.compress(request.content)

        async def chunks() -> AsyncIterator[bytes]:
            for i in range(0, len(compressed), 7):
                yield compressed[i : i + 7]

        first = await client.post(
            _INGEST,
            content=chunks(),
            headers={
                **_HEADERS,
                IDEMPOTENCY_KEY_HEADER: request.headers[IDEMPOTENCY_KEY_HEADER],
            },
        )
        assert first.status_code == 201, first.text
        replay = await client.send(request)
        assert replay.status_code == 201 and replay.json() == first.json()
        session_id = first.json()["id"]
        stored = await client.get(f"/api/v1/sessions/{session_id}")
        assert stored.json()["inputs"] == session["inputs"]
        changed = await client.post(
            _INGEST,
            content=gzip.compress(request.content + b" "),
            headers={
                **_HEADERS,
                IDEMPOTENCY_KEY_HEADER: request.headers[IDEMPOTENCY_KEY_HEADER],
            },
        )
        assert changed.status_code == 422
        assert changed.json() == {
            "detail": "Idempotency-Key was already used with a different request"
        }

        node = {
            "external_id": "step",
            "node_type": "span",
            "name": "step",
            "status": "completed",
            "inputs": None,
            "outputs": session["inputs"],
            "attributes": None,
        }
        path = f"/api/v1/sessions/{session_id}/nodes"
        batch = client.build_request("POST", path, json={"nodes": [node]})
        result = await client.post(
            path, headers=_HEADERS, content=gzip.compress(batch.content)
        )
        assert result.status_code == 200, result.text
        full = await client.get(f"/api/v1/sessions/{session_id}/full")
        assert full.json()["nodes"][0]["outputs"] == node["outputs"]


@pytest.mark.parametrize(
    "data",
    [
        b"not gzip",
        b"",
        gzip.compress(b"{}")[:-1],
        gzip.compress(b"{}")[:-8] + bytes(4) + gzip.compress(b"{}")[-4:],
        gzip.compress(b"{}") + b"trailing",
        gzip.compress(b"{}") * 2,
    ],
)
async def test_rejects_malformed_or_concatenated_members(data: bytes) -> None:
    """Check the complete stream, including its trailer, before dispatch."""
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=create_app(local_settings())),
        base_url="http://test",
    ) as client:
        result = await client.post(_INGEST, headers=_HEADERS, content=data)
    assert result.status_code == 400
    assert "gzip" in result.json()["detail"].lower()


@pytest.mark.parametrize(
    "root_path, base_url",
    [("/tenant", "http://test/tenant/"), ("/a", "http://test/")],
)
async def test_limits_actual_wire_and_decoded_bytes(
    monkeypatch: pytest.MonkeyPatch,
    root_path: str,
    base_url: str,
) -> None:
    """Reject oversized requests even without a truthful Content-Length."""
    monkeypatch.setattr(
        "kitaru.server.adapters.rest.ingest_compression.MAX_GZIP_BYTES", 1024
    )
    app = create_app(local_settings())
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app, root_path=root_path),
        base_url=base_url,
    ) as client:
        path = f"api/v1/sessions/{uuid.uuid4()}/nodes"
        for data in (gzip.compress(b" " * 1025), b"X" * 1025):
            result = await client.post(
                path, headers={**_HEADERS, "Content-Length": "1"}, content=data
            )
            assert result.status_code == 413
        # Exactly at the limit is decoded and reaches normal JSON validation.
        result = await client.post(
            path, headers=_HEADERS, content=gzip.compress(b" " * 1024)
        )
        assert result.status_code == 422


async def test_content_codings_are_scoped_to_trace_writes() -> None:
    """Do not decode blob content or partially decode a stacked encoding."""
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=create_app(local_settings())),
        base_url="http://test",
    ) as client:
        headers = [*list(_HEADERS.items()), ("Content-Encoding", "gzip")]
        result = await client.post(
            _INGEST, headers=headers, content=gzip.compress(b"{}")
        )
        assert result.status_code == 415
        plain = await client.post(
            _INGEST,
            headers={**_HEADERS, "Content-Encoding": " Identity "},
            content=b"not JSON",
        )
        assert plain.status_code == 422
        unrelated = await client.post(
            "/api/v1/unrelated", headers=headers, content=b"raw"
        )
        assert unrelated.status_code == 404


@pytest.mark.parametrize(
    "length, expected", [("-1", 400), ("invalid", 400), (str(8 * 1024**2 + 1), 413)]
)
async def test_invalid_length_is_denied_before_reading(
    length: str, expected: int
) -> None:
    async def unreadable() -> AsyncIterator[bytes]:
        raise AssertionError("should reject without reading")
        yield b""

    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=create_app(local_settings())),
        base_url="http://test",
    ) as client:
        response = await client.post(
            _INGEST,
            headers={**_HEADERS, "Content-Length": length},
            content=unreadable(),
        )
        assert response.status_code == expected


async def test_disconnected_upload_does_not_raise_through_the_middleware() -> None:
    scope = base_asgi_scope(
        method="POST",
        path=_INGEST,
        raw_path=_INGEST.encode(),
        headers=[(b"content-encoding", b"gzip")],
    )
    statuses: list[int] = []

    async def receive() -> Message:
        return {"type": "http.disconnect"}

    async def send(message: Message) -> None:
        if message["type"] == "http.response.start":
            statuses.append(message["status"])

    await create_app(local_settings())(scope, receive, send)
    assert statuses == [400]


@pytest.mark.parametrize("slow_response", [False, True])
async def test_slow_clients_do_not_block_a_complete_request(
    slow_response: bool,
) -> None:
    waiting = 0
    ready = asyncio.Event()
    release = asyncio.Event()
    packed = gzip.compress(b"{}")

    async def stall() -> None:
        nonlocal waiting
        waiting += 1
        if waiting == 4:
            ready.set()
        await release.wait()

    async def slow_body() -> AsyncIterator[bytes]:
        yield packed[:1]
        if not slow_response:
            await stall()
        yield packed[1:]

    async def app(scope: Scope, receive: Receive, send: Send) -> None:
        await send({"type": "http.response.start", "status": 204, "headers": []})
        if slow_response and scope["query_string"] == b"slow":
            await stall()
        await send({"type": "http.response.body", "body": b""})

    async with (
        httpx.AsyncClient(
            transport=httpx.ASGITransport(app=IngestCompressionMiddleware(app)),
            base_url="http://test",
        ) as client,
        asyncio.timeout(3),
        asyncio.TaskGroup() as group,
    ):
        for _ in range(4):
            group.create_task(
                client.post(f"{_INGEST}?slow", headers=_HEADERS, content=slow_body())
            )
        await ready.wait()
        response = await client.post(_INGEST, headers=_HEADERS, content=packed)
        assert response.status_code == 204
        release.set()


async def test_limit_covers_decoded_requests_until_the_route_returns() -> None:
    active = peak = 0
    ready = asyncio.Event()
    release = asyncio.Event()

    async def app(scope: Scope, receive: Receive, send: Send) -> None:
        nonlocal active, peak
        request = Request(scope, receive)
        assert "content-encoding" not in request.headers
        assert await request.body() == b"{}"
        if scope["path"].endswith("/ingest"):
            active += 1
            peak = max(active, peak)
            if active == 4:
                ready.set()
            await release.wait()
            active -= 1
        await Response(status_code=204)(scope, receive, send)

    async with (
        httpx.AsyncClient(
            transport=httpx.ASGITransport(
                app=IngestCompressionMiddleware(app), root_path="/tenant/"
            ),
            base_url="http://test/tenant/",
        ) as client,
        asyncio.timeout(3),
        asyncio.TaskGroup() as group,
    ):
        requests = [
            group.create_task(
                client.post(
                    "api/v1/sessions/ingest",
                    headers=_HEADERS,
                    content=gzip.compress(b"{}"),
                )
            )
            for _ in range(8)
        ]
        await ready.wait()
        assert (await client.post("unrelated", content=b"{}")).status_code == 204
        release.set()
    assert peak == 4
    assert all(task.result().status_code == 204 for task in requests)
