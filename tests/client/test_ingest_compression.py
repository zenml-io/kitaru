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
"""Compression and replay of SDK trace writes."""

import gzip
import uuid

import httpx
import pytest
from test_api_client import mock_api_client

from kitaru.api_models.v1.session import SessionCreateRequest, SessionOrigin
from kitaru.api_models.v1.session_node import (
    NodeStatus,
    NodeType,
    SessionIngestRequest,
    SessionNodeBatchRequest,
    SessionNodeCreateRequest,
)
from kitaru.client.exceptions import APIError
from kitaru.transport import IDEMPOTENCY_KEY_HEADER


def _batch(text: str) -> SessionNodeBatchRequest:
    return SessionNodeBatchRequest(
        nodes=[
            SessionNodeCreateRequest(
                external_id="n",
                node_type=NodeType.SPAN,
                name="span",
                status=NodeStatus.COMPLETED,
                inputs=text,
                outputs=None,
                attributes=None,
            )
        ]
    )


@pytest.mark.parametrize(
    "status, detail",
    [
        (400, "There was an error parsing the body"),
        (415, "Unsupported Media Type"),
    ],
)
async def test_compressed_upload_falls_back_once_on_old_servers(
    status: int, detail: str
) -> None:
    """One idempotency key covers transport retries and encoding fallback."""
    requests: list[httpx.Request] = []

    def respond(request: httpx.Request) -> httpx.Response:
        requests.append(request)
        if len(requests) == 1:
            return httpx.Response(503)
        if len(requests) == 2:
            return httpx.Response(status, json={"detail": detail})
        return httpx.Response(200, json=[])

    batch = _batch("你好" * 15_000)
    async with mock_api_client(respond) as client:
        assert await client.sessions.ingest_nodes(uuid.uuid4(), batch) == []
    first, retry, fallback = requests
    assert first.headers["Content-Encoding"] == "gzip"
    assert first.headers["Content-Type"] == "application/json"
    assert first.content == retry.content
    assert len({r.headers[IDEMPOTENCY_KEY_HEADER] for r in requests}) == 1
    assert "Content-Encoding" not in fallback.headers
    expected = httpx.Request(
        "POST", first.url, json=batch.model_dump(mode="json", exclude_unset=True)
    )
    assert gzip.decompress(first.content) == fallback.content == expected.content


async def test_plain_fallback_keeps_the_remaining_retry_budget() -> None:
    requests: list[httpx.Request] = []

    def respond(request: httpx.Request) -> httpx.Response:
        requests.append(request)
        return httpx.Response(415 if len(requests) == 2 else 503)

    async with mock_api_client(respond, retries=1) as client:
        with pytest.raises(APIError) as error:
            await client.sessions.ingest_nodes(uuid.uuid4(), _batch("x" * 70_000))
    assert error.value.status_code == 503
    assert [r.headers.get("Content-Encoding") for r in requests] == [
        "gzip",
        "gzip",
        None,
    ]


@pytest.mark.parametrize(
    "size, compressed", [(100, False), (70_000, True), (8 * 1024**2, False)]
)
async def test_atomic_ingest_compresses_only_large_bodies(
    size: int, compressed: bool
) -> None:
    """Keep the caller's key and never retry a normal validation failure."""
    requests: list[httpx.Request] = []

    def respond(request: httpx.Request) -> httpx.Response:
        requests.append(request)
        return httpx.Response(400, json={"detail": "Invalid session"})

    body = SessionIngestRequest(
        session=SessionCreateRequest(
            origin=SessionOrigin.RECORDED, inputs="x" * size, outputs=None
        ),
        nodes=[],
    )
    async with mock_api_client(respond) as client:
        with pytest.raises(APIError, match="Invalid session"):
            await client.sessions.ingest(body, idempotency_key="caller")
    [request] = requests
    assert request.headers[IDEMPOTENCY_KEY_HEADER] == "caller"
    assert ("Content-Encoding" in request.headers) is compressed
    raw = gzip.decompress(request.content) if compressed else request.content
    assert (
        raw
        == httpx.Request(
            "POST", request.url, json=body.model_dump(mode="json", exclude_unset=True)
        ).content
    )
