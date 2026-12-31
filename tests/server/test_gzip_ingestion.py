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

import gzip
import uuid
from collections.abc import AsyncIterator

import httpx
import pytest

from conftest import db_settings, lifespan_client, local_settings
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


async def test_limits_actual_wire_and_decoded_bytes(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Reject oversized requests even without a truthful Content-Length."""
    monkeypatch.setattr(
        "kitaru.server.adapters.rest.ingest_compression.MAX_GZIP_BYTES", 1024
    )
    app = create_app(local_settings())
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app, root_path="/tenant"),
        base_url="http://test/tenant/",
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
        unrelated = await client.post(
            "/api/v1/unrelated", headers=headers, content=b"raw"
        )
        assert unrelated.status_code == 404
