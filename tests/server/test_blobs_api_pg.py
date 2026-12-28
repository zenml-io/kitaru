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
"""End-to-end blob tests against PostgreSQL."""

import uuid
from collections.abc import AsyncGenerator

import httpx
import pytest
import pytest_asyncio

from conftest import db_settings, lifespan_client

pytestmark = pytest.mark.asyncio(loop_scope="module")


def _unique_bytes(prefix: str) -> bytes:
    return f"{prefix}-{uuid.uuid4().hex}".encode()


@pytest_asyncio.fixture(scope="module", loop_scope="module")
async def client() -> AsyncGenerator[httpx.AsyncClient, None]:
    """Provide an HTTP client for the app running its full lifespan once per module."""
    async with lifespan_client(db_settings(TASK_SWEEP_INTERVAL_SECONDS=0)) as client:
        yield client


async def test_blobs_persist_across_requests(client: httpx.AsyncClient) -> None:
    """Prove the per-request commit through separate requests."""
    content = _unique_bytes("hello")
    response = await client.post(
        "/api/v1/blobs", files={"file": ("a.txt", content, "text/plain")}
    )
    assert response.status_code == 201
    created = response.json()

    response = await client.get(f"/api/v1/blobs/{created['id']}")
    assert response.status_code == 200
    assert response.json() == created

    response = await client.get(f"/api/v1/blobs/{created['id']}/content")
    assert response.status_code == 200
    assert response.content == content


async def test_dedup_conflict_returns_stored_row(client: httpx.AsyncClient) -> None:
    """Return the stored blob with HTTP 200 on a dedup hit."""
    content = _unique_bytes("same")
    first = await client.post(
        "/api/v1/blobs", files={"file": ("a.txt", content, "text/plain")}
    )
    assert first.status_code == 201
    second = await client.post(
        "/api/v1/blobs", files={"file": ("b.txt", content, "text/plain")}
    )
    assert second.status_code == 200
    assert second.json()["id"] == first.json()["id"]


async def test_delete_persists_across_requests(client: httpx.AsyncClient) -> None:
    """Persist a deletion across requests."""
    create_response = await client.post(
        "/api/v1/blobs",
        files={"file": ("a.txt", _unique_bytes("delete"), "text/plain")},
    )
    assert create_response.status_code == 201
    created = create_response.json()
    response = await client.delete(f"/api/v1/blobs/{created['id']}")
    assert response.status_code == 204

    response = await client.get(f"/api/v1/blobs/{created['id']}")
    assert response.status_code == 404


async def test_delete_in_use_conflict(client: httpx.AsyncClient) -> None:
    """Observe HTTP 409 when a script version references the blob."""
    blob_response = await client.post(
        "/api/v1/blobs",
        files={"file": ("a.txt", _unique_bytes("in-use"), "text/plain")},
    )
    assert blob_response.status_code == 201
    blob = blob_response.json()
    response = await client.post(
        "/api/v1/evaluators", json={"name": f"scorer-{uuid.uuid4().hex[:8]}"}
    )
    assert response.status_code == 201
    evaluator_id = response.json()["id"]
    response = await client.post(
        f"/api/v1/evaluators/{evaluator_id}/versions",
        json={
            "source": {"type": "script", "blob_id": blob["id"], "entrypoint": "score"}
        },
    )
    assert response.status_code == 201

    response = await client.delete(f"/api/v1/blobs/{blob['id']}")
    assert response.status_code == 409
