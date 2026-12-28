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
"""End-to-end worker tests against PostgreSQL."""

import uuid
from collections.abc import AsyncGenerator

import httpx
import pytest
import pytest_asyncio

from conftest import db_settings, lifespan_client

pytestmark = pytest.mark.asyncio(loop_scope="module")

RUNTIME = {"platform": "bare"}
SCOPE = {"claims": [{"kind": "agent"}]}


def _unique(prefix: str) -> str:
    return f"{prefix}-{uuid.uuid4().hex[:8]}"


@pytest_asyncio.fixture(scope="module", loop_scope="module")
async def client() -> AsyncGenerator[httpx.AsyncClient, None]:
    """Provide an HTTP client for the app running its full lifespan once per module."""
    async with lifespan_client(db_settings(TASK_SWEEP_INTERVAL_SECONDS=0)) as client:
        yield client


async def test_workers_persist_across_requests(client: httpx.AsyncClient) -> None:
    """Prove the per-request commit through separate requests."""
    response = await client.post(
        "/api/v1/workers",
        json={
            "name": _unique("worker"),
            "scope": SCOPE,
            "runtime": RUNTIME,
            "metadata": {"region": "eu"},
        },
    )
    assert response.status_code == 200
    created = response.json()["worker"]

    response = await client.get(f"/api/v1/workers/{created['id']}")
    assert response.status_code == 200
    assert response.json() == created

    response = await client.get("/api/v1/workers")
    assert response.status_code == 200
    body = response.json()
    assert body["next_cursor"] is None
    assert created in body["items"]


async def test_same_name_registers_a_second_worker(client: httpx.AsyncClient) -> None:
    """Persist two workers registered under one name across requests."""
    name = _unique("worker")
    first = (
        await client.post(
            "/api/v1/workers",
            json={
                "name": name,
                "scope": SCOPE,
                "runtime": RUNTIME,
                "metadata": {"region": "eu"},
            },
        )
    ).json()["worker"]

    second = (
        await client.post(
            "/api/v1/workers",
            json={
                "name": name,
                "scope": {"claims": [{"kind": "importer"}]},
                "runtime": {"platform": "docker"},
                "metadata": {"region": "us"},
            },
        )
    ).json()["worker"]

    assert second["id"] != first["id"]

    response = await client.get(f"/api/v1/workers/{first['id']}")
    assert response.status_code == 200
    body = response.json()
    assert body["scope"]["claims"] == [{"kind": "agent", "agent_version_id": None}]
    assert body["runtime"]["platform"] == "bare"
    assert body["metadata"] == {"region": "eu"}


async def test_token_renewal_persists_across_requests(
    client: httpx.AsyncClient,
) -> None:
    """Renew a worker token and observe the seen stamp on a later read."""
    created = (
        await client.post(
            "/api/v1/workers",
            json={
                "name": _unique("worker"),
                "scope": SCOPE,
                "runtime": RUNTIME,
                "metadata": {},
            },
        )
    ).json()["worker"]

    response = await client.post(f"/api/v1/workers/{created['id']}/token")
    assert response.status_code == 200
    assert response.json()["token"]

    response = await client.get(f"/api/v1/workers/{created['id']}")
    assert response.json()["last_seen_at"] >= created["last_seen_at"]


async def test_delete_persists_across_requests(client: httpx.AsyncClient) -> None:
    """Persist a deletion across requests."""
    created = (
        await client.post(
            "/api/v1/workers",
            json={
                "name": _unique("worker"),
                "scope": SCOPE,
                "runtime": RUNTIME,
                "metadata": {},
            },
        )
    ).json()["worker"]
    response = await client.delete(f"/api/v1/workers/{created['id']}")
    assert response.status_code == 204

    response = await client.get(f"/api/v1/workers/{created['id']}")
    assert response.status_code == 404
