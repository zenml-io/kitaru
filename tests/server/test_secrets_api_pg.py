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
"""End-to-end secret tests against PostgreSQL."""

import uuid
from collections.abc import AsyncGenerator

import httpx
import pytest
import pytest_asyncio

from conftest import db_settings, lifespan_client

pytestmark = pytest.mark.asyncio(loop_scope="module")

VALUES = {"username": "svc", "password": "hunter2"}


def _unique(prefix: str) -> str:
    return f"{prefix}-{uuid.uuid4().hex[:8]}"


@pytest_asyncio.fixture(scope="module", loop_scope="module")
async def client() -> AsyncGenerator[httpx.AsyncClient, None]:
    """Provide an HTTP client for the app running its full lifespan once per module."""
    # Under the none auth scheme every request runs as the account
    # bootstrapped at startup, which owns all created secrets.
    async with lifespan_client(db_settings(TASK_SWEEP_INTERVAL_SECONDS=0)) as client:
        yield client


async def test_secrets_persist_across_requests(client: httpx.AsyncClient) -> None:
    """Prove the per-request commit through separate requests."""
    response = await client.post(
        "/api/v1/secrets", json={"name": _unique("db"), "values": VALUES}
    )
    assert response.status_code == 201
    created = response.json()
    assert "values" not in created

    response = await client.get(f"/api/v1/secrets/{created['id']}")
    assert response.status_code == 200
    assert response.json() == created

    response = await client.get(
        f"/api/v1/secrets/{created['id']}", params={"include_values": "true"}
    )
    assert response.status_code == 200
    assert response.json()["values"] == VALUES

    response = await client.get("/api/v1/secrets")
    assert response.status_code == 200
    body = response.json()
    assert body["next_cursor"] is None
    assert created in body["items"]


async def test_duplicate_name_conflict(client: httpx.AsyncClient) -> None:
    """Translate the database constraint into HTTP 409."""
    name = _unique("db")
    response = await client.post(
        "/api/v1/secrets", json={"name": name, "values": VALUES}
    )
    assert response.status_code == 201
    response = await client.post(
        "/api/v1/secrets", json={"name": name, "values": VALUES}
    )
    assert response.status_code == 409
    assert response.json() == {"detail": f"Secret name '{name}' is already registered"}


async def test_update_persists_across_requests(client: httpx.AsyncClient) -> None:
    """Persist an update across requests."""
    created = (
        await client.post(
            "/api/v1/secrets", json={"name": _unique("db"), "values": VALUES}
        )
    ).json()
    response = await client.patch(
        f"/api/v1/secrets/{created['id']}",
        json={"type": "database", "values": {"password": "hunter3"}},
    )
    assert response.status_code == 200

    response = await client.get(
        f"/api/v1/secrets/{created['id']}", params={"include_values": "true"}
    )
    assert response.status_code == 200
    body = response.json()
    assert body["type"] == "database"
    assert body["values"] == {"password": "hunter3"}
    assert body["updated"] > created["updated"]


async def test_delete_persists_across_requests(client: httpx.AsyncClient) -> None:
    """Persist a deletion across requests."""
    created = (
        await client.post(
            "/api/v1/secrets", json={"name": _unique("db"), "values": VALUES}
        )
    ).json()
    response = await client.delete(f"/api/v1/secrets/{created['id']}")
    assert response.status_code == 204

    response = await client.get(f"/api/v1/secrets/{created['id']}")
    assert response.status_code == 404
