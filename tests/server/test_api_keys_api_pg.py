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
"""End-to-end API key tests against PostgreSQL."""

import uuid
from collections.abc import AsyncGenerator

import httpx
import pytest
import pytest_asyncio

from conftest import db_settings, drop_test_database, postgres_available
from kitaru.server.api.app import create_app
from kitaru.server.database.service import DatabaseService
from kitaru.server.domain.api_key import API_KEY_PREFIX

pytestmark = pytest.mark.asyncio(loop_scope="module")


def _unique(prefix: str) -> str:
    return f"{prefix}-{uuid.uuid4().hex[:10]}"


@pytest_asyncio.fixture(scope="module", loop_scope="module")
async def client() -> AsyncGenerator[httpx.AsyncClient, None]:
    """Provide a module-scoped HTTP client for the app running its full lifespan."""
    # Under the none auth scheme every request runs as the account
    # bootstrapped at startup, which owns all created API keys.
    if not await postgres_available():
        pytest.skip("PostgreSQL is not reachable")
    settings = db_settings(TASK_SWEEP_INTERVAL_SECONDS=0)
    await DatabaseService.create_db(settings)
    try:
        app = create_app(settings)
        async with app.router.lifespan_context(app):
            transport = httpx.ASGITransport(app=app)
            async with httpx.AsyncClient(
                transport=transport, base_url="http://test"
            ) as async_client:
                yield async_client
    finally:
        await drop_test_database(settings)


async def test_api_keys_persist_across_requests(client: httpx.AsyncClient) -> None:
    """Prove the per-request commit through separate requests."""
    response = await client.post("/api/v1/api-keys", json={"name": _unique("ci")})
    assert response.status_code == 201
    created = response.json()
    assert created["key"].startswith(API_KEY_PREFIX)

    response = await client.get(f"/api/v1/api-keys/{created['id']}")
    assert response.status_code == 200
    expected = {field: value for field, value in created.items() if field != "key"}
    assert response.json() == expected

    response = await client.get("/api/v1/api-keys")
    assert response.status_code == 200
    body = response.json()
    assert body["next_cursor"] is None
    assert expected in body["items"]


async def test_duplicate_name_conflict(client: httpx.AsyncClient) -> None:
    """Translate the database constraint into HTTP 409."""
    name = _unique("ci")
    response = await client.post("/api/v1/api-keys", json={"name": name})
    assert response.status_code == 201
    response = await client.post("/api/v1/api-keys", json={"name": name})
    assert response.status_code == 409
    assert response.json() == {"detail": f"API key name '{name}' is already registered"}


async def test_update_persists_across_requests(client: httpx.AsyncClient) -> None:
    """Persist an update across requests."""
    created = (
        await client.post("/api/v1/api-keys", json={"name": _unique("ci")})
    ).json()
    response = await client.patch(
        f"/api/v1/api-keys/{created['id']}", json={"active": False}
    )
    assert response.status_code == 200

    response = await client.get(f"/api/v1/api-keys/{created['id']}")
    assert response.status_code == 200
    body = response.json()
    assert body["active"] is False
    assert body["updated"] > created["updated"]


async def test_rotate_persists_across_requests(client: httpx.AsyncClient) -> None:
    """Persist a rotation across requests."""
    created = (
        await client.post("/api/v1/api-keys", json={"name": _unique("ci")})
    ).json()
    response = await client.post(
        f"/api/v1/api-keys/{created['id']}/rotate", json={"retain_period_minutes": 5}
    )
    assert response.status_code == 200
    rotated = response.json()
    assert rotated["key"] != created["key"]

    response = await client.get(f"/api/v1/api-keys/{created['id']}")
    assert response.status_code == 200
    body = response.json()
    assert body["last_rotated"] == rotated["last_rotated"]


async def test_delete_persists_across_requests(client: httpx.AsyncClient) -> None:
    """Persist a deletion across requests."""
    created = (
        await client.post("/api/v1/api-keys", json={"name": _unique("ci")})
    ).json()
    response = await client.delete(f"/api/v1/api-keys/{created['id']}")
    assert response.status_code == 204

    response = await client.get(f"/api/v1/api-keys/{created['id']}")
    assert response.status_code == 404
