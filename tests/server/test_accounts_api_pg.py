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
"""End-to-end account tests against PostgreSQL."""

import json
import uuid
from collections.abc import AsyncGenerator

import httpx
import pytest
import pytest_asyncio

from conftest import drop_test_database, local_settings, postgres_available
from kitaru.server.api.app import create_app
from kitaru.server.database.service import DatabaseService

pytestmark = pytest.mark.asyncio(loop_scope="module")


def _unique(prefix: str) -> str:
    return f"{prefix}-{uuid.uuid4().hex[:10]}"


@pytest_asyncio.fixture(scope="module", loop_scope="module")
async def client() -> AsyncGenerator[httpx.AsyncClient, None]:
    """Provide a module-scoped HTTP client authenticated as the default account."""
    if not await postgres_available():
        pytest.skip("PostgreSQL is not reachable")
    settings = local_settings(
        use_db=True,
        DEFAULT_ACCOUNT_PASSWORD="secret",
        TASK_SWEEP_INTERVAL_SECONDS=0,
    )
    await DatabaseService.create_db(settings)
    try:
        app = create_app(settings)
        async with app.router.lifespan_context(app):
            transport = httpx.ASGITransport(app=app)
            async with httpx.AsyncClient(
                transport=transport, base_url="http://test"
            ) as async_client:
                response = await async_client.post(
                    "/api/v1/login",
                    data={"username": "default", "password": "secret"},
                )
                assert response.status_code == 200, response.text
                token = response.json()["access_token"]
                async_client.headers["Authorization"] = f"Bearer {token}"
                yield async_client
    finally:
        await drop_test_database(settings)


async def test_accounts_persist_across_requests(client: httpx.AsyncClient) -> None:
    """Prove the per-request commit through separate requests."""
    name = _unique("alice")
    response = await client.post(
        "/api/v1/users",
        json={"name": name, "email": f"{name}@example.com", "password": "secret"},
    )
    assert response.status_code == 201
    created = response.json()

    response = await client.get(f"/api/v1/accounts/{created['id']}")
    assert response.status_code == 200
    assert response.json() == created

    response = await client.get("/api/v1/accounts")
    assert response.status_code == 200
    body = response.json()
    # The lifespan bootstraps the default account before created users, and
    # the default sort is newest-first.
    assert body["next_cursor"] is None
    names = [item["name"] for item in body["items"]]
    assert body["items"][0] == created
    assert names[-1] == "default"


async def test_duplicate_name_conflict(client: httpx.AsyncClient) -> None:
    """Translate the database constraint into HTTP 409."""
    name = _unique("alice")
    response = await client.post("/api/v1/users", json={"name": name})
    assert response.status_code == 201
    response = await client.post("/api/v1/users", json={"name": name})
    assert response.status_code == 409
    assert response.json() == {"detail": f"Account name '{name}' is already registered"}


async def test_update_persists_across_requests(client: httpx.AsyncClient) -> None:
    """Persist a partial update across requests."""
    created = (
        await client.post("/api/v1/users", json={"name": _unique("alice")})
    ).json()
    response = await client.post(f"/api/v1/users/{created['id']}/deactivate")
    assert response.status_code == 200

    response = await client.get(f"/api/v1/accounts/{created['id']}")
    assert response.status_code == 200
    body = response.json()
    assert body["active"] is False
    assert body["updated"] > created["updated"]


async def test_service_account_lifecycle(client: httpx.AsyncClient) -> None:
    """Create, filter, and update a service account against Postgres."""
    name = _unique("svc")
    response = await client.post("/api/v1/service-accounts", json={"name": name})
    assert response.status_code == 201
    created = response.json()
    assert created["is_service_account"] is True
    assert created["active"] is True

    filter_expression = {"field": "is_service_account", "op": "eq", "value": True}
    response = await client.get(
        "/api/v1/accounts", params={"filter": json.dumps(filter_expression)}
    )
    assert response.status_code == 200
    body = response.json()
    assert created in body["items"]
    assert all(item["is_service_account"] is True for item in body["items"])
    assert "default" not in {item["name"] for item in body["items"]}

    response = await client.patch(
        f"/api/v1/service-accounts/{created['id']}", json={"active": False}
    )
    assert response.status_code == 200
    assert response.json()["active"] is False
