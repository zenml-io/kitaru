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
"""Tests for the API key routes."""

import json
import uuid
from collections.abc import AsyncGenerator

import httpx
import pytest

from kitaru.server.adapters.rest.dependencies import (
    authorize,
    get_api_key_service,
)
from kitaru.server.api.app import create_app
from kitaru.server.api.config import APISettings
from kitaru.server.application.models.auth import AuthContext
from kitaru.server.application.services.api_key_service import ApiKeyService
from kitaru.server.domain.account import Account
from kitaru.server.domain.api_key import API_KEY_PREFIX
from kitaru_test_support import (
    FakeApiKeyRepository,
    override_idempotency,
)

ACCOUNT = Account(id=uuid.uuid4(), name="ann")


@pytest.fixture
def repository() -> FakeApiKeyRepository:
    """Provide the fake API key repository backing the app."""
    return FakeApiKeyRepository()


@pytest.fixture
async def client(
    repository: FakeApiKeyRepository,
) -> AsyncGenerator[httpx.AsyncClient, None]:
    """Provide an HTTP client for the app with a fake-backed API key service."""
    app = create_app(
        APISettings(
            DB_HOST="localhost",
            SECRET_ENCRYPTION_KEY="test-encryption-key",
            JWT_SIGNING_KEY="test-signing-key-0123456789abcdef",
        )
    )
    service = ApiKeyService(repository=repository)
    app.dependency_overrides[get_api_key_service] = lambda: service
    app.dependency_overrides[authorize] = lambda: AuthContext(account=ACCOUNT)
    override_idempotency(app, ACCOUNT)
    transport = httpx.ASGITransport(app=app)
    async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
        yield client


async def test_create_api_key(client: httpx.AsyncClient) -> None:
    """Create an API key and observe HTTP 201 with the plaintext key."""
    response = await client.post("/api/v1/api-keys", json={"name": "ci"})
    assert response.status_code == 201
    body = response.json()
    assert body["name"] == "ci"
    assert body["owner_id"] == str(ACCOUNT.id)
    assert body["active"] is True
    assert body["key"].startswith(API_KEY_PREFIX)
    assert body["last_used"] is None
    assert body["last_rotated"] is None
    assert body["created"] is not None
    assert body["updated"] is not None
    assert uuid.UUID(body["id"])


async def test_create_api_key_response_has_no_hash(client: httpx.AsyncClient) -> None:
    """Never expose the key hash in the response."""
    response = await client.post("/api/v1/api-keys", json={"name": "ci"})
    assert response.status_code == 201
    assert set(response.json()) == {
        "id",
        "owner_id",
        "name",
        "active",
        "key",
        "last_used",
        "last_rotated",
        "created",
        "updated",
    }


async def test_create_api_key_duplicate_name(client: httpx.AsyncClient) -> None:
    """Observe HTTP 409 for a duplicate API key name."""
    response = await client.post("/api/v1/api-keys", json={"name": "ci"})
    assert response.status_code == 201
    response = await client.post("/api/v1/api-keys", json={"name": "ci"})
    assert response.status_code == 409
    assert response.json() == {"detail": "API key name 'ci' is already registered"}


async def test_create_api_key_invalid_name(client: httpx.AsyncClient) -> None:
    """Observe HTTP 422 for an invalid API key name."""
    response = await client.post("/api/v1/api-keys", json={"name": "in valid"})
    assert response.status_code == 422


async def test_list_api_keys(client: httpx.AsyncClient) -> None:
    """List API keys newest-first with filters."""
    for name in ["ci", "deploy", "local"]:
        response = await client.post("/api/v1/api-keys", json={"name": name})
        assert response.status_code == 201

    response = await client.get("/api/v1/api-keys")
    assert response.status_code == 200
    body = response.json()
    assert body["next_cursor"] is None
    assert [item["name"] for item in body["items"]] == ["local", "deploy", "ci"]
    assert all("key" not in item for item in body["items"])

    filter_expression = {"field": "name", "op": "eq", "value": "deploy"}
    response = await client.get(
        "/api/v1/api-keys", params={"filter": json.dumps(filter_expression)}
    )
    assert response.status_code == 200
    body = response.json()
    assert body["next_cursor"] is None
    assert body["items"][0]["name"] == "deploy"


async def test_list_api_keys_walks_pages_with_cursor(
    client: httpx.AsyncClient,
) -> None:
    """Walk every page of API keys via next_cursor."""
    for name in ["ci", "deploy", "local"]:
        response = await client.post("/api/v1/api-keys", json={"name": name})
        assert response.status_code == 201

    collected: list[str] = []
    params: dict[str, str] = {"size": "2"}
    while True:
        response = await client.get("/api/v1/api-keys", params=params)
        assert response.status_code == 200
        body = response.json()
        collected.extend(item["name"] for item in body["items"])
        if body["next_cursor"] is None:
            break
        params = {"size": "2", "cursor": body["next_cursor"]}

    assert collected == ["local", "deploy", "ci"]


async def test_list_api_keys_invalid_pagination(client: httpx.AsyncClient) -> None:
    """Observe HTTP 422 for out-of-bounds pagination parameters."""
    response = await client.get("/api/v1/api-keys", params={"size": 0})
    assert response.status_code == 422
    response = await client.get("/api/v1/api-keys", params={"size": 1001})
    assert response.status_code == 422


async def test_list_api_keys_invalid_cursor(client: httpx.AsyncClient) -> None:
    """Observe HTTP 422 for a cursor string that fails to decode."""
    response = await client.get("/api/v1/api-keys", params={"cursor": "not-a-cursor"})
    assert response.status_code == 422


async def test_list_api_keys_unknown_query_param(client: httpx.AsyncClient) -> None:
    """Observe HTTP 422 for an unknown query parameter."""
    response = await client.get("/api/v1/api-keys", params={"bogus": "x"})
    assert response.status_code == 422


async def test_get_api_key(client: httpx.AsyncClient) -> None:
    """Get an API key by id without the plaintext key."""
    created = (await client.post("/api/v1/api-keys", json={"name": "ci"})).json()
    response = await client.get(f"/api/v1/api-keys/{created['id']}")
    assert response.status_code == 200
    expected = {field: value for field, value in created.items() if field != "key"}
    assert response.json() == expected


async def test_get_api_key_not_found(client: httpx.AsyncClient) -> None:
    """Observe HTTP 404 for an unknown API key id."""
    missing_id = uuid.uuid4()
    response = await client.get(f"/api/v1/api-keys/{missing_id}")
    assert response.status_code == 404
    assert response.json() == {"detail": f"API key {missing_id} was not found"}


async def test_update_api_key(client: httpx.AsyncClient) -> None:
    """Update an API key."""
    created = (await client.post("/api/v1/api-keys", json={"name": "ci"})).json()
    response = await client.patch(
        f"/api/v1/api-keys/{created['id']}", json={"active": False}
    )
    assert response.status_code == 200
    body = response.json()
    assert body["active"] is False
    assert body["name"] == "ci"
    assert "key" not in body


async def test_update_api_key_not_found(client: httpx.AsyncClient) -> None:
    """Observe HTTP 404 for an unknown API key id."""
    response = await client.patch(
        f"/api/v1/api-keys/{uuid.uuid4()}", json={"active": False}
    )
    assert response.status_code == 404


async def test_rotate_api_key(client: httpx.AsyncClient) -> None:
    """Rotate an API key and observe the issued response shape."""
    created = (await client.post("/api/v1/api-keys", json={"name": "ci"})).json()
    response = await client.post(
        f"/api/v1/api-keys/{created['id']}/rotate", json={"retain_period_minutes": 5}
    )
    assert response.status_code == 200
    body = response.json()
    assert set(body) == {
        "id",
        "owner_id",
        "name",
        "active",
        "key",
        "last_used",
        "last_rotated",
        "created",
        "updated",
    }
    assert body["id"] == created["id"]
    assert body["key"].startswith(API_KEY_PREFIX)
    assert body["key"] != created["key"]
    assert body["last_rotated"] is not None


async def test_rotate_api_key_default_retain_period(
    client: httpx.AsyncClient, repository: FakeApiKeyRepository
) -> None:
    """Default retain_period_minutes to zero for an empty rotate body."""
    created = (await client.post("/api/v1/api-keys", json={"name": "ci"})).json()
    response = await client.post(f"/api/v1/api-keys/{created['id']}/rotate", json={})
    assert response.status_code == 200
    stored = await repository.get(uuid.UUID(created["id"]))
    assert stored.retain_period_minutes == 0
    assert stored.last_rotated is not None
    assert not stored.is_previous_key_valid(stored.last_rotated)


async def test_rotate_api_key_not_found(client: httpx.AsyncClient) -> None:
    """Observe HTTP 404 for an unknown API key id."""
    response = await client.post(
        f"/api/v1/api-keys/{uuid.uuid4()}/rotate", json={"retain_period_minutes": 5}
    )
    assert response.status_code == 404


async def test_rotate_api_key_negative_retain_period(client: httpx.AsyncClient) -> None:
    """Observe HTTP 422 for a negative retain_period_minutes."""
    created = (await client.post("/api/v1/api-keys", json={"name": "ci"})).json()
    response = await client.post(
        f"/api/v1/api-keys/{created['id']}/rotate", json={"retain_period_minutes": -1}
    )
    assert response.status_code == 422


async def test_delete_api_key(client: httpx.AsyncClient) -> None:
    """Delete an API key and observe HTTP 204."""
    created = (await client.post("/api/v1/api-keys", json={"name": "ci"})).json()
    response = await client.delete(f"/api/v1/api-keys/{created['id']}")
    assert response.status_code == 204
    response = await client.get(f"/api/v1/api-keys/{created['id']}")
    assert response.status_code == 404


async def test_delete_api_key_not_found(client: httpx.AsyncClient) -> None:
    """Observe HTTP 404 for an unknown API key id."""
    response = await client.delete(f"/api/v1/api-keys/{uuid.uuid4()}")
    assert response.status_code == 404
