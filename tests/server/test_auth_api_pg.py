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
"""End-to-end auth tests against PostgreSQL."""

import uuid
from collections.abc import AsyncGenerator
from dataclasses import dataclass
from typing import Annotated, Any

import httpx
import pytest
import pytest_asyncio
from fastapi import APIRouter, Depends
from sqlalchemy import text
from sqlalchemy.ext.asyncio import create_async_engine

from conftest import (
    db_settings,
    drop_test_database,
    local_settings,
    postgres_available,
)
from kitaru.server.adapters.db.repositories.account_repository import (
    SQLAccountRepository,
)
from kitaru.server.adapters.rest.dependencies import authorize
from kitaru.server.adapters.rest.route import KitaruAPIRoute
from kitaru.server.api.app import create_app
from kitaru.server.api.config import APISettings
from kitaru.server.application.models.auth import AuthContext
from kitaru.server.database.service import DatabaseService

pytestmark = pytest.mark.asyncio(loop_scope="module")

_probe_router = APIRouter(route_class=KitaruAPIRoute)


@_probe_router.get("/api/v1/__test__/boom")
async def _boom(actor: Annotated[AuthContext, Depends(authorize)]) -> None:
    """Raise after authentication to verify side-effect persistence."""
    _ = actor
    raise RuntimeError("handler failure after authentication")


@dataclass(frozen=True)
class AuthServer:
    """Running FastAPI client and cached default-account auth headers."""

    client: httpx.AsyncClient
    user_headers: dict[str, str]


def _unique(prefix: str) -> str:
    return f"{prefix}-{uuid.uuid4().hex[:10]}"


def pg_settings(**overrides: Any) -> APISettings:
    """Build API settings for the local auth scheme on the test database.

    Args:
        **overrides: Additional settings overrides.

    Returns:
        Settings for local authentication.
    """
    return local_settings(
        use_db=True,
        DEFAULT_ACCOUNT_PASSWORD="secret",
        TASK_SWEEP_INTERVAL_SECONDS=0,
        **overrides,
    )


async def _clone_template_database(
    template_name: str, target_settings: APISettings
) -> None:
    """Create a database copied from an already-migrated template database."""
    database_name = DatabaseService.application_database_name(target_settings)
    admin_engine = create_async_engine(
        DatabaseService.generate_database_uri(target_settings, use_default_db=True)
    )
    try:
        async with admin_engine.execution_options(
            isolation_level="AUTOCOMMIT"
        ).begin() as connection:
            await connection.execute(
                text(f'CREATE DATABASE "{database_name}" TEMPLATE "{template_name}"')
            )
    finally:
        await admin_engine.dispose()


@pytest_asyncio.fixture(scope="module", loop_scope="module")
async def migrated_template_db() -> AsyncGenerator[str, None]:
    """Create and migrate one empty PostgreSQL template database for the module."""
    if not await postgres_available():
        pytest.skip("PostgreSQL is not reachable")
    template_settings = db_settings()
    await DatabaseService.create_db(template_settings)
    try:
        database = DatabaseService(template_settings)
        try:
            await database.create_db_and_tables()
        finally:
            # PostgreSQL requires zero open connections to copy a template database.
            await database.cleanup()
        yield DatabaseService.application_database_name(template_settings)
    finally:
        await drop_test_database(template_settings)


@pytest_asyncio.fixture(scope="module", loop_scope="module")
async def auth_server(migrated_template_db: str) -> AsyncGenerator[AuthServer, None]:
    """Boot one app lifespan from the migrated template and cache a JWT header."""
    settings = pg_settings(SKIP_DB_MIGRATION=True)
    await _clone_template_database(migrated_template_db, settings)
    try:
        app = create_app(settings)
        app.include_router(_probe_router)
        async with app.router.lifespan_context(app):
            transport = httpx.ASGITransport(app=app)
            async with httpx.AsyncClient(
                transport=transport, base_url="http://test"
            ) as client:
                response = await client.post(
                    "/api/v1/login",
                    data={"username": "default", "password": "secret"},
                )
                assert response.status_code == 200, response.text
                user_headers = {
                    "Authorization": f"Bearer {response.json()['access_token']}"
                }
                yield AuthServer(client=client, user_headers=user_headers)
    finally:
        await drop_test_database(settings)


async def test_login_and_api_key_flow(auth_server: AuthServer) -> None:
    """Log in as the default account and authenticate with an API key."""
    client = auth_server.client
    response = await client.get("/api/v1/api-keys")
    assert response.status_code == 401

    response = await client.post(
        "/api/v1/login", data={"username": "default", "password": "secret"}
    )
    assert response.status_code == 200
    user_headers = {"Authorization": f"Bearer {response.json()['access_token']}"}

    response = await client.post(
        "/api/v1/api-keys", json={"name": _unique("ci")}, headers=user_headers
    )
    assert response.status_code == 201
    created = response.json()
    key = created["key"]

    # The raw API key works directly as a bearer token and records its use.
    key_headers = {"Authorization": f"Bearer {key}"}
    response = await client.get("/api/v1/api-keys", headers=key_headers)
    assert response.status_code == 200
    listed = next(
        item for item in response.json()["items"] if item["id"] == created["id"]
    )
    assert listed["last_used"] is not None

    # Revoking the key invalidates it immediately.
    response = await client.patch(
        f"/api/v1/api-keys/{created['id']}",
        json={"active": False},
        headers=user_headers,
    )
    assert response.status_code == 200

    response = await client.get("/api/v1/api-keys", headers=key_headers)
    assert response.status_code == 401


async def test_login_wrong_password(auth_server: AuthServer) -> None:
    """Observe HTTP 401 for a wrong default account password."""
    response = await auth_server.client.post(
        "/api/v1/login", data={"username": "default", "password": "wrong"}
    )
    assert response.status_code == 401
    assert response.json() == {"detail": "Invalid username or password."}


async def test_default_account_bootstrap_idempotent() -> None:
    """Bootstrap the same default account across two migration-enabled lifespans."""
    if not await postgres_available():
        pytest.skip("PostgreSQL is not reachable")
    settings = pg_settings()
    await DatabaseService.create_db(settings)

    account_ids = []
    try:
        for _ in range(2):
            app = create_app(settings)
            async with app.router.lifespan_context(app):
                database: DatabaseService = app.state.database
                async for session in database.get_async_session():
                    repository = SQLAccountRepository(session)
                    account = await repository.get_by_name(
                        settings.DEFAULT_ACCOUNT_NAME
                    )
                    account_ids.append(account.id)
    finally:
        await drop_test_database(settings)
    assert account_ids[0] == account_ids[1]


async def test_failed_request_still_records_api_key_last_used(
    auth_server: AuthServer,
) -> None:
    """A handler failure after authentication keeps the last_used update."""
    client = auth_server.client
    user_headers = auth_server.user_headers

    created = (
        await client.post(
            "/api/v1/api-keys", json={"name": _unique("boom")}, headers=user_headers
        )
    ).json()
    key_headers = {"Authorization": f"Bearer {created['key']}"}

    with pytest.raises(RuntimeError, match="handler failure"):
        await client.get("/api/v1/__test__/boom", headers=key_headers)

    response = await client.get(
        f"/api/v1/api-keys/{created['id']}", headers=user_headers
    )
    assert response.json()["last_used"] is not None
