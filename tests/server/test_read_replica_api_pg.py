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
"""End-to-end read-replica auth tests against PostgreSQL."""

import uuid
from collections.abc import AsyncGenerator
from dataclasses import dataclass
from typing import Annotated

import httpx
import pytest
import pytest_asyncio
from fastapi import APIRouter, Depends, FastAPI
from sqlalchemy.exc import DBAPIError
from sqlalchemy.sql import text

from conftest import drop_test_database, local_settings, postgres_available
from kitaru.server.adapters.rest.dependencies import authorize
from kitaru.server.adapters.rest.route import KitaruAPIRoute, read_only
from kitaru.server.api.app import create_app
from kitaru.server.api.config import APISettings
from kitaru.server.application.models.auth import AuthContext
from kitaru.server.database.service import DatabaseService

pytestmark = pytest.mark.asyncio(loop_scope="module")

# Probe routes standing in for a real read-only endpoint. No production route
# is marked read_only yet, so these exercise the auth path the same way a
# real one would, under the reserved "api" prefix so bundled UI serving never
# shadows them.
_probe_router = APIRouter(route_class=KitaruAPIRoute)


@dataclass(frozen=True)
class ReadReplicaServer:
    """Running FastAPI app, client, and cached default-account auth headers."""

    app: FastAPI
    client: httpx.AsyncClient
    user_headers: dict[str, str]


def _unique(prefix: str) -> str:
    return f"{prefix}-{uuid.uuid4().hex[:10]}"


async def _probe_response(actor: AuthContext) -> dict[str, str]:
    """Return the probe's fixed status body for an authenticated actor.

    Args:
        actor: Resolved auth context.

    Returns:
        A fixed status body.
    """
    return {"status": "ok"}


@_probe_router.get("/api/v1/__test__/normal")
async def _normal_probe(
    actor: Annotated[AuthContext, Depends(authorize)],
) -> dict[str, str]:
    """Authenticate a request on a normal route without touching data.

    Args:
        actor: Resolved auth context.

    Returns:
        A fixed status body.
    """
    return await _probe_response(actor)


@_probe_router.get("/api/v1/__test__/read-only")
@read_only
async def _read_only_probe(
    actor: Annotated[AuthContext, Depends(authorize)],
) -> dict[str, str]:
    """Authenticate a request on a read-only route without touching data.

    Args:
        actor: Resolved auth context.

    Returns:
        A fixed status body.
    """
    return await _probe_response(actor)


def _read_replica_settings() -> APISettings:
    """Build settings for local auth with a read replica on the same database.

    Returns:
        Settings whose read engine is a distinct engine object connected to
        the same test database as the primary engine.
    """
    settings = local_settings(
        use_db=True,
        DEFAULT_ACCOUNT_PASSWORD="secret",
        TASK_SWEEP_INTERVAL_SECONDS=0,
    )
    return settings.model_copy(update={"DB_READ_HOST": settings.DB_HOST})


@pytest_asyncio.fixture(scope="module", loop_scope="module")
async def server() -> AsyncGenerator[ReadReplicaServer, None]:
    """Boot the read-replica app once with probe routes and a cached JWT."""
    if not await postgres_available():
        pytest.skip("PostgreSQL is not reachable")
    settings = _read_replica_settings()
    await DatabaseService.create_db(settings)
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
                yield ReadReplicaServer(
                    app=app, client=client, user_headers=user_headers
                )
    finally:
        await drop_test_database(settings)


async def test_read_engine_rejects_writes_at_the_database(
    server: ReadReplicaServer,
) -> None:
    """The read engine's read-only execution option rejects writes."""
    database: DatabaseService = server.app.state.database
    assert database.read_engine is not database.engine
    async with database.read_engine.begin() as connection:
        with pytest.raises(DBAPIError, match="read-only transaction"):
            await connection.execute(text("CREATE TABLE _read_only_probe (id int)"))


@pytest.mark.parametrize(
    "path", ["/api/v1/__test__/read-only", "/api/v1/__test__/normal"]
)
async def test_probe_route_persists_the_throttled_api_key_last_used(
    server: ReadReplicaServer, path: str
) -> None:
    """An API key request on either probe route still records last_used.

    On the read-only route the write goes through the writer auth session,
    not the read-bound request session, so the pending-writes guard never
    sees it and the request succeeds.
    """
    client = server.client
    user_headers = server.user_headers
    created = (
        await client.post(
            "/api/v1/api-keys",
            json={"name": _unique("probe")},
            headers=user_headers,
        )
    ).json()
    key_headers = {"Authorization": f"Bearer {created['key']}"}

    response = await client.get(path, headers=key_headers)
    assert response.status_code == 200

    response = await client.get(
        f"/api/v1/api-keys/{created['id']}", headers=user_headers
    )
    assert response.json()["last_used"] is not None
