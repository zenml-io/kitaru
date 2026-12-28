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
"""End-to-end importer tests against PostgreSQL."""

import uuid
from collections.abc import AsyncGenerator

import httpx
import pytest
import pytest_asyncio

from conftest import db_settings, drop_test_database, postgres_available
from kitaru.server.api.app import create_app
from kitaru.server.database.service import DatabaseService

pytestmark = pytest.mark.asyncio(loop_scope="module")


@pytest_asyncio.fixture(scope="module", loop_scope="module")
async def client() -> AsyncGenerator[httpx.AsyncClient, None]:
    """Boot the FastAPI lifespan once on a dedicated PostgreSQL database."""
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
            ) as http_client:
                yield http_client
    finally:
        await drop_test_database(settings)


def _unique(prefix: str) -> str:
    return f"{prefix}-{uuid.uuid4().hex[:10]}"


async def test_importers_persist_across_requests(client: httpx.AsyncClient) -> None:
    """Prove the per-request commit through separate requests."""
    response = await client.post(
        "/api/v1/importers",
        json={"name": _unique("langfuse-import"), "provider": "langfuse"},
    )
    assert response.status_code == 201
    created = response.json()

    response = await client.get(f"/api/v1/importers/{created['id']}")
    assert response.status_code == 200
    assert response.json() == created


async def test_duplicate_name_conflict(client: httpx.AsyncClient) -> None:
    """Translate the database constraint into HTTP 409."""
    name = _unique("langfuse-import")
    response = await client.post("/api/v1/importers", json={"name": name})
    assert response.status_code == 201
    response = await client.post("/api/v1/importers", json={"name": name})
    assert response.status_code == 409


async def test_evaluator_and_importer_share_a_name(client: httpx.AsyncClient) -> None:
    """Let an evaluator and an importer register the same name."""
    name = _unique("shared")
    response = await client.post("/api/v1/importers", json={"name": name})
    assert response.status_code == 201
    response = await client.post("/api/v1/evaluators", json={"name": name})
    assert response.status_code == 201


async def test_version_numbering_persists_across_requests(
    client: httpx.AsyncClient,
) -> None:
    """Bump the version number in a real UPDATE ... RETURNING transaction."""
    created = (
        await client.post(
            "/api/v1/importers", json={"name": _unique("langfuse-import")}
        )
    ).json()
    body = {
        "source": {
            "type": "package",
            "requirement": "kitaru-importer==1.0.0",
            "entrypoint": "pkg:run",
        }
    }
    first = await client.post(f"/api/v1/importers/{created['id']}/versions", json=body)
    second = await client.post(f"/api/v1/importers/{created['id']}/versions", json=body)
    assert first.json()["version"] == 1
    assert second.json()["version"] == 2
