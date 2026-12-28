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
"""End-to-end default plugin registration tests against PostgreSQL."""

from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager

import httpx
import pytest
import pytest_asyncio
from sqlalchemy import text
from sqlalchemy.ext.asyncio import create_async_engine

from conftest import db_settings, drop_test_database, postgres_available
from kitaru.server.api import bootstrap
from kitaru.server.api.app import create_app
from kitaru.server.api.bootstrap import DefaultPluginDefinition
from kitaru.server.database.service import DatabaseService
from kitaru.server.domain.names import RESERVED_NAMESPACE
from kitaru.server.domain.plugin import PluginKind

pytestmark = pytest.mark.asyncio(loop_scope="module")


@pytest_asyncio.fixture(scope="module", loop_scope="module")
async def migrated_template_db() -> AsyncGenerator[str, None]:
    """Create one migrated PostgreSQL template database with no registered plugins."""
    if not await postgres_available():
        pytest.skip("PostgreSQL is not reachable")
    template_settings = db_settings(TASK_SWEEP_INTERVAL_SECONDS=0)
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


@asynccontextmanager
async def _cloned_lifespan_client(
    template_db: str,
) -> AsyncGenerator[httpx.AsyncClient, None]:
    """Boot the FastAPI lifespan on a fast copy of the migrated template database."""
    settings = db_settings(SKIP_DB_MIGRATION=True, TASK_SWEEP_INTERVAL_SECONDS=0)
    database_name = DatabaseService.application_database_name(settings)
    admin_engine = create_async_engine(
        DatabaseService.generate_database_uri(settings, use_default_db=True)
    )
    try:
        async with admin_engine.execution_options(
            isolation_level="AUTOCOMMIT"
        ).begin() as connection:
            await connection.execute(
                text(f'CREATE DATABASE "{database_name}" TEMPLATE "{template_db}"')
            )
    finally:
        await admin_engine.dispose()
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


@pytest_asyncio.fixture(scope="module", loop_scope="module")
async def default_client(
    migrated_template_db: str,
) -> AsyncGenerator[httpx.AsyncClient, None]:
    """Provide a shared client booted with the real default plugin catalog."""
    async with _cloned_lifespan_client(migrated_template_db) as http_client:
        yield http_client


async def test_default_plugins_are_registered_at_startup(
    migrated_template_db: str,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """List a catalog-declared default plugin with a null owner after startup."""
    definition = DefaultPluginDefinition(
        kind=PluginKind.EVALUATOR,
        name=f"{RESERVED_NAMESPACE}/evaluator",
        description="Test evaluator.",
        provider=None,
        entrypoint="package.evaluator:evaluate",
        requirement="kitaru-evaluator==1.0.0",
        display_version="1.0.0",
    )
    monkeypatch.setattr(bootstrap, "DEFAULT_PLUGIN_DEFINITIONS", (definition,))

    async with _cloned_lifespan_client(migrated_template_db) as client:
        evaluators = (await client.get("/api/v1/evaluators")).json()["items"]

    matches = [item for item in evaluators if item["name"] == definition.name]
    assert len(matches) == 1
    assert matches[0]["owner_id"] is None


@pytest.mark.parametrize(
    "name", ["kitaru/post-import-insights", "kitaru/openai-post-import-insights"]
)
async def test_builtin_analyzer_cannot_be_replaced_or_deleted(
    default_client: httpx.AsyncClient, name: str
) -> None:
    """Keep the analyzer executed by hosted workers controlled by the server."""
    analyzers = (await default_client.get("/api/v1/analyzers")).json()["items"]
    analyzer = next(item for item in analyzers if item["name"] == name)
    path = f"/api/v1/analyzers/{analyzer['id']}"
    original = (await default_client.get(f"{path}/versions/1")).json()
    replaced = await default_client.post(
        f"{path}/versions",
        json={
            "source": {
                "type": "package",
                "requirement": "other-code==1.0.0",
                "entrypoint": "other_code:run",
            }
        },
    )
    assert replaced.status_code == 403
    assert (await default_client.delete(path)).status_code == 403
    assert (await default_client.get(f"{path}/versions/1")).json() == original
