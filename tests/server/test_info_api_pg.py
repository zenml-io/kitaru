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
"""End-to-end server info tests against PostgreSQL."""

import uuid
from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager
from typing import Any

import httpx
import pytest
import pytest_asyncio
from sqlalchemy import text
from sqlalchemy.ext.asyncio import create_async_engine

from conftest import db_settings, drop_test_database, postgres_available
from kitaru.server.api.app import create_app
from kitaru.server.api.config import APISettings
from kitaru.server.database.service import DatabaseService

pytestmark = pytest.mark.asyncio(loop_scope="module")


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


@asynccontextmanager
async def _start_client_from_template(
    template_name: str, **overrides: Any
) -> AsyncGenerator[httpx.AsyncClient, None]:
    """Run the app lifespan on a fresh clone of the migrated template database."""
    settings = db_settings(
        SKIP_DB_MIGRATION=True,
        TASK_SWEEP_INTERVAL_SECONDS=0,
        **overrides,
    )
    await _clone_template_database(template_name, settings)
    try:
        app = create_app(settings)
        async with app.router.lifespan_context(app):
            transport = httpx.ASGITransport(app=app)
            async with httpx.AsyncClient(
                transport=transport, base_url="http://test"
            ) as client:
                yield client
    finally:
        await drop_test_database(settings)


async def test_info_reports_the_generated_server_id(
    migrated_template_db: str,
) -> None:
    """Report the id the startup bootstrap generated and stored."""
    async with _start_client_from_template(migrated_template_db) as client:
        payload = (await client.get("/api/v1/info")).json()

    assert payload["id"] is not None


async def test_info_reports_the_configured_server_id(
    migrated_template_db: str,
) -> None:
    """Report the configured id once startup stored it."""
    server_id = uuid.uuid4()

    async with _start_client_from_template(
        migrated_template_db, SERVER_ID=server_id
    ) as client:
        payload = (await client.get("/api/v1/info")).json()

    assert payload["id"] == str(server_id)
