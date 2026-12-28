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

import pytest
import pytest_asyncio

from conftest import cloned_lifespan_app, db_settings, migrated_database_template

pytestmark = pytest.mark.asyncio(loop_scope="module")


@pytest_asyncio.fixture(scope="module", loop_scope="module")
async def migrated_template_db() -> AsyncGenerator[str, None]:
    """Create and migrate one empty PostgreSQL template database for the module."""
    async with migrated_database_template() as template_name:
        yield template_name


async def test_info_reports_the_generated_server_id(
    migrated_template_db: str,
) -> None:
    """Report the id the startup bootstrap generated and stored."""
    async with cloned_lifespan_app(
        migrated_template_db, db_settings(TASK_SWEEP_INTERVAL_SECONDS=0)
    ) as (_, client):
        payload = (await client.get("/api/v1/info")).json()

    assert payload["id"] is not None


async def test_info_reports_the_configured_server_id(
    migrated_template_db: str,
) -> None:
    """Report the configured id once startup stored it."""
    server_id = uuid.uuid4()

    async with cloned_lifespan_app(
        migrated_template_db,
        db_settings(TASK_SWEEP_INTERVAL_SECONDS=0, SERVER_ID=server_id),
    ) as (_, client):
        payload = (await client.get("/api/v1/info")).json()

    assert payload["id"] == str(server_id)
