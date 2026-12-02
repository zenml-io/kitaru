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
"""Tests for the server settings repository."""

import uuid
from datetime import UTC, datetime, timedelta

import pytest

from conftest import pg_session, postgres_available
from kitaru.server.adapters.db.repositories.server_settings_repository import (
    SQLServerSettingsRepository,
)
from kitaru.server.api.bootstrap import ensure_server_id
from kitaru.server.application.models.workspace_identity import WorkspaceIdentity


async def test_ensure_server_id_stores_the_first_id() -> None:
    """Store the offered id when the table is empty."""
    if not await postgres_available():
        pytest.skip("PostgreSQL is not reachable")

    server_id = uuid.uuid4()
    async with pg_session() as session:
        repository = SQLServerSettingsRepository(session)
        assert await repository.ensure_server_id(server_id) == server_id


async def test_ensure_server_id_keeps_the_stored_id() -> None:
    """Return the stored id instead of a later offered one."""
    if not await postgres_available():
        pytest.skip("PostgreSQL is not reachable")

    server_id = uuid.uuid4()
    async with pg_session() as session:
        repository = SQLServerSettingsRepository(session)
        await repository.ensure_server_id(server_id)
        await session.commit()
        assert await repository.ensure_server_id(uuid.uuid4()) == server_id


async def test_ensure_server_id_generates_without_a_configured_id() -> None:
    """Generate an id at bootstrap when none is configured and keep it after."""
    if not await postgres_available():
        pytest.skip("PostgreSQL is not reachable")

    async with pg_session() as session:
        repository = SQLServerSettingsRepository(session)
        server_id = await ensure_server_id(repository, None)
        await session.commit()
        assert await ensure_server_id(repository, None) == server_id


async def test_record_user_activity_never_moves_the_stored_time_backward() -> None:
    """Keep the latest of the recorded times regardless of write order."""
    if not await postgres_available():
        pytest.skip("PostgreSQL is not reachable")

    later = datetime(2026, 1, 1, 12, tzinfo=UTC)
    async with pg_session() as session:
        repository = SQLServerSettingsRepository(session)
        await repository.ensure_server_id(uuid.uuid4())
        assert await repository.get_last_user_activity() is None

        await repository.record_user_activity(later)
        await repository.record_user_activity(later - timedelta(hours=1))
        assert await repository.get_last_user_activity() == later

        await repository.record_user_activity(later + timedelta(hours=1))
        assert await repository.get_last_user_activity() == later + timedelta(hours=1)


async def test_workspace_identity_round_trips() -> None:
    """Store the workspace identity on the single row and read it back."""
    if not await postgres_available():
        pytest.skip("PostgreSQL is not reachable")

    identity = WorkspaceIdentity(
        organization_id=uuid.uuid4(), organization_name="acme", workspace_name="ml"
    )
    async with pg_session() as session:
        repository = SQLServerSettingsRepository(session)
        await repository.ensure_server_id(uuid.uuid4())
        assert await repository.get_workspace_identity() is None

        await repository.update_workspace_identity(identity)
        assert await repository.get_workspace_identity() == identity
