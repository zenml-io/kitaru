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
"""PostgreSQL backfill and downgrade tests for migration 032."""

import uuid

import pytest
from sqlalchemy import text
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine

from conftest import db_settings, drop_test_database, postgres_available
from kitaru.api_models.v1.plugin import PluginVersionState
from kitaru.server.database.migrations.alembic import Alembic
from kitaru.server.database.service import DatabaseService

STATE_REVISION = "032_evaluator_calibration"
PREVIOUS_REVISION = "031_server_workspace_identity"


async def _insert_plugin(session: AsyncSession, kind: str, versions: int) -> uuid.UUID:
    """Store a plugin with numbered versions the way a pre-032 server does."""
    plugin_id = uuid.uuid4()
    await session.execute(
        text(
            "INSERT INTO plugin (id, kind, name, metadata, latest_version, created, "
            "updated) VALUES (:id, :kind, :name, '{}', :latest, now(), now())"
        ),
        {
            "id": plugin_id,
            "kind": kind,
            "name": f"{kind}-{plugin_id}",
            "latest": versions,
        },
    )
    for number in range(1, versions + 1):
        await session.execute(
            text(
                "INSERT INTO plugin_version (id, plugin_id, version, type, "
                "requirement, entrypoint, created, updated) VALUES (:id, "
                ":plugin_id, :version, 'package', 'pkg==1.0', 'm:f', now(), now())"
            ),
            {"id": uuid.uuid4(), "plugin_id": plugin_id, "version": number},
        )
    return plugin_id


async def test_upgrade_backfills_accepted_and_current_then_downgrades() -> None:
    """Accept every existing version, point current at latest, then drop both."""
    if not await postgres_available():
        pytest.skip("PostgreSQL is not reachable")
    settings = db_settings()
    await DatabaseService.create_db(settings)
    engine = create_async_engine(DatabaseService.generate_database_uri(settings))
    try:
        alembic = Alembic(engine)
        await alembic.upgrade(PREVIOUS_REVISION)
        factory = async_sessionmaker(
            bind=engine, class_=AsyncSession, expire_on_commit=False
        )
        async with factory() as session:
            evaluator_id = await _insert_plugin(session, "evaluator", 3)
            importer_id = await _insert_plugin(session, "importer", 1)
            empty_id = await _insert_plugin(session, "analyzer", 0)
            await session.commit()

        await alembic.upgrade(STATE_REVISION)

        async with factory() as session:
            current = dict(
                (
                    await session.execute(
                        text("SELECT id, current_version FROM plugin")
                    )
                ).all()
            )
            states = (
                await session.scalars(text("SELECT DISTINCT state FROM plugin_version"))
            ).all()
        assert current == {evaluator_id: 3, importer_id: 1, empty_id: 0}
        assert states == ["accepted"]

        # A pre-032 server inserting during a rolling upgrade sets neither
        # column: the default accepts the version and the trigger makes it
        # current, also on a plugin that already had versions. A spec-less
        # evaluator insert still gets migration 032's empty inferred spec.
        async with factory() as session:
            legacy_id = await _insert_plugin(session, "evaluator", 1)
            await session.execute(
                text(
                    "INSERT INTO plugin_version (id, plugin_id, version, type, "
                    "requirement, entrypoint, created, updated) VALUES (:id, "
                    ":plugin_id, 4, 'package', 'pkg==4.0', 'm:f', now(), now())"
                ),
                {"id": uuid.uuid4(), "plugin_id": evaluator_id},
            )
            await session.commit()
            row = (
                await session.execute(
                    text(
                        "SELECT p.current_version, v.state, v.spec_origin "
                        "FROM plugin p JOIN plugin_version v ON v.plugin_id = p.id "
                        "WHERE p.id = :id"
                    ),
                    {"id": legacy_id},
                )
            ).one()
            advanced = await session.scalar(
                text("SELECT current_version FROM plugin WHERE id = :id"),
                {"id": evaluator_id},
            )
        assert tuple(row) == (1, "accepted", "inferred")
        assert advanced == 4

        # A draft insert leaves the pointer alone.
        async with factory() as session:
            await session.execute(
                text(
                    "INSERT INTO plugin_version (id, plugin_id, version, type, "
                    "requirement, entrypoint, state, created, updated) VALUES "
                    "(:id, :plugin_id, 5, 'package', 'pkg==5.0', 'm:f', 'writing', "
                    "now(), now())"
                ),
                {"id": uuid.uuid4(), "plugin_id": evaluator_id},
            )
            await session.commit()
            unchanged = await session.scalar(
                text("SELECT current_version FROM plugin WHERE id = :id"),
                {"id": evaluator_id},
            )
        assert unchanged == 4

        # Every lifecycle state the server writes passes the check.
        async with factory() as session:
            for state in PluginVersionState:
                await session.execute(
                    text("UPDATE plugin_version SET state = :state WHERE version = 5"),
                    {"state": state.value},
                )
            await session.rollback()

        async with factory() as session:
            with pytest.raises(IntegrityError, match="ck_plugin_version_state"):
                await session.execute(
                    text("UPDATE plugin_version SET state = 'unknown'")
                )

        await alembic.downgrade(PREVIOUS_REVISION)

        async with factory() as session:
            columns = (
                await session.scalars(
                    text(
                        "SELECT column_name FROM information_schema.columns "
                        "WHERE (table_name = 'plugin' AND column_name = "
                        "'current_version') OR (table_name = 'plugin_version' "
                        "AND column_name = 'state')"
                    )
                )
            ).all()
        assert columns == []
    finally:
        await engine.dispose()
        await drop_test_database(settings)
