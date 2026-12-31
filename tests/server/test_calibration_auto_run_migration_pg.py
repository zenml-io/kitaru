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
"""PostgreSQL upgrade and downgrade tests for migration 037."""

import pytest
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine

from conftest import db_settings, drop_test_database, postgres_available
from kitaru.server.database.migrations.alembic import Alembic
from kitaru.server.database.service import DatabaseService

AUTO_RUN_REVISION = "032_evaluator_calibration"
PREVIOUS_REVISION = "031_server_workspace_identity"
TABLES = ["calibration_auto_run", "calibration_auto_run_round"]


async def _list_tables(factory: async_sessionmaker[AsyncSession]) -> list[str]:
    """List the auto run tables present in the database."""
    async with factory() as session:
        return sorted(
            (
                await session.scalars(
                    text(
                        "SELECT table_name FROM information_schema.tables "
                        "WHERE table_name LIKE 'calibration_auto_run%'"
                    )
                )
            ).all()
        )


async def test_upgrade_creates_the_auto_run_tables_and_downgrade_drops_them() -> None:
    """Create both tables with the partial unique index, then drop them."""
    if not await postgres_available():
        pytest.skip("PostgreSQL is not reachable")
    settings = db_settings()
    await DatabaseService.create_db(settings)
    engine = create_async_engine(DatabaseService.generate_database_uri(settings))
    try:
        alembic = Alembic(engine)
        factory = async_sessionmaker(
            bind=engine, class_=AsyncSession, expire_on_commit=False
        )
        await alembic.upgrade(PREVIOUS_REVISION)
        assert await _list_tables(factory) == []

        await alembic.upgrade(AUTO_RUN_REVISION)
        assert await _list_tables(factory) == TABLES
        async with factory() as session:
            indexes = dict(
                (
                    await session.execute(
                        text(
                            "SELECT indexname, indexdef FROM pg_indexes WHERE "
                            "tablename LIKE 'calibration_auto_run%' ORDER BY indexname"
                        )
                    )
                ).all()
            )
        assert sorted(indexes) == [
            "calibration_auto_run_pkey",
            "calibration_auto_run_round_pkey",
            "ix_calibration_auto_run_connection_id",
            "ix_calibration_auto_run_evaluator_id_id",
            "ix_calibration_auto_run_owner_id",
            "ix_calibration_auto_run_round_evaluator_version_id",
            "ix_calibration_auto_run_round_train_run_id",
            "ix_calibration_auto_run_round_validation_run_id",
            "ix_calibration_auto_run_test_run_id",
            "uq_calibration_auto_run_evaluator_id",
        ]
        active = indexes["uq_calibration_auto_run_evaluator_id"]
        assert "UNIQUE" in active
        assert "'running'" in active and "'paused'" in active

        await alembic.downgrade(PREVIOUS_REVISION)
        assert await _list_tables(factory) == []
        await alembic.upgrade(AUTO_RUN_REVISION)
        assert await _list_tables(factory) == TABLES
    finally:
        await engine.dispose()
        await drop_test_database(settings)
