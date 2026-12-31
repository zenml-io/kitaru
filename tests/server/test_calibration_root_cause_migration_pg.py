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
"""PostgreSQL upgrade and downgrade tests for migration 036."""

import pytest
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine

from conftest import db_settings, drop_test_database, postgres_available
from kitaru.server.database.migrations.alembic import Alembic
from kitaru.server.database.service import DatabaseService

ROOT_CAUSE_REVISION = "032_evaluator_calibration"
PREVIOUS_REVISION = "031_server_workspace_identity"
TABLES = [
    "calibration_root_cause",
    "calibration_root_cause_assignment",
    "evaluator_version_change",
]
_TABLE_FILTER = (
    "('calibration_root_cause', 'calibration_root_cause_assignment', "
    "'evaluator_version_change')"
)


async def _list_tables(factory: async_sessionmaker[AsyncSession]) -> list[str]:
    """List the root cause tables present in the database."""
    async with factory() as session:
        return sorted(
            (
                await session.scalars(
                    text(
                        "SELECT table_name FROM information_schema.tables "
                        f"WHERE table_name IN {_TABLE_FILTER}"
                    )
                )
            ).all()
        )


async def test_upgrade_creates_the_root_cause_tables_and_downgrade_drops_them() -> None:
    """Create the three root cause tables with their indexes, then drop them."""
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

        await alembic.upgrade(ROOT_CAUSE_REVISION)
        assert await _list_tables(factory) == TABLES
        async with factory() as session:
            indexes = (
                await session.scalars(
                    text(
                        "SELECT indexname FROM pg_indexes "
                        f"WHERE tablename IN {_TABLE_FILTER} ORDER BY indexname"
                    )
                )
            ).all()
        assert indexes == [
            "calibration_root_cause_assignment_pkey",
            "calibration_root_cause_pkey",
            "evaluator_version_change_pkey",
            "ix_calibration_root_cause_assignment_root_cause_id",
            "ix_calibration_root_cause_evaluator_id_id",
            "ix_calibration_root_cause_owner_id",
            "ix_evaluator_version_change_root_cause_id",
            "uq_calibration_root_cause_evaluator_id_title",
        ]

        await alembic.downgrade(PREVIOUS_REVISION)
        assert await _list_tables(factory) == []
        await alembic.upgrade(ROOT_CAUSE_REVISION)
        assert await _list_tables(factory) == TABLES
    finally:
        await engine.dispose()
        await drop_test_database(settings)
