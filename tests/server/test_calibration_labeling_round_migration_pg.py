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
"""PostgreSQL upgrade and downgrade tests for migration 038."""

import pytest
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine

from conftest import db_settings, drop_test_database, postgres_available
from kitaru.server.database.migrations.alembic import Alembic
from kitaru.server.database.service import DatabaseService

LABELING_ROUND_REVISION = "038_calibration_labeling_round"
PREVIOUS_REVISION = "037_calibration_auto_run"


async def _list_indexes(factory: async_sessionmaker[AsyncSession]) -> dict[str, str]:
    """List the labeling round table's indexes with their definitions."""
    async with factory() as session:
        return dict(
            (
                await session.execute(
                    text(
                        "SELECT indexname, indexdef FROM pg_indexes WHERE "
                        "tablename = 'calibration_labeling_round' ORDER BY indexname"
                    )
                )
            ).all()
        )


async def test_upgrade_creates_the_round_table_and_downgrade_drops_it() -> None:
    """Create the table with its partial unique index, then drop it."""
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
        assert await _list_indexes(factory) == {}

        await alembic.upgrade(LABELING_ROUND_REVISION)
        indexes = await _list_indexes(factory)
        assert sorted(indexes) == [
            "calibration_labeling_round_pkey",
            "ix_calibration_labeling_round_evaluator_id_id",
            "ix_calibration_labeling_round_owner_id",
            "uq_calibration_labeling_round_evaluator_id",
        ]
        running = indexes["uq_calibration_labeling_round_evaluator_id"]
        assert "UNIQUE" in running
        assert "'running'" in running

        await alembic.downgrade(PREVIOUS_REVISION)
        assert await _list_indexes(factory) == {}
        await alembic.upgrade(LABELING_ROUND_REVISION)
        assert len(await _list_indexes(factory)) == 4
    finally:
        await engine.dispose()
        await drop_test_database(settings)
