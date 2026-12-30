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
#  WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
#  See the License for the specific language governing permissions and
#  limitations under the License.
"""Every reversible migration survives an upgrade, downgrade, upgrade cycle."""

import asyncio

import pytest
from sqlalchemy.ext.asyncio import create_async_engine

from conftest import db_settings, drop_test_database, postgres_available
from kitaru.server.database.migrations.alembic import Alembic
from kitaru.server.database.service import DatabaseService

# These revisions refuse to downgrade on purpose because the older schema
# cannot hold the data they allow.
IRREVERSIBLE_REVISIONS = {"006_deletion_rules", "010_evaluation_provenance"}


async def test_each_revision_downgrades_and_upgrades_again() -> None:
    """Step up one revision at a time, reversing and reapplying each step."""
    if not await postgres_available():
        pytest.skip("PostgreSQL is not reachable")
    settings = db_settings()
    await DatabaseService.create_db(settings)
    engine = create_async_engine(DatabaseService.generate_database_uri(settings))
    try:
        alembic = Alembic(engine)
        revisions = list(reversed(list(alembic.script_directory.walk_revisions())))
        for revision in revisions:
            await alembic.upgrade(revision.revision)
            if revision.revision in IRREVERSIBLE_REVISIONS:
                with pytest.raises(RuntimeError, match="cannot be downgraded"):
                    await alembic.downgrade(str(revision.down_revision))
                continue
            await alembic.downgrade(str(revision.down_revision or "base"))
            expected = [revision.down_revision] if revision.down_revision else []
            assert await alembic.current_revisions() == expected
            await alembic.upgrade(revision.revision)
            assert await alembic.current_revisions() == [revision.revision]

        assert revisions[-1].revision == alembic.script_directory.get_current_head()
    finally:
        await engine.dispose()
        await drop_test_database(settings)


async def test_migrate_database_rejects_non_empty_unstamped_database() -> None:
    """Fail loudly rather than returning silently on a non-empty unstamped DB."""
    if not await postgres_available():
        pytest.skip("PostgreSQL is not reachable")
    settings = db_settings()
    await DatabaseService.create_db(settings)
    engine = create_async_engine(DatabaseService.generate_database_uri(settings))
    try:
        alembic = Alembic(engine)
        async with engine.begin() as conn:
            await conn.run_sync(alembic.metadata.create_all)
        with pytest.raises(RuntimeError, match="no Alembic revision stamp"):
            await alembic.migrate_database()
    finally:
        await engine.dispose()
        await drop_test_database(settings)


async def test_migrate_database_bootstraps_and_stamps_empty_database() -> None:
    """Create tables and stamp head revision on an empty database."""
    if not await postgres_available():
        pytest.skip("PostgreSQL is not reachable")
    settings = db_settings()
    await DatabaseService.create_db(settings)
    engine = create_async_engine(DatabaseService.generate_database_uri(settings))
    try:
        alembic = Alembic(engine)
        await alembic.migrate_database()
        assert await alembic.current_revisions() == [
            alembic.script_directory.get_current_head()
        ]
    finally:
        await engine.dispose()
        await drop_test_database(settings)


async def test_migrate_database_rolls_back_tables_if_stamp_fails(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Leave the database empty when stamping fails during bootstrap."""
    if not await postgres_available():
        pytest.skip("PostgreSQL is not reachable")
    settings = db_settings()
    await DatabaseService.create_db(settings)
    engine = create_async_engine(DatabaseService.generate_database_uri(settings))
    try:
        alembic = Alembic(engine)

        def fail_stamp(*_args: object, **_kwargs: object) -> list[object]:
            raise RuntimeError("stamp boom")

        monkeypatch.setattr(alembic.script_directory, "_stamp_revs", fail_stamp)
        with pytest.raises(RuntimeError, match="stamp boom"):
            await alembic.migrate_database()
        assert await alembic.db_is_empty() is True
    finally:
        await engine.dispose()
        await drop_test_database(settings)


async def test_migrate_database_serializes_concurrent_bootstrap() -> None:
    """Serialize two replicas bootstrapping an empty database concurrently."""
    if not await postgres_available():
        pytest.skip("PostgreSQL is not reachable")
    settings = db_settings()
    await DatabaseService.create_db(settings)
    engine_a = create_async_engine(DatabaseService.generate_database_uri(settings))
    engine_b = create_async_engine(DatabaseService.generate_database_uri(settings))
    try:
        alembic_a = Alembic(engine_a)
        alembic_b = Alembic(engine_b)
        await asyncio.gather(alembic_a.migrate_database(), alembic_b.migrate_database())
        head = alembic_a.script_directory.get_current_head()
        assert await alembic_a.current_revisions() == [head]
    finally:
        await engine_a.dispose()
        await engine_b.dispose()
        await drop_test_database(settings)


async def test_migrate_database_works_with_single_connection_pool() -> None:
    """Reuse the lock connection so pool_size=1, max_overflow=0 does not deadlock."""
    if not await postgres_available():
        pytest.skip("PostgreSQL is not reachable")
    settings = db_settings()
    await DatabaseService.create_db(settings)
    engine = create_async_engine(
        DatabaseService.generate_database_uri(settings),
        pool_size=1,
        max_overflow=0,
        pool_timeout=2,
    )
    try:
        alembic = Alembic(engine)
        # Exercise both bootstrap and already-at-head paths on a 1-connection pool.
        await alembic.migrate_database()
        await alembic.migrate_database()
        assert await alembic.current_revisions() == [
            alembic.script_directory.get_current_head()
        ]
    finally:
        await engine.dispose()
        await drop_test_database(settings)
