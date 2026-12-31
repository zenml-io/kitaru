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
"""PostgreSQL query index migration, schema parity, and cancel-sweep tests."""

import uuid
from datetime import UTC, datetime

import pytest
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncEngine, create_async_engine

import kitaru.server.adapters.db.orm  # noqa: F401
from conftest import db_settings, drop_test_database, pg_session, postgres_available
from kitaru.api_models.v1.job import JobKind, JobStatus
from kitaru.api_models.v1.task import TaskOnFailure, TaskStatus
from kitaru.server.adapters.db.orm.annotation import (
    ANNOTATION_INVESTIGATION_SESSION_ID_INDEX,
)
from kitaru.server.adapters.db.orm.base import Base
from kitaru.server.adapters.db.orm.imports import IMPORT_PAYLOAD_BLOB_ID_INDEX
from kitaru.server.adapters.db.orm.job import (
    CANCEL_REQUESTED_PREDICATE,
    JOB_CANCEL_REQUESTED_AT_INDEX,
)
from kitaru.server.adapters.db.orm.plugin import PLUGIN_VERSION_BLOB_ID_INDEX
from kitaru.server.adapters.db.orm.replay import REPLAY_REPLAY_CONFIG_ID_INDEX
from kitaru.server.adapters.db.orm.replay_evaluation import (
    REPLAY_EVALUATION_EVALUATION_ID_INDEX,
)
from kitaru.server.adapters.db.orm.session import (
    SESSION_AGENT_ID_STARTED_AT_DESC_ID_DESC_INDEX,
    SESSION_INPUTS_BLOB_ID_INDEX,
    SESSION_OUTPUTS_BLOB_ID_INDEX,
    SESSION_STARTED_AT_DESC_ID_DESC_INDEX,
    SESSION_STARTED_AT_ID_INDEX,
)
from kitaru.server.adapters.db.orm.session_node import (
    SESSION_NODE_ATTRIBUTES_BLOB_ID_INDEX,
    SESSION_NODE_INPUTS_BLOB_ID_INDEX,
    SESSION_NODE_OUTPUTS_BLOB_ID_INDEX,
)
from kitaru.server.adapters.db.orm.task import TASK_WORKER_ID_INDEX
from kitaru.server.adapters.db.repositories.account_repository import (
    SQLAccountRepository,
)
from kitaru.server.adapters.db.repositories.job_repository import (
    TERMINAL_JOB_STATUS_VALUES,
    SQLJobRepository,
)
from kitaru.server.adapters.db.repositories.task_repository import SQLTaskRepository
from kitaru.server.database.migrations.alembic import Alembic
from kitaru.server.database.service import DatabaseService
from kitaru.server.domain.account import Account
from kitaru.server.domain.job import TERMINAL_JOB_STATUSES, Job
from kitaru.server.domain.task import AgentTask

INDEX_MIGRATION_REVISION = "032_postgres_query_indexes"
PREVIOUS_REVISION = "031_server_workspace_identity"

NEW_INDEX_NAMES = {
    SESSION_STARTED_AT_DESC_ID_DESC_INDEX,
    SESSION_AGENT_ID_STARTED_AT_DESC_ID_DESC_INDEX,
    SESSION_INPUTS_BLOB_ID_INDEX,
    SESSION_OUTPUTS_BLOB_ID_INDEX,
    SESSION_NODE_INPUTS_BLOB_ID_INDEX,
    SESSION_NODE_OUTPUTS_BLOB_ID_INDEX,
    SESSION_NODE_ATTRIBUTES_BLOB_ID_INDEX,
    ANNOTATION_INVESTIGATION_SESSION_ID_INDEX,
    TASK_WORKER_ID_INDEX,
    IMPORT_PAYLOAD_BLOB_ID_INDEX,
    PLUGIN_VERSION_BLOB_ID_INDEX,
    REPLAY_REPLAY_CONFIG_ID_INDEX,
    REPLAY_EVALUATION_EVALUATION_ID_INDEX,
}


async def _fetch_pg_indexes(engine: AsyncEngine) -> dict[str, str]:
    """Read all public schema index definitions except alembic_version."""
    async with engine.connect() as conn:
        rows = (
            await conn.execute(
                text(
                    "SELECT indexname, indexdef "
                    "FROM pg_indexes "
                    "WHERE schemaname = 'public' AND tablename != 'alembic_version'"
                )
            )
        ).all()
    return {str(row[0]): str(row[1]) for row in rows}


def test_cancel_requested_predicate_matches_terminal_job_statuses() -> None:
    """Keep the partial index predicate aligned with TERMINAL_JOB_STATUSES."""
    expected_values = [
        status.value for status in JobStatus if status in TERMINAL_JOB_STATUSES
    ]
    assert expected_values == TERMINAL_JOB_STATUS_VALUES
    formatted = ", ".join(f"'{value}'" for value in expected_values)
    assert (
        f"cancel_requested_at IS NOT NULL AND status NOT IN ({formatted})"
        == CANCEL_REQUESTED_PREDICATE
    )


async def test_head_migration_matches_orm_pg_indexes() -> None:
    """Verify exact pg_indexes parity between Alembic head and ORM create_all."""
    if not await postgres_available():
        pytest.skip("PostgreSQL is not reachable")

    alembic_settings = db_settings()
    orm_settings = db_settings()
    await DatabaseService.create_db(alembic_settings)
    await DatabaseService.create_db(orm_settings)
    alembic_engine = create_async_engine(
        DatabaseService.generate_database_uri(alembic_settings)
    )
    orm_engine = create_async_engine(
        DatabaseService.generate_database_uri(orm_settings)
    )
    try:
        alembic = Alembic(alembic_engine)
        await alembic.upgrade("head")
        migrated_indexes = await _fetch_pg_indexes(alembic_engine)

        async with orm_engine.begin() as conn:
            await conn.run_sync(Base.metadata.create_all)
        orm_indexes = await _fetch_pg_indexes(orm_engine)

        assert migrated_indexes == orm_indexes
    finally:
        await alembic_engine.dispose()
        await orm_engine.dispose()
        await drop_test_database(alembic_settings)
        await drop_test_database(orm_settings)


async def test_query_index_migration_roundtrips() -> None:
    """Verify 031 -> 032 -> 031 -> 032 preserves prior indexes and exact definitions."""
    if not await postgres_available():
        pytest.skip("PostgreSQL is not reachable")

    alembic_settings = db_settings()
    await DatabaseService.create_db(alembic_settings)
    alembic_engine = create_async_engine(
        DatabaseService.generate_database_uri(alembic_settings)
    )
    try:
        alembic = Alembic(alembic_engine)
        await alembic.upgrade(PREVIOUS_REVISION)
        pre_upgrade_indexes = await _fetch_pg_indexes(alembic_engine)

        await alembic.upgrade(INDEX_MIGRATION_REVISION)
        migrated_indexes = await _fetch_pg_indexes(alembic_engine)

        assert migrated_indexes.keys() - pre_upgrade_indexes.keys() == NEW_INDEX_NAMES
        assert (
            migrated_indexes[SESSION_STARTED_AT_ID_INDEX]
            == pre_upgrade_indexes[SESSION_STARTED_AT_ID_INDEX]
        )
        assert (
            "(started_at DESC NULLS LAST, id DESC)"
            in migrated_indexes[SESSION_STARTED_AT_DESC_ID_DESC_INDEX]
        )
        assert (
            "(agent_id, started_at DESC NULLS LAST, id DESC)"
            in migrated_indexes[SESSION_AGENT_ID_STARTED_AT_DESC_ID_DESC_INDEX]
        )
        assert "completed" in migrated_indexes[JOB_CANCEL_REQUESTED_AT_INDEX]
        assert "failed" in migrated_indexes[JOB_CANCEL_REQUESTED_AT_INDEX]
        assert "canceled" in migrated_indexes[JOB_CANCEL_REQUESTED_AT_INDEX]

        await alembic.downgrade(PREVIOUS_REVISION)
        downgraded_indexes = await _fetch_pg_indexes(alembic_engine)
        assert downgraded_indexes == pre_upgrade_indexes

        await alembic.upgrade(INDEX_MIGRATION_REVISION)
        reupgraded_indexes = await _fetch_pg_indexes(alembic_engine)
        assert reupgraded_indexes == migrated_indexes
    finally:
        await alembic_engine.dispose()
        await drop_test_database(alembic_settings)


async def test_list_unpropagated_cancel_ids_skips_settled_jobs_on_postgres() -> None:
    """Return unsettled canceling jobs and match the partial index in generic plans."""
    if not await postgres_available():
        pytest.skip("PostgreSQL is not reachable")

    async with pg_session() as session:
        owner = await SQLAccountRepository(session).create(Account(name="owner"))
        agent_version_id = uuid.uuid4()
        jobs = SQLJobRepository(session)
        tasks = SQLTaskRepository(session)
        now = datetime.now(UTC)

        active_job = await jobs.create(
            Job(
                owner_id=owner.id,
                kind=JobKind.SESSION_RUN,
                status=JobStatus.RUNNING,
                cancel_requested_at=now,
            )
        )
        settled_completed = await jobs.create(
            Job(
                owner_id=owner.id,
                kind=JobKind.SESSION_RUN,
                status=JobStatus.COMPLETED,
                cancel_requested_at=now,
                ended_at=now,
            )
        )
        settled_canceled = await jobs.create(
            Job(
                owner_id=owner.id,
                kind=JobKind.SESSION_RUN,
                status=JobStatus.CANCELED,
                cancel_requested_at=now,
                ended_at=now,
            )
        )
        settled_failed = await jobs.create(
            Job(
                owner_id=owner.id,
                kind=JobKind.SESSION_RUN,
                status=JobStatus.FAILED,
                cancel_requested_at=now,
                ended_at=now,
            )
        )
        for job in (active_job, settled_completed, settled_canceled, settled_failed):
            await tasks.create(
                AgentTask(
                    job_id=job.id,
                    agent_version_id=agent_version_id,
                    status=TaskStatus.RUNNING,
                    attempt=1,
                    on_failure=TaskOnFailure.ABORT,
                    labels={},
                    env={},
                    inputs=None,
                )
            )

        assert await jobs.list_unpropagated_cancel_ids(limit=10) == [active_job.id]

        # Prove Postgres matches the narrowed partial index under generic cached plans.
        await session.execute(text("SET LOCAL plan_cache_mode = force_generic_plan"))
        await session.execute(text("SET LOCAL enable_seqscan = off"))
        plan_rows = (
            (
                await session.execute(
                    text(
                        "EXPLAIN SELECT job.id FROM job "
                        "WHERE job.cancel_requested_at IS NOT NULL "
                        "AND job.status NOT IN ('completed', 'failed', 'canceled') "
                        "ORDER BY job.cancel_requested_at ASC, job.id ASC "
                        "LIMIT 10"
                    )
                )
            )
            .scalars()
            .all()
        )
        plan_text = "\n".join(str(line) for line in plan_rows)
        assert JOB_CANCEL_REQUESTED_AT_INDEX in plan_text
