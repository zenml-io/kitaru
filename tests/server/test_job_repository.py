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
"""Contract tests for job repositories."""

import ast
import inspect
import uuid
from collections.abc import AsyncGenerator
from datetime import UTC, datetime, timedelta

import pytest

from conftest import (
    capture_statements,
    pg_session,
    pg_session_with_engine,
    postgres_available,
)
from kitaru.api_models.v1.filter import FilterOp
from kitaru.api_models.v1.job import JobKind, JobStatus
from kitaru.server.adapters.db.orm.job import JobORM
from kitaru.server.adapters.db.repositories.account_repository import (
    SQLAccountRepository,
)
from kitaru.server.adapters.db.repositories.job_repository import SQLJobRepository
from kitaru.server.application.interfaces.job_repository import JobRepository
from kitaru.server.application.models.job import JobFilter
from kitaru.server.domain.account import Account
from kitaru.server.domain.job import Job, JobNotFound
from kitaru.server.filtering import FilterCondition
from kitaru_test_support import FakeJobRepository

Setup = tuple[JobRepository, uuid.UUID]


@pytest.fixture(params=["fake", "postgres"])
async def setup(request: pytest.FixtureRequest) -> AsyncGenerator[Setup, None]:
    """Provide each job repository implementation plus an owner id."""
    if request.param == "fake":
        yield FakeJobRepository(), uuid.uuid4()
        return
    if not await postgres_available():
        pytest.skip("PostgreSQL is not reachable")
    async with pg_session() as session:
        owner = await SQLAccountRepository(session).create(Account(name="owner"))
        yield SQLJobRepository(session), owner.id


def _job(
    owner_id: uuid.UUID,
    kind: JobKind = JobKind.SESSION_RUN,
    status: JobStatus = JobStatus.PENDING,
) -> Job:
    """Build a job for repository tests.

    Args:
        owner_id: Id of the owning account.
        kind: Job kind.
        status: Job status.

    Returns:
        Unstored job.
    """
    return Job(owner_id=owner_id, kind=kind, status=status)


async def test_create_sets_timestamps(setup: Setup) -> None:
    """Store a new job with both timestamps set."""
    repository, owner_id = setup
    job = await repository.create(_job(owner_id))
    assert job.owner_id == owner_id
    assert job.status is JobStatus.PENDING
    assert job.created is not None
    assert job.updated is not None


async def test_create_many_round_trips_jobs(setup: Setup) -> None:
    """Bulk-create persists every job in one round trip, timestamps set."""
    repository, owner_id = setup
    jobs = [_job(owner_id) for _ in range(3)]
    created = await repository.create_many(jobs)
    assert [job.id for job in created] == [job.id for job in jobs]
    assert all(job.created is not None for job in created)
    for job in created:
        assert await repository.get(job.id) == job


async def test_create_many_empty(setup: Setup) -> None:
    """Bulk-create with no jobs is a no-op."""
    repository, _ = setup
    assert await repository.create_many([]) == []


async def test_get(setup: Setup) -> None:
    """Load a stored job by id."""
    repository, owner_id = setup
    created = await repository.create(_job(owner_id))
    loaded = await repository.get(created.id)
    assert loaded == created


async def test_get_not_found(setup: Setup) -> None:
    """Raise for an unknown job id."""
    repository, _ = setup
    missing_id = uuid.uuid4()
    with pytest.raises(JobNotFound, match=f"Job {missing_id} was not found"):
        await repository.get(missing_id)


async def test_get_many(setup: Setup) -> None:
    """Bulk-load jobs keyed by id, missing ids omitted."""
    repository, owner_id = setup
    first = await repository.create(_job(owner_id))
    second = await repository.create(_job(owner_id))
    loaded = await repository.get_many([first.id, second.id, uuid.uuid4()])
    assert set(loaded) == {first.id, second.id}


async def test_get_exclusive(setup: Setup) -> None:
    """Load a job with a row lock, a no-op difference for the fake backend."""
    repository, owner_id = setup
    created = await repository.create(_job(owner_id))
    loaded = await repository.get(created.id, exclusive=True)
    assert loaded == created


async def test_update_renews_timestamp_and_persists_fields(setup: Setup) -> None:
    """Persist changes and renew the updated timestamp."""
    repository, owner_id = setup
    created = await repository.create(_job(owner_id))
    created.status = JobStatus.RUNNING
    updated = await repository.update(created)
    assert updated.status is JobStatus.RUNNING
    assert updated.created == created.created
    assert updated.updated is not None
    assert created.updated is not None
    assert updated.updated >= created.updated


async def test_update_not_found(setup: Setup) -> None:
    """Raise when updating a job that does not exist."""
    repository, owner_id = setup
    missing = _job(owner_id)
    with pytest.raises(JobNotFound):
        await repository.update(missing)


async def test_update_many_persists_all_mutable_fields_and_preserves_order(
    setup: Setup,
) -> None:
    """Bulk-update persists every mutable field, renews updated, and keeps order."""
    repository, owner_id = setup
    created = await repository.create_many([_job(owner_id) for _ in range(3)])
    now = datetime.now(UTC)

    first = created[0].model_copy(
        update={
            "status": JobStatus.RUNNING,
            "started_at": now,
            "cancel_requested_at": now,
        }
    )
    second = created[1].model_copy(
        update={
            "status": JobStatus.FAILED,
            "started_at": now - timedelta(seconds=5),
            "ended_at": now,
            "error": "worker crashed",
        }
    )
    third = created[2].model_copy(
        update={
            "status": JobStatus.CANCELED,
            "cancel_requested_at": now - timedelta(seconds=2),
            "ended_at": now,
        }
    )

    reordered = [third, first, second]
    updated = await repository.update_many(reordered)

    assert [job.id for job in updated] == [job.id for job in reordered]
    for before, expected, stored in zip(
        [created[2], created[0], created[1]], reordered, updated, strict=True
    ):
        assert stored.status is expected.status
        assert stored.cancel_requested_at == expected.cancel_requested_at
        assert stored.started_at == expected.started_at
        assert stored.ended_at == expected.ended_at
        assert stored.error == expected.error
        assert stored.created == before.created
        assert stored.updated is not None
        assert before.updated is not None
        assert stored.updated >= before.updated
        assert await repository.get(stored.id) == stored


async def test_update_many_empty(setup: Setup) -> None:
    """Bulk-update with no jobs is a no-op."""
    repository, _ = setup
    assert await repository.update_many([]) == []


async def test_update_many_not_found_leaves_existing_rows_unchanged(
    setup: Setup,
) -> None:
    """Raise JobNotFound for the first missing id without modifying other rows."""
    repository, owner_id = setup
    existing = await repository.create(_job(owner_id))
    missing_first = _job(owner_id)
    missing_second = _job(owner_id)
    modified = existing.model_copy(update={"status": JobStatus.CANCELED})

    with pytest.raises(JobNotFound, match=f"Job {missing_first.id} was not found"):
        await repository.update_many([modified, missing_first, missing_second])

    reloaded = await repository.get(existing.id)
    assert reloaded.status is JobStatus.PENDING


async def test_update_many_duplicate_ids_last_write_wins_without_aliasing(
    setup: Setup,
) -> None:
    """Duplicate ids apply last-write-wins and return distinct copies."""
    repository, owner_id = setup
    created = await repository.create(_job(owner_id))
    running = created.model_copy(update={"status": JobStatus.RUNNING})
    failed = created.model_copy(update={"status": JobStatus.FAILED, "error": "boom"})

    updated = await repository.update_many([running, failed])

    assert len(updated) == 2
    assert [job.status for job in updated] == [JobStatus.FAILED, JobStatus.FAILED]
    assert updated[0] is not updated[1]
    assert (await repository.get(created.id)).status is JobStatus.FAILED


def test_job_update_many_matches_orm_apply_columns() -> None:
    """Every attribute set by JobORM.apply is updated by update_many."""
    apply_tree = ast.parse(inspect.getsource(JobORM.apply).lstrip())
    apply_attrs = {
        target.attr
        for node in ast.walk(apply_tree)
        if isinstance(node, ast.Assign)
        for target in node.targets
        if isinstance(target, ast.Attribute)
        and isinstance(target.value, ast.Name)
        and target.value.id == "self"
    }
    update_many_source = inspect.getsource(SQLJobRepository.update_many)
    for attr in apply_attrs:
        assert f"{attr}=" in update_many_source


async def test_sql_update_many_missing_id_handles_over_32767_ids() -> None:
    """Missing-id lookup stays under asyncpg's parameter cap for huge batches."""
    if not await postgres_available():
        pytest.skip("PostgreSQL is not reachable")

    async with pg_session_with_engine() as (session, _engine):
        owner = await SQLAccountRepository(session).create(Account(name="owner"))
        repository = SQLJobRepository(session)
        missing = _job(owner.id)

        with pytest.raises(JobNotFound, match=f"Job {missing.id} was not found"):
            await repository.update_many([missing] * 32_768)


async def test_sql_update_many_preserves_unrelated_dirty_orm_changes() -> None:
    """Autoflush persists unrelated dirty ORM edits before bulk-updating another row."""
    if not await postgres_available():
        pytest.skip("PostgreSQL is not reachable")

    async with pg_session_with_engine() as (session, _engine):
        owner = await SQLAccountRepository(session).create(Account(name="owner"))
        repository = SQLJobRepository(session)
        first, second = await repository.create_many([_job(owner.id), _job(owner.id)])
        dirty_row = await session.get(JobORM, first.id)
        assert dirty_row is not None
        dirty_row.error = "pending edit"

        await repository.update_many(
            [second.model_copy(update={"status": JobStatus.CANCELED})]
        )

        assert (await repository.get(first.id)).error == "pending edit"
        assert (await repository.get(second.id)).status is JobStatus.CANCELED


async def test_sql_update_many_executes_in_one_statement() -> None:
    """Bulk-updating many jobs emits one SQL statement even after identity eviction."""
    if not await postgres_available():
        pytest.skip("PostgreSQL is not reachable")

    async with pg_session_with_engine() as (session, engine):
        owner = await SQLAccountRepository(session).create(Account(name="owner"))
        repository = SQLJobRepository(session)
        created = await repository.create_many([_job(owner.id) for _ in range(25)])
        locked = await repository.get_many_locked([job.id for job in created])
        now = datetime.now(UTC)
        to_update = [
            locked[job.id].model_copy(
                update={
                    "status": JobStatus.CANCELED,
                    "cancel_requested_at": now,
                    "ended_at": now,
                }
            )
            for job in reversed(created)
        ]

        with capture_statements(engine) as statements:
            updated = await repository.update_many(to_update)

        assert len(statements) == 1
        assert [job.id for job in updated] == [job.id for job in to_update]
        assert all(job.status is JobStatus.CANCELED for job in updated)


async def test_sql_update_many_refreshes_session_identity_map() -> None:
    """Bulk-updating refreshes ORM instances already cached in the session."""
    if not await postgres_available():
        pytest.skip("PostgreSQL is not reachable")

    async with pg_session_with_engine() as (session, _engine):
        owner = await SQLAccountRepository(session).create(Account(name="owner"))
        repository = SQLJobRepository(session)
        created = await repository.create(_job(owner.id))
        cached_row = await session.get(JobORM, created.id)
        assert cached_row is not None
        now = datetime.now(UTC)

        await repository.update_many(
            [
                created.model_copy(
                    update={
                        "status": JobStatus.FAILED,
                        "started_at": now,
                        "ended_at": now,
                        "error": "boom",
                    }
                )
            ]
        )

        assert cached_row.status == JobStatus.FAILED.value
        assert cached_row.started_at == now
        assert cached_row.ended_at == now
        assert cached_row.error == "boom"


async def test_query_filters_by_status(setup: Setup) -> None:
    """Filter jobs by status."""
    repository, owner_id = setup
    await repository.create(_job(owner_id, status=JobStatus.PENDING))
    completed = await repository.create(_job(owner_id, status=JobStatus.COMPLETED))

    jobs, next_cursor = await repository.query(
        JobFilter(
            expression=FilterCondition(
                field="status", op=FilterOp.EQ, value=JobStatus.COMPLETED
            )
        )
    )
    assert next_cursor is None
    assert [job.id for job in jobs] == [completed.id]


async def test_query_filters_by_kind(setup: Setup) -> None:
    """Filter jobs by kind."""
    repository, owner_id = setup
    await repository.create(_job(owner_id, kind=JobKind.SESSION_RUN))
    replay = await repository.create(_job(owner_id, kind=JobKind.REPLAY))

    jobs, next_cursor = await repository.query(
        JobFilter(
            expression=FilterCondition(
                field="kind", op=FilterOp.EQ, value=JobKind.REPLAY
            )
        )
    )
    assert next_cursor is None
    assert [job.id for job in jobs] == [replay.id]


async def test_query_filters_by_job_ids(setup: Setup) -> None:
    """Filter jobs by an explicit id allowlist."""
    repository, owner_id = setup
    first = await repository.create(_job(owner_id))
    second = await repository.create(_job(owner_id))
    await repository.create(_job(owner_id))

    jobs, next_cursor = await repository.query(JobFilter(job_ids=[first.id, second.id]))
    assert next_cursor is None
    assert {job.id for job in jobs} == {first.id, second.id}


async def test_query_walks_pages(setup: Setup) -> None:
    """Walk every page via next_cursor without duplicates or gaps."""
    repository, owner_id = setup
    created = [await repository.create(_job(owner_id)) for _ in range(5)]
    expected_order = list(reversed(created))

    collected: list[Job] = []
    cursor = None
    while True:
        jobs, next_cursor = await repository.query(JobFilter(cursor=cursor, size=2))
        collected.extend(jobs)
        if next_cursor is None:
            break
        cursor = next_cursor

    assert collected == expected_order
    assert len({job.id for job in collected}) == 5


async def test_list_expired_pending_ids(setup: Setup) -> None:
    """Read the ids of pending jobs older than the cutoff, ascending, limited."""
    repository, owner_id = setup
    first = await repository.create(_job(owner_id))
    second = await repository.create(_job(owner_id))
    await repository.create(_job(owner_id, status=JobStatus.RUNNING))

    assert await repository.list_expired_pending_ids(datetime.now(UTC), 10) == [
        first.id,
        second.id,
    ]
    assert await repository.list_expired_pending_ids(datetime.now(UTC), 1) == [first.id]
    assert (
        await repository.list_expired_pending_ids(
            datetime.now(UTC) - timedelta(hours=2), 10
        )
        == []
    )


async def test_delete(setup: Setup) -> None:
    """Delete a stored job."""
    repository, owner_id = setup
    created = await repository.create(_job(owner_id))
    await repository.delete(created.id)
    with pytest.raises(JobNotFound):
        await repository.get(created.id)


async def test_delete_not_found(setup: Setup) -> None:
    """Raise when deleting a job that does not exist."""
    repository, _ = setup
    missing_id = uuid.uuid4()
    with pytest.raises(JobNotFound, match=f"Job {missing_id} was not found"):
        await repository.delete(missing_id)
