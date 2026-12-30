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
"""Contract tests for replay repositories."""

import ast
import asyncio
import inspect
import time
import uuid
from collections.abc import AsyncGenerator, Awaitable, Callable

import pytest
from sqlalchemy import select, text
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from conftest import capture_statements, pg_session_with_engine, postgres_available
from kitaru.api_models.v1.filter import FilterOp
from kitaru.api_models.v1.job import JobKind, JobStatus
from kitaru.api_models.v1.replay import ReplayStatus
from kitaru.api_models.v1.session import SessionOrigin
from kitaru.server.adapters.db.orm.replay import ReplayORM
from kitaru.server.adapters.db.repositories.account_repository import (
    SQLAccountRepository,
)
from kitaru.server.adapters.db.repositories.agent_repository import SQLAgentRepository
from kitaru.server.adapters.db.repositories.experiment_repository import (
    SQLExperimentRepository,
)
from kitaru.server.adapters.db.repositories.job_repository import SQLJobRepository
from kitaru.server.adapters.db.repositories.replay_repository import (
    SQLReplayRepository,
)
from kitaru.server.adapters.db.repositories.session_repository import (
    SQLSessionRepository,
)
from kitaru.server.application.interfaces.replay_repository import ReplayRepository
from kitaru.server.application.models.replay import ReplayFilter
from kitaru.server.domain.account import Account
from kitaru.server.domain.agent import Agent
from kitaru.server.domain.job import Job
from kitaru.server.domain.replay import (
    Replay,
    ReplayAlreadyExistsForJob,
    ReplayNotFound,
)
from kitaru.server.domain.replay_config import (
    PassthroughConfig,
    ReplayConfig,
    ToolPolicy,
)
from kitaru.server.domain.session import Session
from kitaru.server.filtering import FilterCondition
from kitaru_test_support import (
    FakeJobRepository,
    FakeReplayRepository,
    FakeSessionRepository,
    create_job,
)

Setup = tuple[
    ReplayRepository,
    uuid.UUID,
    Callable[[], Awaitable[uuid.UUID]],
    Callable[[], Awaitable[uuid.UUID]],
    Callable[[], Awaitable[uuid.UUID]],
]


@pytest.fixture(params=["fake", "postgres"])
async def setup(request: pytest.FixtureRequest) -> AsyncGenerator[Setup, None]:
    """Provide each replay repository implementation and its collaborators.

    Yields the repository, an owner id, and factories for a fresh job id,
    replay config id, and baseline session id.
    """
    if request.param == "fake":
        owner_id = uuid.uuid4()
        jobs = FakeJobRepository()
        sessions = FakeSessionRepository()

        async def make_job_id() -> uuid.UUID:
            job = await create_job(jobs, owner_id)
            return job.id

        async def make_config_id() -> uuid.UUID:
            config = ReplayConfig(
                owner_id=owner_id,
                tool_policy=ToolPolicy(default=PassthroughConfig()),
                evaluators=[],
            )
            return config.id

        async def make_session_id() -> uuid.UUID:
            created = await sessions.create(
                Session(
                    owner_id=owner_id,
                    agent_id=uuid.uuid4(),
                    number=1,
                    origin=SessionOrigin.RECORDED,
                )
            )
            return created.id

        yield (
            FakeReplayRepository(),
            owner_id,
            make_job_id,
            make_config_id,
            make_session_id,
        )
        return
    if not await postgres_available():
        pytest.skip("PostgreSQL is not reachable")
    async with pg_session_with_engine() as (session, engine):
        owner = await SQLAccountRepository(session).create(Account(name="owner"))
        jobs_repository = SQLJobRepository(session)
        experiments_repository = SQLExperimentRepository(session)
        sessions_repository = SQLSessionRepository(session, engine)

        async def make_job_id() -> uuid.UUID:
            job = await jobs_repository.create(
                Job(owner_id=owner.id, kind=JobKind.REPLAY, status=JobStatus.PENDING)
            )
            return job.id

        async def make_config_id() -> uuid.UUID:
            config = await experiments_repository.create_replay_config(
                ReplayConfig(
                    owner_id=owner.id,
                    tool_policy=ToolPolicy(default=PassthroughConfig()),
                    evaluators=[],
                )
            )
            return config.id

        async def make_session_id() -> uuid.UUID:
            agent = await SQLAgentRepository(session).create(
                Agent(owner_id=owner.id, name=f"agent-{uuid.uuid4().hex[:8]}")
            )
            created = await sessions_repository.create(
                Session(
                    owner_id=owner.id,
                    agent_id=agent.id,
                    number=1,
                    origin=SessionOrigin.RECORDED,
                )
            )
            return created.id

        yield (
            SQLReplayRepository(session),
            owner.id,
            make_job_id,
            make_config_id,
            make_session_id,
        )


async def test_create_sets_timestamps(setup: Setup) -> None:
    """Store a new replay with both timestamps set."""
    repository, owner_id, make_job_id, make_config_id, make_session_id = setup
    replay = await repository.create(
        Replay(
            owner_id=owner_id,
            job_id=await make_job_id(),
            replay_config_id=await make_config_id(),
            baseline_session_id=await make_session_id(),
        )
    )
    assert replay.status is ReplayStatus.PENDING
    assert replay.created is not None
    assert replay.updated is not None


async def test_create_many_round_trips_replays(setup: Setup) -> None:
    """Bulk-create persists every replay in one round trip, timestamps set."""
    repository, owner_id, make_job_id, make_config_id, make_session_id = setup
    config_id = await make_config_id()
    replays = [
        Replay(
            owner_id=owner_id,
            job_id=await make_job_id(),
            replay_config_id=config_id,
            baseline_session_id=await make_session_id(),
        )
        for _ in range(3)
    ]
    created = await repository.create_many(replays)
    assert [replay.id for replay in created] == [replay.id for replay in replays]
    assert all(replay.created is not None for replay in created)
    for replay in created:
        assert await repository.get(replay.id) == replay


async def test_create_many_empty(setup: Setup) -> None:
    """Bulk-create with no replays is a no-op."""
    repository, *_ = setup
    assert await repository.create_many([]) == []


async def test_get(setup: Setup) -> None:
    """Load a stored replay by id."""
    repository, owner_id, make_job_id, make_config_id, make_session_id = setup
    created = await repository.create(
        Replay(
            owner_id=owner_id,
            job_id=await make_job_id(),
            replay_config_id=await make_config_id(),
            baseline_session_id=await make_session_id(),
        )
    )
    loaded = await repository.get(created.id)
    assert loaded == created


async def test_get_not_found(setup: Setup) -> None:
    """Raise for an unknown replay id."""
    repository, *_ = setup
    missing_id = uuid.uuid4()
    with pytest.raises(ReplayNotFound, match=f"Replay {missing_id} was not found"):
        await repository.get(missing_id)


async def test_get_by_job_id(setup: Setup) -> None:
    """Load the replay owning a job."""
    repository, owner_id, make_job_id, make_config_id, make_session_id = setup
    job_id = await make_job_id()
    created = await repository.create(
        Replay(
            owner_id=owner_id,
            job_id=job_id,
            replay_config_id=await make_config_id(),
            baseline_session_id=await make_session_id(),
        )
    )
    loaded = await repository.get_by_job_id(job_id)
    assert loaded == created


async def test_get_by_job_id_miss(setup: Setup) -> None:
    """Return None when the job holds no replay."""
    repository, *_ = setup
    assert await repository.get_by_job_id(uuid.uuid4()) is None


async def test_unique_job_id(setup: Setup) -> None:
    """A second replay cannot claim the same job."""
    repository, owner_id, make_job_id, make_config_id, make_session_id = setup
    job_id = await make_job_id()
    config_id = await make_config_id()
    await repository.create(
        Replay(
            owner_id=owner_id,
            job_id=job_id,
            replay_config_id=config_id,
            baseline_session_id=await make_session_id(),
        )
    )
    with pytest.raises(ReplayAlreadyExistsForJob):
        await repository.create(
            Replay(
                owner_id=owner_id,
                job_id=job_id,
                replay_config_id=config_id,
                baseline_session_id=await make_session_id(),
            )
        )


async def test_update_renews_timestamp(setup: Setup) -> None:
    """Persist status changes and renew the updated timestamp."""
    repository, owner_id, make_job_id, make_config_id, make_session_id = setup
    created = await repository.create(
        Replay(
            owner_id=owner_id,
            job_id=await make_job_id(),
            replay_config_id=await make_config_id(),
            baseline_session_id=await make_session_id(),
        )
    )
    created.start_evaluating()
    updated = await repository.update(created)
    assert updated.status is ReplayStatus.EVALUATING
    assert updated.created == created.created
    assert updated.updated is not None
    assert created.updated is not None
    assert updated.updated >= created.updated


async def test_update_not_found(setup: Setup) -> None:
    """Raise when updating a replay that does not exist."""
    repository, owner_id, make_job_id, make_config_id, make_session_id = setup
    missing = Replay(
        owner_id=owner_id,
        job_id=await make_job_id(),
        replay_config_id=await make_config_id(),
        baseline_session_id=await make_session_id(),
    )
    with pytest.raises(ReplayNotFound):
        await repository.update(missing)


async def test_update_many_persists_all_mutable_fields_in_id_order(
    setup: Setup,
) -> None:
    """Bulk-update persists every mutable field, renews updated, and sorts by id."""
    repository, owner_id, make_job_id, make_config_id, make_session_id = setup
    config_id = await make_config_id()
    result_session_id = await make_session_id()
    created = await repository.create_many(
        [
            Replay(
                owner_id=owner_id,
                job_id=await make_job_id(),
                replay_config_id=config_id,
                baseline_session_id=await make_session_id(),
            )
            for _ in range(3)
        ]
    )
    by_id = sorted(created, key=lambda replay: replay.id)
    first = by_id[0].model_copy(
        update={
            "result_session_id": result_session_id,
            "status": ReplayStatus.COMPLETED,
        }
    )
    second = by_id[1].model_copy(
        update={"status": ReplayStatus.FAILED, "error": "replay failed"}
    )
    third = by_id[2].model_copy(update={"status": ReplayStatus.CANCELED})

    updated = await repository.update_many([third, first, second])

    assert [replay.id for replay in updated] == [replay.id for replay in by_id]
    for before, expected, stored in zip(
        by_id, [first, second, third], updated, strict=True
    ):
        assert stored.result_session_id == expected.result_session_id
        assert stored.status is expected.status
        assert stored.error == expected.error
        assert stored.created == before.created
        assert stored.updated is not None
        assert before.updated is not None
        assert stored.updated >= before.updated
        assert await repository.get(stored.id) == stored


async def test_update_many_empty(setup: Setup) -> None:
    """Bulk-update with no replays is a no-op."""
    repository, *_ = setup
    assert await repository.update_many([]) == []


async def test_update_many_not_found_leaves_existing_rows_unchanged(
    setup: Setup,
) -> None:
    """Raise ReplayNotFound for a missing id without modifying other rows."""
    repository, owner_id, make_job_id, make_config_id, make_session_id = setup
    config_id = await make_config_id()
    existing = await repository.create(
        Replay(
            owner_id=owner_id,
            job_id=await make_job_id(),
            replay_config_id=config_id,
            baseline_session_id=await make_session_id(),
        )
    )
    missing = Replay(
        owner_id=owner_id,
        job_id=await make_job_id(),
        replay_config_id=config_id,
        baseline_session_id=await make_session_id(),
    )
    modified = existing.model_copy(update={"status": ReplayStatus.CANCELED})

    with pytest.raises(ReplayNotFound, match=f"Replay {missing.id} was not found"):
        await repository.update_many([modified, missing])

    reloaded = await repository.get(existing.id)
    assert reloaded.status is ReplayStatus.PENDING


async def test_sql_update_many_executes_in_one_statement() -> None:
    """Bulk-updating many replays emits one SQL statement."""
    if not await postgres_available():
        pytest.skip("PostgreSQL is not reachable")

    async with pg_session_with_engine() as (session, engine):
        owner = await SQLAccountRepository(session).create(Account(name="owner"))
        agent = await SQLAgentRepository(session).create(
            Agent(owner_id=owner.id, name="agent")
        )
        config = await SQLExperimentRepository(session).create_replay_config(
            ReplayConfig(
                owner_id=owner.id,
                tool_policy=ToolPolicy(default=PassthroughConfig()),
                evaluators=[],
            )
        )
        sessions_repo = SQLSessionRepository(session, engine)
        jobs_repo = SQLJobRepository(session)
        replays_repo = SQLReplayRepository(session)
        baseline = await sessions_repo.create(
            Session(
                owner_id=owner.id,
                agent_id=agent.id,
                number=1,
                origin=SessionOrigin.RECORDED,
            )
        )
        jobs = await jobs_repo.create_many(
            [Job(owner_id=owner.id, kind=JobKind.REPLAY) for _ in range(25)]
        )
        created = await replays_repo.create_many(
            [
                Replay(
                    owner_id=owner.id,
                    job_id=job.id,
                    replay_config_id=config.id,
                    baseline_session_id=baseline.id,
                )
                for job in jobs
            ]
        )
        to_update = [
            replay.model_copy(update={"status": ReplayStatus.CANCELED})
            for replay in reversed(created)
        ]

        with capture_statements(engine) as statements:
            updated = await replays_repo.update_many(to_update)

        assert len(statements) == 1
        assert [replay.id for replay in updated] == sorted(
            replay.id for replay in created
        )
        assert all(replay.status is ReplayStatus.CANCELED for replay in updated)


async def test_sql_update_many_refreshes_session_identity_map() -> None:
    """Bulk-updating refreshes ReplayORM instances already cached in the session."""
    if not await postgres_available():
        pytest.skip("PostgreSQL is not reachable")

    async with pg_session_with_engine() as (session, engine):
        owner = await SQLAccountRepository(session).create(Account(name="owner"))
        agent = await SQLAgentRepository(session).create(
            Agent(owner_id=owner.id, name="agent")
        )
        config = await SQLExperimentRepository(session).create_replay_config(
            ReplayConfig(
                owner_id=owner.id,
                tool_policy=ToolPolicy(default=PassthroughConfig()),
                evaluators=[],
            )
        )
        sessions_repo = SQLSessionRepository(session, engine)
        baseline = await sessions_repo.create(
            Session(
                owner_id=owner.id,
                agent_id=agent.id,
                number=1,
                origin=SessionOrigin.RECORDED,
            )
        )
        result_session = await sessions_repo.create(
            Session(
                owner_id=owner.id,
                agent_id=agent.id,
                number=2,
                origin=SessionOrigin.REPLAY,
            )
        )
        job = await SQLJobRepository(session).create(
            Job(owner_id=owner.id, kind=JobKind.REPLAY)
        )
        replays_repo = SQLReplayRepository(session)
        created = await replays_repo.create(
            Replay(
                owner_id=owner.id,
                job_id=job.id,
                replay_config_id=config.id,
                baseline_session_id=baseline.id,
            )
        )
        cached_row = await session.get(ReplayORM, created.id)
        assert cached_row is not None

        await replays_repo.update_many(
            [
                created.model_copy(
                    update={
                        "result_session_id": result_session.id,
                        "status": ReplayStatus.FAILED,
                        "error": "evaluator error",
                    }
                )
            ]
        )

        assert cached_row.result_session_id == result_session.id
        assert cached_row.status == ReplayStatus.FAILED.value
        assert cached_row.error == "evaluator error"


async def test_update_many_duplicate_ids_last_write_wins_without_aliasing(
    setup: Setup,
) -> None:
    """Duplicate replay ids apply last-write-wins and return distinct copies."""
    repository, owner_id, make_job_id, make_config_id, make_session_id = setup
    created = await repository.create(
        Replay(
            owner_id=owner_id,
            job_id=await make_job_id(),
            replay_config_id=await make_config_id(),
            baseline_session_id=await make_session_id(),
        )
    )
    evaluating = created.model_copy(update={"status": ReplayStatus.EVALUATING})
    failed = created.model_copy(update={"status": ReplayStatus.FAILED, "error": "boom"})

    updated = await repository.update_many([evaluating, failed])

    assert len(updated) == 2
    assert [r.status for r in updated] == [ReplayStatus.FAILED, ReplayStatus.FAILED]
    assert updated[0] is not updated[1]
    assert (await repository.get(created.id)).status is ReplayStatus.FAILED


def test_replay_update_many_matches_orm_apply_columns() -> None:
    """Every attribute set by ReplayORM.apply is updated by update_many."""
    apply_tree = ast.parse(inspect.getsource(ReplayORM.apply).lstrip())
    apply_attrs = {
        target.attr
        for node in ast.walk(apply_tree)
        if isinstance(node, ast.Assign)
        for target in node.targets
        if isinstance(target, ast.Attribute)
        and isinstance(target.value, ast.Name)
        and target.value.id == "self"
    }
    update_many_source = inspect.getsource(SQLReplayRepository.update_many)
    for attr in apply_attrs:
        assert f"{attr}=" in update_many_source


async def test_sql_update_many_locks_replays_in_id_order_without_deadlock() -> None:
    """Reversed-input bulk update waits on the lower id before locking the higher id."""
    if not await postgres_available():
        pytest.skip("PostgreSQL is not reachable")

    async with pg_session_with_engine() as (seed_session, engine):
        owner = await SQLAccountRepository(seed_session).create(Account(name="owner"))
        agent = await SQLAgentRepository(seed_session).create(
            Agent(owner_id=owner.id, name="agent")
        )
        config = await SQLExperimentRepository(seed_session).create_replay_config(
            ReplayConfig(
                owner_id=owner.id,
                tool_policy=ToolPolicy(default=PassthroughConfig()),
                evaluators=[],
            )
        )
        baseline = await SQLSessionRepository(seed_session, engine).create(
            Session(
                owner_id=owner.id,
                agent_id=agent.id,
                number=1,
                origin=SessionOrigin.RECORDED,
            )
        )
        jobs = await SQLJobRepository(seed_session).create_many(
            [Job(owner_id=owner.id, kind=JobKind.REPLAY) for _ in range(2)]
        )
        replays = await SQLReplayRepository(seed_session).create_many(
            [
                Replay(
                    owner_id=owner.id,
                    job_id=job.id,
                    replay_config_id=config.id,
                    baseline_session_id=baseline.id,
                )
                for job in jobs
            ]
        )
        await seed_session.commit()

        ordered = sorted(replays, key=lambda replay: replay.id)
        # Update the lower-id row so its tuple moves after the higher-id row on disk;
        # without ORDER BY id ASC, a heap scan would lock ordered[1] first.
        await SQLReplayRepository(seed_session).update(
            ordered[0].model_copy(update={"status": ReplayStatus.EVALUATING})
        )
        await seed_session.commit()

        session_factory = async_sessionmaker(
            bind=engine, class_=AsyncSession, expire_on_commit=False
        )
        session_a = session_factory()
        session_b = session_factory()
        session_c = session_factory()
        try:
            await session_a.scalars(
                select(ReplayORM.id)
                .where(ReplayORM.id == ordered[0].id)
                .with_for_update()
            )
            task_b = asyncio.create_task(
                SQLReplayRepository(session_b).update_many(
                    [
                        ordered[1].model_copy(update={"status": ReplayStatus.CANCELED}),
                        ordered[0].model_copy(update={"status": ReplayStatus.CANCELED}),
                    ]
                )
            )
            # Wait until session_b is actively blocked on a lock in PostgreSQL.
            deadline = time.monotonic() + 3.0
            while time.monotonic() < deadline:
                waiting = (
                    await session_c.scalar(
                        text(
                            "SELECT count(*) FROM pg_locks "
                            "WHERE NOT granted AND pid != pg_backend_pid()"
                        )
                    )
                ) or 0
                if waiting > 0:
                    break
                await asyncio.sleep(0.01)
            assert waiting > 0, "session_b did not enter lock wait"

            # Because update_many locks in ascending id order, ordered[1] must still
            # be unlocked while session_b waits on ordered[0].
            unlocked_high = await session_c.scalar(
                select(ReplayORM.id)
                .where(ReplayORM.id == ordered[1].id)
                .with_for_update(nowait=True)
            )
            assert unlocked_high == ordered[1].id
            await session_c.rollback()

            await session_a.commit()
            updated = await asyncio.wait_for(task_b, timeout=5.0)
            await session_b.commit()
            assert [replay.id for replay in updated] == [r.id for r in ordered]
            assert all(replay.status is ReplayStatus.CANCELED for replay in updated)
        finally:
            await session_a.close()
            await session_b.close()
            await session_c.close()


async def test_delete(setup: Setup) -> None:
    """Delete a stored replay, no longer reachable by id."""
    repository, owner_id, make_job_id, make_config_id, make_session_id = setup
    created = await repository.create(
        Replay(
            owner_id=owner_id,
            job_id=await make_job_id(),
            replay_config_id=await make_config_id(),
            baseline_session_id=await make_session_id(),
        )
    )
    await repository.delete(created.id)
    with pytest.raises(ReplayNotFound):
        await repository.get(created.id)


async def test_delete_not_found(setup: Setup) -> None:
    """Raise when deleting a replay that does not exist."""
    repository, *_ = setup
    with pytest.raises(ReplayNotFound):
        await repository.delete(uuid.uuid4())


async def test_query_filters_by_status(setup: Setup) -> None:
    """Filter replays by status."""
    repository, owner_id, make_job_id, make_config_id, make_session_id = setup
    config_id = await make_config_id()
    pending = await repository.create(
        Replay(
            owner_id=owner_id,
            job_id=await make_job_id(),
            replay_config_id=config_id,
            baseline_session_id=await make_session_id(),
        )
    )
    evaluating = await repository.create(
        Replay(
            owner_id=owner_id,
            job_id=await make_job_id(),
            replay_config_id=config_id,
            baseline_session_id=await make_session_id(),
        )
    )
    evaluating.start_evaluating()
    await repository.update(evaluating)

    replays, next_cursor = await repository.query(
        ReplayFilter(
            expression=FilterCondition(
                field="status", op=FilterOp.EQ, value=ReplayStatus.EVALUATING
            )
        )
    )
    assert next_cursor is None
    assert [replay.id for replay in replays] == [evaluating.id]
    _ = pending


async def test_exists_for_replay_config(setup: Setup) -> None:
    """Report whether any replay references a replay config."""
    repository, owner_id, make_job_id, make_config_id, make_session_id = setup
    config_id = await make_config_id()
    assert await repository.exists_for_replay_config(config_id) is False
    await repository.create(
        Replay(
            owner_id=owner_id,
            job_id=await make_job_id(),
            replay_config_id=config_id,
            baseline_session_id=await make_session_id(),
        )
    )
    assert await repository.exists_for_replay_config(config_id) is True
