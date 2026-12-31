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
"""PostgreSQL races between expiring an unclaimed preflight and a worker claim."""

import asyncio
import uuid
from datetime import UTC, datetime
from typing import NamedTuple

import pytest
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, async_sessionmaker

from conftest import pg_session_with_engine, postgres_available
from kitaru.api_models.v1.job import JobKind, JobStatus
from kitaru.api_models.v1.task import TaskStatus
from kitaru.api_models.v1.worker import WorkerRuntime
from kitaru.server.adapters.db.repositories.account_repository import (
    SQLAccountRepository,
)
from kitaru.server.adapters.db.repositories.agent_repository import SQLAgentRepository
from kitaru.server.adapters.db.repositories.blob_repository import SQLBlobRepository
from kitaru.server.adapters.db.repositories.connection_repository import (
    SQLConnectionRepository,
)
from kitaru.server.adapters.db.repositories.job_repository import SQLJobRepository
from kitaru.server.adapters.db.repositories.plugin_repository import (
    SQLPluginRepository,
)
from kitaru.server.adapters.db.repositories.task_repository import SQLTaskRepository
from kitaru.server.adapters.db.repositories.worker_repository import (
    SQLWorkerRepository,
)
from kitaru.server.application.events import EventDispatcher
from kitaru.server.application.models.auth import AuthContext
from kitaru.server.application.services.import_preflight_service import (
    ImportPreflightService,
)
from kitaru.server.application.services.task_transitions import TaskTransitions
from kitaru.server.domain.account import Account
from kitaru.server.domain.blob import Blob, BlobStorageBackend
from kitaru.server.domain.job import Job
from kitaru.server.domain.plugin import Plugin, PluginKind, ScriptPluginSource
from kitaru.server.domain.task import ImportPreflightTask, Task
from kitaru.server.domain.worker import Worker
from kitaru_test_support import UNSCOPED_WORKER_SCOPE


class Seeded(NamedTuple):
    """Ids of a stored pending preflight, its owner, and a worker."""

    owner: Account
    task_id: uuid.UUID
    job_id: uuid.UUID
    worker_id: uuid.UUID


async def _seed(session: AsyncSession) -> Seeded:
    """Store an importer version and a pending preflight pointing at it."""
    owner = await SQLAccountRepository(session).create(Account(name="owner"))
    blob, _ = await SQLBlobRepository(session).create(
        Blob(
            owner_id=owner.id,
            sha256="1" * 64,
            size=4,
            media_type="text/x-python",
            stored_in=BlobStorageBackend.DATABASE,
        )
    )
    plugins = SQLPluginRepository(session)
    plugin = await plugins.create(
        Plugin(owner_id=owner.id, kind=PluginKind.IMPORTER, name="importer")
    )
    version = await plugins.create_version(
        plugin.id,
        ScriptPluginSource(blob_id=blob.id, entrypoint="run"),
        display_version=None,
    )
    job = await SQLJobRepository(session).create(
        Job(owner_id=owner.id, kind=JobKind.IMPORT_PREFLIGHT)
    )
    task = await SQLTaskRepository(session).create(
        ImportPreflightTask(
            job_id=job.id,
            plugin_version_id=version.id,
            query={"trace_ids": ["trace1"]},
        )
    )
    worker = await SQLWorkerRepository(session).register(
        Worker(
            owner_id=owner.id,
            name="worker",
            scope=UNSCOPED_WORKER_SCOPE,
            runtime=WorkerRuntime(platform="bare"),
            last_seen_at=datetime.now(UTC),
        )
    )
    await session.commit()
    return Seeded(owner=owner, task_id=task.id, job_id=job.id, worker_id=worker.id)


def _transitions(session: AsyncSession) -> TaskTransitions:
    """Build the transition dispatch over one session."""
    return TaskTransitions(
        task_repository=SQLTaskRepository(session),
        job_repository=SQLJobRepository(session),
        dispatcher=EventDispatcher(),
    )


async def _expire(session: AsyncSession, seeded: Seeded) -> Task:
    """Read the preflight through a service whose deadline has already passed."""
    service = ImportPreflightService(
        job_repository=SQLJobRepository(session),
        task_repository=SQLTaskRepository(session),
        agent_repository=SQLAgentRepository(session),
        plugin_repository=SQLPluginRepository(session),
        connection_repository=SQLConnectionRepository(session),
        transitions=_transitions(session),
        claim_timeout_seconds=0,
    )
    return await service.get_preflight(
        seeded.task_id, AuthContext(account=seeded.owner)
    )


async def _claim(session: AsyncSession, seeded: Seeded) -> list[Task]:
    """Claim pending tasks and start their job the way a worker claim does."""
    claimed = await SQLTaskRepository(session).claim_pending(
        UNSCOPED_WORKER_SCOPE, seeded.worker_id, 10, datetime.now(UTC)
    )
    if claimed:
        await _transitions(session).start_job(seeded.job_id)
    return claimed


async def _race(
    engine: AsyncEngine,
) -> tuple[async_sessionmaker[AsyncSession], AsyncSession, AsyncSession]:
    """Open two sessions to race against each other."""
    factory = async_sessionmaker(
        bind=engine, class_=AsyncSession, expire_on_commit=False
    )
    return factory, factory(), factory()


async def test_expiry_waits_for_an_in_flight_claim_and_keeps_it() -> None:
    """An expiry racing an uncommitted claim waits, then leaves the claim alone."""
    if not await postgres_available():
        pytest.skip("PostgreSQL is not reachable")
    async with pg_session_with_engine() as (seed_session, engine):
        seeded = await _seed(seed_session)
        factory, claiming, expiring = await _race(engine)
        try:
            [claimed] = await _claim(claiming, seeded)
            assert claimed.id == seeded.task_id

            expiry = asyncio.create_task(_expire(expiring, seeded))
            await asyncio.sleep(0.3)
            assert not expiry.done(), "expiry did not wait for the claim's row lock"

            await claiming.commit()
            read = await asyncio.wait_for(expiry, timeout=5.0)
            await expiring.commit()
        finally:
            await claiming.close()
            await expiring.close()

        assert read.status is TaskStatus.CLAIMED
        async with factory() as verify:
            task = await SQLTaskRepository(verify).get(seeded.task_id)
            job = await SQLJobRepository(verify).get(seeded.job_id)
        assert task.status is TaskStatus.CLAIMED
        assert task.error is None
        assert job.status is JobStatus.RUNNING


async def test_claim_racing_an_expiry_gets_nothing() -> None:
    """A claim racing an uncommitted expiry skips the row and never wins it."""
    if not await postgres_available():
        pytest.skip("PostgreSQL is not reachable")
    async with pg_session_with_engine() as (seed_session, engine):
        seeded = await _seed(seed_session)
        factory, expiring, claiming = await _race(engine)
        try:
            expired = await _expire(expiring, seeded)
            assert expired.status is TaskStatus.TIMED_OUT

            assert await asyncio.wait_for(_claim(claiming, seeded), timeout=5.0) == []
            await claiming.rollback()

            await expiring.commit()
            assert await _claim(claiming, seeded) == []
            await claiming.commit()
        finally:
            await expiring.close()
            await claiming.close()

        async with factory() as verify:
            task = await SQLTaskRepository(verify).get(seeded.task_id)
            job = await SQLJobRepository(verify).get(seeded.job_id)
        assert task.status is TaskStatus.TIMED_OUT
        assert task.worker_id is None
        assert job.status is JobStatus.FAILED
