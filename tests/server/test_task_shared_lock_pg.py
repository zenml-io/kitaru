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
"""Shared task row locks against PostgreSQL."""

import asyncio
import uuid
from datetime import UTC, datetime

import pytest
from sqlalchemy.ext.asyncio import async_sessionmaker

from conftest import pg_session_with_engine, postgres_available
from kitaru.api_models.v1.job import JobKind, JobStatus
from kitaru.api_models.v1.task import TaskKind, TaskStatus
from kitaru.api_models.v1.worker import WorkerClaim, WorkerRuntime, WorkerScope
from kitaru.server.adapters.db.repositories.account_repository import (
    SQLAccountRepository,
)
from kitaru.server.adapters.db.repositories.job_repository import SQLJobRepository
from kitaru.server.adapters.db.repositories.task_repository import SQLTaskRepository
from kitaru.server.adapters.db.repositories.worker_repository import SQLWorkerRepository
from kitaru.server.domain.account import Account
from kitaru.server.domain.job import Job
from kitaru.server.domain.task import ImportTask
from kitaru.server.domain.worker import Worker


async def test_shared_lock_admits_readers_heartbeats_and_holds_back_exclusive() -> None:
    """Shared holders share with each other and heartbeats, while exclusive waits."""
    if not await postgres_available():
        pytest.skip("PostgreSQL is not reachable")
    async with pg_session_with_engine() as (seed, engine):
        owner = await SQLAccountRepository(seed).create(Account(name="owner"))
        now = datetime.now(UTC)
        worker = await SQLWorkerRepository(seed).register(
            Worker(
                name="bench-worker",
                owner_id=owner.id,
                scope=WorkerScope(claims=[WorkerClaim(kind=TaskKind.IMPORTER)]),
                runtime=WorkerRuntime(platform="linux"),
                last_seen_at=now,
            )
        )
        job = await SQLJobRepository(seed).create(
            Job(owner_id=owner.id, kind=JobKind.IMPORT, status=JobStatus.RUNNING)
        )
        task = await SQLTaskRepository(seed).create(
            ImportTask(
                job_id=job.id,
                import_id=uuid.uuid4(),
                status=TaskStatus.RUNNING,
                worker_id=worker.id,
                claimed_at=now,
                started_at=now,
            )
        )
        await seed.commit()
        factory = async_sessionmaker(engine, expire_on_commit=False)
        async with (
            factory() as first,
            factory() as second,
            factory() as heartbeat,
            factory() as exclusive_writer,
        ):
            await SQLTaskRepository(first).get(task.id, shared=True)
            await asyncio.wait_for(
                SQLTaskRepository(second).get(task.id, shared=True), timeout=5
            )
            # Heartbeats must not starve while import ingest holds a shared lock.
            stamped, skipped = await asyncio.wait_for(
                SQLTaskRepository(heartbeat).stamp_heartbeats(
                    [task.id], worker.id, datetime.now(UTC)
                ),
                timeout=5,
            )
            assert task.id in stamped
            assert not skipped
            await heartbeat.commit()

            # Exclusive lock (requeue/cancel/settle) must wait for shared holders.
            exclusive = asyncio.create_task(
                SQLTaskRepository(exclusive_writer).get(task.id, exclusive=True)
            )
            await asyncio.sleep(0.3)
            assert not exclusive.done()
            await first.commit()
            await asyncio.sleep(0.3)
            assert not exclusive.done()
            await second.commit()
            await asyncio.wait_for(exclusive, timeout=5)
            await exclusive_writer.commit()
