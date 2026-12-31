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

import pytest
from sqlalchemy import text
from sqlalchemy.ext.asyncio import async_sessionmaker

from conftest import pg_session_with_engine, postgres_available
from kitaru.api_models.v1.job import JobKind, JobStatus
from kitaru.server.adapters.db.repositories.account_repository import (
    SQLAccountRepository,
)
from kitaru.server.adapters.db.repositories.job_repository import SQLJobRepository
from kitaru.server.adapters.db.repositories.task_repository import SQLTaskRepository
from kitaru.server.domain.account import Account
from kitaru.server.domain.job import Job
from kitaru.server.domain.task import ImportTask


async def test_shared_lock_admits_readers_and_holds_back_writers() -> None:
    """Shared holders do not wait for each other and a writer waits for both."""
    if not await postgres_available():
        pytest.skip("PostgreSQL is not reachable")
    async with pg_session_with_engine() as (seed, engine):
        owner = await SQLAccountRepository(seed).create(Account(name="owner"))
        job = await SQLJobRepository(seed).create(
            Job(owner_id=owner.id, kind=JobKind.IMPORT, status=JobStatus.PENDING)
        )
        task = await SQLTaskRepository(seed).create(
            ImportTask(job_id=job.id, import_id=uuid.uuid4())
        )
        await seed.commit()
        factory = async_sessionmaker(engine, expire_on_commit=False)
        async with factory() as first, factory() as second, factory() as writer:
            await SQLTaskRepository(first).get(task.id, shared=True)
            await asyncio.wait_for(
                SQLTaskRepository(second).get(task.id, shared=True), timeout=5
            )
            update = asyncio.create_task(
                writer.execute(
                    text("UPDATE task SET status = status WHERE id = :id"),
                    {"id": task.id},
                )
            )
            await asyncio.sleep(0.3)
            assert not update.done()
            await first.commit()
            await asyncio.sleep(0.3)
            assert not update.done()
            await second.commit()
            await asyncio.wait_for(update, timeout=5)
            await writer.commit()
