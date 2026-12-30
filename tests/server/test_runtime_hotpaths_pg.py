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
"""PostgreSQL regression tests for server runtime and DB hot-path fixes."""

import asyncio
import hashlib
import uuid
from collections.abc import AsyncIterator
from datetime import UTC, datetime
from functools import partial
from typing import Any

import pytest
from pydantic import SecretStr
from sqlalchemy import event
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, async_sessionmaker

from conftest import (
    db_settings,
    lifespan_client,
    pg_session_with_engine,
    postgres_available,
)
from kitaru.api_models.v1.job import JobKind, JobStatus
from kitaru.api_models.v1.session import SessionOrigin
from kitaru.api_models.v1.task import TaskOnFailure
from kitaru.api_models.v1.worker import WorkerRuntime
from kitaru.server.adapters.db.blob_data_store import DatabaseBlobDataStore
from kitaru.server.adapters.db.encryption import AesGcmCipher
from kitaru.server.adapters.db.repositories.account_repository import (
    SQLAccountRepository,
)
from kitaru.server.adapters.db.repositories.agent_repository import SQLAgentRepository
from kitaru.server.adapters.db.repositories.agent_version_repository import (
    SQLAgentVersionRepository,
)
from kitaru.server.adapters.db.repositories.blob_repository import SQLBlobRepository
from kitaru.server.adapters.db.repositories.connection_repository import (
    SQLConnectionRepository,
)
from kitaru.server.adapters.db.repositories.import_repository import SQLImportRepository
from kitaru.server.adapters.db.repositories.job_repository import SQLJobRepository
from kitaru.server.adapters.db.repositories.plugin_repository import SQLPluginRepository
from kitaru.server.adapters.db.repositories.replay_repository import SQLReplayRepository
from kitaru.server.adapters.db.repositories.secret_repository import SQLSecretRepository
from kitaru.server.adapters.db.repositories.session_repository import (
    SQLSessionRepository,
)
from kitaru.server.adapters.db.repositories.task_repository import SQLTaskRepository
from kitaru.server.adapters.db.repositories.worker_repository import SQLWorkerRepository
from kitaru.server.application.events import EventDispatcher
from kitaru.server.application.interfaces.blob_data_store import BlobDataStores
from kitaru.server.application.models.auth import (
    AuthContext,
    WorkerAuthContext,
    WorkerPrincipal,
)
from kitaru.server.application.models.task import TaskPolicy
from kitaru.server.application.services.blob_service import BlobService
from kitaru.server.application.services.task_service import TaskService
from kitaru.server.application.services.task_spec import TaskSpecBuilder
from kitaru.server.application.services.task_transitions import TaskTransitions
from kitaru.server.domain.account import Account
from kitaru.server.domain.agent import Agent
from kitaru.server.domain.agent_version import AgentVersion, RunSpec
from kitaru.server.domain.blob import Blob, BlobStorageBackend
from kitaru.server.domain.connection import Connection
from kitaru.server.domain.job import Job
from kitaru.server.domain.plugin import Plugin, PluginKind, ScriptPluginSource
from kitaru.server.domain.secret import Secret
from kitaru.server.domain.session import Session
from kitaru.server.domain.task import AgentTask, EvaluationTask, Task
from kitaru.server.domain.worker import Worker
from kitaru.transport import IDEMPOTENCY_KEY_HEADER
from kitaru_test_support import UNSCOPED_WORKER_SCOPE


async def _chunks(*parts: bytes) -> AsyncIterator[bytes]:
    for part in parts:
        yield part


def _build_sql_task_service(session: AsyncSession, engine: AsyncEngine) -> TaskService:
    """Build a TaskService wired to real SQL repositories."""
    policy = TaskPolicy()
    cipher = AesGcmCipher("test-encryption-key")
    session_repository = SQLSessionRepository(session, engine)
    replay_repository = SQLReplayRepository(session)
    task_repository = SQLTaskRepository(session)
    job_repository = SQLJobRepository(session)
    spec_builder = TaskSpecBuilder(
        agent_version_repository=SQLAgentVersionRepository(session),
        plugin_repository=SQLPluginRepository(session),
        blob_repository=SQLBlobRepository(session),
        secret_repository=SQLSecretRepository(session, cipher),
        replay_repository=replay_repository,
        import_repository=SQLImportRepository(session),
        connection_repository=SQLConnectionRepository(session),
        session_repository=session_repository,
        policy=policy,
    )
    transitions = TaskTransitions(
        task_repository=task_repository,
        job_repository=job_repository,
        dispatcher=EventDispatcher(),
    )
    return TaskService(
        repository=task_repository,
        worker_repository=SQLWorkerRepository(session),
        session_repository=session_repository,
        job_repository=job_repository,
        replay_repository=replay_repository,
        spec_builder=spec_builder,
        transitions=transitions,
        policy=policy,
    )


async def test_concurrent_session_ingest_above_pool_limit_never_self_deadlocks() -> (
    None
):
    """Concurrent POST /sessions/ingest exceeding DB pool capacity returns zero 503s.

    With a small primary pool (pool_size=2, max_overflow=2 -> 4 connections)
    and 12 concurrent idempotent ingest requests, sharing the primary pool for
    out-of-band session number allocation deterministically deadlocks until
    DB_POOL_TIMEOUT_SECONDS returns 503. Routing counter writes to the
    dedicated auxiliary engine keeps every request succeeding promptly.
    """
    if not await postgres_available():
        pytest.skip("PostgreSQL is not reachable")

    settings = db_settings(
        DB_POOL_SIZE=2,
        DB_MAX_OVERFLOW=2,
        DB_POOL_TIMEOUT_SECONDS=5.0,
    )
    async with lifespan_client(settings) as client:
        agent = (
            await client.post("/api/v1/agents", json={"name": "pool-stress"})
        ).json()

        async def ingest_one(index: int) -> tuple[int, dict[str, Any]]:
            body = {
                "session": {
                    "agent_id": agent["id"],
                    "origin": "imported",
                    "status": "completed",
                    "external_id": f"concurrent-{index}",
                    "imported_from": "langfuse",
                    "inputs": None,
                    "outputs": None,
                },
                "nodes": [
                    {
                        "external_id": f"node-{index}",
                        "node_type": "llm_call",
                        "name": "call",
                        "status": "completed",
                        "inputs": None,
                        "outputs": None,
                        "attributes": None,
                    }
                ],
            }
            response = await client.post(
                "/api/v1/sessions/ingest",
                json=body,
                headers={IDEMPOTENCY_KEY_HEADER: str(uuid.uuid4())},
            )
            return response.status_code, response.json()

        outcomes = await asyncio.wait_for(
            asyncio.gather(*(ingest_one(i) for i in range(12))),
            timeout=15.0,
        )

    statuses = [status for status, _ in outcomes]
    assert statuses == [201] * 12
    numbers = sorted(payload["number"] for _, payload in outcomes)
    assert numbers == list(range(1, 13))


async def test_claim_tasks_uses_constant_sql_queries_for_25_evaluation_tasks() -> None:
    """Claiming 25 evaluator tasks across 25 jobs executes O(1) SQL queries."""
    if not await postgres_available():
        pytest.skip("PostgreSQL is not reachable")

    async with pg_session_with_engine() as (session, engine):
        cipher = AesGcmCipher("test-encryption-key")
        owner = await SQLAccountRepository(session).create(Account(name="owner"))
        agent = await SQLAgentRepository(session).create(
            Agent(owner_id=owner.id, name="eval-agent")
        )
        code_blob, _ = await SQLBlobRepository(session).create(
            Blob(
                owner_id=owner.id,
                sha256="a" * 64,
                size=4,
                media_type="text/x-python",
                stored_in=BlobStorageBackend.DATABASE,
            )
        )
        secret = await SQLSecretRepository(session, cipher).create(
            Secret(
                owner_id=owner.id,
                name="eval-secret",
                internal=True,
                values={"OPENAI_API_KEY": SecretStr("sk-test")},
            )
        )
        connection = await SQLConnectionRepository(session).create(
            Connection(
                owner_id=owner.id,
                name="eval-conn",
                provider="openai",
                env={"OPENAI_BASE_URL": "https://api.example.test"},
                secret_id=secret.id,
            )
        )
        plugin = await SQLPluginRepository(session).create(
            Plugin(owner_id=owner.id, kind=PluginKind.EVALUATOR, name="accuracy")
        )
        plugin_version = await SQLPluginRepository(session).create_version(
            plugin.id,
            ScriptPluginSource(blob_id=code_blob.id, entrypoint="score"),
            display_version=None,
        )
        worker = await SQLWorkerRepository(session).register(
            Worker(
                owner_id=owner.id,
                name="worker-batch",
                scope=UNSCOPED_WORKER_SCOPE,
                runtime=WorkerRuntime(platform="bare"),
                last_seen_at=datetime.now(UTC),
            )
        )

        jobs = await SQLJobRepository(session).create_many(
            [Job(owner_id=owner.id, kind=JobKind.EVALUATION) for _ in range(25)]
        )
        sessions: list[Session] = []
        for idx in range(25):
            stored_session = await SQLSessionRepository(session, engine).create(
                Session(
                    owner_id=owner.id,
                    agent_id=agent.id,
                    number=idx + 1,
                    origin=SessionOrigin.RECORDED,
                )
            )
            sessions.append(stored_session)
        await SQLTaskRepository(session).create_many(
            [
                EvaluationTask(
                    job_id=jobs[idx].id,
                    plugin_version_id=plugin_version.id,
                    input_session_id=sessions[idx].id,
                    connection_id=connection.id,
                )
                for idx in range(25)
            ]
        )
        await session.commit()

        task_service = _build_sql_task_service(session, engine)
        actor = WorkerAuthContext(
            account=owner, principal=WorkerPrincipal(worker_id=worker.id)
        )

        statements: list[str] = []

        def record_sql(
            conn: Any,
            cursor: Any,
            statement: str,
            parameters: Any,
            context: Any,
            executemany: bool,
        ) -> None:
            _ = conn, cursor, parameters, context, executemany
            statements.append(statement)

        event.listen(engine.sync_engine, "before_cursor_execute", record_sql)
        try:
            claimed = await task_service.claim_tasks(25, actor=actor)
        finally:
            event.remove(engine.sync_engine, "before_cursor_execute", record_sql)

        assert len(claimed) == 25
        # Previously ~175+ queries for 25 tasks; batched claim runs in O(1) (~12).
        assert len(statements) <= 18, f"Expected O(1) queries, got {len(statements)}"
        updated_jobs = await SQLJobRepository(session).get_many(
            [job.id for job in jobs]
        )
        assert all(job.status is JobStatus.RUNNING for job in updated_jobs.values())
        assert all(job.started_at is not None for job in updated_jobs.values())


async def test_claim_tasks_uses_constant_sql_queries_for_25_agent_tasks() -> None:
    """Claiming 25 agent tasks across 25 jobs executes O(1) SQL queries."""
    if not await postgres_available():
        pytest.skip("PostgreSQL is not reachable")

    async with pg_session_with_engine() as (session, engine):
        cipher = AesGcmCipher("test-encryption-key")
        owner = await SQLAccountRepository(session).create(Account(name="owner"))
        agent = await SQLAgentRepository(session).create(
            Agent(owner_id=owner.id, name="run-agent")
        )
        secret = await SQLSecretRepository(session, cipher).create(
            Secret(
                owner_id=owner.id,
                name="agent-secret",
                values={"TOKEN": SecretStr("secret-val")},
            )
        )
        version = await SQLAgentVersionRepository(session).create(
            AgentVersion(
                owner_id=owner.id,
                agent_id=agent.id,
                run_spec=RunSpec(command="echo hi", secret_ids=[secret.id]),
            )
        )
        worker = await SQLWorkerRepository(session).register(
            Worker(
                owner_id=owner.id,
                name="worker-agent",
                scope=UNSCOPED_WORKER_SCOPE,
                runtime=WorkerRuntime(platform="bare"),
                last_seen_at=datetime.now(UTC),
            )
        )
        jobs = await SQLJobRepository(session).create_many(
            [Job(owner_id=owner.id, kind=JobKind.SESSION_RUN) for _ in range(25)]
        )
        await SQLTaskRepository(session).create_many(
            [
                AgentTask(
                    job_id=jobs[idx].id,
                    agent_version_id=version.id,
                    inputs={"idx": idx},
                )
                for idx in range(25)
            ]
        )
        await session.commit()

        task_service = _build_sql_task_service(session, engine)
        actor = WorkerAuthContext(
            account=owner, principal=WorkerPrincipal(worker_id=worker.id)
        )

        statements: list[str] = []

        def record_sql(
            conn: Any,
            cursor: Any,
            statement: str,
            parameters: Any,
            context: Any,
            executemany: bool,
        ) -> None:
            _ = conn, cursor, parameters, context, executemany
            statements.append(statement)

        event.listen(engine.sync_engine, "before_cursor_execute", record_sql)
        try:
            claimed = await task_service.claim_tasks(25, actor=actor)
        finally:
            event.remove(engine.sync_engine, "before_cursor_execute", record_sql)

        assert len(claimed) == 25
        assert len(statements) <= 15, f"Expected O(1) queries, got {len(statements)}"
        assert all(item.spec.secret_env == {"TOKEN": "secret-val"} for item in claimed)


async def test_sql_has_non_terminal_and_advance_job_avoid_full_task_scan() -> None:
    """SQLTaskRepository.has_non_terminal matches task states and avoids list_by_job."""
    if not await postgres_available():
        pytest.skip("PostgreSQL is not reachable")

    async with pg_session_with_engine() as (session, engine):
        owner = await SQLAccountRepository(session).create(Account(name="owner"))
        agent = await SQLAgentRepository(session).create(
            Agent(owner_id=owner.id, name="agent")
        )
        version = await SQLAgentVersionRepository(session).create(
            AgentVersion(owner_id=owner.id, agent_id=agent.id)
        )
        job = await SQLJobRepository(session).create(
            Job(owner_id=owner.id, kind=JobKind.SESSION_RUN, status=JobStatus.RUNNING)
        )
        task_repo = SQLTaskRepository(session)
        job_repo = SQLJobRepository(session)
        assert await task_repo.has_non_terminal(job.id) is False

        now = datetime.now(UTC)
        worker = await SQLWorkerRepository(session).register(
            Worker(
                owner_id=owner.id,
                name="worker-adv",
                scope=UNSCOPED_WORKER_SCOPE,
                runtime=WorkerRuntime(platform="bare"),
                last_seen_at=now,
            )
        )
        tasks: list[Task] = []
        for _ in range(3):
            task = AgentTask(
                job_id=job.id,
                agent_version_id=version.id,
                on_failure=TaskOnFailure.ABORT,
            )
            task.claim(worker.id, now)
            task.start(now)
            tasks.append(await task_repo.create(task))
        await session.commit()

        assert await task_repo.has_non_terminal(job.id) is True

        transitions = TaskTransitions(
            task_repository=task_repo,
            job_repository=job_repo,
            dispatcher=EventDispatcher(),
        )

        statements: list[str] = []

        def record_sql(
            conn: Any,
            cursor: Any,
            statement: str,
            parameters: Any,
            context: Any,
            executemany: bool,
        ) -> None:
            _ = conn, cursor, parameters, context, executemany
            statements.append(statement)

        event.listen(engine.sync_engine, "before_cursor_execute", record_sql)
        try:
            await transitions.apply_status(
                tasks[0], partial(Task.complete, result=None, now=now)
            )
        finally:
            event.remove(engine.sync_engine, "before_cursor_execute", record_sql)

        assert any("EXISTS" in stmt for stmt in statements)
        assert not any("ORDER BY task.id ASC" in stmt for stmt in statements)

        await transitions.apply_status(
            tasks[1], partial(Task.complete, result=None, now=now)
        )
        assert await task_repo.has_non_terminal(job.id) is True

        await transitions.apply_status(
            tasks[2], partial(Task.complete, result=None, now=now)
        )
        assert await task_repo.has_non_terminal(job.id) is False
        assert (await job_repo.get(job.id)).status is JobStatus.COMPLETED


async def test_concurrent_blob_uploads_dedup_safely_against_postgres() -> None:
    """Concurrent identical uploads deduplicate cleanly without losing content."""
    if not await postgres_available():
        pytest.skip("PostgreSQL is not reachable")

    async with pg_session_with_engine() as (seed_session, engine):
        owner = await SQLAccountRepository(seed_session).create(Account(name="owner"))
        await seed_session.commit()
        actor = AuthContext(account=owner)

        session_factory = async_sessionmaker(
            bind=engine, class_=AsyncSession, expire_on_commit=False
        )
        payload = b"concurrent-dedup-blob-payload" * 32
        expected_sha = hashlib.sha256(payload).hexdigest()

        async def upload_once() -> tuple[Blob, bool]:
            async with session_factory() as db_session:
                store = DatabaseBlobDataStore(db_session)
                service = BlobService(
                    repository=SQLBlobRepository(db_session),
                    data_stores=BlobDataStores(
                        {BlobStorageBackend.DATABASE: store},
                        BlobStorageBackend.DATABASE,
                    ),
                    max_size_bytes=1024 * 1024,
                )
                result = await service.upload_blob(
                    _chunks(payload), media_type="application/octet-stream", actor=actor
                )
                await db_session.commit()
                return result

        first, second = await asyncio.gather(upload_once(), upload_once())
        assert first[0].id == second[0].id
        assert first[0].sha256 == expected_sha
        assert sorted([first[1], second[1]]) == [False, True]

        # A subsequent upload hits the pre-put registry check and skips put().
        async with session_factory() as db_session:
            store = DatabaseBlobDataStore(db_session)
            put_called = False
            original_put = store.put

            async def recording_put(sha256: str, data: bytes) -> None:
                nonlocal put_called
                put_called = True
                await original_put(sha256, data)

            store.put = recording_put  # type: ignore[method-assign]
            service = BlobService(
                repository=SQLBlobRepository(db_session),
                data_stores=BlobDataStores(
                    {BlobStorageBackend.DATABASE: store},
                    BlobStorageBackend.DATABASE,
                ),
                max_size_bytes=1024 * 1024,
            )
            third_blob, created_third = await service.upload_blob(
                _chunks(payload), media_type="application/octet-stream", actor=actor
            )
            assert created_third is False
            assert third_blob.id == first[0].id
            assert put_called is False
            _, downloaded = await service.download_blob(third_blob.id, actor=actor)
            assert downloaded == payload
