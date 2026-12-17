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
"""PostgreSQL locking tests for task-principal session write guards."""

import asyncio
import uuid
from datetime import UTC, datetime
from typing import Literal

import pytest
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from conftest import pg_session_with_engine, postgres_available
from kitaru.api_models.v1.evaluation import EvaluationDataType
from kitaru.api_models.v1.filter import FilterOp
from kitaru.api_models.v1.job import JobKind, JobStatus
from kitaru.api_models.v1.session import SessionOrigin, SessionStatus
from kitaru.api_models.v1.session_node import NodeStatus, NodeType
from kitaru.api_models.v1.task import TaskStatus
from kitaru.server.adapters.db.repositories.account_repository import (
    SQLAccountRepository,
)
from kitaru.server.adapters.db.repositories.agent_repository import SQLAgentRepository
from kitaru.server.adapters.db.repositories.agent_version_repository import (
    SQLAgentVersionRepository,
)
from kitaru.server.adapters.db.repositories.evaluation_repository import (
    SQLEvaluationRepository,
)
from kitaru.server.adapters.db.repositories.import_repository import (
    SQLImportRepository,
)
from kitaru.server.adapters.db.repositories.job_repository import SQLJobRepository
from kitaru.server.adapters.db.repositories.replay_repository import (
    SQLReplayRepository,
)
from kitaru.server.adapters.db.repositories.session_node_repository import (
    SQLSessionNodeRepository,
)
from kitaru.server.adapters.db.repositories.session_repository import (
    SQLSessionRepository,
)
from kitaru.server.adapters.db.repositories.task_repository import SQLTaskRepository
from kitaru.server.application.models.auth import TaskAuthContext, TaskPrincipal
from kitaru.server.application.models.evaluation import (
    EvaluationCreate,
    EvaluationFilter,
)
from kitaru.server.application.models.session import SessionUpdate
from kitaru.server.application.models.session_node import (
    SessionNodeFilter,
    SessionNodeUpsert,
)
from kitaru.server.application.services.evaluation_service import EvaluationService
from kitaru.server.application.services.session_node_service import SessionNodeService
from kitaru.server.application.services.session_service import SessionService
from kitaru.server.domain.account import Account
from kitaru.server.domain.agent import Agent
from kitaru.server.domain.agent_version import AgentVersion
from kitaru.server.domain.job import Job
from kitaru.server.domain.session import Session
from kitaru.server.domain.task import AgentTask, TaskNotRunning
from kitaru.server.filtering import FilterCondition
from kitaru_test_support import build_payload_store


async def _wait_for_lock_wait(
    session_factory: async_sessionmaker[AsyncSession],
) -> None:
    """Return once a backend on this database waits on a row lock."""
    async with session_factory() as session:
        for _ in range(400):
            rows = (
                await session.execute(
                    text(
                        "SELECT pid FROM pg_stat_activity "
                        "WHERE wait_event_type = 'Lock' "
                        "AND datname = current_database()"
                    )
                )
            ).all()
            await session.rollback()
            if rows:
                return
            await asyncio.sleep(0.01)
    raise AssertionError("Timed out waiting for a transaction to block on a row lock")


@pytest.mark.parametrize("operation", ["update_session", "ingest_nodes", "evaluate"])
async def test_task_write_locks_task_before_session_and_rejects_after_terminal_commit(
    operation: Literal["update_session", "ingest_nodes", "evaluate"],
) -> None:
    """Task writes wait on the task lock without locking the session, then fail 409."""
    if not await postgres_available():
        pytest.skip("PostgreSQL is not reachable")

    async with pg_session_with_engine() as (seed_session, engine):
        now = datetime.now(UTC)
        owner = await SQLAccountRepository(seed_session).create(Account(name="owner"))
        agent = await SQLAgentRepository(seed_session).create(
            Agent(owner_id=owner.id, name="agent")
        )
        agent_version = await SQLAgentVersionRepository(seed_session).create(
            AgentVersion(owner_id=owner.id, agent_id=agent.id)
        )
        job = await SQLJobRepository(seed_session).create(
            Job(owner_id=owner.id, kind=JobKind.SESSION_RUN, status=JobStatus.RUNNING)
        )
        task = await SQLTaskRepository(seed_session).create(
            AgentTask(
                job_id=job.id,
                agent_version_id=agent_version.id,
                status=TaskStatus.RUNNING,
                attempt=1,
                claimed_at=now,
                heartbeat_at=now,
                started_at=now,
            )
        )
        initial_status = (
            SessionStatus.COMPLETED
            if operation == "evaluate"
            else SessionStatus.IN_PROGRESS
        )
        session_row = await SQLSessionRepository(seed_session, engine).create(
            Session(
                owner_id=owner.id,
                agent_id=agent.id,
                agent_version_id=agent_version.id,
                task_id=task.id,
                origin=SessionOrigin.RECORDED,
                number=1,
                status=initial_status,
                name="before",
            )
        )
        await seed_session.commit()

        session_factory = async_sessionmaker(
            bind=engine, class_=AsyncSession, expire_on_commit=False
        )
        actor = TaskAuthContext(
            account=owner,
            principal=TaskPrincipal(
                task_id=task.id,
                attempt=1,
                worker_id=uuid.uuid4(),
                job_id=job.id,
            ),
        )
        payload_store = build_payload_store().store

        async def run_write() -> str:
            async with session_factory() as db:
                try:
                    if operation == "update_session":
                        service = SessionService(
                            repository=SQLSessionRepository(db, engine),
                            task_repository=SQLTaskRepository(db),
                            agent_version_repository=SQLAgentVersionRepository(db),
                            replay_repository=SQLReplayRepository(db),
                            import_repository=SQLImportRepository(db),
                            payload_store=payload_store,
                        )
                        await service.update_session(
                            session_row.id, SessionUpdate(name="after"), actor=actor
                        )
                    elif operation == "ingest_nodes":
                        node_service = SessionNodeService(
                            repository=SQLSessionNodeRepository(db),
                            session_repository=SQLSessionRepository(db, engine),
                            task_repository=SQLTaskRepository(db),
                            payload_store=payload_store,
                        )
                        await node_service.ingest_nodes(
                            session_row.id,
                            [
                                SessionNodeUpsert(
                                    external_id="n0",
                                    node_type=NodeType.LLM_CALL,
                                    name="call",
                                    status=NodeStatus.COMPLETED,
                                )
                            ],
                            actor=actor,
                        )
                    else:
                        eval_service = EvaluationService(
                            repository=SQLEvaluationRepository(db),
                            session_repository=SQLSessionRepository(db, engine),
                            task_repository=SQLTaskRepository(db),
                        )
                        await eval_service.create_evaluations(
                            session_row.id,
                            [
                                EvaluationCreate(
                                    name="accuracy",
                                    data_type=EvaluationDataType.FLOAT,
                                    score=1.0,
                                )
                            ],
                            actor=actor,
                        )
                    await db.commit()
                    return "ok"
                except TaskNotRunning:
                    await db.rollback()
                    return "TaskNotRunning"

        async with session_factory() as holder:
            locked_task = await SQLTaskRepository(holder).get(task.id, exclusive=True)
            writer = asyncio.create_task(run_write())
            await _wait_for_lock_wait(session_factory)

            # While the writer waits on the task row lock, the session row must
            # remain unlocked, proving task -> session lock order.
            async with session_factory() as probe:
                probe_id = (
                    await probe.execute(
                        text("SELECT id FROM session WHERE id = :id FOR UPDATE NOWAIT"),
                        {"id": session_row.id},
                    )
                ).scalar_one()
                assert probe_id == session_row.id
                await probe.rollback()

            locked_task.complete(result=None, now=datetime.now(UTC))
            await SQLTaskRepository(holder).update(locked_task)
            await holder.commit()

        result = await asyncio.wait_for(writer, timeout=15)
        assert result == "TaskNotRunning"

        async with session_factory() as verify:
            stored_session = await SQLSessionRepository(verify, engine).get(
                session_row.id, include_payloads=False
            )
            assert stored_session.name == "before"
            stored_nodes, _ = await SQLSessionNodeRepository(verify).query(
                SessionNodeFilter(session_id=session_row.id)
            )
            assert stored_nodes == []
            stored_evals, _ = await SQLEvaluationRepository(verify).query(
                EvaluationFilter(
                    expression=FilterCondition(
                        field="session_id", op=FilterOp.EQ, value=session_row.id
                    )
                )
            )
            assert stored_evals == []
