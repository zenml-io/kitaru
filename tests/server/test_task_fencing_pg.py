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
"""PostgreSQL regression tests for task heartbeat and attempt fencing."""

import asyncio
import uuid
from datetime import UTC, datetime
from typing import Any

import httpx
import pytest
from sqlalchemy import select, text
from sqlalchemy.exc import DBAPIError
from sqlalchemy.ext.asyncio import (
    AsyncEngine,
    AsyncSession,
    async_sessionmaker,
    create_async_engine,
)

from conftest import (
    db_settings,
    lifespan_client,
    pg_session_with_engine,
    postgres_available,
)
from kitaru.api_models.v1.job import JobKind
from kitaru.api_models.v1.task import TaskKind, TaskStatus
from kitaru.api_models.v1.worker import WorkerClaim, WorkerRuntime, WorkerScope
from kitaru.server.adapters.db.orm.session import SessionORM
from kitaru.server.adapters.db.orm.task import TaskORM
from kitaru.server.adapters.db.repositories.account_repository import (
    SQLAccountRepository,
)
from kitaru.server.adapters.db.repositories.agent_repository import SQLAgentRepository
from kitaru.server.adapters.db.repositories.agent_version_repository import (
    SQLAgentVersionRepository,
)
from kitaru.server.adapters.db.repositories.job_repository import SQLJobRepository
from kitaru.server.adapters.db.repositories.task_repository import SQLTaskRepository
from kitaru.server.adapters.db.repositories.worker_repository import (
    SQLWorkerRepository,
)
from kitaru.server.database.service import DatabaseService
from kitaru.server.domain.account import Account
from kitaru.server.domain.agent import Agent
from kitaru.server.domain.agent_version import AgentVersion
from kitaru.server.domain.job import Job
from kitaru.server.domain.task import AgentTask
from kitaru.server.domain.worker import Worker

RUNTIME = {"platform": "bare"}


def _bearer(token: str) -> dict[str, str]:
    """Build an Authorization header for a bearer token."""
    return {"Authorization": f"Bearer {token}"}


def _node_payload(external_id: str) -> dict[str, Any]:
    """Build a minimal valid node ingestion request body."""
    return {
        "nodes": [
            {
                "external_id": external_id,
                "node_type": "llm_call",
                "name": "call",
                "status": "completed",
                "inputs": {},
                "outputs": {},
                "attributes": {},
            }
        ]
    }


async def _seed_running_task(
    session: AsyncSession,
) -> tuple[uuid.UUID, uuid.UUID]:
    """Seed one running agent task and return ``(task_id, worker_id)``."""
    owner = await SQLAccountRepository(session).create(Account(name="owner"))
    agent = await SQLAgentRepository(session).create(
        Agent(owner_id=owner.id, name="assistant")
    )
    version = await SQLAgentVersionRepository(session).create(
        AgentVersion(owner_id=owner.id, agent_id=agent.id)
    )
    job = await SQLJobRepository(session).create(
        Job(owner_id=owner.id, kind=JobKind.SESSION_RUN)
    )
    worker = await SQLWorkerRepository(session).register(
        Worker(
            owner_id=owner.id,
            name="worker-1",
            scope=WorkerScope(claims=[WorkerClaim(kind=TaskKind.AGENT)]),
            runtime=WorkerRuntime(platform="bare"),
            last_seen_at=datetime.now(UTC),
        )
    )
    now = datetime.now(UTC)
    task = AgentTask(job_id=job.id, agent_version_id=version.id)
    task.claim(worker.id, now)
    task.start(now)
    stored = await SQLTaskRepository(session).create(task)
    await session.commit()
    return stored.id, worker.id


def _session_factory(engine: AsyncEngine) -> async_sessionmaker[AsyncSession]:
    """Build an async session factory bound to the test engine."""
    return async_sessionmaker(bind=engine, class_=AsyncSession, expire_on_commit=False)


async def _wait_for_lock_waiter(
    factory: async_sessionmaker[AsyncSession],
    query_fragment: str,
    timeout: float = 5.0,
) -> None:
    """Wait until PostgreSQL reports a backend blocked on a row lock."""
    deadline = asyncio.get_running_loop().time() + timeout
    while asyncio.get_running_loop().time() < deadline:
        async with factory() as probe:
            count = await probe.scalar(
                text(
                    "SELECT count(*) FROM pg_stat_activity "
                    "WHERE datname = current_database() "
                    "AND pid <> pg_backend_pid() "
                    "AND wait_event_type = 'Lock' "
                    "AND query ILIKE :pattern"
                ),
                {"pattern": f"%{query_fragment}%"},
            )
            if count and count > 0:
                return
        await asyncio.sleep(0.02)
    raise AssertionError(
        f"Timed out waiting for a PostgreSQL lock waiter matching {query_fragment!r}"
    )


async def _setup_import_task(
    client: httpx.AsyncClient,
) -> tuple[str, str, str, str, str]:
    """Create an import task, claim it, and return ids and bearer tokens.

    Returns:
        ``(agent_id, worker_id, worker_token, task_id, task_token)``.
    """
    agent = (await client.post("/api/v1/agents", json={"name": "fencing-agent"})).json()
    script_blob = (
        await client.post(
            "/api/v1/blobs",
            files={"file": ("importer.py", b"def run(): pass\n", "text/plain")},
        )
    ).json()
    importer = (await client.post("/api/v1/importers", json={"name": "imp-1"})).json()
    version_resp = await client.post(
        f"/api/v1/importers/{importer['id']}/versions",
        json={
            "source": {
                "type": "script",
                "blob_id": script_blob["id"],
                "entrypoint": "run",
            }
        },
    )
    assert version_resp.status_code in (200, 201), version_resp.text
    payload_blob = (
        await client.post(
            "/api/v1/blobs",
            files={"file": ("payload.json", b"[]", "application/json")},
        )
    ).json()
    imp_resp = await client.post(
        "/api/v1/imports",
        json={
            "agent_id": agent["id"],
            "importer": "imp-1",
            "source": {"type": "blob", "blob_id": payload_blob["id"]},
        },
    )
    assert imp_resp.status_code == 201, imp_resp.text
    worker_resp = await client.post(
        "/api/v1/workers",
        json={
            "name": "importer-worker",
            "scope": {"claims": [{"kind": "importer"}]},
            "runtime": RUNTIME,
        },
    )
    assert worker_resp.status_code in (200, 201), worker_resp.text
    worker_body = worker_resp.json()
    worker_id = worker_body["worker"]["id"]
    worker_token = worker_body["token"]
    claim_resp = await client.post(
        "/api/v1/tasks/claim",
        json={"max_tasks": 1},
        headers=_bearer(worker_token),
    )
    assert claim_resp.status_code == 200, claim_resp.text
    entry = claim_resp.json()["tasks"][0]
    return agent["id"], worker_id, worker_token, entry["task"]["id"], entry["token"]


@pytest.mark.parametrize("target_action", ["complete", "requeue", "cancel_request"])
async def test_stamp_heartbeats_does_not_skip_tasks_that_complete_or_requeue(
    target_action: str,
) -> None:
    """A task committed terminal, requeued, or canceled mid-tick is not skipped."""
    if not await postgres_available():
        pytest.skip("PostgreSQL is not reachable")

    async with pg_session_with_engine() as (seed_session, engine):
        task_id, worker_id = await _seed_running_task(seed_session)
        factory = _session_factory(engine)

        # Hold an exclusive lock on the task while stamp_heartbeats runs its
        # SKIP LOCKED update, then commit the transition before the unlocked
        # post-check runs. The row must land in neither `stamped` nor `skipped`.
        async with factory() as hb_session:
            repo = SQLTaskRepository(hb_session)
            orig_execute = hb_session.execute

            async def execute_with_concurrent_transition(
                *args: Any, **kwargs: Any
            ) -> Any:
                hb_session.execute = orig_execute  # type: ignore[method-assign]
                async with factory() as writer_session:
                    writer_repo = SQLTaskRepository(writer_session)
                    locked_task = await writer_repo.get(task_id, exclusive=True)
                    if target_action == "complete":
                        locked_task.complete(None, datetime.now(UTC))
                    elif target_action == "requeue":
                        locked_task.requeue()
                    else:
                        locked_task.request_cancel(datetime.now(UTC))
                    await writer_repo.update(locked_task)
                    result = await asyncio.wait_for(
                        orig_execute(*args, **kwargs), timeout=5
                    )
                    await writer_session.commit()
                    return result

            hb_session.execute = execute_with_concurrent_transition  # type: ignore[method-assign]
            stamped, skipped = await asyncio.wait_for(
                repo.stamp_heartbeats([task_id], worker_id, datetime.now(UTC)),
                timeout=5,
            )
            await hb_session.commit()

        assert stamped == {}
        assert skipped == set()


async def test_stamp_heartbeats_stamps_task_held_under_shared_fencing_lock() -> None:
    """FOR NO KEY UPDATE SKIP LOCKED does not skip a task held under FOR KEY SHARE."""
    if not await postgres_available():
        pytest.skip("PostgreSQL is not reachable")
    async with pg_session_with_engine() as (seed_session, engine):
        task_id, worker_id = await _seed_running_task(seed_session)
        factory = _session_factory(engine)
        now = datetime.now(UTC)

        async with factory() as fenced_session:
            locked = await SQLTaskRepository(fenced_session).lock_shared(task_id)
            assert locked.status is TaskStatus.RUNNING

            async with factory() as hb_session:
                stamped, skipped = await asyncio.wait_for(
                    SQLTaskRepository(hb_session).stamp_heartbeats(
                        [task_id], worker_id, now
                    ),
                    timeout=5,
                )
                await hb_session.commit()
                reloaded = await SQLTaskRepository(hb_session).get(task_id)

            await fenced_session.rollback()

        assert stamped == {task_id: None}
        assert skipped == set()
        assert reloaded.heartbeat_at == now


async def test_lock_shared_refreshes_identity_map_after_transition() -> None:
    """lock_shared blocks on an exclusive transition and refreshes a cached ORM row."""
    if not await postgres_available():
        pytest.skip("PostgreSQL is not reachable")
    async with pg_session_with_engine() as (seed_session, engine):
        task_id, _worker_id = await _seed_running_task(seed_session)
        factory = _session_factory(engine)

        async with factory() as reader_session:
            # Keep a strong reference to the ORM row so SQLAlchemy's weak-ref
            # identity map retains it across the concurrent update. Without
            # populate_existing=True, lock_shared would return stale RUNNING.
            cached_row = await reader_session.get(TaskORM, task_id)
            assert cached_row is not None
            assert cached_row.status == TaskStatus.RUNNING.value

            writer_locked = asyncio.Event()
            release_writer = asyncio.Event()

            async def requeue_task() -> None:
                async with factory() as writer_session:
                    writer_repo = SQLTaskRepository(writer_session)
                    locked = await writer_repo.get(task_id, exclusive=True)
                    writer_locked.set()
                    await asyncio.wait_for(release_writer.wait(), timeout=5)
                    locked.requeue()
                    await writer_repo.update(locked)
                    await writer_session.commit()

            writer_task = asyncio.create_task(requeue_task())
            await asyncio.wait_for(writer_locked.wait(), timeout=5)

            reader_repo = SQLTaskRepository(reader_session)
            shared_waiter = asyncio.create_task(reader_repo.lock_shared(task_id))
            await _wait_for_lock_waiter(factory, "FOR KEY SHARE")
            assert not shared_waiter.done()

            release_writer.set()
            await asyncio.wait_for(writer_task, timeout=5)
            refreshed = await asyncio.wait_for(shared_waiter, timeout=5)
            assert refreshed.status is TaskStatus.PENDING
            assert cached_row.status == TaskStatus.PENDING.value


async def test_task_token_fenced_after_terminal_status() -> None:
    """Terminated task tokens cannot mutate sessions or fetch specs."""
    settings = db_settings(DB_POOL_SIZE=20, DB_MAX_OVERFLOW=10)
    async with lifespan_client(settings) as client:
        (
            agent_id,
            _worker_id,
            _worker_token,
            task_id,
            task_token,
        ) = await _setup_import_task(client)
        task_headers = _bearer(task_token)

        # Claimed task can fetch its spec before moving to running.
        assert (
            await client.get(f"/api/v1/tasks/{task_id}/spec", headers=task_headers)
        ).status_code == 200

        start_resp = await client.patch(
            f"/api/v1/tasks/{task_id}",
            json={"status": "running"},
            headers=task_headers,
        )
        assert start_resp.status_code == 200, start_resp.text

        session_resp = await client.post(
            "/api/v1/sessions",
            json={
                "agent_id": agent_id,
                "origin": "imported",
                "inputs": {},
                "outputs": {},
            },
            headers=task_headers,
        )
        assert session_resp.status_code == 201, session_resp.text
        session_id = session_resp.json()["id"]

        # Fail the task (attempt stays 1).
        fail_resp = await client.patch(
            f"/api/v1/tasks/{task_id}",
            json={"status": "failed", "error": "boom"},
            headers=task_headers,
        )
        assert fail_resp.status_code == 200, fail_resp.text
        assert fail_resp.json()["attempt"] == 1

        node_resp = await client.post(
            f"/api/v1/sessions/{session_id}/nodes",
            json=_node_payload("late-node"),
            headers=task_headers,
        )
        patch_resp = await client.patch(
            f"/api/v1/sessions/{session_id}",
            json={"name": "late-rename"},
            headers=task_headers,
        )
        spec_resp = await client.get(
            f"/api/v1/tasks/{task_id}/spec", headers=task_headers
        )
        account_spec_resp = await client.get(f"/api/v1/tasks/{task_id}/spec")

        assert node_resp.status_code == 409, node_resp.text
        assert "is not running" in node_resp.json()["detail"]
        assert patch_resp.status_code == 409, patch_resp.text
        assert "is not running" in patch_resp.json()["detail"]
        assert spec_resp.status_code == 409, spec_resp.text
        assert "is not in flight" in spec_resp.json()["detail"]
        assert account_spec_resp.status_code == 200, account_spec_resp.text


async def test_task_token_fenced_after_requeue_and_reclaim() -> None:
    """Requeued and superseded attempt-1 tokens fail while attempt 2 succeeds."""
    settings = db_settings(DB_POOL_SIZE=20, DB_MAX_OVERFLOW=10)
    async with lifespan_client(settings) as client:
        (
            agent_id,
            _worker_id,
            worker_token,
            task_id,
            attempt_1_token,
        ) = await _setup_import_task(client)
        attempt_1_headers = _bearer(attempt_1_token)
        start_resp = await client.patch(
            f"/api/v1/tasks/{task_id}",
            json={"status": "running"},
            headers=attempt_1_headers,
        )
        assert start_resp.status_code == 200, start_resp.text
        session_resp = await client.post(
            "/api/v1/sessions",
            json={
                "agent_id": agent_id,
                "origin": "imported",
                "inputs": {},
                "outputs": {},
            },
            headers=attempt_1_headers,
        )
        assert session_resp.status_code == 201, session_resp.text
        session_id = session_resp.json()["id"]

        # Deterministically requeue the task to PENDING (attempt stays 1).
        engine = create_async_engine(DatabaseService.generate_database_uri(settings))
        try:
            factory = _session_factory(engine)
            async with factory() as db_session:
                repo = SQLTaskRepository(db_session)
                locked = await repo.get(uuid.UUID(task_id), exclusive=True)
                locked.requeue()
                await repo.update(locked)
                await db_session.commit()
        finally:
            await engine.dispose()

        # While PENDING on attempt 1, all three endpoints must reject attempt 1.
        pending_node = await client.post(
            f"/api/v1/sessions/{session_id}/nodes",
            json=_node_payload("requeued-node"),
            headers=attempt_1_headers,
        )
        pending_patch = await client.patch(
            f"/api/v1/sessions/{session_id}",
            json={"name": "requeued-rename"},
            headers=attempt_1_headers,
        )
        pending_spec = await client.get(
            f"/api/v1/tasks/{task_id}/spec", headers=attempt_1_headers
        )
        assert pending_node.status_code == 409, pending_node.text
        assert "is not running" in pending_node.json()["detail"]
        assert pending_patch.status_code == 409, pending_patch.text
        assert "is not running" in pending_patch.json()["detail"]
        assert pending_spec.status_code == 409, pending_spec.text
        assert "is not in flight" in pending_spec.json()["detail"]

        # Reclaim and start attempt 2 on the same task; attempt 1 is now
        # superseded (TaskAttemptMismatch) while attempt 2 succeeds on the same
        # import session and task.
        reclaim_resp = await client.post(
            "/api/v1/tasks/claim",
            json={"max_tasks": 1},
            headers=_bearer(worker_token),
        )
        assert reclaim_resp.status_code == 200, reclaim_resp.text
        entry_2 = reclaim_resp.json()["tasks"][0]
        assert entry_2["task"]["id"] == task_id
        assert entry_2["task"]["attempt"] == 2
        attempt_2_headers = _bearer(entry_2["token"])
        assert (
            await client.patch(
                f"/api/v1/tasks/{task_id}",
                json={"status": "running"},
                headers=attempt_2_headers,
            )
        ).status_code == 200

        stale_node = await client.post(
            f"/api/v1/sessions/{session_id}/nodes",
            json=_node_payload("stale-attempt-node"),
            headers=attempt_1_headers,
        )
        stale_patch = await client.patch(
            f"/api/v1/sessions/{session_id}",
            json={"name": "stale-attempt-rename"},
            headers=attempt_1_headers,
        )
        stale_spec = await client.get(
            f"/api/v1/tasks/{task_id}/spec", headers=attempt_1_headers
        )
        assert stale_node.status_code == 409, stale_node.text
        assert "attempt" in stale_node.json()["detail"]
        assert stale_patch.status_code == 409, stale_patch.text
        assert "attempt" in stale_patch.json()["detail"]
        assert stale_spec.status_code == 409, stale_spec.text
        assert "attempt" in stale_spec.json()["detail"]

        ok_node = await client.post(
            f"/api/v1/sessions/{session_id}/nodes",
            json=_node_payload("attempt-2-node"),
            headers=attempt_2_headers,
        )
        ok_patch = await client.patch(
            f"/api/v1/sessions/{session_id}",
            json={"name": "attempt-2-rename"},
            headers=attempt_2_headers,
        )
        ok_spec = await client.get(
            f"/api/v1/tasks/{task_id}/spec", headers=attempt_2_headers
        )
        assert ok_node.status_code == 200, ok_node.text
        assert ok_patch.status_code == 200, ok_patch.text
        assert ok_spec.status_code == 200, ok_spec.text


@pytest.mark.parametrize("endpoint", ["patch_session", "ingest_nodes"])
async def test_session_writes_acquire_task_lock_before_session_lock(
    endpoint: str,
) -> None:
    """Session writes hold FOR KEY SHARE on the task before blocking on the session."""
    settings = db_settings(DB_POOL_SIZE=20, DB_MAX_OVERFLOW=10)
    async with lifespan_client(settings) as client:
        (
            agent_id,
            _worker_id,
            _worker_token,
            task_id,
            task_token,
        ) = await _setup_import_task(client)
        task_headers = _bearer(task_token)
        assert (
            await client.patch(
                f"/api/v1/tasks/{task_id}",
                json={"status": "running"},
                headers=task_headers,
            )
        ).status_code == 200
        session_resp = await client.post(
            "/api/v1/sessions",
            json={
                "agent_id": agent_id,
                "origin": "imported",
                "inputs": {},
                "outputs": {},
            },
            headers=task_headers,
        )
        assert session_resp.status_code == 201, session_resp.text
        session_id = session_resp.json()["id"]

        engine = create_async_engine(DatabaseService.generate_database_uri(settings))
        try:
            factory = _session_factory(engine)
            async with factory() as holder_session:
                # Hold FOR UPDATE on the session row so the HTTP write blocks
                # when it reaches SessionRepository.get(..., exclusive=True).
                await holder_session.execute(
                    select(SessionORM)
                    .where(SessionORM.id == uuid.UUID(session_id))
                    .with_for_update()
                )

                if endpoint == "patch_session":
                    request_task = asyncio.create_task(
                        client.patch(
                            f"/api/v1/sessions/{session_id}",
                            json={"name": "ordered-lock"},
                            headers=task_headers,
                        )
                    )
                else:
                    request_task = asyncio.create_task(
                        client.post(
                            f"/api/v1/sessions/{session_id}/nodes",
                            json=_node_payload("ordered-lock-node"),
                            headers=task_headers,
                        )
                    )

                await _wait_for_lock_waiter(factory, "FROM session")
                assert not request_task.done()

                # Because the write locked Task (FOR KEY SHARE) BEFORE waiting
                # on Session (FOR UPDATE), an exclusive NOWAIT lock on Task
                # must fail immediately with lock_not_available.
                async with factory() as probe_session:
                    with pytest.raises(DBAPIError):
                        await probe_session.execute(
                            select(TaskORM.id)
                            .where(TaskORM.id == uuid.UUID(task_id))
                            .with_for_update(nowait=True)
                        )

                await holder_session.rollback()

            response = await asyncio.wait_for(request_task, timeout=5)
            assert response.status_code == 200, response.text
        finally:
            await engine.dispose()


async def test_concurrent_session_writes_and_task_failure_never_deadlock() -> None:
    """Session writes racing task termination preserve Task->Session lock order."""
    settings = db_settings(DB_POOL_SIZE=20, DB_MAX_OVERFLOW=10)
    async with lifespan_client(settings) as client:
        agent = (
            await client.post("/api/v1/agents", json={"name": "race-agent"})
        ).json()
        version = (
            await client.post(
                f"/api/v1/agents/{agent['id']}/versions",
                json={"run_spec": {"command": "run.sh", "timeout_seconds": 60}},
            )
        ).json()
        worker_resp = await client.post(
            "/api/v1/workers",
            json={
                "name": "race-worker",
                "scope": {"claims": [{"kind": "agent"}]},
                "runtime": RUNTIME,
            },
        )
        worker_token = worker_resp.json()["token"]

        for iteration in range(5):
            run_resp = await client.post(
                "/api/v1/session-runs",
                json={"agent_version_id": version["id"], "inputs": {"i": iteration}},
            )
            assert run_resp.status_code == 201, run_resp.text
            claim_resp = await client.post(
                "/api/v1/tasks/claim",
                json={"max_tasks": 1},
                headers=_bearer(worker_token),
            )
            entry = claim_resp.json()["tasks"][0]
            task_id = entry["task"]["id"]
            task_headers = _bearer(entry["token"])

            assert (
                await client.patch(
                    f"/api/v1/tasks/{task_id}",
                    json={"status": "running"},
                    headers=task_headers,
                )
            ).status_code == 200
            session_resp = await client.post(
                "/api/v1/sessions",
                json={
                    "agent_id": agent["id"],
                    "origin": "recorded",
                    "inputs": {},
                    "outputs": {},
                },
                headers=task_headers,
            )
            assert session_resp.status_code == 201, session_resp.text
            session_id = session_resp.json()["id"]

            responses = await asyncio.gather(
                client.patch(
                    f"/api/v1/sessions/{session_id}",
                    json={"name": f"race-{iteration}"},
                    headers=task_headers,
                ),
                client.post(
                    f"/api/v1/sessions/{session_id}/nodes",
                    json=_node_payload(f"node-{iteration}"),
                    headers=task_headers,
                ),
                client.patch(
                    f"/api/v1/tasks/{task_id}",
                    json={"status": "failed", "error": "race-fail"},
                    headers=task_headers,
                ),
            )
            for response in responses:
                assert response.status_code in (200, 409), (
                    response.request.method,
                    str(response.request.url),
                    response.status_code,
                    response.text,
                )
            assert responses[2].status_code == 200, responses[2].text

            # Once the task failed, any follow-up write must be rejected by the
            # task fence itself (not merely the closed session status).
            after_patch = await client.patch(
                f"/api/v1/sessions/{session_id}",
                json={"name": "after-fail"},
                headers=task_headers,
            )
            assert after_patch.status_code == 409, after_patch.text
            assert "is not running" in after_patch.json()["detail"]
