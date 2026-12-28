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
"""PostgreSQL tests for tasks whose referenced input rows are deleted."""

import asyncio
import uuid
from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from typing import Any

import httpx
import pytest
import pytest_asyncio
from fastapi import FastAPI
from sqlalchemy import text
from sqlalchemy.ext.asyncio import create_async_engine

from conftest import db_settings, drop_test_database, postgres_available
from kitaru.analytics.client import AnalyticsClient
from kitaru.api_models.v1.job import JobKind, JobStatus
from kitaru.api_models.v1.task import TaskKind
from kitaru.server.adapters.db.repositories.job_repository import SQLJobRepository
from kitaru.server.adapters.db.repositories.task_repository import SQLTaskRepository
from kitaru.server.api import task_sweeper
from kitaru.server.api.app import create_app
from kitaru.server.api.config import APISettings
from kitaru.server.database.service import DatabaseService
from kitaru.server.domain.job import Job
from kitaru.server.domain.task import EvaluationTask

pytestmark = pytest.mark.asyncio(loop_scope="module")

RACERS = 10


@dataclass(frozen=True)
class PGEnv:
    """Running PostgreSQL app, HTTP client, settings, and default account id."""

    app: FastAPI
    client: httpx.AsyncClient
    settings: APISettings
    account_id: uuid.UUID

    @property
    def database(self) -> DatabaseService:
        """Database service attached to the running app."""
        return self.app.state.database


async def _clone_template_database(
    template_name: str, target_settings: APISettings
) -> None:
    database_name = DatabaseService.application_database_name(target_settings)
    admin_engine = create_async_engine(
        DatabaseService.generate_database_uri(target_settings, use_default_db=True)
    )
    try:
        async with admin_engine.execution_options(
            isolation_level="AUTOCOMMIT"
        ).begin() as connection:
            await connection.execute(
                text(f'CREATE DATABASE "{database_name}" TEMPLATE "{template_name}"')
            )
    finally:
        await admin_engine.dispose()


@asynccontextmanager
async def _cloned_pg_env(
    template_name: str, **setting_overrides: Any
) -> AsyncGenerator[PGEnv, None]:
    settings = db_settings(
        **(
            {
                "SKIP_DB_MIGRATION": True,
                "TASK_SWEEP_INTERVAL_SECONDS": 0,
                "DB_POOL_SIZE": 32,
                "DB_MAX_OVERFLOW": 20,
            }
            | setting_overrides
        )
    )
    try:
        await _clone_template_database(template_name, settings)
        app = create_app(settings)
        async with app.router.lifespan_context(app):
            transport = httpx.ASGITransport(app=app)
            async with httpx.AsyncClient(
                transport=transport, base_url="http://test"
            ) as client:
                me = await client.get("/api/v1/accounts/me")
                assert me.status_code == 200
                yield PGEnv(
                    app=app,
                    client=client,
                    settings=settings,
                    account_id=uuid.UUID(me.json()["id"]),
                )
    finally:
        await drop_test_database(settings)


@pytest_asyncio.fixture(scope="module", loop_scope="module")
async def migrated_template_db() -> AsyncGenerator[str, None]:
    """Create one Alembic-migrated template database for cloning per-module DBs."""
    if not await postgres_available():
        pytest.skip("PostgreSQL is not reachable")
    template_settings = db_settings()
    try:
        await DatabaseService.create_db(template_settings)
        database = DatabaseService(template_settings)
        try:
            await database.create_db_and_tables()
        finally:
            await database.cleanup()
        yield DatabaseService.application_database_name(template_settings)
    finally:
        await drop_test_database(template_settings)


@pytest_asyncio.fixture(scope="module", loop_scope="module")
async def pg_env(migrated_template_db: str) -> AsyncGenerator[PGEnv, None]:
    """Boot one migrated PostgreSQL app shared by sequential tests in this module."""
    async with _cloned_pg_env(migrated_template_db) as env:
        yield env


def _make_uid(prefix: str) -> str:
    return f"{prefix}-{uuid.uuid4().hex[:10]}"


def _build_auth_headers(token: str) -> dict[str, str]:
    return {"Authorization": f"Bearer {token}"}


async def _upload_blob(
    client: httpx.AsyncClient,
    content: bytes,
    filename: str = "data.txt",
    media_type: str = "text/plain",
) -> str:
    response = await client.post(
        "/api/v1/blobs",
        files={"file": (filename, content, media_type)},
    )
    assert response.status_code in (200, 201), response.text
    return response.json()["id"]


async def _create_agent_and_version(client: httpx.AsyncClient) -> tuple[str, str]:
    agent = await client.post("/api/v1/agents", json={"name": _make_uid("agent")})
    assert agent.status_code == 201, agent.text
    agent_id = agent.json()["id"]
    version = await client.post(
        f"/api/v1/agents/{agent_id}/versions",
        json={"run_spec": {"command": "echo ok"}},
    )
    assert version.status_code == 201, version.text
    return agent_id, version.json()["id"]


async def _create_session_run(
    client: httpx.AsyncClient, version_id: str
) -> tuple[str, str]:
    job = await client.post(
        "/api/v1/session-runs",
        json={"agent_version_id": version_id, "inputs": {"prompt": "hello"}},
    )
    assert job.status_code == 201, job.text
    job_id = job.json()["id"]
    tasks = await client.get(f"/api/v1/jobs/{job_id}/tasks")
    assert tasks.status_code == 200, tasks.text
    items = tasks.json()["items"]
    assert len(items) == 1
    return job_id, items[0]["id"]


async def _create_importer_with_version(
    client: httpx.AsyncClient,
) -> tuple[str, str, str]:
    script_blob_id = await _upload_blob(
        client,
        f"def parse(payload): return []  # {uuid.uuid4().hex}\n".encode(),
        filename="importer.py",
        media_type="text/x-python",
    )
    importer = await client.post(
        "/api/v1/importers",
        json={"name": _make_uid("importer")},
    )
    assert importer.status_code == 201, importer.text
    importer_id = importer.json()["id"]
    importer_name = importer.json()["name"]
    version = await client.post(
        f"/api/v1/importers/{importer_id}/versions",
        json={
            "source": {
                "type": "script",
                "blob_id": script_blob_id,
                "entrypoint": "parse",
            }
        },
    )
    assert version.status_code == 201, version.text
    return importer_id, importer_name, version.json()["id"]


async def _create_import_job(
    client: httpx.AsyncClient,
    *,
    importer_name: str | None = None,
) -> dict[str, str]:
    if importer_name is None:
        importer_id, importer_name, _ = await _create_importer_with_version(client)
    else:
        importer_id = ""
    agent = await client.post("/api/v1/agents", json={"name": _make_uid("imp-agent")})
    assert agent.status_code == 201, agent.text
    agent_id = agent.json()["id"]
    payload_blob_id = await _upload_blob(
        client,
        f'{{"trace": "{uuid.uuid4().hex}"}}\n'.encode(),
        filename="payload.jsonl",
        media_type="application/x-ndjson",
    )
    imp = await client.post(
        "/api/v1/imports",
        json={
            "importer": importer_name,
            "agent_id": agent_id,
            "source": {"type": "blob", "blob_id": payload_blob_id},
        },
    )
    assert imp.status_code == 201, imp.text
    job_id = imp.json()["job_id"]
    assert job_id is not None
    tasks = await client.get(f"/api/v1/jobs/{job_id}/tasks")
    assert tasks.status_code == 200, tasks.text
    items = tasks.json()["items"]
    assert len(items) == 1
    return {
        "importer_id": importer_id,
        "importer_name": importer_name,
        "agent_id": agent_id,
        "payload_blob_id": payload_blob_id,
        "import_id": imp.json()["id"],
        "job_id": job_id,
        "task_id": items[0]["id"],
    }


async def _create_raw_evaluator_job(
    env: PGEnv,
) -> tuple[str, str, str, str, str]:
    """Insert a job and one standalone EvaluationTask directly into PostgreSQL.

    API routes only create evaluator tasks through the replay pipeline, which
    pins the input session as a replay baseline and blocks deleting it. Direct
    insertion isolates the task's session foreign key from that restriction.
    """
    client = env.client
    agent_id, version_id = await _create_agent_and_version(client)
    session_resp = await client.post(
        "/api/v1/sessions",
        json={
            "agent_id": agent_id,
            "agent_version_id": version_id,
            "origin": "recorded",
            "status": "completed",
            "inputs": {"q": "hi"},
            "outputs": {"a": "ok"},
        },
    )
    assert session_resp.status_code == 201, session_resp.text
    session_id = session_resp.json()["id"]

    script_blob_id = await _upload_blob(
        client,
        f"def evaluate(session): return []  # {uuid.uuid4().hex}\n".encode(),
        filename="evaluator.py",
        media_type="text/x-python",
    )
    evaluator = await client.post(
        "/api/v1/evaluators",
        json={"name": _make_uid("eval")},
    )
    assert evaluator.status_code == 201, evaluator.text
    evaluator_id = evaluator.json()["id"]
    eval_version = await client.post(
        f"/api/v1/evaluators/{evaluator_id}/versions",
        json={
            "source": {
                "type": "script",
                "blob_id": script_blob_id,
                "entrypoint": "evaluate",
            }
        },
    )
    assert eval_version.status_code == 201, eval_version.text
    plugin_version_id = eval_version.json()["id"]

    async for db_session in env.database.get_async_session():
        job = await SQLJobRepository(db_session).create(
            Job(owner_id=env.account_id, kind=JobKind.REPLAY, status=JobStatus.PENDING)
        )
        task = await SQLTaskRepository(db_session).create(
            EvaluationTask(
                job_id=job.id,
                plugin_version_id=uuid.UUID(plugin_version_id),
                input_session_id=uuid.UUID(session_id),
            )
        )
        await db_session.commit()
        return evaluator_id, plugin_version_id, session_id, str(job.id), str(task.id)
    raise AssertionError("Database session did not yield")


async def _register_worker(
    client: httpx.AsyncClient,
    kind: TaskKind,
    *,
    job_id: str | None = None,
) -> tuple[str, str]:
    scope: dict[str, Any] = {"claims": [{"kind": kind.value}]}
    if job_id is not None:
        scope["job_id"] = job_id
    resp = await client.post(
        "/api/v1/workers",
        json={
            "name": _make_uid(f"worker-{kind.value}"),
            "scope": scope,
            "runtime": {"platform": "bare"},
        },
    )
    assert resp.status_code == 200, resp.text
    body = resp.json()
    return body["worker"]["id"], body["token"]


async def _claim_tasks(
    client: httpx.AsyncClient, worker_token: str, max_tasks: int = 10
) -> list[dict[str, Any]]:
    resp = await client.post(
        "/api/v1/tasks/claim",
        json={"max_tasks": max_tasks},
        headers=_build_auth_headers(worker_token),
    )
    assert resp.status_code == 200, resp.text
    return resp.json()["tasks"]


async def _hard_delete_agent(database: DatabaseService, agent_id: str) -> None:
    """Delete an agent row directly so PostgreSQL cascades its import rows.

    The API route soft-deletes agents and leaves the row intact, so a direct
    SQL delete is needed to exercise the foreign-key cascade on imports.
    """
    async for db_session in database.get_async_session():
        await db_session.execute(
            text("DELETE FROM agent WHERE id = :agent_id"),
            {"agent_id": uuid.UUID(agent_id)},
        )
        await db_session.commit()


async def _count_rows(
    database: DatabaseService, query: str, params: dict[str, Any]
) -> int:
    async for db_session in database.get_async_session():
        result = await db_session.execute(text(query), params)
        return int(result.scalar_one())
    raise AssertionError("Database session did not yield")


async def test_deleting_agent_version_before_claim_cancels_on_claim(
    pg_env: PGEnv,
) -> None:
    """Keep the task after deleting an agent version; cancel and settle on claim."""
    client = pg_env.client
    _, version_id = await _create_agent_and_version(client)
    job_id, task_id = await _create_session_run(client, version_id)

    deleted = await client.delete(f"/api/v1/agent-versions/{version_id}")
    assert deleted.status_code == 204

    task_resp = await client.get(f"/api/v1/tasks/{task_id}")
    assert task_resp.status_code == 200
    assert task_resp.json()["job_id"] == job_id
    job_tasks = await client.get(f"/api/v1/jobs/{job_id}/tasks")
    assert [item["id"] for item in job_tasks.json()["items"]] == [task_id]

    _, worker_token = await _register_worker(client, TaskKind.AGENT, job_id=job_id)
    claimed = await _claim_tasks(client, worker_token)
    assert claimed == []

    task_after = await client.get(f"/api/v1/tasks/{task_id}")
    assert task_after.status_code == 200
    assert task_after.json()["status"] == "canceled"

    job_after = await client.get(f"/api/v1/jobs/{job_id}")
    assert job_after.status_code == 200
    assert job_after.json()["status"] == "canceled"
    assert job_after.json()["ended_at"] is not None

    delete_job = await client.delete(f"/api/v1/jobs/{job_id}")
    assert delete_job.status_code == 204


async def test_deleting_payload_blob_of_pending_import_is_refused(
    pg_env: PGEnv,
) -> None:
    """Refuse deleting a pending import's payload blob so the task stays claimable."""
    client = pg_env.client
    created = await _create_import_job(client)
    blob_id = created["payload_blob_id"]
    job_id = created["job_id"]
    task_id = created["task_id"]

    delete_blob = await client.delete(f"/api/v1/blobs/{blob_id}")
    assert delete_blob.status_code == 409

    blob_resp = await client.get(f"/api/v1/blobs/{blob_id}")
    assert blob_resp.status_code == 200

    task_resp = await client.get(f"/api/v1/tasks/{task_id}")
    assert task_resp.status_code == 200
    assert task_resp.json()["status"] == "pending"

    _, worker_token = await _register_worker(client, TaskKind.IMPORTER, job_id=job_id)
    claimed = await _claim_tasks(client, worker_token)
    assert len(claimed) == 1
    assert claimed[0]["task"]["id"] == task_id
    assert claimed[0]["task"]["status"] == "claimed"

    spec_resp = await client.get(
        f"/api/v1/tasks/{task_id}/spec",
        headers=_build_auth_headers(claimed[0]["token"]),
    )
    assert spec_resp.status_code == 200


async def test_deleting_importer_plugin_before_claim_cancels_on_claim(
    pg_env: PGEnv,
) -> None:
    """Keep the task after deleting an importer plugin; cancel and settle on claim."""
    client = pg_env.client
    created = await _create_import_job(client)
    importer_id = created["importer_id"]
    job_id = created["job_id"]
    task_id = created["task_id"]

    deleted = await client.delete(f"/api/v1/importers/{importer_id}")
    assert deleted.status_code == 204

    task_resp = await client.get(f"/api/v1/tasks/{task_id}")
    assert task_resp.status_code == 200

    _, worker_token = await _register_worker(client, TaskKind.IMPORTER, job_id=job_id)
    claimed = await _claim_tasks(client, worker_token)
    assert claimed == []

    task_after = await client.get(f"/api/v1/tasks/{task_id}")
    assert task_after.status_code == 200
    assert task_after.json()["status"] == "canceled"

    job_after = await client.get(f"/api/v1/jobs/{job_id}")
    assert job_after.status_code == 200
    assert job_after.json()["status"] == "canceled"
    assert job_after.json()["ended_at"] is not None

    delete_job = await client.delete(f"/api/v1/jobs/{job_id}")
    assert delete_job.status_code == 204


async def test_hard_deleting_agent_cascading_import_before_claim(
    pg_env: PGEnv,
) -> None:
    """Keep the task after cascading the import row; cancel and settle on claim."""
    client = pg_env.client
    created = await _create_import_job(client)
    agent_id = created["agent_id"]
    job_id = created["job_id"]
    task_id = created["task_id"]

    await _hard_delete_agent(pg_env.database, agent_id)
    import_count = await _count_rows(
        pg_env.database,
        "SELECT count(*) FROM import WHERE agent_id = :agent_id",
        {"agent_id": uuid.UUID(agent_id)},
    )
    assert import_count == 0

    task_resp = await client.get(f"/api/v1/tasks/{task_id}")
    assert task_resp.status_code == 200
    assert task_resp.json()["job_id"] == job_id
    job_tasks = await client.get(f"/api/v1/jobs/{job_id}/tasks")
    assert [item["id"] for item in job_tasks.json()["items"]] == [task_id]

    _, worker_token = await _register_worker(client, TaskKind.IMPORTER, job_id=job_id)
    claimed = await _claim_tasks(client, worker_token)
    assert claimed == []

    task_after = await client.get(f"/api/v1/tasks/{task_id}")
    assert task_after.status_code == 200
    assert task_after.json()["status"] == "canceled"

    job_after = await client.get(f"/api/v1/jobs/{job_id}")
    assert job_after.status_code == 200
    assert job_after.json()["status"] == "canceled"
    assert job_after.json()["ended_at"] is not None

    delete_job = await client.delete(f"/api/v1/jobs/{job_id}")
    assert delete_job.status_code == 204


async def test_deleting_input_session_of_standalone_evaluator_task_before_claim(
    pg_env: PGEnv,
) -> None:
    """Deleting a scored session keeps a standalone evaluator task and its pending job.

    Inserting the task directly bypasses the replay pipeline's baseline-session
    delete guard so the task's own session foreign key can be exercised. Because
    evaluator specs do not resolve the input session at claim time, the task
    remains pending until a worker runs it.
    """
    client = pg_env.client
    _, _, session_id, job_id, task_id = await _create_raw_evaluator_job(pg_env)

    deleted = await client.delete(f"/api/v1/sessions/{session_id}")
    assert deleted.status_code == 204

    task_resp = await client.get(f"/api/v1/tasks/{task_id}")
    assert task_resp.status_code == 200
    assert task_resp.json()["job_id"] == job_id

    job_tasks = await client.get(f"/api/v1/jobs/{job_id}/tasks")
    assert [item["id"] for item in job_tasks.json()["items"]] == [task_id]

    job_resp = await client.get(f"/api/v1/jobs/{job_id}")
    assert job_resp.status_code == 200
    assert job_resp.json()["status"] == "pending"


async def test_worker_calls_after_input_deleted_mid_flight_never_5xx(
    pg_env: PGEnv,
) -> None:
    """A worker keeps reporting on a running task whose input vanished mid-flight.

    The task outlives its input row, so heartbeats and status transitions keep
    working without 5xx responses while resolving the vanished spec returns 404.
    """
    client = pg_env.client
    created = await _create_import_job(client)
    importer_id = created["importer_id"]
    agent_id = created["agent_id"]
    blob_id = created["payload_blob_id"]
    job_id = created["job_id"]
    task_id = created["task_id"]

    worker_id, worker_token = await _register_worker(
        client, TaskKind.IMPORTER, job_id=job_id
    )
    claimed = await _claim_tasks(client, worker_token)
    assert len(claimed) == 1
    task_token = claimed[0]["token"]

    running = await client.patch(
        f"/api/v1/tasks/{task_id}",
        json={"status": "running"},
        headers=_build_auth_headers(task_token),
    )
    assert running.status_code == 200

    blob_delete = await client.delete(f"/api/v1/blobs/{blob_id}")
    assert blob_delete.status_code == 409

    importer_delete = await client.delete(f"/api/v1/importers/{importer_id}")
    assert importer_delete.status_code == 204

    await _hard_delete_agent(pg_env.database, agent_id)

    task_readable = await client.get(f"/api/v1/tasks/{task_id}")
    assert task_readable.status_code == 200

    heartbeat = await client.post(
        f"/api/v1/workers/{worker_id}/heartbeat",
        json={"task_ids": [task_id]},
        headers=_build_auth_headers(worker_token),
    )
    assert heartbeat.status_code == 200
    assert heartbeat.json()["cancel_task_ids"] == []

    dup_running = await client.patch(
        f"/api/v1/tasks/{task_id}",
        json={"status": "running"},
        headers=_build_auth_headers(task_token),
    )
    assert dup_running.status_code == 409

    completed = await client.patch(
        f"/api/v1/tasks/{task_id}",
        json={"status": "completed", "result": {"ok": True}},
        headers=_build_auth_headers(task_token),
    )
    assert completed.status_code == 200

    for status_value in ("failed", "timed_out", "canceled"):
        follow_up = await client.patch(
            f"/api/v1/tasks/{task_id}",
            json={"status": status_value},
            headers=_build_auth_headers(task_token),
        )
        assert follow_up.status_code < 500

    task_with_token = await client.get(
        f"/api/v1/tasks/{task_id}", headers=_build_auth_headers(task_token)
    )
    assert task_with_token.status_code == 200

    spec_after = await client.get(
        f"/api/v1/tasks/{task_id}/spec", headers=_build_auth_headers(task_token)
    )
    assert spec_after.status_code == 404


async def test_completing_evaluator_task_after_input_session_deleted_mid_flight(
    pg_env: PGEnv,
) -> None:
    """Completing an evaluator task whose input session vanished records no evaluations.

    The raw EvaluationTask bypasses the replay baseline guard so the session can
    be deleted mid-flight; completion must commit without hitting a missing
    session foreign key.
    """
    client = pg_env.client
    _, _, session_id, job_id, task_id = await _create_raw_evaluator_job(pg_env)

    _, worker_token = await _register_worker(client, TaskKind.EVALUATOR, job_id=job_id)
    claimed = await _claim_tasks(client, worker_token)
    assert len(claimed) == 1
    task_token = claimed[0]["token"]

    running = await client.patch(
        f"/api/v1/tasks/{task_id}",
        json={"status": "running"},
        headers=_build_auth_headers(task_token),
    )
    assert running.status_code == 200

    deleted = await client.delete(f"/api/v1/sessions/{session_id}")
    assert deleted.status_code == 204

    completed = await client.patch(
        f"/api/v1/tasks/{task_id}",
        json={
            "status": "completed",
            "result": [{"name": "accuracy", "score": 0.9}],
        },
        headers=_build_auth_headers(task_token),
    )
    assert completed.status_code == 200
    assert completed.json()["status"] == "completed"

    eval_count = await _count_rows(
        pg_env.database,
        "SELECT count(*) FROM evaluation WHERE session_id = :sid",
        {"sid": uuid.UUID(session_id)},
    )
    assert eval_count == 0


async def test_completing_evaluator_task_after_evaluator_deleted_mid_flight(
    pg_env: PGEnv,
) -> None:
    """Completing an evaluator task whose evaluator vanished settles the job cleanly.

    Deleting the evaluator cascades its version away, so completion skips
    inserting evaluation rows rather than failing with a 500 and stranding the
    running task.
    """
    client = pg_env.client
    evaluator_id, _, session_id, job_id, task_id = await _create_raw_evaluator_job(
        pg_env
    )

    _, worker_token = await _register_worker(client, TaskKind.EVALUATOR, job_id=job_id)
    claimed = await _claim_tasks(client, worker_token)
    assert len(claimed) == 1
    task_token = claimed[0]["token"]

    running = await client.patch(
        f"/api/v1/tasks/{task_id}",
        json={"status": "running"},
        headers=_build_auth_headers(task_token),
    )
    assert running.status_code == 200

    deleted = await client.delete(f"/api/v1/evaluators/{evaluator_id}")
    assert deleted.status_code == 204

    completed = await client.patch(
        f"/api/v1/tasks/{task_id}",
        json={
            "status": "completed",
            "result": [{"name": "accuracy", "score": 0.9}],
        },
        headers=_build_auth_headers(task_token),
    )
    assert completed.status_code == 200
    assert completed.json()["status"] == "completed"

    job_resp = await client.get(f"/api/v1/jobs/{job_id}")
    assert job_resp.status_code == 200
    assert job_resp.json()["status"] == "completed"

    eval_count = await _count_rows(
        pg_env.database,
        "SELECT count(*) FROM evaluation WHERE session_id = :sid",
        {"sid": uuid.UUID(session_id)},
    )
    assert eval_count == 0


async def test_job_with_vanished_input_settles_on_claim_not_on_sweep(
    migrated_template_db: str,
) -> None:
    """A job whose task lost its input settles on claim, not on sweep ticks.

    Canceling unresolvable queued tasks belongs to claim rather than the
    sweeper, so the job stays pending across repeated sweeps and only becomes
    canceled and deletable once a worker attempts to claim it. Runs on a
    dedicated cloned DB so the 1s heartbeat-timeout sweep cannot touch other
    tests' tasks.
    """
    async with _cloned_pg_env(migrated_template_db) as env:
        client = env.client
        _, version_id = await _create_agent_and_version(client)
        job_id, task_id = await _create_session_run(client, version_id)

        deleted = await client.delete(f"/api/v1/agent-versions/{version_id}")
        assert deleted.status_code == 204

        sweep_settings = env.settings.model_copy(
            update={"TASK_HEARTBEAT_TIMEOUT_SECONDS": 1}
        )
        analytics = AnalyticsClient(enabled=False)
        for _ in range(3):
            await task_sweeper.sweep_once(env.database, sweep_settings, analytics)

        job_still_pending = await client.get(f"/api/v1/jobs/{job_id}")
        assert job_still_pending.status_code == 200
        assert job_still_pending.json()["status"] == "pending"

        delete_before_claim = await client.delete(f"/api/v1/jobs/{job_id}")
        assert delete_before_claim.status_code == 409

        _, worker_token = await _register_worker(client, TaskKind.AGENT, job_id=job_id)
        claimed = await _claim_tasks(client, worker_token)
        assert claimed == []

        task_after = await client.get(f"/api/v1/tasks/{task_id}")
        assert task_after.status_code == 200
        assert task_after.json()["status"] == "canceled"

        job_after = await client.get(f"/api/v1/jobs/{job_id}")
        assert job_after.status_code == 200
        assert job_after.json()["status"] == "canceled"
        assert job_after.json()["ended_at"] is not None

        delete_after_claim = await client.delete(f"/api/v1/jobs/{job_id}")
        assert delete_after_claim.status_code == 204


async def test_parallel_blob_deletes_and_agent_cascades_race_worker_calls(
    migrated_template_db: str,
) -> None:
    """Race duplicate blob deletes and agent cascades against unscoped worker traffic.

    Runs on a dedicated cloned DB so the unscoped importer worker claims
    exactly the RACERS tasks created here without stealing or seeing rows from
    other tests.
    """
    async with _cloned_pg_env(
        migrated_template_db, DB_POOL_SIZE=80, DB_MAX_OVERFLOW=40
    ) as env:
        client = env.client
        _, importer_name, _ = await _create_importer_with_version(client)
        jobs_data = [
            await _create_import_job(client, importer_name=importer_name)
            for _ in range(RACERS)
        ]

        worker_id, worker_token = await _register_worker(client, TaskKind.IMPORTER)
        entries = await _claim_tasks(client, worker_token, max_tasks=RACERS * 2)
        assert len(entries) == RACERS, entries
        task_ids = [entry["task"]["id"] for entry in entries]
        task_tokens = [entry["token"] for entry in entries]

        async with asyncio.TaskGroup() as group:
            blob_tasks = [
                group.create_task(
                    client.delete(f"/api/v1/blobs/{item['payload_blob_id']}")
                )
                for item in jobs_data
                for _ in range(2)
            ]
            heartbeat_task = group.create_task(
                client.post(
                    f"/api/v1/workers/{worker_id}/heartbeat",
                    json={"task_ids": task_ids},
                    headers=_build_auth_headers(worker_token),
                )
            )
            patch_tasks = [
                group.create_task(
                    client.patch(
                        f"/api/v1/tasks/{task_id}",
                        json={"status": "running"},
                        headers=_build_auth_headers(task_token),
                    )
                )
                for task_id, task_token in zip(task_ids, task_tokens, strict=True)
            ]
            for item in jobs_data:
                group.create_task(_hard_delete_agent(env.database, item["agent_id"]))

        blob_responses = [task.result() for task in blob_tasks]
        heartbeat_response = heartbeat_task.result()
        patch_responses = [task.result() for task in patch_tasks]

        for index in range(0, len(blob_responses), 2):
            pair_statuses = [
                blob_responses[index].status_code,
                blob_responses[index + 1].status_code,
            ]
            assert all(code < 500 for code in pair_statuses)
            assert set(pair_statuses) <= {204, 404, 409}

        assert heartbeat_response.status_code == 200

        for patch_resp in patch_responses:
            assert patch_resp.status_code < 500
            assert patch_resp.status_code in {200, 404}

        for task_id in task_ids:
            read_resp = await client.get(f"/api/v1/tasks/{task_id}")
            assert read_resp.status_code == 200


async def test_sweeper_tolerates_stale_task_whose_import_is_deleted_concurrently(
    migrated_template_db: str,
) -> None:
    """Concurrent sweeps tolerate a stale task whose import cascades away mid-sweep.

    Runs on a dedicated cloned DB so the 1s heartbeat-timeout sweeps cannot
    affect tasks belonging to other tests.
    """
    async with _cloned_pg_env(migrated_template_db) as env:
        client = env.client
        created = await _create_import_job(client)
        agent_id = created["agent_id"]
        job_id = created["job_id"]
        task_id = created["task_id"]

        _, worker_token = await _register_worker(
            client, TaskKind.IMPORTER, job_id=job_id
        )
        claimed = await _claim_tasks(client, worker_token)
        assert len(claimed) == 1

        stale_time = datetime.now(UTC) - timedelta(seconds=120)
        async for db_session in env.database.get_async_session():
            await db_session.execute(
                text(
                    "UPDATE task SET claimed_at = :ts, heartbeat_at = NULL "
                    "WHERE id = :task_id"
                ),
                {"ts": stale_time, "task_id": uuid.UUID(task_id)},
            )
            await db_session.commit()

        sweep_settings = env.settings.model_copy(
            update={
                "TASK_HEARTBEAT_TIMEOUT_SECONDS": 1,
                "TASK_RETRY_LIMIT": 1,
            }
        )
        analytics = AnalyticsClient(enabled=False)

        async with asyncio.TaskGroup() as group:
            group.create_task(_hard_delete_agent(env.database, agent_id))
            for _ in range(3):
                group.create_task(
                    task_sweeper.sweep_once(env.database, sweep_settings, analytics)
                )

        task_resp = await client.get(f"/api/v1/tasks/{task_id}")
        assert task_resp.status_code == 200

        me_resp = await client.get("/api/v1/accounts/me")
        assert me_resp.status_code == 200
