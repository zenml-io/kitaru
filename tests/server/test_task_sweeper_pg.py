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
"""PostgreSQL tests for the background task sweeper and sweep_once."""

import asyncio
import uuid
from collections.abc import AsyncGenerator, Awaitable, Callable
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
from kitaru.api_models.v1.task import TaskKind
from kitaru.server.adapters.rest.dependencies import get_idempotency_key_repository
from kitaru.server.api import task_sweeper
from kitaru.server.api.app import create_app
from kitaru.server.api.config import APISettings
from kitaru.server.database.service import DatabaseService
from kitaru.server.domain.idempotency_key import IdempotencyKey

pytestmark = pytest.mark.asyncio(loop_scope="module")

_FAST_SWEEP_INTERVAL_SECONDS = 0.02


class _FastSweepAsyncio:
    """Proxy asyncio for task_sweeper so the real sweep loop sleeps briefly."""

    CancelledError = asyncio.CancelledError
    create_task = staticmethod(asyncio.create_task)

    @staticmethod
    async def sleep(delay: float) -> None:
        assert delay > 0, f"expected positive sweep interval, got {delay!r}"
        await asyncio.sleep(min(delay, _FAST_SWEEP_INTERVAL_SECONDS))


class SweepTickTracker:
    """Track completed ticks of the real lifespan background sweep loop."""

    def __init__(self) -> None:
        self._completed_ticks = 0
        self._tick_event = asyncio.Event()

    def record_tick(self) -> None:
        self._completed_ticks += 1
        self._tick_event.set()
        self._tick_event = asyncio.Event()

    async def wait_for_complete_tick(self, timeout: float = 3.0) -> None:
        """Wait until one full sweep tick starts and finishes after this call."""
        # Waiting for two tick completions guarantees at least one tick began
        # strictly after the caller's setup committed to PostgreSQL.
        target = self._completed_ticks + 2
        async with asyncio.timeout(timeout):
            while self._completed_ticks < target:
                await self._tick_event.wait()


@dataclass(frozen=True)
class SweeperEnv:
    """Running FastAPI app with active background sweeper on PostgreSQL."""

    app: FastAPI
    client: httpx.AsyncClient
    settings: APISettings
    account_id: uuid.UUID
    ticks: SweepTickTracker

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


@dataclass(frozen=True)
class SweeperRuntime:
    """Module-scoped template database and lifespan launcher with tick tracking."""

    template_db: str
    _register_tracker: Callable[[int, SweepTickTracker], None]
    _unregister_tracker: Callable[[int], None]

    @asynccontextmanager
    async def start_cloned_app(
        self, **setting_overrides: Any
    ) -> AsyncGenerator[SweeperEnv, None]:
        """Clone a fresh database from the template and boot the app lifespan."""
        settings = db_settings(**({"SKIP_DB_MIGRATION": True} | setting_overrides))
        ticks = SweepTickTracker()
        try:
            await _clone_template_database(self.template_db, settings)
            app = create_app(settings)
            async with app.router.lifespan_context(app):
                db_key = id(app.state.database)
                self._register_tracker(db_key, ticks)
                try:
                    transport = httpx.ASGITransport(app=app)
                    async with httpx.AsyncClient(
                        transport=transport, base_url="http://test"
                    ) as client:
                        me = await client.get("/api/v1/accounts/me")
                        assert me.status_code == 200
                        yield SweeperEnv(
                            app=app,
                            client=client,
                            settings=settings,
                            account_id=uuid.UUID(me.json()["id"]),
                            ticks=ticks,
                        )
                finally:
                    self._unregister_tracker(db_key)
        finally:
            await drop_test_database(settings)


@pytest_asyncio.fixture(scope="module", loop_scope="module")
async def sweeper_runtime() -> AsyncGenerator[SweeperRuntime, None]:
    """Create one migrated template DB and accelerate sweep loop sleeps."""
    if not await postgres_available():
        pytest.skip("PostgreSQL is not reachable")

    trackers: dict[int, SweepTickTracker] = {}
    real_sweep_once = task_sweeper.sweep_once

    async def tracked_sweep_once(
        database: DatabaseService,
        sweep_settings: APISettings,
        analytics: AnalyticsClient,
    ) -> None:
        await real_sweep_once(database, sweep_settings, analytics)
        tracker = trackers.get(id(database))
        if tracker is not None:
            tracker.record_tick()

    patch = pytest.MonkeyPatch()
    template_settings = db_settings()
    try:
        patch.setattr(task_sweeper, "sweep_once", tracked_sweep_once)
        patch.setattr(task_sweeper, "asyncio", _FastSweepAsyncio)

        await DatabaseService.create_db(template_settings)
        database = DatabaseService(template_settings)
        try:
            await database.create_db_and_tables()
        finally:
            await database.cleanup()

        def unregister_tracker(db_key: int) -> None:
            trackers.pop(db_key, None)

        yield SweeperRuntime(
            template_db=DatabaseService.application_database_name(template_settings),
            _register_tracker=trackers.__setitem__,
            _unregister_tracker=unregister_tracker,
        )
    finally:
        patch.undo()
        await drop_test_database(template_settings)


@pytest_asyncio.fixture(scope="module", loop_scope="module")
async def sweeper_env(
    sweeper_runtime: SweeperRuntime,
) -> AsyncGenerator[SweeperEnv, None]:
    """Run one app with the real background sweeper enabled on a shared cloned DB."""
    async with sweeper_runtime.start_cloned_app(
        TASK_SWEEP_INTERVAL_SECONDS=1,
        TASK_RETRY_LIMIT=1,
        TASK_HEARTBEAT_TIMEOUT_SECONDS=60,
        JOB_PENDING_TIMEOUT_SECONDS=3600,
        IDEMPOTENCY_KEY_RETENTION_SECONDS=3600,
    ) as env:
        yield env


def _make_uid(prefix: str) -> str:
    return f"{prefix}-{uuid.uuid4().hex[:10]}"


def _build_auth_headers(token: str) -> dict[str, str]:
    return {"Authorization": f"Bearer {token}"}


async def _wait_until(
    predicate: Callable[[], Awaitable[bool]],
    *,
    timeout: float = 3.0,
    interval: float = 0.015,
) -> None:
    async with asyncio.timeout(timeout):
        while not await predicate():
            await asyncio.sleep(interval)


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
        json={"agent_version_id": version_id, "inputs": {"prompt": "hi"}},
    )
    assert job.status_code == 201, job.text
    job_id = job.json()["id"]
    tasks = await client.get(f"/api/v1/jobs/{job_id}/tasks")
    assert tasks.status_code == 200, tasks.text
    items = tasks.json()["items"]
    assert len(items) == 1
    return job_id, items[0]["id"]


async def _register_and_claim(
    client: httpx.AsyncClient, kind: TaskKind, job_id: str
) -> list[dict[str, Any]]:
    worker = await client.post(
        "/api/v1/workers",
        json={
            "name": _make_uid("worker"),
            "scope": {"claims": [{"kind": kind.value}], "job_id": job_id},
            "runtime": {"platform": "bare"},
        },
    )
    assert worker.status_code == 200, worker.text
    token = worker.json()["token"]
    claim = await client.post(
        "/api/v1/tasks/claim",
        json={"max_tasks": 10},
        headers=_build_auth_headers(token),
    )
    assert claim.status_code == 200, claim.text
    return claim.json()["tasks"]


async def _backdate_task_claimed_at(
    database: DatabaseService, task_id: str, age_seconds: int
) -> None:
    stale_at = datetime.now(UTC) - timedelta(seconds=age_seconds)
    async for db_session in database.get_async_session():
        await db_session.execute(
            text(
                "UPDATE task SET claimed_at = :ts, heartbeat_at = NULL "
                "WHERE id = :task_id"
            ),
            {"ts": stale_at, "task_id": uuid.UUID(task_id)},
        )
        await db_session.commit()


async def _insert_idempotency_keys(
    database: DatabaseService,
    settings: APISettings,
    account_id: uuid.UUID,
    entries: list[tuple[str, int | None]],
) -> None:
    """Insert and optionally backdate idempotency keys in a single transaction."""
    async for db_session in database.get_async_session():
        repo = get_idempotency_key_repository(db_session, settings)
        now = datetime.now(UTC)
        for key, age_seconds in entries:
            stored = await repo.create(
                IdempotencyKey(
                    account_id=account_id,
                    key=key,
                    fingerprint="f" * 64,
                    method="POST",
                    path="/api/v1/agents",
                )
            )
            if age_seconds is not None:
                await db_session.execute(
                    text("UPDATE idempotency_key SET created = :ts WHERE id = :id"),
                    {"ts": now - timedelta(seconds=age_seconds), "id": stored.id},
                )
        await db_session.commit()
        return
    raise AssertionError("Database session did not yield")


async def _get_idempotency_key(
    database: DatabaseService,
    settings: APISettings,
    account_id: uuid.UUID,
    key: str,
) -> IdempotencyKey | None:
    async for db_session in database.get_async_session():
        repo = get_idempotency_key_repository(db_session, settings)
        return await repo.get(account_id, key)
    raise AssertionError("Database session did not yield")


async def test_background_sweep_abandons_stale_claimed_task_and_settles_job(
    sweeper_env: SweeperEnv,
) -> None:
    """A worker that stops reporting has its task abandoned by the sweep loop alone.

    No claim or heartbeat request runs after the initial claim, so only the
    lifespan background sweeper can advance the task and settle the job.
    """
    client = sweeper_env.client
    _, version_id = await _create_agent_and_version(client)
    job_id, task_id = await _create_session_run(client, version_id)

    claimed = await _register_and_claim(client, TaskKind.AGENT, job_id)
    assert len(claimed) == 1
    assert claimed[0]["task"]["id"] == task_id
    assert claimed[0]["task"]["status"] == "claimed"

    await _backdate_task_claimed_at(sweeper_env.database, task_id, age_seconds=120)

    async def job_failed() -> bool:
        resp = await client.get(f"/api/v1/jobs/{job_id}")
        return resp.status_code == 200 and resp.json()["status"] == "failed"

    await _wait_until(job_failed)

    task_resp = await client.get(f"/api/v1/tasks/{task_id}")
    assert task_resp.status_code == 200
    assert task_resp.json()["status"] == "abandoned"
    assert task_resp.json()["attempt"] == 1

    job_resp = await client.get(f"/api/v1/jobs/{job_id}")
    assert job_resp.status_code == 200
    assert job_resp.json()["status"] == "failed"
    assert job_resp.json()["error"] is not None


async def test_background_sweep_cancels_unclaimed_pending_job_past_timeout(
    sweeper_runtime: SweeperRuntime,
) -> None:
    """An unclaimed pending job past the timeout is canceled by the sweep loop alone.

    Runs on its own template-cloned database so the 1s pending timeout cannot
    cancel pending jobs created by other tests in this module.
    """
    async with sweeper_runtime.start_cloned_app(
        TASK_SWEEP_INTERVAL_SECONDS=1,
        JOB_PENDING_TIMEOUT_SECONDS=1,
    ) as env:
        client = env.client
        _, version_id = await _create_agent_and_version(client)
        job_id, _ = await _create_session_run(client, version_id)

        expired_created = datetime.now(UTC) - timedelta(seconds=30)
        async for db_session in env.database.get_async_session():
            await db_session.execute(
                text("UPDATE job SET created = :ts WHERE id = :job_id"),
                {"ts": expired_created, "job_id": uuid.UUID(job_id)},
            )
            await db_session.commit()

        async def job_canceled() -> bool:
            resp = await client.get(f"/api/v1/jobs/{job_id}")
            return resp.status_code == 200 and resp.json()["status"] == "canceled"

        await _wait_until(job_canceled)

        job_resp = await client.get(f"/api/v1/jobs/{job_id}")
        assert job_resp.status_code == 200
        assert job_resp.json()["status"] == "canceled"
        assert job_resp.json()["error"] == "Job was not claimed within 1 seconds"

        tasks_resp = await client.get(f"/api/v1/jobs/{job_id}/tasks")
        assert tasks_resp.status_code == 200
        items = tasks_resp.json()["items"]
        assert items
        assert all(task["status"] == "canceled" for task in items)


async def test_background_sweep_leaves_fresh_pending_job_untouched(
    sweeper_env: SweeperEnv,
) -> None:
    """A job created well within the timeout stays pending across a sweep tick."""
    client = sweeper_env.client
    _, version_id = await _create_agent_and_version(client)
    job_id, _ = await _create_session_run(client, version_id)

    await sweeper_env.ticks.wait_for_complete_tick()

    job_resp = await client.get(f"/api/v1/jobs/{job_id}")
    assert job_resp.status_code == 200
    assert job_resp.json()["status"] == "pending"


async def test_background_sweep_reaches_replay_settlement_subscribers(
    sweeper_env: SweeperEnv,
) -> None:
    """Settling a replay's job via the sweep still dispatches to replay subscribers.

    Proves the background tick wires the same event-dispatcher composition as
    request paths instead of running the task transition without subscribers.
    """
    client = sweeper_env.client
    agent_id, version_id = await _create_agent_and_version(client)

    session_resp = await client.post(
        "/api/v1/sessions",
        json={
            "agent_id": agent_id,
            "agent_version_id": version_id,
            "origin": "recorded",
            "status": "completed",
            "inputs": {"q": "hello"},
            "outputs": {"a": "world"},
        },
    )
    assert session_resp.status_code == 201, session_resp.text
    baseline_session_id = session_resp.json()["id"]

    blob_resp = await client.post(
        "/api/v1/blobs",
        files={
            "file": (
                "eval.py",
                f"def evaluate(s): return []  # {uuid.uuid4().hex}\n".encode(),
                "text/x-python",
            )
        },
    )
    assert blob_resp.status_code in (200, 201), blob_resp.text
    blob_id = blob_resp.json()["id"]

    evaluator_resp = await client.post(
        "/api/v1/evaluators",
        json={"name": _make_uid("eval")},
    )
    assert evaluator_resp.status_code == 201, evaluator_resp.text
    evaluator_id = evaluator_resp.json()["id"]
    evaluator_name = evaluator_resp.json()["name"]

    eval_ver = await client.post(
        f"/api/v1/evaluators/{evaluator_id}/versions",
        json={
            "source": {
                "type": "script",
                "blob_id": blob_id,
                "entrypoint": "evaluate",
            }
        },
    )
    assert eval_ver.status_code == 201, eval_ver.text

    replay_resp = await client.post(
        "/api/v1/replays",
        json={
            "baseline_session_id": baseline_session_id,
            "evaluators": [{"evaluator": evaluator_name}],
            "baseline_evaluation_mode": "none",
        },
    )
    assert replay_resp.status_code == 201, replay_resp.text
    replay_body = replay_resp.json()
    replay_id = replay_body["id"]
    job_id = replay_body["job_id"]
    assert replay_body["status"] == "pending"

    claimed = await _register_and_claim(client, TaskKind.AGENT, job_id)
    assert len(claimed) == 1
    task_id = claimed[0]["task"]["id"]

    await _backdate_task_claimed_at(sweeper_env.database, task_id, age_seconds=120)

    async def replay_failed() -> bool:
        resp = await client.get(f"/api/v1/replays/{replay_id}")
        return resp.status_code == 200 and resp.json()["status"] == "failed"

    await _wait_until(replay_failed)

    final_replay = await client.get(f"/api/v1/replays/{replay_id}")
    assert final_replay.status_code == 200
    assert final_replay.json()["status"] == "failed"


async def test_background_sweep_deletes_expired_idempotency_keys_and_retains_fresh(
    sweeper_env: SweeperEnv,
) -> None:
    """The sweep loop deletes keys past retention while keeping fresh ones.

    Both keys commit in one transaction so the sweeper cannot delete the
    backdated key before the fresh key exists, and the retention window stays
    wide enough that the fresh key cannot expire before the assertion.
    """
    retention = sweeper_env.settings.IDEMPOTENCY_KEY_RETENTION_SECONDS
    expired_key = _make_uid("expired-key")
    fresh_key = _make_uid("fresh-key")

    await _insert_idempotency_keys(
        sweeper_env.database,
        sweeper_env.settings,
        sweeper_env.account_id,
        [(expired_key, 2 * retention), (fresh_key, None)],
    )

    async def expired_key_deleted() -> bool:
        found = await _get_idempotency_key(
            sweeper_env.database,
            sweeper_env.settings,
            sweeper_env.account_id,
            expired_key,
        )
        return found is None

    await _wait_until(expired_key_deleted)

    fresh_row = await _get_idempotency_key(
        sweeper_env.database,
        sweeper_env.settings,
        sweeper_env.account_id,
        fresh_key,
    )
    assert fresh_row is not None


async def test_sweep_once_drains_multiple_batches_of_expired_idempotency_keys(
    sweeper_env: SweeperEnv,
) -> None:
    """One sweep_once tick drains every expired idempotency key across batches."""
    batch_settings = sweeper_env.settings.model_copy(
        update={
            "TASK_SWEEP_INTERVAL_SECONDS": 0,
            "TASK_SWEEP_BATCH_LIMIT": 5,
            "IDEMPOTENCY_KEY_RETENTION_SECONDS": 0,
        }
    )
    keys = [_make_uid(f"batch-key-{index}") for index in range(12)]
    # Backdate slightly (< module retention of 3600s, > 0s batch retention)
    # so the background sweeper leaves them alone and sweep_once deletes all.
    await _insert_idempotency_keys(
        sweeper_env.database,
        batch_settings,
        sweeper_env.account_id,
        [(key, 5) for key in keys],
    )

    await task_sweeper.sweep_once(
        sweeper_env.database,
        batch_settings,
        AnalyticsClient(enabled=False),
    )

    remaining = [
        key
        for key in keys
        if await _get_idempotency_key(
            sweeper_env.database, batch_settings, sweeper_env.account_id, key
        )
        is not None
    ]
    assert remaining == []
