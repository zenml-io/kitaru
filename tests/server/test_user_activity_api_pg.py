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
"""PostgreSQL tests for user activity tracking, persistence, and lock resilience."""

import asyncio
import uuid
from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta

import asyncpg
import httpx
import pytest
import pytest_asyncio
from fastapi import FastAPI
from sqlalchemy import text

from conftest import drop_test_database, local_settings, postgres_available
from kitaru.api_models.v1.task import TaskKind
from kitaru.server.api import user_activity as user_activity_api
from kitaru.server.api.app import create_app
from kitaru.server.api.config import APISettings
from kitaru.server.application.services import (
    user_activity as user_activity_service,
)
from kitaru.server.database.service import DatabaseService

pytestmark = pytest.mark.asyncio(loop_scope="module")

_DEFAULT_USERNAME = "default"
_DEFAULT_PASSWORD = "secret"


@dataclass(frozen=True)
class ActivityDB:
    """Shared migrated PostgreSQL database and cached local-auth JWT token."""

    settings: APISettings
    token: str


@dataclass(frozen=True)
class RunningServer:
    """Running FastAPI app and ASGI client bound to the shared database."""

    app: FastAPI
    client: httpx.AsyncClient

    @property
    def database(self) -> DatabaseService:
        """Database service attached to the running app."""
        return self.app.state.database


def _build_auth_headers(token: str) -> dict[str, str]:
    return {"Authorization": f"Bearer {token}"}


def _make_uid(prefix: str) -> str:
    return f"{prefix}-{uuid.uuid4().hex[:10]}"


def _parse_dt(value: str | None) -> datetime | None:
    if value is None:
        return None
    return datetime.fromisoformat(value)


@asynccontextmanager
async def _start_server(
    base_settings: APISettings,
) -> AsyncGenerator[RunningServer, None]:
    settings = base_settings.model_copy(update={"SKIP_DB_MIGRATION": True})
    app = create_app(settings)
    async with app.router.lifespan_context(app):
        transport = httpx.ASGITransport(app=app)
        async with httpx.AsyncClient(
            transport=transport, base_url="http://test"
        ) as client:
            yield RunningServer(app=app, client=client)


async def _open_asyncpg(settings: APISettings) -> asyncpg.Connection:
    return await asyncpg.connect(
        host=settings.DB_HOST,
        port=settings.DB_PORT,
        user=settings.DB_USER,
        password=settings.DB_PWD,
        database=DatabaseService.application_database_name(settings),
    )


async def _reset_last_user_activity(settings: APISettings) -> None:
    conn = await _open_asyncpg(settings)
    try:
        await conn.execute("UPDATE server_settings SET last_user_activity = NULL")
    finally:
        await conn.close()


async def _read_stored_last_user_activity(settings: APISettings) -> datetime | None:
    conn = await _open_asyncpg(settings)
    try:
        return await conn.fetchval("SELECT last_user_activity FROM server_settings")
    finally:
        await conn.close()


async def _set_stored_last_user_activity(
    settings: APISettings, value: datetime
) -> None:
    conn = await _open_asyncpg(settings)
    try:
        await conn.execute(
            "UPDATE server_settings SET last_user_activity = $1",
            value,
        )
    finally:
        await conn.close()


async def _get_info_activity(client: httpx.AsyncClient) -> datetime | None:
    resp = await client.get("/api/v1/info")
    assert resp.status_code == 200, resp.text
    return _parse_dt(resp.json()["last_user_activity"])


@pytest_asyncio.fixture(scope="module", loop_scope="module")
async def activity_db() -> AsyncGenerator[ActivityDB, None]:
    """Create and migrate one local-auth PostgreSQL database for the module."""
    if not await postgres_available():
        pytest.skip("PostgreSQL is not reachable")
    settings = local_settings(
        use_db=True,
        DEFAULT_ACCOUNT_PASSWORD=_DEFAULT_PASSWORD,
        TASK_SWEEP_INTERVAL_SECONDS=0,
    )
    try:
        await DatabaseService.create_db(settings)
        app = create_app(settings)
        async with app.router.lifespan_context(app):
            transport = httpx.ASGITransport(app=app)
            async with httpx.AsyncClient(
                transport=transport, base_url="http://test"
            ) as client:
                login = await client.post(
                    "/api/v1/login",
                    data={
                        "username": _DEFAULT_USERNAME,
                        "password": _DEFAULT_PASSWORD,
                    },
                )
                assert login.status_code == 200, login.text
                token = login.json()["access_token"]
        await _reset_last_user_activity(settings)
        yield ActivityDB(settings=settings, token=token)
    finally:
        await drop_test_database(settings)


async def test_user_requests_advance_activity_while_info_and_health_do_not(
    activity_db: ActivityDB,
) -> None:
    """Report activity from authenticated requests while leaving probes unrecorded."""
    await _reset_last_user_activity(activity_db.settings)
    async with _start_server(activity_db.settings) as server:
        client = server.client

        assert await _get_info_activity(client) is None

        login = await client.post(
            "/api/v1/login",
            data={"username": _DEFAULT_USERNAME, "password": _DEFAULT_PASSWORD},
        )
        assert login.status_code == 200, login.text
        token = login.json()["access_token"]

        before = datetime.now(UTC)
        agents = await client.get("/api/v1/agents", headers=_build_auth_headers(token))
        assert agents.status_code == 200

        first = await _get_info_activity(client)
        assert first is not None
        assert first >= before

        for probe in ("/api/v1/info", "/health", "/health/live"):
            probe_resp = await client.get(probe)
            assert probe_resp.status_code == 200

        assert await _get_info_activity(client) == first

        second_before = datetime.now(UTC)
        agents_again = await client.get(
            "/api/v1/agents", headers=_build_auth_headers(token)
        )
        assert agents_again.status_code == 200

        second = await _get_info_activity(client)
        assert second is not None
        assert second >= second_before


async def test_idle_worker_traffic_does_not_advance_activity(
    activity_db: ActivityDB,
) -> None:
    """Leave activity alone for worker registration, polling, heartbeat, and renewal."""
    await _reset_last_user_activity(activity_db.settings)
    headers = _build_auth_headers(activity_db.token)
    async with _start_server(activity_db.settings) as server:
        client = server.client

        agents = await client.get("/api/v1/agents", headers=headers)
        assert agents.status_code == 200
        before = await _get_info_activity(client)
        assert before is not None

        register = await client.post(
            "/api/v1/workers",
            json={
                "name": _make_uid("idle-worker"),
                "scope": {"claims": [{"kind": TaskKind.AGENT.value}]},
                "runtime": {"platform": "bare"},
            },
            headers=headers,
        )
        assert register.status_code == 200, register.text
        worker_id = register.json()["worker"]["id"]
        worker_token = register.json()["token"]

        claim = await client.post(
            "/api/v1/tasks/claim",
            json={"max_tasks": 5},
            headers=_build_auth_headers(worker_token),
        )
        assert claim.status_code == 200
        assert claim.json()["tasks"] == []

        heartbeat = await client.post(
            f"/api/v1/workers/{worker_id}/heartbeat",
            json={"task_ids": []},
            headers=_build_auth_headers(worker_token),
        )
        assert heartbeat.status_code == 200

        renew = await client.post(f"/api/v1/workers/{worker_id}/token", headers=headers)
        assert renew.status_code == 200

        fetched = await client.get(f"/api/v1/workers/{worker_id}", headers=headers)
        assert fetched.status_code == 200

        assert await _get_info_activity(client) == before


async def test_in_flight_task_reports_fresh_activity_across_servers_then_reverts(
    activity_db: ActivityDB,
) -> None:
    """Report current time while a task is in flight, then revert to the stored time."""
    await _reset_last_user_activity(activity_db.settings)
    headers = _build_auth_headers(activity_db.token)
    async with _start_server(activity_db.settings) as server1:
        client1 = server1.client

        agent = await client1.post(
            "/api/v1/agents", json={"name": _make_uid("agent")}, headers=headers
        )
        assert agent.status_code == 201, agent.text
        agent_id = agent.json()["id"]

        version = await client1.post(
            f"/api/v1/agents/{agent_id}/versions",
            json={"run_spec": {"command": "echo ok"}},
            headers=headers,
        )
        assert version.status_code == 201, version.text
        version_id = version.json()["id"]

        job = await client1.post(
            "/api/v1/session-runs",
            json={"agent_version_id": version_id, "inputs": {"q": "hi"}},
            headers=headers,
        )
        assert job.status_code == 201, job.text
        job_id = job.json()["id"]

        worker = await client1.post(
            "/api/v1/workers",
            json={
                "name": _make_uid("worker"),
                "scope": {
                    "claims": [{"kind": TaskKind.AGENT.value}],
                    "job_id": job_id,
                },
                "runtime": {"platform": "bare"},
            },
            headers=headers,
        )
        assert worker.status_code == 200, worker.text
        worker_token = worker.json()["token"]

        claim = await client1.post(
            "/api/v1/tasks/claim",
            json={"max_tasks": 1},
            headers=_build_auth_headers(worker_token),
        )
        assert claim.status_code == 200, claim.text
        claimed = claim.json()["tasks"]
        assert len(claimed) == 1
        task_id = claimed[0]["task"]["id"]
        task_token = claimed[0]["token"]

        await server1.app.state.user_activity.drain()

        stale = datetime.now(UTC) - timedelta(hours=23)
        await _set_stored_last_user_activity(activity_db.settings, stale)

        # A second server that never saw a user request still observes the
        # active task in PostgreSQL.
        async with _start_server(activity_db.settings) as server2:
            before = datetime.now(UTC)
            in_flight_activity = await _get_info_activity(server2.client)
            assert in_flight_activity is not None
            assert in_flight_activity >= before

            finish = await server2.client.patch(
                f"/api/v1/tasks/{task_id}",
                json={"status": "failed"},
                headers=_build_auth_headers(task_token),
            )
            assert finish.status_code == 200, finish.text

            after_finish = await _get_info_activity(server2.client)
            assert after_finish == stale


async def test_activity_shared_between_concurrent_servers_and_survives_restart(
    activity_db: ActivityDB,
) -> None:
    """Persist activity so peer servers and restarted instances see the same value."""
    await _reset_last_user_activity(activity_db.settings)
    headers = _build_auth_headers(activity_db.token)
    async with (
        _start_server(activity_db.settings) as server1,
        _start_server(activity_db.settings) as server2,
    ):
        resp = await server1.client.get("/api/v1/agents", headers=headers)
        assert resp.status_code == 200
        await server1.app.state.user_activity.drain()

        seen = await _get_info_activity(server1.client)
        assert seen is not None
        assert await _get_info_activity(server2.client) == seen

    async with _start_server(activity_db.settings) as server3:
        assert await _get_info_activity(server3.client) == seen


async def test_failing_db_write_does_not_fail_user_request(
    activity_db: ActivityDB,
) -> None:
    """Answer the request and keep activity in memory when persisting fails."""
    await _reset_last_user_activity(activity_db.settings)
    headers = _build_auth_headers(activity_db.token)
    async with _start_server(activity_db.settings) as server:
        async for db_session in server.database.get_async_session():
            await db_session.execute(
                text(
                    """
                    CREATE OR REPLACE FUNCTION fail_server_settings_update()
                    RETURNS trigger AS $$
                    BEGIN
                        RAISE EXCEPTION 'simulated server_settings write failure';
                    END;
                    $$ LANGUAGE plpgsql;
                    """
                )
            )
            await db_session.execute(
                text(
                    """
                    CREATE TRIGGER trg_fail_server_settings_update
                        BEFORE UPDATE ON server_settings
                        FOR EACH ROW
                        EXECUTE FUNCTION fail_server_settings_update();
                    """
                )
            )
            await db_session.commit()

        try:
            resp = await server.client.get("/api/v1/agents", headers=headers)
            assert resp.status_code == 200
            await server.app.state.user_activity.drain()

            stored = await _read_stored_last_user_activity(activity_db.settings)
            assert stored is None

            reported = await _get_info_activity(server.client)
            assert reported is not None
        finally:
            async for db_session in server.database.get_async_session():
                await db_session.execute(
                    text(
                        "DROP TRIGGER IF EXISTS trg_fail_server_settings_update "
                        "ON server_settings"
                    )
                )
                await db_session.execute(
                    text("DROP FUNCTION IF EXISTS fail_server_settings_update()")
                )
                await db_session.commit()


async def test_locked_db_write_does_not_block_request_and_persists_when_unlocked(
    activity_db: ActivityDB,
) -> None:
    """Answer while the activity write waits on a lock, then persist once unlocked."""
    await _reset_last_user_activity(activity_db.settings)
    headers = _build_auth_headers(activity_db.token)
    async with _start_server(activity_db.settings) as server:
        lock_conn = await _open_asyncpg(activity_db.settings)
        tx = lock_conn.transaction()
        await tx.start()
        try:
            await lock_conn.execute("SELECT * FROM server_settings FOR UPDATE")

            async with asyncio.timeout(10.0):
                resp = await server.client.get("/api/v1/agents", headers=headers)
            assert resp.status_code == 200

            reported = await _get_info_activity(server.client)
            assert reported is not None
        finally:
            await tx.rollback()
            await lock_conn.close()

        await server.app.state.user_activity.drain()

        assert await _get_info_activity(server.client) == reported
        stored = await _read_stored_last_user_activity(activity_db.settings)
        assert stored == reported


async def test_hanging_db_read_causes_info_to_report_null_after_read_timeout(
    activity_db: ActivityDB,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Return null on /api/v1/info after read timeout instead of hanging on a lock."""
    monkeypatch.setattr(user_activity_service, "READ_TIMEOUT_SECONDS", 0.15)
    await _reset_last_user_activity(activity_db.settings)
    headers = _build_auth_headers(activity_db.token)
    async with _start_server(activity_db.settings) as server:
        resp = await server.client.get("/api/v1/agents", headers=headers)
        assert resp.status_code == 200
        await server.app.state.user_activity.drain()
        assert await _get_info_activity(server.client) is not None

        lock_conn = await _open_asyncpg(activity_db.settings)
        tx = lock_conn.transaction()
        await tx.start()
        try:
            await lock_conn.execute(
                "LOCK TABLE server_settings IN ACCESS EXCLUSIVE MODE"
            )
            info_resp = await asyncio.wait_for(
                server.client.get("/api/v1/info"), timeout=5.0
            )
            assert info_resp.status_code == 200
            assert info_resp.json()["last_user_activity"] is None
        finally:
            await tx.rollback()
            await lock_conn.close()


async def test_server_shutdown_does_not_hang_on_locked_activity_write(
    activity_db: ActivityDB,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Finish lifespan shutdown within close timeout even while a write hits a lock."""
    monkeypatch.setattr(user_activity_api, "CLOSE_TIMEOUT_SECONDS", 0.15)
    await _reset_last_user_activity(activity_db.settings)
    headers = _build_auth_headers(activity_db.token)

    lock_conn = await _open_asyncpg(activity_db.settings)
    tx = lock_conn.transaction()
    await tx.start()
    try:
        await lock_conn.execute("SELECT * FROM server_settings FOR UPDATE")

        async with asyncio.timeout(15.0):
            async with _start_server(activity_db.settings) as server:
                resp = await server.client.get("/api/v1/agents", headers=headers)
                assert resp.status_code == 200
    finally:
        await tx.rollback()
        await lock_conn.close()
