"""Atomic session ingestion tests against PostgreSQL."""

import asyncio
import uuid
from collections.abc import AsyncGenerator
from datetime import UTC, datetime, timedelta
from typing import Any

import httpx
import pytest
from fastapi import FastAPI
from sqlalchemy.ext.asyncio import AsyncSession
from test_import_worker_diagnostics_pg import _claim_task, _register_worker
from test_task_input_deleted_pg import _agent_run_job

from conftest import capture_statements, db_settings, lifespan_client
from kitaru.server.adapters.db.repositories.session_node_repository import (
    SQLSessionNodeRepository,
)
from kitaru.server.adapters.db.repositories.session_repository import (
    SQLSessionRepository,
)
from kitaru.server.adapters.db.repositories.task_repository import SQLTaskRepository
from kitaru.server.domain.session import Session
from kitaru.server.domain.session_node import SessionNode
from kitaru.transport import IDEMPOTENCY_KEY_HEADER


def _body(agent_id: str, node_count: int = 601) -> dict[str, Any]:
    return {
        "session": {
            "agent_id": agent_id,
            "origin": "imported",
            "status": "completed",
            "external_id": "source-session",
            "imported_from": "langfuse",
            "inputs": "source input" * 20,
            "outputs": "source output" * 20,
        },
        "nodes": [
            {
                "external_id": f"node-{index}",
                "node_type": "llm_call",
                "name": f"call-{index}",
                "status": "completed",
                "inputs": "node input" * 20,
                "outputs": "node output" * 20,
                "tokens": {"input_tokens": 1, "output_tokens": 2},
                "cost": "0.01",
                "attributes": None,
            }
            for index in range(node_count)
        ],
    }


@pytest.fixture
async def client() -> AsyncGenerator[httpx.AsyncClient, None]:
    async with lifespan_client(
        db_settings(PAYLOAD_OFFLOAD_THRESHOLD_BYTES=64)
    ) as client:
        yield client


async def test_ingest_stores_all_nodes_and_rollups(client: httpx.AsyncClient) -> None:
    """Accept more than a recording batch and persist offloaded node payloads."""
    agent = (await client.post("/api/v1/agents", json={"name": "atomic"})).json()
    body = _body(agent["id"])
    response = await client.post("/api/v1/sessions/ingest", json=body)
    assert response.status_code == 201, response.text
    stored = response.json()
    assert stored["llm_call_count"] == 601
    assert stored["tokens"]["input_tokens"] == 601
    assert stored["tokens"]["output_tokens"] == 1202
    assert stored["cost"] == "6.01"
    full = (await client.get(f"/api/v1/sessions/{stored['id']}/full")).json()
    assert len(full["nodes"]) == 601
    assert full["session"]["inputs"] == body["session"]["inputs"]
    assert full["nodes"][0]["inputs"] == body["nodes"][0]["inputs"]
    assert full["nodes"][-1]["outputs"] == body["nodes"][-1]["outputs"]


async def test_ingest_rejects_oversized_trace_without_echoing_nodes(
    client: httpx.AsyncClient,
) -> None:
    """A request over the limit must not produce another multi-MB payload."""
    body = _body(str(uuid.uuid4()), node_count=10_002)
    response = await client.post("/api/v1/sessions/ingest", json=body)
    assert response.status_code == 422
    assert len(response.content) < 1024
    [error] = response.json()["detail"]
    assert error["loc"] == ["body", "nodes"]
    assert error["type"] == "too_long"
    assert "input" not in error


async def _start_import(client: httpx.AsyncClient, agent_id: str) -> dict[str, str]:
    """Return a running import task's authorization header."""
    response = await client.post(
        "/api/v1/imports",
        json={
            "agent_id": agent_id,
            "importer": "kitaru/kitaru-jsonl",
            "source": {"type": "api", "query": {"trace_ids": []}},
        },
    )
    assert response.status_code == 201, response.text
    claimed = await _claim_task(client, await _register_worker(client, "importer"))
    return {"Authorization": f"Bearer {claimed['token']}"}


async def test_ingest_reads_usage_once_and_never_downloads_payloads() -> None:
    """Only the final usage calculation needs to read a new session's nodes."""
    apps: list[FastAPI] = []
    async with lifespan_client(
        db_settings(PAYLOAD_OFFLOAD_THRESHOLD_BYTES=64), mutate_app=apps.append
    ) as client:
        agent = (await client.post("/api/v1/agents", json={"name": "bulk"})).json()
        headers = await _start_import(client, agent["id"])
        body = _body(agent["id"], 401)
        body["nodes"][0]["parent_external_id"] = "node-400"
        body["nodes"][-1].update(node_type="tool_call", tool_name="search", tokens=None)
        body["nodes"][200].update(cost=None, tokens={"input_tokens": 1})
        with capture_statements(apps[0].state.database.engine) as statements:
            response = await client.post(
                "/api/v1/sessions/ingest", json=body, headers=headers
            )
        assert response.status_code == 201, response.text
        stored = response.json()
        assert stored["llm_call_count"] == 400
        assert stored["tool_call_count"] == 1
        assert stored["tokens"]["input_tokens"] == 400
        assert stored["tokens"]["output_tokens"] is None
        assert stored["cost"] is None
        assert stored["tags"] == []
        full = (await client.get(f"/api/v1/sessions/{stored['id']}/full")).json()
        assert len(full["nodes"]) == 401
        assert full["nodes"][0]["parent_external_id"] == "node-400"
        assert full["nodes"][-1]["cache_key"] is not None
        assert full["session"]["outputs"] == body["session"]["outputs"]

        reads = [" ".join(s.split()) for s in statements if s.startswith("SELECT")]
        assert sum(" FROM session_node " in s for s in reads) == 1
        assert sum(s.startswith("UPDATE session SET") for s in statements) == 1
        assert sum(" FROM task " in s for s in reads) == 1
        assert sum(" FROM tag_link " in s for s in reads) <= 1
        assert not any(" FROM session " in s and "FOR UPDATE" in s for s in reads)
        assert not any(" FROM blob_content " in s for s in reads)


async def test_import_task_allows_overlapping_session_inserts(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Two writes for one import can both reach INSERT before either commits."""
    async with lifespan_client(db_settings()) as client:
        agent = (await client.post("/api/v1/agents", json={"name": "overlap"})).json()
        headers = await _start_import(client, agent["id"])
        barrier = asyncio.Barrier(2)
        create = SQLSessionRepository.create

        async def create_together(
            repository: SQLSessionRepository, session: Session
        ) -> Session:
            await asyncio.wait_for(barrier.wait(), timeout=5)
            return await create(repository, session)

        monkeypatch.setattr(SQLSessionRepository, "create", create_together)

        async def ingest(external_id: str) -> httpx.Response:
            body = _body(agent["id"], 1)
            body["session"]["external_id"] = external_id
            return await client.post(
                "/api/v1/sessions/ingest", json=body, headers=headers
            )

        async with asyncio.TaskGroup() as group:
            first = group.create_task(ingest("first"))
            second = group.create_task(ingest("second"))
        for task in (first, second):
            assert task.result().status_code == 201, task.result().text
        assert first.result().json()["number"] != second.result().json()["number"]


async def test_import_ingest_allows_heartbeat_and_cancel_but_fences_requeue(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Keep the worker live and deliver cancellation during an open ingest."""
    apps: list[FastAPI] = []
    async with lifespan_client(
        db_settings(TASK_SWEEP_INTERVAL_SECONDS=0), mutate_app=apps.append
    ) as client:
        agent = (await client.post("/api/v1/agents", json={"name": "live"})).json()
        headers = await _start_import(client, agent["id"])
        engine = apps[0].state.database.engine
        cutoff = datetime.now(UTC) + timedelta(days=1)
        inserted: asyncio.Future[uuid.UUID] = asyncio.get_running_loop().create_future()
        release = asyncio.Event()
        create = SQLSessionRepository.create

        async def hold_insert(
            repository: SQLSessionRepository, session: Session
        ) -> Session:
            # The attempt must be fenced even before the session's foreign
            # key takes its own lock on the task.
            assert session.task_id is not None
            async with AsyncSession(engine) as db:
                tasks = SQLTaskRepository(db)
                assert await tasks.claim_stale(session.task_id, cutoff) is None
            stored = await create(repository, session)
            inserted.set_result(session.task_id)
            await release.wait()
            return stored

        monkeypatch.setattr(SQLSessionRepository, "create", hold_insert)
        async with asyncio.timeout(5), asyncio.TaskGroup() as group:
            ingest = group.create_task(
                client.post(
                    "/api/v1/sessions/ingest",
                    json=_body(agent["id"], 1),
                    headers=headers,
                )
            )
            task_id = await inserted
            async with AsyncSession(engine) as db:
                tasks = SQLTaskRepository(db)
                task = await tasks.get(task_id)
                assert task.worker_id is not None
                now = datetime.now(UTC)
                assert await tasks.stamp_heartbeats([task.id], task.worker_id, now) == (
                    {task.id: None},
                    set(),
                )
                await db.commit()
                cancel = await client.post(f"/api/v1/jobs/{task.job_id}/cancel")
                assert cancel.status_code == 200, cancel.text
                updated = await tasks.get(task.id)
                assert updated.heartbeat_at == now
                assert updated.cancel_requested_at is not None
                assert await tasks.stamp_heartbeats(
                    [task.id], task.worker_id, datetime.now(UTC)
                ) == ({task.id: updated.cancel_requested_at}, set())
                await db.commit()
                assert await tasks.claim_stale(task.id, cutoff) is None
            release.set()
        assert ingest.result().status_code == 201, ingest.result().text
        async with AsyncSession(engine) as db:
            assert await SQLTaskRepository(db).claim_stale(task.id, cutoff) is not None


async def test_concurrent_agent_task_creates_link_one_result(
    client: httpx.AsyncClient,
) -> None:
    """Only one concurrent request can link an agent task's result session."""
    agent = (await client.post("/api/v1/agents", json={"name": "agent-run"})).json()
    await _agent_run_job(client, agent["id"])
    claimed = await _claim_task(client, await _register_worker(client, "agent"))
    headers = {"Authorization": f"Bearer {claimed['token']}"}
    body = {"origin": "recorded", "inputs": None, "outputs": None}
    responses = await asyncio.gather(
        client.post("/api/v1/sessions", json=body, headers=headers),
        client.post("/api/v1/sessions", json=body, headers=headers),
    )
    assert sorted(response.status_code for response in responses) == [201, 409]
    conflict = next(response for response in responses if response.status_code == 409)
    assert "already links a result session" in conflict.json()["detail"]


async def test_terminal_recording_accepts_only_an_empty_initial_batch(
    client: httpx.AsyncClient,
) -> None:
    """Apply the same session status gate to bulk and incremental node writes."""
    agent = (await client.post("/api/v1/agents", json={"name": "terminal"})).json()
    body = _body(agent["id"], 1)
    body["session"].update(origin="recorded", imported_from=None)
    rejected = await client.post("/api/v1/sessions/ingest", json=body)
    assert rejected.status_code == 409
    assert "does not accept node ingestion" in rejected.json()["detail"]
    assert (await client.get("/api/v1/sessions")).json()["items"] == []
    body["nodes"] = []
    accepted = await client.post("/api/v1/sessions/ingest", json=body)
    assert accepted.status_code == 201, accepted.text
    assert accepted.json()["llm_call_count"] == 0


async def test_ingest_retry_preserves_successful_duplicate(
    client: httpx.AsyncClient,
) -> None:
    """Replay a lost response and keep complete duplicates unchanged."""
    agent = (await client.post("/api/v1/agents", json={"name": "duplicate"})).json()
    body = _body(agent["id"], 1)
    headers = {IDEMPOTENCY_KEY_HEADER: str(uuid.uuid4())}
    first = await client.post("/api/v1/sessions/ingest", json=body, headers=headers)
    assert first.status_code == 201, first.text
    replay = await client.post("/api/v1/sessions/ingest", json=body, headers=headers)
    assert replay.status_code == 201
    assert replay.json() == first.json()
    body["nodes"][0]["outputs"] = "replacement"
    duplicate = await client.post("/api/v1/sessions/ingest", json=body)
    assert duplicate.status_code == 409
    full = (await client.get(f"/api/v1/sessions/{first.json()['id']}/full")).json()
    assert len(full["nodes"]) == 1
    assert full["nodes"][0]["outputs"] != "replacement"


async def test_ingest_late_node_failure_rolls_back_before_retry(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Roll back the header and an earlier node batch on a later failure."""
    fail = True
    calls = 0

    create_batch = SQLSessionNodeRepository.create_batch

    async def insert(
        repository: SQLSessionNodeRepository,
        session_id: uuid.UUID,
        nodes: list[SessionNode],
    ) -> None:
        nonlocal calls
        calls += 1
        if fail and calls == 2:
            raise RuntimeError("injected late node failure")
        await create_batch(repository, session_id, nodes)

    monkeypatch.setattr(SQLSessionNodeRepository, "create_batch", insert)
    async with lifespan_client(db_settings()) as client:
        agent = (await client.post("/api/v1/agents", json={"name": "retry"})).json()
        body = _body(agent["id"])
        with pytest.raises(RuntimeError, match="injected late node failure"):
            await client.post("/api/v1/sessions/ingest", json=body)
        assert calls == 2
        assert (await client.get("/api/v1/sessions")).json()["items"] == []
        fail = False
        response = await client.post("/api/v1/sessions/ingest", json=body)
        assert response.status_code == 201, response.text
        full = (
            await client.get(f"/api/v1/sessions/{response.json()['id']}/full")
        ).json()
        assert len(full["nodes"]) == 601


async def test_ingest_rejects_duplicate_nodes_across_batches(
    client: httpx.AsyncClient,
) -> None:
    """Validate node identity across the complete request before creating a session."""
    agent = (await client.post("/api/v1/agents", json={"name": "invalid"})).json()
    body = _body(agent["id"])
    body["nodes"][-1]["external_id"] = body["nodes"][0]["external_id"]
    response = await client.post("/api/v1/sessions/ingest", json=body)
    assert response.status_code == 422
    assert len(response.content) < 1024
    assert (await client.get("/api/v1/sessions")).json()["items"] == []
