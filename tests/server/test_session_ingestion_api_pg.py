"""Atomic session ingestion tests against PostgreSQL."""

import uuid
from collections.abc import AsyncGenerator
from typing import Annotated, Any

import httpx
import pytest
from fastapi import Depends, FastAPI
from sqlalchemy.ext.asyncio import AsyncSession

from conftest import db_settings, lifespan_client
from kitaru.server.adapters.rest.dependencies import (
    get_payload_store,
    get_session,
    get_session_node_service,
)
from kitaru.server.application.models.session_node import SessionNodeUpsert
from kitaru.server.application.payload_store import PayloadStore
from kitaru.server.application.services.session_node_service import SessionNodeService
from kitaru.server.domain.session import Session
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
    """Roll back the header and the inserted nodes on a later failure."""
    fail = True

    def configure(app: FastAPI) -> None:
        def node_service(
            session: Annotated[AsyncSession, Depends(get_session)],
            payload_store: Annotated[PayloadStore, Depends(get_payload_store)],
        ) -> SessionNodeService:
            service = get_session_node_service(session, payload_store)
            original_ingest = service.ingest_initial_nodes

            async def ingest(
                created: Session, nodes: list[SessionNodeUpsert]
            ) -> Session:
                stored = await original_ingest(created, nodes)
                if fail:
                    raise RuntimeError("injected late node failure")
                return stored

            monkeypatch.setattr(service, "ingest_initial_nodes", ingest)
            return service

        app.dependency_overrides[get_session_node_service] = node_service

    async with lifespan_client(db_settings(), mutate_app=configure) as client:
        agent = (await client.post("/api/v1/agents", json={"name": "retry"})).json()
        body = _body(agent["id"])
        with pytest.raises(RuntimeError, match="injected late node failure"):
            await client.post("/api/v1/sessions/ingest", json=body)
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
    assert (await client.get("/api/v1/sessions")).json()["items"] == []


def _batch_body(agent_id: str, prefix: str, count: int = 4) -> dict[str, Any]:
    sessions = []
    for index in range(count):
        item = _body(agent_id, 3)
        item["session"]["external_id"] = f"{prefix}-{index}"
        for node in item["nodes"]:
            node["external_id"] = f"{prefix}-{index}-{node['external_id']}"
        sessions.append(item)
    return {"sessions": sessions}


@pytest.mark.parametrize("with_failure", [False, True])
async def test_ingest_batch_isolates_duplicates_and_failures(
    client: httpx.AsyncClient, with_failure: bool
) -> None:
    """Report each session on its own and keep the others when one fails."""
    prefix = "failing" if with_failure else "clean"
    agent = (await client.post("/api/v1/agents", json={"name": prefix})).json()
    body = _batch_body(agent["id"], prefix)
    # A session naming an unknown agent version fails the multi-row insert, so
    # the batch is ingested again one session at a time.
    if with_failure:
        body["sessions"][1]["session"]["agent_version_id"] = str(uuid.uuid4())
    body["sessions"][3]["session"]["external_id"] = body["sessions"][0]["session"][
        "external_id"
    ]
    response = await client.post("/api/v1/sessions/ingest/batch", json=body)
    assert response.status_code == 201, response.text
    results = response.json()["results"]
    second = "failed" if with_failure else "created"
    assert [result["outcome"] for result in results] == [
        "created",
        second,
        "created",
        "duplicate",
    ]
    if with_failure:
        assert "not found" in results[1]["error"]
    created = {result["session_id"] for result in results if result["session_id"]}
    items = (await client.get("/api/v1/sessions")).json()["items"]
    assert {item["id"] for item in items} == created
    for item in items:
        assert item["llm_call_count"] == 3
        assert item["tokens"]["input_tokens"] == 3
        assert item["cost"] == "0.03"
        full = (await client.get(f"/api/v1/sessions/{item['id']}/full")).json()
        assert len(full["nodes"]) == 3
    repeat = await client.post("/api/v1/sessions/ingest/batch", json=body)
    assert [result["outcome"] for result in repeat.json()["results"]] == [
        "duplicate",
        "failed" if with_failure else "duplicate",
        "duplicate",
        "duplicate",
    ]


async def test_ingest_batch_rejects_mixed_agents(client: httpx.AsyncClient) -> None:
    """Mixed-agent batches are rejected with 422 rather than split."""
    first = (await client.post("/api/v1/agents", json={"name": "agent-a"})).json()
    second = (await client.post("/api/v1/agents", json={"name": "agent-b"})).json()
    body = {
        "sessions": [
            _body(first["id"], 1),
            _body(second["id"], 1),
        ]
    }
    response = await client.post("/api/v1/sessions/ingest/batch", json=body)
    assert response.status_code == 422


async def test_ingest_copy_data_error_translates_to_422_and_isolates_in_batch(
    client: httpx.AsyncClient,
) -> None:
    """Overlong subagent_id in COPY maps to 422 on single and failed in batch."""
    agent = (await client.post("/api/v1/agents", json={"name": "copy-err"})).json()
    bad = _body(agent["id"], 1)
    bad["nodes"][0]["subagent_id"] = "x" * 300
    single = await client.post("/api/v1/sessions/ingest", json=bad)
    assert single.status_code == 422

    batch = _batch_body(agent["id"], "copy-batch", count=2)
    batch["sessions"][1]["nodes"][0]["subagent_id"] = "x" * 300
    resp = await client.post("/api/v1/sessions/ingest/batch", json=batch)
    assert resp.status_code == 201, resp.text
    results = resp.json()["results"]
    assert results[0]["outcome"] == "created"
    assert results[1]["outcome"] == "failed"
    assert "cannot store" in results[1]["error"]
