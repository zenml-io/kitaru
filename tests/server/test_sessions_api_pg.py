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
"""End-to-end session tests against PostgreSQL."""

import json
import uuid
from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager
from dataclasses import dataclass
from decimal import Decimal
from typing import Any

import httpx
import pytest
import pytest_asyncio
from fastapi import FastAPI
from sqlalchemy import select, text
from sqlalchemy.ext.asyncio import create_async_engine

from conftest import db_settings, drop_test_database, postgres_available
from kitaru.server.adapters.db.orm.session import SessionORM
from kitaru.server.adapters.db.orm.session_node import SessionNodeORM
from kitaru.server.api.app import create_app
from kitaru.server.database.service import DatabaseService

pytestmark = pytest.mark.asyncio(loop_scope="module")


@dataclass(frozen=True)
class ServerContext:
    """Running FastAPI app and HTTP client backed by one PostgreSQL database."""

    client: httpx.AsyncClient
    app: FastAPI


def _unique(prefix: str) -> str:
    return f"{prefix}-{uuid.uuid4().hex[:8]}"


@pytest_asyncio.fixture(scope="module", loop_scope="module")
async def migrated_template_db() -> AsyncGenerator[str, None]:
    """Create one Alembic-migrated template database for this module."""
    if not await postgres_available():
        pytest.skip("PostgreSQL is not reachable")
    template_settings = db_settings()
    await DatabaseService.create_db(template_settings)
    try:
        database = DatabaseService(template_settings)
        try:
            await database.create_db_and_tables()
        finally:
            # PostgreSQL requires zero open connections to copy a template database.
            await database.cleanup()
        yield DatabaseService.application_database_name(template_settings)
    finally:
        await drop_test_database(template_settings)


@asynccontextmanager
async def _cloned_server(
    template_name: str, **setting_overrides: Any
) -> AsyncGenerator[ServerContext, None]:
    """Clone the migrated template database and run the app lifespan."""
    settings = db_settings(
        SKIP_DB_MIGRATION=True,
        TASK_SWEEP_INTERVAL_SECONDS=0,
        **setting_overrides,
    )
    database_name = DatabaseService.application_database_name(settings)
    admin_engine = create_async_engine(
        DatabaseService.generate_database_uri(settings, use_default_db=True)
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
    try:
        app = create_app(settings)
        async with app.router.lifespan_context(app):
            transport = httpx.ASGITransport(app=app)
            async with httpx.AsyncClient(
                transport=transport, base_url="http://test"
            ) as client:
                yield ServerContext(client=client, app=app)
    finally:
        await drop_test_database(settings)


@pytest_asyncio.fixture(scope="module", loop_scope="module")
async def client(
    migrated_template_db: str,
) -> AsyncGenerator[httpx.AsyncClient, None]:
    """Provide an HTTP client for the app running its full lifespan."""
    async with _cloned_server(migrated_template_db) as server:
        yield server.client


@pytest_asyncio.fixture(scope="module", loop_scope="module")
async def offload_server(
    migrated_template_db: str,
) -> AsyncGenerator[ServerContext, None]:
    """Provide an app server with a low payload offload threshold."""
    async with _cloned_server(
        migrated_template_db, PAYLOAD_OFFLOAD_THRESHOLD_BYTES=64
    ) as server:
        yield server


@pytest_asyncio.fixture(loop_scope="module")
async def agent_id(client: httpx.AsyncClient) -> str:
    """Provide the id of an agent to attach sessions to."""
    created = (
        await client.post("/api/v1/agents", json={"name": _unique("assistant")})
    ).json()
    return created["id"]


def _session_body(agent_id: str, **overrides: object) -> dict[str, object]:
    body: dict[str, object] = {
        "agent_id": agent_id,
        "origin": "recorded",
        "inputs": {"prompt": "hi"},
        "outputs": None,
        "metadata": {},
    }
    body.update(overrides)
    return body


async def test_sessions_persist_across_requests(
    client: httpx.AsyncClient, agent_id: str
) -> None:
    """Prove the per-request commit through separate requests."""
    response = await client.post("/api/v1/sessions", json=_session_body(agent_id))
    assert response.status_code == 201
    created = response.json()

    response = await client.get(f"/api/v1/sessions/{created['id']}")
    assert response.status_code == 200
    assert response.json() == {
        **created,
        "input_text_selector": None,
        "output_text_selector": None,
        "inputs": {"prompt": "hi"},
        "outputs": None,
    }

    response = await client.get(
        "/api/v1/sessions",
        params={
            "filter": json.dumps({"field": "agent_id", "op": "eq", "value": agent_id})
        },
    )
    assert response.status_code == 200
    body = response.json()
    assert body["next_cursor"] is None
    assert body["items"] == [created]


async def test_sessions_number_sequentially_per_agent(
    client: httpx.AsyncClient, agent_id: str
) -> None:
    """Number an agent's sessions sequentially, each agent counting alone."""
    first = (await client.post("/api/v1/sessions", json=_session_body(agent_id))).json()
    second = (
        await client.post("/api/v1/sessions", json=_session_body(agent_id))
    ).json()
    other_agent = (
        await client.post("/api/v1/agents", json={"name": _unique("other")})
    ).json()
    other = (
        await client.post("/api/v1/sessions", json=_session_body(other_agent["id"]))
    ).json()
    assert first["number"] == 1
    assert second["number"] == 2
    assert other["number"] == 1


async def test_duplicate_external_id_conflict(
    client: httpx.AsyncClient, agent_id: str
) -> None:
    """Translate the database constraint into HTTP 409."""
    body = _session_body(
        agent_id,
        origin="imported",
        imported_from="langsmith",
        external_id=_unique("run"),
    )
    response = await client.post("/api/v1/sessions", json=body)
    assert response.status_code == 201
    response = await client.post("/api/v1/sessions", json=body)
    assert response.status_code == 409


async def test_external_id_reuse_after_agent_delete(
    client: httpx.AsyncClient, agent_id: str
) -> None:
    """Accept a deleted agent's imported_from and external id pair elsewhere."""
    external_id = _unique("run")
    body = _session_body(
        agent_id,
        origin="imported",
        imported_from="langsmith",
        external_id=external_id,
    )
    response = await client.post("/api/v1/sessions", json=body)
    assert response.status_code == 201
    response = await client.delete(f"/api/v1/agents/{agent_id}")
    assert response.status_code == 204
    other = (
        await client.post("/api/v1/agents", json={"name": _unique("other")})
    ).json()
    body = _session_body(
        other["id"],
        origin="imported",
        imported_from="langsmith",
        external_id=external_id,
    )
    response = await client.post("/api/v1/sessions", json=body)
    assert response.status_code == 201
    response = await client.post("/api/v1/sessions", json=body)
    assert response.status_code == 409


async def test_update_persists_across_requests(
    client: httpx.AsyncClient, agent_id: str
) -> None:
    """Persist a status transition and outputs update across requests."""
    created = (
        await client.post("/api/v1/sessions", json=_session_body(agent_id))
    ).json()
    response = await client.patch(
        f"/api/v1/sessions/{created['id']}",
        json={"status": "completed", "outputs": {"answer": 42}},
    )
    assert response.status_code == 200

    response = await client.get(f"/api/v1/sessions/{created['id']}")
    assert response.status_code == 200
    body = response.json()
    assert body["status"] == "completed"
    assert body["outputs"] == {"answer": 42}
    assert body["updated"] > created["updated"]


async def test_mastra_replay_input_finalization_persists_across_requests(
    client: httpx.AsyncClient,
    agent_id: str,
    complete_mastra_memory_replay_inputs: dict[str, Any],
) -> None:
    """Commit final inputs, eligibility, and status in the same database row."""
    created = (
        await client.post(
            "/api/v1/sessions",
            json=_session_body(
                agent_id,
                framework="mastra",
                inputs={"mastra_memory_replay": {"version": 3, "complete": False}},
                metadata={"mastra_replay_state": "pending"},
            ),
        )
    ).json()
    final_inputs = complete_mastra_memory_replay_inputs
    response = await client.patch(
        f"/api/v1/sessions/{created['id']}",
        json={
            "status": "completed",
            "inputs": final_inputs,
            "metadata": {"mastra_replay_state": "eligible"},
        },
    )
    assert response.status_code == 200
    fetched = (await client.get(f"/api/v1/sessions/{created['id']}")).json()
    assert fetched["status"] == "completed"
    assert fetched["metadata"]["mastra_replay_state"] == "eligible"
    assert fetched["inputs"] == final_inputs


async def test_large_mastra_finalization_uses_payload_offload(
    offload_server: ServerContext,
    complete_mastra_memory_replay_inputs: dict[str, Any],
) -> None:
    """Carry a final replay input above the old 1 MiB adapter gate as one update."""
    client = offload_server.client
    agent = (
        await client.post("/api/v1/agents", json={"name": _unique("assistant")})
    ).json()
    created = (
        await client.post(
            "/api/v1/sessions",
            json=_session_body(
                agent["id"],
                framework="mastra",
                inputs={"mastra_memory_replay": {"version": 3, "complete": False}},
                metadata={"mastra_replay_state": "pending"},
            ),
        )
    ).json()
    final_inputs = complete_mastra_memory_replay_inputs
    final_inputs["mastra_memory_replay"]["rawInput"] = {"history": "x" * 1_200_000}
    response = await client.patch(
        f"/api/v1/sessions/{created['id']}",
        json={
            "status": "completed",
            "inputs": final_inputs,
            "metadata": {"mastra_replay_state": "eligible"},
        },
    )
    assert response.status_code == 200
    fetched = (await client.get(f"/api/v1/sessions/{created['id']}")).json()
    assert fetched["inputs"] == final_inputs

    async with offload_server.app.state.database.engine.connect() as connection:
        inline, blob_id = (
            await connection.execute(
                select(SessionORM.inputs, SessionORM.inputs_blob_id).where(
                    SessionORM.id == uuid.UUID(created["id"])
                )
            )
        ).one()
        assert inline is None
        assert blob_id is not None


async def test_delete_persists_across_requests(
    client: httpx.AsyncClient, agent_id: str
) -> None:
    """Persist a deletion across requests."""
    created = (
        await client.post("/api/v1/sessions", json=_session_body(agent_id))
    ).json()
    response = await client.delete(f"/api/v1/sessions/{created['id']}")
    assert response.status_code == 204

    response = await client.get(f"/api/v1/sessions/{created['id']}")
    assert response.status_code == 404


async def test_ingest_and_list_nodes_persist_across_requests(
    client: httpx.AsyncClient, agent_id: str
) -> None:
    """Persist ingested nodes and their session rollups across requests."""
    created = (
        await client.post("/api/v1/sessions", json=_session_body(agent_id))
    ).json()

    response = await client.post(
        f"/api/v1/sessions/{created['id']}/nodes",
        json={
            "nodes": [
                {
                    "external_id": "n0",
                    "node_type": "llm_call",
                    "name": "call",
                    "status": "completed",
                    "cost": "1.50",
                    "tokens": {"input_tokens": 10, "output_tokens": 5},
                    "inputs": {"q": "hi"},
                    "outputs": None,
                    "attributes": None,
                    "metadata": {},
                },
                {
                    "external_id": "n1",
                    "parent_external_id": "n0",
                    "node_type": "tool_call",
                    "name": "search",
                    "status": "completed",
                    "tool_name": "search",
                    "inputs": {"q": "hi"},
                    "outputs": None,
                    "attributes": None,
                    "metadata": {},
                },
            ]
        },
    )
    assert response.status_code == 200
    nodes = response.json()
    assert nodes[1]["parent_external_id"] == "n0"
    assert nodes[1]["cache_key"] is not None

    session = (await client.get(f"/api/v1/sessions/{created['id']}")).json()
    assert session["cost"] == "1.50"
    assert session["llm_call_count"] == 1
    assert session["tool_call_count"] == 1

    response = await client.get(f"/api/v1/sessions/{created['id']}/nodes")
    assert response.status_code == 200
    items = response.json()["items"]
    assert [item["external_id"] for item in items] == ["n0", "n1"]
    assert items[0]["inputs"] is None

    response = await client.get(
        f"/api/v1/sessions/{created['id']}/nodes", params={"include_payloads": "true"}
    )
    assert response.status_code == 200
    items = response.json()["items"]
    assert items[0]["inputs"] == {"q": "hi"}


async def test_cost_completeness_persists_across_node_upserts(
    client: httpx.AsyncClient, agent_id: str
) -> None:
    """Recover the full stored cost only when every LLM call is priced."""
    response = await client.post("/api/v1/sessions", json=_session_body(agent_id))
    assert response.status_code == 201
    session_url = f"/api/v1/sessions/{response.json()['id']}"
    steps = [
        ("known", "1.25", Decimal("1.25"), 1),
        ("unknown", None, None, 2),
        ("another-known", "2.50", None, 3),
        ("unknown", "0.75", Decimal("4.50"), 3),
        ("unknown", "0.75", Decimal("4.50"), 3),
        ("known", None, None, 3),
        ("known", None, None, 3),
    ]
    for external_id, cost, expected_cost, expected_calls in steps:
        response = await client.post(
            f"{session_url}/nodes",
            json={
                "nodes": [
                    {
                        "external_id": external_id,
                        "node_type": "llm_call",
                        "name": "call",
                        "status": "completed",
                        "cost": cost,
                        "tokens": {"input_tokens": 10, "output_tokens": 5},
                        "inputs": None,
                        "outputs": None,
                        "attributes": None,
                    }
                ]
            },
        )
        assert response.status_code == 200
        response = await client.get(session_url)
        assert response.status_code == 200
        session = response.json()
        actual_cost = Decimal(session["cost"]) if session["cost"] is not None else None
        assert actual_cost == expected_cost
        assert session["llm_call_count"] == expected_calls
        assert session["tokens"]["input_tokens"] == 10 * expected_calls
        assert session["tokens"]["output_tokens"] == 5 * expected_calls


async def test_cache_write_tokens_persist_and_roll_up(
    client: httpx.AsyncClient, agent_id: str
) -> None:
    """Store cache-write counts per node and sum them once every call reports them."""
    response = await client.post("/api/v1/sessions", json=_session_body(agent_id))
    session_url = f"/api/v1/sessions/{response.json()['id']}"

    def llm_node(external_id: str, tokens: dict[str, int]) -> dict[str, object]:
        return {
            "external_id": external_id,
            "node_type": "llm_call",
            "name": "call",
            "status": "completed",
            "tokens": tokens,
            "inputs": None,
            "outputs": None,
            "attributes": None,
        }

    first = {
        "input_tokens": 1500,
        "cached_input_tokens": 800,
        "cache_write_input_tokens": 300,
    }
    nodes = [llm_node("n0", first), llm_node("n1", {"cache_write_input_tokens": 50})]
    response = await client.post(f"{session_url}/nodes", json={"nodes": nodes})
    assert response.status_code == 200
    replaced = {**first, "cache_write_input_tokens": 200}
    response = await client.post(
        f"{session_url}/nodes", json={"nodes": [llm_node("n0", replaced)]}
    )
    assert response.status_code == 200

    session = (await client.get(session_url)).json()
    assert session["tokens"] == {
        "input_tokens": None,
        "output_tokens": None,
        "cached_input_tokens": None,
        "cache_write_input_tokens": 250,
        "reasoning_tokens": None,
    }
    items = (await client.get(f"{session_url}/nodes")).json()["items"]
    assert [item["tokens"]["cache_write_input_tokens"] for item in items] == [200, 50]
    assert items[1]["tokens"]["cached_input_tokens"] is None


async def test_ingest_into_terminal_recorded_session_rejected(
    client: httpx.AsyncClient, agent_id: str
) -> None:
    """Reject node ingest into a terminal recorded session."""
    created = (
        await client.post("/api/v1/sessions", json=_session_body(agent_id))
    ).json()
    await client.patch(
        f"/api/v1/sessions/{created['id']}", json={"status": "completed"}
    )
    response = await client.post(
        f"/api/v1/sessions/{created['id']}/nodes",
        json={
            "nodes": [
                {
                    "external_id": "n0",
                    "node_type": "span",
                    "name": "x",
                    "status": "completed",
                    "inputs": None,
                    "outputs": None,
                    "attributes": None,
                    "metadata": {},
                }
            ]
        },
    )
    assert response.status_code == 409


async def test_list_sessions_filters_by_status_filter(
    client: httpx.AsyncClient, agent_id: str
) -> None:
    """Filter sessions by a status filter expression end to end."""
    completed = (
        await client.post("/api/v1/sessions", json=_session_body(agent_id))
    ).json()
    await client.patch(
        f"/api/v1/sessions/{completed['id']}", json={"status": "completed"}
    )
    await client.post("/api/v1/sessions", json=_session_body(agent_id))

    filter_expression = {
        "and": [
            {"field": "agent_id", "op": "eq", "value": agent_id},
            {"field": "status", "op": "eq", "value": "completed"},
        ]
    }
    response = await client.get(
        "/api/v1/sessions",
        params={"filter": json.dumps(filter_expression)},
    )
    assert response.status_code == 200
    items = response.json()["items"]
    assert [item["id"] for item in items] == [completed["id"]]


async def test_large_payload_offload_round_trips_through_the_api(
    offload_server: ServerContext,
) -> None:
    """Offload a large session and node payload, byte-for-byte in the API."""
    client = offload_server.client
    agent = (
        await client.post("/api/v1/agents", json={"name": _unique("assistant")})
    ).json()
    large_inputs = {"prompt": "x" * 1000}
    created = (
        await client.post(
            "/api/v1/sessions",
            json=_session_body(agent["id"], inputs=large_inputs, outputs=None),
        )
    ).json()
    detail = (await client.get(f"/api/v1/sessions/{created['id']}")).json()
    assert detail == {
        **created,
        "input_text_selector": None,
        "output_text_selector": None,
        "inputs": large_inputs,
        "outputs": None,
    }

    listed = (await client.get("/api/v1/sessions")).json()["items"]
    assert created in listed

    listed_with_payloads = (
        await client.get("/api/v1/sessions", params={"include_payloads": "true"})
    ).json()["items"]
    matched = next(item for item in listed_with_payloads if item["id"] == created["id"])
    assert matched["inputs"] == large_inputs

    large_outputs = {"result": "y" * 1000}
    nodes_response = await client.post(
        f"/api/v1/sessions/{created['id']}/nodes",
        json={
            "nodes": [
                {
                    "external_id": "n0",
                    "node_type": "llm_call",
                    "name": "call",
                    "status": "completed",
                    "inputs": None,
                    "outputs": large_outputs,
                    "attributes": None,
                    "metadata": {},
                }
            ]
        },
    )
    assert nodes_response.status_code == 200
    ingested = nodes_response.json()
    assert ingested[0]["outputs"] is None

    list_response = await client.get(
        f"/api/v1/sessions/{created['id']}/nodes",
        params={"include_payloads": "true"},
    )
    assert list_response.json()["items"][0]["outputs"] == large_outputs

    async with offload_server.app.state.database.engine.connect() as connection:
        session_row = (
            await connection.execute(
                select(SessionORM.inputs, SessionORM.inputs_blob_id).where(
                    SessionORM.id == uuid.UUID(created["id"])
                )
            )
        ).one()
        assert session_row.inputs is None
        assert session_row.inputs_blob_id is not None

        node_row = (
            await connection.execute(
                select(SessionNodeORM.outputs, SessionNodeORM.outputs_blob_id).where(
                    SessionNodeORM.id == uuid.UUID(ingested[0]["id"])
                )
            )
        ).one()
        assert node_row.outputs is None
        assert node_row.outputs_blob_id is not None
