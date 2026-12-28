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
"""Leak hunt for deleted agents: visibility, name reuse, and new work creation."""

import asyncio
import json
import uuid
from collections.abc import AsyncGenerator
from typing import Any

import httpx
import pytest
import pytest_asyncio

from conftest import db_settings, drop_test_database, postgres_available
from kitaru.server.api.app import create_app
from kitaru.server.database.service import DatabaseService

pytestmark = pytest.mark.asyncio(loop_scope="module")

WORKER_RUNTIME = {"platform": "bare"}
WORKER_SCOPE = {"claims": [{"kind": "agent"}]}


@pytest_asyncio.fixture(scope="module", loop_scope="module")
async def client() -> AsyncGenerator[httpx.AsyncClient, None]:
    """Boot the FastAPI lifespan once on a dedicated PostgreSQL database."""
    if not await postgres_available():
        pytest.skip("PostgreSQL is not reachable")
    settings = db_settings(
        DB_POOL_SIZE=40,
        DB_MAX_OVERFLOW=20,
        TASK_SWEEP_INTERVAL_SECONDS=0,
    )
    await DatabaseService.create_db(settings)
    try:
        app = create_app(settings)
        async with app.router.lifespan_context(app):
            transport = httpx.ASGITransport(app=app)
            async with httpx.AsyncClient(
                transport=transport, base_url="http://test"
            ) as http_client:
                yield http_client
    finally:
        await drop_test_database(settings)


def _unique(prefix: str) -> str:
    return f"{prefix}-{uuid.uuid4().hex[:10]}"


async def _agent(client: httpx.AsyncClient, name: str) -> dict[str, Any]:
    response = await client.post("/api/v1/agents", json={"name": name})
    assert response.status_code == 201, response.text
    return response.json()


async def _runnable_version(client: httpx.AsyncClient, agent_id: str) -> dict[str, Any]:
    secret_resp = await client.post(
        "/api/v1/secrets",
        json={"name": _unique("run-secret"), "values": {"k": "v"}},
    )
    assert secret_resp.status_code == 201, secret_resp.text
    secret = secret_resp.json()
    response = await client.post(
        f"/api/v1/agents/{agent_id}/versions",
        json={
            "run_spec": {
                "command": "run.sh",
                "timeout_seconds": 60,
                "secret_ids": [secret["id"]],
            }
        },
    )
    assert response.status_code == 201, response.text
    return response.json()


async def _session(
    client: httpx.AsyncClient, agent_id: str, agent_version_id: str | None = None
) -> dict[str, Any]:
    body: dict[str, Any] = {
        "agent_id": agent_id,
        "origin": "recorded",
        "inputs": {"q": "hi"},
        "outputs": None,
    }
    if agent_version_id is not None:
        body["agent_version_id"] = agent_version_id
    response = await client.post("/api/v1/sessions", json=body)
    assert response.status_code == 201, response.text
    return response.json()


async def _evaluator(client: httpx.AsyncClient) -> str:
    blob = (
        await client.post(
            "/api/v1/blobs",
            files={"file": ("score.py", b"def score(): pass", "text/plain")},
        )
    ).json()
    name = _unique("accuracy")
    evaluator_resp = await client.post(
        "/api/v1/evaluators", json={"name": name, "metadata": {}}
    )
    assert evaluator_resp.status_code == 201, evaluator_resp.text
    evaluator = evaluator_resp.json()
    response = await client.post(
        f"/api/v1/evaluators/{evaluator['id']}/versions",
        json={
            "source": {"type": "script", "blob_id": blob["id"], "entrypoint": "score"}
        },
    )
    assert response.status_code == 201, response.text
    return name


async def _build_agent_with_subtree(
    client: httpx.AsyncClient, agent_name: str
) -> dict[str, Any]:
    """Build an agent with a runnable version, sessions, a cohort, and an experiment.

    Returns:
        Ids needed to exercise every read/write surface after deletion.
    """
    evaluator_name = await _evaluator(client)
    agent = await _agent(client, agent_name)
    version = await _runnable_version(client, agent["id"])
    session_ids = [
        (await _session(client, agent["id"], version["id"]))["id"] for _ in range(3)
    ]
    cohort = (
        await client.post(
            "/api/v1/cohorts",
            json={"name": _unique("cohort"), "agent_id": agent["id"]},
        )
    ).json()
    cohort_version = (
        await client.post(
            f"/api/v1/cohorts/{cohort['id']}/versions",
            json={"add_session_ids": [session_ids[0]]},
        )
    ).json()
    investigation = (
        await client.post(
            "/api/v1/investigations",
            json={"agent_id": agent["id"], "name": _unique("inv"), "sessions": []},
        )
    ).json()
    experiment = (
        await client.post(
            "/api/v1/experiments",
            json={
                "name": _unique("exp"),
                "agent_id": agent["id"],
                "evaluators": [{"evaluator": evaluator_name}],
            },
        )
    ).json()
    return {
        "agent_id": agent["id"],
        "version_id": version["id"],
        "session_ids": session_ids,
        "cohort_id": cohort["id"],
        "cohort_version_id": cohort_version["id"],
        "investigation_id": investigation["id"],
        "experiment_id": experiment["id"],
    }


async def test_deleted_agent_never_appears_across_read_surfaces(
    client: httpx.AsyncClient,
) -> None:
    """Every read surface hides the deleted agent while its subtree stays visible."""
    agent_name = _unique("assistant")
    setup = await _build_agent_with_subtree(client, agent_name)
    agent_id = setup["agent_id"]

    response = await client.delete(f"/api/v1/agents/{agent_id}")
    assert response.status_code == 204, response.text

    # The agent itself is gone from every agent-scoped read.
    assert (await client.get(f"/api/v1/agents/{agent_id}")).status_code == 404
    agents = (await client.get("/api/v1/agents", params={"size": 100})).json()["items"]
    assert agent_id not in {item["id"] for item in agents}
    assert agent_name not in {item["name"] for item in agents}
    filtered = (
        await client.get(
            "/api/v1/agents",
            params={
                "filter": json.dumps({"field": "id", "op": "eq", "value": agent_id})
            },
        )
    ).json()["items"]
    assert filtered == []
    filtered_by_name = (
        await client.get(
            "/api/v1/agents",
            params={
                "filter": json.dumps({"field": "name", "op": "eq", "value": agent_name})
            },
        )
    ).json()["items"]
    assert filtered_by_name == []

    # The retained subtree stays readable through its own routes, still
    # carrying the (now invisible) agent id.
    assert (
        await client.get(f"/api/v1/agent-versions/{setup['version_id']}")
    ).status_code == 200
    versions = (
        await client.get(
            f"/api/v1/agents/{agent_id}/versions",
        )
    ).json()["items"]
    assert setup["version_id"] in {item["id"] for item in versions}
    for session_id in setup["session_ids"]:
        session = (await client.get(f"/api/v1/sessions/{session_id}")).json()
        assert session["agent_id"] == agent_id
    sessions_by_agent = (
        await client.get(
            "/api/v1/sessions",
            params={
                "filter": json.dumps(
                    {"field": "agent_id", "op": "eq", "value": agent_id}
                )
            },
        )
    ).json()["items"]
    assert {item["id"] for item in sessions_by_agent} == set(setup["session_ids"])
    assert (await client.get(f"/api/v1/cohorts/{setup['cohort_id']}")).status_code == (
        200
    )
    assert (
        await client.get(f"/api/v1/cohort-versions/{setup['cohort_version_id']}")
    ).status_code == 200
    assert (
        await client.get(f"/api/v1/investigations/{setup['investigation_id']}")
    ).status_code == 200
    assert (
        await client.get(f"/api/v1/experiments/{setup['experiment_id']}")
    ).status_code == 200


async def test_deleted_agent_children_do_not_transfer_to_reused_name(
    client: httpx.AsyncClient,
) -> None:
    """Reusing a deleted agent's name creates an unrelated agent with no children."""
    agent_name = _unique("assistant")
    first = await _build_agent_with_subtree(client, agent_name)
    assert (
        await client.delete(f"/api/v1/agents/{first['agent_id']}")
    ).status_code == 204

    second = await _agent(client, agent_name)
    assert second["id"] != first["agent_id"]

    # The new agent starts with an empty subtree: none of the first
    # agent's children were reattached to it.
    second_versions = (
        await client.get(f"/api/v1/agents/{second['id']}/versions")
    ).json()["items"]
    assert second_versions == []
    second_sessions = (
        await client.get(
            "/api/v1/sessions",
            params={
                "filter": json.dumps(
                    {"field": "agent_id", "op": "eq", "value": second["id"]}
                )
            },
        )
    ).json()["items"]
    assert second_sessions == []

    # The first agent's children still point at the first agent's id,
    # not the second one's.
    for session_id in first["session_ids"]:
        session = (await client.get(f"/api/v1/sessions/{session_id}")).json()
        assert session["agent_id"] == first["agent_id"]
    first_versions = (
        await client.get(f"/api/v1/agent-versions/{first['version_id']}")
    ).json()
    assert first_versions["id"] == first["version_id"]

    # Delete the second agent and reuse the name a third time. The chain
    # keeps producing distinct, unconfused agents.
    assert (await client.delete(f"/api/v1/agents/{second['id']}")).status_code == 204
    third = await _agent(client, agent_name)
    assert third["id"] not in {first["agent_id"], second["id"]}
    third_versions = (
        await client.get(f"/api/v1/agents/{third['id']}/versions")
    ).json()["items"]
    assert third_versions == []

    listed = (await client.get("/api/v1/agents", params={"size": 100})).json()["items"]
    matching = [item for item in listed if item["name"] == agent_name]
    assert len(matching) == 1
    assert {item["id"] for item in matching} == {third["id"]}
    listed_ids = {item["id"] for item in listed}
    assert first["agent_id"] not in listed_ids
    assert second["id"] not in listed_ids


async def test_concurrent_name_reuse_creates_never_double_live(
    client: httpx.AsyncClient,
) -> None:
    """Race many creates of a deleted agent's name and allow only one live survivor."""
    agent_name = _unique("assistant")
    agent = await _agent(client, agent_name)
    assert (await client.delete(f"/api/v1/agents/{agent['id']}")).status_code == 204

    responses = await asyncio.gather(
        *(client.post("/api/v1/agents", json={"name": agent_name}) for _ in range(12))
    )
    statuses = {response.status_code for response in responses}
    assert statuses <= {201, 409}, [r.text for r in responses]
    created_ids = [
        response.json()["id"] for response in responses if response.status_code == 201
    ]
    assert len(created_ids) == 1, created_ids

    listed = (await client.get("/api/v1/agents", params={"size": 100})).json()["items"]
    live_named = [item for item in listed if item["name"] == agent_name]
    assert len(live_named) == 1
    assert live_named[0]["id"] == created_ids[0]
    assert live_named[0]["id"] != agent["id"]


async def test_session_run_rejects_deleted_agents_version(
    client: httpx.AsyncClient,
) -> None:
    """Reject a new session run whose agent version belongs to a deleted agent."""
    agent = await _agent(client, _unique("assistant"))
    version = await _runnable_version(client, agent["id"])

    assert (await client.delete(f"/api/v1/agents/{agent['id']}")).status_code == 204

    response = await client.post(
        "/api/v1/session-runs",
        json={"agent_version_id": version["id"], "inputs": {"q": "hi"}},
    )
    assert response.status_code == 404, response.text


async def test_replay_rejects_baseline_of_deleted_agent(
    client: httpx.AsyncClient,
) -> None:
    """Reject a new standalone replay whose baseline session's agent is deleted."""
    evaluator_name = await _evaluator(client)
    agent = await _agent(client, _unique("assistant"))
    version = await _runnable_version(client, agent["id"])
    session = await _session(client, agent["id"], version["id"])

    assert (await client.delete(f"/api/v1/agents/{agent['id']}")).status_code == 204

    response = await client.post(
        "/api/v1/replays",
        json={
            "baseline_session_id": session["id"],
            "evaluators": [{"evaluator": evaluator_name}],
        },
    )
    assert response.status_code == 404, response.text


async def test_experiment_run_rejects_deleted_experiment_agent(
    client: httpx.AsyncClient,
) -> None:
    """Reject a new experiment run whose experiment's agent is deleted."""
    evaluator_name = await _evaluator(client)
    agent = await _agent(client, _unique("assistant"))
    version = await _runnable_version(client, agent["id"])
    session = await _session(client, agent["id"], version["id"])
    cohort = (
        await client.post(
            "/api/v1/cohorts",
            json={"name": _unique("cohort"), "agent_id": agent["id"]},
        )
    ).json()
    cohort_version = (
        await client.post(
            f"/api/v1/cohorts/{cohort['id']}/versions",
            json={"add_session_ids": [session["id"]]},
        )
    ).json()
    experiment = (
        await client.post(
            "/api/v1/experiments",
            json={
                "name": _unique("exp"),
                "agent_id": agent["id"],
                "evaluators": [{"evaluator": evaluator_name}],
            },
        )
    ).json()

    assert (await client.delete(f"/api/v1/agents/{agent['id']}")).status_code == 204

    # The experiment itself is retained and stays readable.
    assert (
        await client.get(f"/api/v1/experiments/{experiment['id']}")
    ).status_code == 200

    response = await client.post(
        f"/api/v1/experiments/{experiment['id']}/runs",
        json={
            "cohort_version_id": cohort_version["id"],
            "agent_version_id": version["id"],
        },
    )
    assert response.status_code == 404, response.text
