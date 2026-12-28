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
"""End-to-end PostgreSQL tests for agents and agent versions API."""

import asyncio
import uuid
from collections.abc import AsyncGenerator
from dataclasses import dataclass
from typing import Any

import httpx
import pytest
import pytest_asyncio
from fastapi import FastAPI
from sqlalchemy import text

from conftest import db_settings, drop_test_database, postgres_available
from kitaru.server.api.app import create_app
from kitaru.server.database.service import DatabaseService

pytestmark = pytest.mark.asyncio(loop_scope="module")

_EVALUATOR_SCRIPT = b"def score(session):\n    return [{'name': 'ok', 'score': 1.0}]\n"
_IMPORTER_SCRIPT = b"def parse(payload):\n    return []\n"


@dataclass(frozen=True)
class ServerContext:
    """Running FastAPI app and HTTP client backed by one PostgreSQL database."""

    client: httpx.AsyncClient
    app: FastAPI


@pytest_asyncio.fixture(scope="module", loop_scope="module")
async def server() -> AsyncGenerator[ServerContext, None]:
    """Boot the FastAPI lifespan once on a dedicated PostgreSQL database."""
    if not await postgres_available():
        pytest.skip("PostgreSQL is not reachable")
    settings = db_settings(
        DB_POOL_SIZE=16,
        DB_MAX_OVERFLOW=16,
        TASK_SWEEP_INTERVAL_SECONDS=0,
    )
    await DatabaseService.create_db(settings)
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


def _unique(prefix: str) -> str:
    return f"{prefix}-{uuid.uuid4().hex[:10]}"


async def _upload_blob(
    client: httpx.AsyncClient, content: bytes, filename: str = "blob.bin"
) -> str:
    response = await client.post(
        "/api/v1/blobs",
        files={"file": (filename, content, "application/octet-stream")},
    )
    assert response.status_code in {200, 201}, response.text
    return response.json()["id"]


async def _create_agent(
    client: httpx.AsyncClient,
    *,
    name: str | None = None,
    description: str | None = None,
) -> dict[str, Any]:
    body: dict[str, Any] = {"name": name or _unique("agent")}
    if description is not None:
        body["description"] = description
    response = await client.post("/api/v1/agents", json=body)
    assert response.status_code == 201, response.text
    return response.json()


async def _create_script_evaluator(
    client: httpx.AsyncClient, agent_id: str | None = None
) -> tuple[str, str]:
    blob_id = await _upload_blob(client, _EVALUATOR_SCRIPT, filename="eval.py")
    name = _unique("eval")
    payload: dict[str, Any] = {"name": name}
    if agent_id is not None:
        payload["agent_id"] = agent_id
    eval_resp = await client.post("/api/v1/evaluators", json=payload)
    assert eval_resp.status_code == 201, eval_resp.text
    evaluator_id = eval_resp.json()["id"]

    version_resp = await client.post(
        f"/api/v1/evaluators/{evaluator_id}/versions",
        json={
            "source": {
                "type": "script",
                "blob_id": blob_id,
                "entrypoint": "score",
            }
        },
    )
    assert version_resp.status_code == 201, version_resp.text
    return evaluator_id, name


async def test_agents_persist_across_requests(server: ServerContext) -> None:
    """Prove per-request commit makes a created agent readable in later requests."""
    client = server.client
    created = await _create_agent(client, description="initial")

    fetched_resp = await client.get(f"/api/v1/agents/{created['id']}")
    assert fetched_resp.status_code == 200, fetched_resp.text
    assert fetched_resp.json() == created

    list_resp = await client.get("/api/v1/agents", params={"size": "100"})
    assert list_resp.status_code == 200, list_resp.text
    page = list_resp.json()
    assert page["next_cursor"] is None
    assert created in page["items"]


async def test_duplicate_active_agent_name_returns_409(server: ServerContext) -> None:
    """Prove the unique active agent name constraint translates into HTTP 409."""
    client = server.client
    name = _unique("dup-agent")
    await _create_agent(client, name=name)

    duplicate = await client.post("/api/v1/agents", json={"name": name})
    assert duplicate.status_code == 409, duplicate.text
    assert duplicate.json() == {"detail": f"Agent name '{name}' is already registered"}


async def test_deleted_agent_name_can_be_reused(server: ServerContext) -> None:
    """Prove soft-deleting an agent frees its name for a new active agent."""
    client = server.client
    name = _unique("reusable-agent")
    first = await _create_agent(client, name=name)

    delete_resp = await client.delete(f"/api/v1/agents/{first['id']}")
    assert delete_resp.status_code == 204, delete_resp.text

    second = await client.post("/api/v1/agents", json={"name": name})
    assert second.status_code == 201, second.text
    assert second.json()["name"] == name
    assert second.json()["id"] != first["id"]


async def test_agent_update_persists_across_requests(server: ServerContext) -> None:
    """Prove agent updates commit and advance the updated timestamp across requests."""
    client = server.client
    created = await _create_agent(client, description="before")

    patch_resp = await client.patch(
        f"/api/v1/agents/{created['id']}",
        json={"description": "after"},
    )
    assert patch_resp.status_code == 200, patch_resp.text
    updated = patch_resp.json()
    assert updated["description"] == "after"
    assert updated["updated"] > created["updated"]

    get_resp = await client.get(f"/api/v1/agents/{created['id']}")
    assert get_resp.status_code == 200, get_resp.text
    assert get_resp.json() == updated


async def test_agent_delete_persists_across_requests(server: ServerContext) -> None:
    """Prove deleting an agent commits and hides it from subsequent reads."""
    client = server.client
    created = await _create_agent(client)

    delete_resp = await client.delete(f"/api/v1/agents/{created['id']}")
    assert delete_resp.status_code == 204, delete_resp.text

    get_resp = await client.get(f"/api/v1/agents/{created['id']}")
    assert get_resp.status_code == 404


async def test_create_version_persists_and_updates_latest_version(
    server: ServerContext,
) -> None:
    """Prove creating a version persists it and advances latest_version."""
    client = server.client
    agent = await _create_agent(client)

    version_resp = await client.post(
        f"/api/v1/agents/{agent['id']}/versions",
        json={"display_version": "v1", "description": "first release"},
    )
    assert version_resp.status_code == 201, version_resp.text
    version = version_resp.json()
    assert version["version"] == 1

    get_version = await client.get(f"/api/v1/agent-versions/{version['id']}")
    assert get_version.status_code == 200, get_version.text
    assert get_version.json() == version

    get_agent = await client.get(f"/api/v1/agents/{agent['id']}")
    assert get_agent.status_code == 200, get_agent.text
    assert get_agent.json()["latest_version"] == 1


async def test_sequential_version_numbering(server: ServerContext) -> None:
    """Prove versions created across requests receive consecutive numbers per agent."""
    client = server.client
    agent = await _create_agent(client)

    first = await client.post(f"/api/v1/agents/{agent['id']}/versions", json={})
    second = await client.post(f"/api/v1/agents/{agent['id']}/versions", json={})
    assert first.status_code == 201, first.text
    assert second.status_code == 201, second.text
    assert first.json()["version"] == 1
    assert second.json()["version"] == 2


async def test_version_run_spec_secret_ids_round_trip(server: ServerContext) -> None:
    """Prove run_spec secret_ids referencing real secrets round-trip intact."""
    client = server.client
    agent = await _create_agent(client)

    secret_one = await client.post(
        "/api/v1/secrets",
        json={"name": _unique("sec-a"), "values": {"A": "1"}},
    )
    secret_two = await client.post(
        "/api/v1/secrets",
        json={"name": _unique("sec-b"), "values": {"B": "2"}},
    )
    assert secret_one.status_code == 201, secret_one.text
    assert secret_two.status_code == 201, secret_two.text
    secret_ids = [secret_one.json()["id"], secret_two.json()["id"]]

    version_resp = await client.post(
        f"/api/v1/agents/{agent['id']}/versions",
        json={
            "run_spec": {
                "command": "python run.py",
                "secret_ids": secret_ids,
            }
        },
    )
    assert version_resp.status_code == 201, version_resp.text
    version_id = version_resp.json()["id"]

    fetched = await client.get(f"/api/v1/agent-versions/{version_id}")
    assert fetched.status_code == 200, fetched.text
    assert fetched.json()["run_spec"]["secret_ids"] == secret_ids


async def test_deleting_agent_retains_its_versions(server: ServerContext) -> None:
    """Prove soft-deleting an agent leaves its versions readable by id."""
    client = server.client
    agent = await _create_agent(client)
    version_resp = await client.post(
        f"/api/v1/agents/{agent['id']}/versions",
        json={"description": "retained"},
    )
    assert version_resp.status_code == 201, version_resp.text
    version = version_resp.json()

    delete_resp = await client.delete(f"/api/v1/agents/{agent['id']}")
    assert delete_resp.status_code == 204, delete_resp.text

    fetched = await client.get(f"/api/v1/agent-versions/{version['id']}")
    assert fetched.status_code == 200, fetched.text
    assert fetched.json() == version


async def test_deleting_missing_agent_returns_404(server: ServerContext) -> None:
    """Prove deleting a nonexistent agent id returns HTTP 404."""
    response = await server.client.delete(f"/api/v1/agents/{uuid.uuid4()}")
    assert response.status_code == 404


async def _setup_agent_subtree(client: httpx.AsyncClient) -> dict[str, Any]:
    """Create an agent with a full dependent subtree and a global evaluator.

    Returns:
        Resource ids and names needed to drive deletion and aftermath checks.
    """
    agent = await _create_agent(client, description="full subtree")
    agent_id = agent["id"]

    secret_resp = await client.post(
        "/api/v1/secrets",
        json={"name": _unique("subtree-sec"), "values": {"TOKEN": "abc"}},
    )
    assert secret_resp.status_code == 201, secret_resp.text
    secret_id = secret_resp.json()["id"]

    v1_resp = await client.post(
        f"/api/v1/agents/{agent_id}/versions",
        json={"run_spec": {"command": "echo v1", "secret_ids": [secret_id]}},
    )
    v2_resp = await client.post(
        f"/api/v1/agents/{agent_id}/versions",
        json={"description": "v2"},
    )
    assert v1_resp.status_code == 201, v1_resp.text
    assert v2_resp.status_code == 201, v2_resp.text
    v1_id = v1_resp.json()["id"]
    v2_id = v2_resp.json()["id"]

    first_sess_resp = await client.post(
        "/api/v1/sessions",
        json={
            "agent_id": agent_id,
            "agent_version_id": v1_id,
            "origin": "recorded",
            "status": "in_progress",
            "inputs": {"prompt": "p0"},
            "outputs": None,
        },
    )
    assert first_sess_resp.status_code == 201, first_sess_resp.text
    first_session_id = first_sess_resp.json()["id"]

    node_resp = await client.post(
        f"/api/v1/sessions/{first_session_id}/nodes",
        json={
            "nodes": [
                {
                    "external_id": _unique("node"),
                    "node_type": "llm_call",
                    "name": "llm",
                    "status": "completed",
                    "inputs": {"text": "p0"},
                    "outputs": {"text": "a0"},
                    "attributes": {},
                }
            ]
        },
    )
    assert node_resp.status_code == 200, node_resp.text

    complete_resp = await client.patch(
        f"/api/v1/sessions/{first_session_id}",
        json={"status": "completed", "outputs": {"answer": "a0"}},
    )
    assert complete_resp.status_code == 200, complete_resp.text
    session_ids = [first_session_id]

    for idx in range(1, 5):
        sess_resp = await client.post(
            "/api/v1/sessions",
            json={
                "agent_id": agent_id,
                "agent_version_id": v1_id,
                "origin": "recorded",
                "status": "completed",
                "inputs": {"prompt": f"p{idx}"},
                "outputs": {"answer": f"a{idx}"},
            },
        )
        assert sess_resp.status_code == 201, sess_resp.text
        session_ids.append(sess_resp.json()["id"])

    session_tag_resp = await client.post(
        "/api/v1/tags", json={"name": _unique("sess-tag")}
    )
    version_tag_resp = await client.post(
        "/api/v1/tags", json={"name": _unique("ver-tag")}
    )
    assert session_tag_resp.status_code == 201, session_tag_resp.text
    assert version_tag_resp.status_code == 201, version_tag_resp.text
    session_tag_id = session_tag_resp.json()["id"]
    version_tag_id = version_tag_resp.json()["id"]

    sess_link = await client.post(
        f"/api/v1/tags/{session_tag_id}/links",
        json={"resource_type": "session", "resource_id": session_ids[0]},
    )
    ver_link = await client.post(
        f"/api/v1/tags/{version_tag_id}/links",
        json={"resource_type": "agent_version", "resource_id": v1_id},
    )
    assert sess_link.status_code == 201, sess_link.text
    assert ver_link.status_code == 201, ver_link.text

    cohort_resp = await client.post(
        "/api/v1/cohorts",
        json={"name": _unique("cohort"), "agent_id": agent_id},
    )
    assert cohort_resp.status_code == 201, cohort_resp.text
    cohort_id = cohort_resp.json()["id"]

    cohort_version_resp = await client.post(
        f"/api/v1/cohorts/{cohort_id}/versions",
        json={"add_session_ids": [session_ids[0]]},
    )
    assert cohort_version_resp.status_code == 201, cohort_version_resp.text
    cohort_version_id = cohort_version_resp.json()["id"]

    inv_resp = await client.post(
        "/api/v1/investigations",
        json={
            "agent_id": agent_id,
            "name": _unique("inv"),
            "sessions": [
                {
                    "session_id": session_ids[1],
                    "questions": [{"key": "q1", "question": "OK?"}],
                }
            ],
        },
    )
    assert inv_resp.status_code == 201, inv_resp.text
    investigation_id = inv_resp.json()["id"]

    # Keep the evaluator global (agent_id=None) so post-delete child creation
    # tests fail because the agent is deleted, not because the evaluator went away.
    _, evaluator_name = await _create_script_evaluator(client, agent_id=None)
    exp_resp = await client.post(
        "/api/v1/experiments",
        json={
            "name": _unique("exp"),
            "agent_id": agent_id,
            "evaluators": [{"evaluator": evaluator_name}],
        },
    )
    assert exp_resp.status_code == 201, exp_resp.text
    experiment_id = exp_resp.json()["id"]

    run_resp = await client.post(
        f"/api/v1/experiments/{experiment_id}/runs",
        json={
            "cohort_version_id": cohort_version_id,
            "agent_version_id": v1_id,
            "baseline_evaluation_mode": "none",
        },
    )
    assert run_resp.status_code == 201, run_resp.text

    importer_script_blob = await _upload_blob(
        client, _IMPORTER_SCRIPT, filename="imp.py"
    )
    importer_name = _unique("importer")
    imp_plugin_resp = await client.post(
        "/api/v1/importers", json={"name": importer_name}
    )
    assert imp_plugin_resp.status_code == 201, imp_plugin_resp.text
    importer_id = imp_plugin_resp.json()["id"]

    imp_ver_resp = await client.post(
        f"/api/v1/importers/{importer_id}/versions",
        json={
            "source": {
                "type": "script",
                "blob_id": importer_script_blob,
                "entrypoint": "parse",
            }
        },
    )
    assert imp_ver_resp.status_code == 201, imp_ver_resp.text

    payload_blob = await _upload_blob(
        client, f"payload-{uuid.uuid4().hex}".encode(), filename="traces.jsonl"
    )
    import_resp = await client.post(
        "/api/v1/imports",
        json={
            "importer": importer_name,
            "agent_id": agent_id,
            "source": {"type": "blob", "blob_id": payload_blob},
        },
    )
    assert import_resp.status_code == 201, import_resp.text
    import_ = import_resp.json()
    assert import_["agent_id"] == agent_id

    tasks_resp = await client.get(f"/api/v1/jobs/{import_['job_id']}/tasks")
    assert tasks_resp.status_code == 200, tasks_resp.text
    tasks = tasks_resp.json()["items"]
    assert tasks
    assert tasks[0]["import_id"] == import_["id"]

    return {
        "agent_id": agent_id,
        "version_ids": [v1_id, v2_id],
        "session_ids": session_ids,
        "secret_id": secret_id,
        "session_tag_id": session_tag_id,
        "version_tag_id": version_tag_id,
        "cohort_id": cohort_id,
        "investigation_id": investigation_id,
        "experiment_id": experiment_id,
        "evaluator_name": evaluator_name,
        "task_id": tasks[0]["id"],
    }


async def test_soft_deleting_agent_retains_full_subtree_and_db_rows(
    server: ServerContext,
) -> None:
    """Hide only the agent on soft delete while keeping its subtree and DB rows."""
    client = server.client
    setup = await _setup_agent_subtree(client)
    agent_id = setup["agent_id"]

    delete_resp = await client.delete(f"/api/v1/agents/{agent_id}")
    assert delete_resp.status_code == 204, delete_resp.text

    assert (await client.get(f"/api/v1/agents/{agent_id}")).status_code == 404
    for session_id in setup["session_ids"]:
        assert (await client.get(f"/api/v1/sessions/{session_id}")).status_code == 200
    for version_id in setup["version_ids"]:
        assert (
            await client.get(f"/api/v1/agent-versions/{version_id}")
        ).status_code == 200
    assert (
        await client.get(f"/api/v1/cohorts/{setup['cohort_id']}")
    ).status_code == 200
    assert (
        await client.get(f"/api/v1/investigations/{setup['investigation_id']}")
    ).status_code == 200
    assert (
        await client.get(f"/api/v1/experiments/{setup['experiment_id']}")
    ).status_code == 200
    assert (
        await client.get(f"/api/v1/secrets/{setup['secret_id']}")
    ).status_code == 200

    tags_resp = await client.get("/api/v1/tags", params={"size": 100})
    assert tags_resp.status_code == 200, tags_resp.text
    tag_ids = {item["id"] for item in tags_resp.json()["items"]}
    assert {setup["session_tag_id"], setup["version_tag_id"]} <= tag_ids

    unlink_sess = await client.delete(
        f"/api/v1/tags/{setup['session_tag_id']}/links/session/{setup['session_ids'][0]}"
    )
    unlink_ver = await client.delete(
        f"/api/v1/tags/{setup['version_tag_id']}/links/agent_version/"
        f"{setup['version_ids'][0]}"
    )
    assert unlink_sess.status_code == 204, unlink_sess.text
    assert unlink_ver.status_code == 204, unlink_ver.text

    async for db_session in server.app.state.database.get_async_session():
        agent_row = (
            await db_session.execute(
                text("SELECT deleted_at FROM agent WHERE id = :agent_id"),
                {"agent_id": uuid.UUID(agent_id)},
            )
        ).one_or_none()
        assert agent_row is not None
        assert agent_row.deleted_at is not None

        task_row = (
            await db_session.execute(
                text("SELECT id FROM task WHERE id = :task_id"),
                {"task_id": uuid.UUID(setup["task_id"])},
            )
        ).one_or_none()
        assert task_row is not None


async def test_creating_child_resources_under_deleted_agent_returns_404(
    server: ServerContext,
) -> None:
    """Prove creating any child resource under a soft-deleted agent returns HTTP 404."""
    client = server.client
    setup = await _setup_agent_subtree(client)
    agent_id = setup["agent_id"]

    delete_resp = await client.delete(f"/api/v1/agents/{agent_id}")
    assert delete_resp.status_code == 204, delete_resp.text

    session_resp = await client.post(
        "/api/v1/sessions",
        json={
            "agent_id": agent_id,
            "origin": "recorded",
            "status": "completed",
            "inputs": {},
            "outputs": {},
        },
    )
    assert session_resp.status_code == 404

    version_resp = await client.post(f"/api/v1/agents/{agent_id}/versions", json={})
    assert version_resp.status_code == 404

    cohort_resp = await client.post(
        "/api/v1/cohorts",
        json={"name": _unique("cohort"), "agent_id": agent_id},
    )
    assert cohort_resp.status_code == 404

    experiment_resp = await client.post(
        "/api/v1/experiments",
        json={
            "name": _unique("exp"),
            "agent_id": agent_id,
            "evaluators": [{"evaluator": setup["evaluator_name"]}],
        },
    )
    assert experiment_resp.status_code == 404

    investigation_resp = await client.post(
        "/api/v1/investigations",
        json={"agent_id": agent_id, "name": _unique("inv"), "sessions": []},
    )
    assert investigation_resp.status_code == 404


async def test_concurrent_deletes_of_one_agent_hide_it_cleanly(
    server: ServerContext,
) -> None:
    """Prove racing two deletes of one agent returns 204/404 and hides the agent."""
    client = server.client
    agent = await _create_agent(client)
    agent_id = agent["id"]

    async with asyncio.TaskGroup() as group:
        tasks = [
            group.create_task(client.delete(f"/api/v1/agents/{agent_id}")),
            group.create_task(client.delete(f"/api/v1/agents/{agent_id}")),
        ]
    statuses = [task.result().status_code for task in tasks]
    assert all(status in {204, 404} for status in statuses), statuses
    assert 204 in statuses

    assert (await client.get(f"/api/v1/agents/{agent_id}")).status_code == 404


async def test_concurrent_session_creates_racing_agent_delete_never_5xx(
    server: ServerContext,
) -> None:
    """Race session creates against an agent delete without server errors."""
    client = server.client
    agent = await _create_agent(client)
    agent_id = agent["id"]

    async with asyncio.TaskGroup() as group:
        delete_task = group.create_task(client.delete(f"/api/v1/agents/{agent_id}"))
        create_tasks = [
            group.create_task(
                client.post(
                    "/api/v1/sessions",
                    json={
                        "agent_id": agent_id,
                        "origin": "recorded",
                        "status": "completed",
                        "inputs": {"i": idx},
                        "outputs": {"ok": True},
                    },
                )
            )
            for idx in range(4)
        ]

    delete_resp = delete_task.result()
    assert delete_resp.status_code == 204, delete_resp.text
    for task in create_tasks:
        response = task.result()
        assert response.status_code < 500, response.text
        assert response.status_code in {201, 404}


async def test_deleting_agent_retains_standalone_replays(
    server: ServerContext,
) -> None:
    """Keep a standalone replay and its job readable after deleting the agent."""
    client = server.client
    setup = await _setup_agent_subtree(client)
    agent_id = setup["agent_id"]

    replay_resp = await client.post(
        "/api/v1/replays",
        json={
            "baseline_session_id": setup["session_ids"][2],
            "evaluators": [{"evaluator": setup["evaluator_name"]}],
            "baseline_evaluation_mode": "none",
        },
    )
    assert replay_resp.status_code == 201, replay_resp.text
    job_id = replay_resp.json()["job_id"]
    assert job_id is not None

    delete_resp = await client.delete(f"/api/v1/agents/{agent_id}")
    assert delete_resp.status_code == 204, delete_resp.text

    assert (await client.get(f"/api/v1/agents/{agent_id}")).status_code == 404
    assert (await client.get(f"/api/v1/jobs/{job_id}")).status_code == 200

    replays_resp = await client.get("/api/v1/replays", params={"size": "100"})
    assert replays_resp.status_code == 200, replays_resp.text
    replay_job_ids = {item["job_id"] for item in replays_resp.json()["items"]}
    assert job_id in replay_job_ids
