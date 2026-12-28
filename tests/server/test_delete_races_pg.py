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
"""PostgreSQL concurrent DELETE race tests across all deletable resources."""

import asyncio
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

_RACERS = 16
_EVALUATOR_SCRIPT = b"def score(session):\n    return [{'name': 'ok', 'score': 1.0}]\n"


@pytest_asyncio.fixture(scope="module", loop_scope="module")
async def pg_client() -> AsyncGenerator[httpx.AsyncClient, None]:
    """Boot the FastAPI lifespan once on a dedicated PostgreSQL database."""
    if not await postgres_available():
        pytest.skip("PostgreSQL is not reachable")
    settings = db_settings(
        DB_POOL_SIZE=32,
        DB_MAX_OVERFLOW=24,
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
                yield client
    finally:
        await drop_test_database(settings)


def _unique(prefix: str) -> str:
    return f"{prefix}-{uuid.uuid4().hex[:10]}"


async def _race_delete(
    client: httpx.AsyncClient, url: str, racers: int = _RACERS
) -> list[int]:
    async with asyncio.TaskGroup() as group:
        tasks = [group.create_task(client.delete(url)) for _ in range(racers)]
    responses = [task.result() for task in tasks]
    statuses = [response.status_code for response in responses]
    for response in responses:
        assert response.status_code < 500, response.text
        assert response.status_code in {204, 404}
    assert statuses.count(204) == 1, statuses
    return statuses


async def _upload_blob(
    client: httpx.AsyncClient, content: bytes, filename: str = "blob.bin"
) -> str:
    response = await client.post(
        "/api/v1/blobs",
        files={"file": (filename, content, "application/octet-stream")},
    )
    assert response.status_code in {200, 201}, response.text
    return response.json()["id"]


async def _create_agent(client: httpx.AsyncClient) -> str:
    response = await client.post("/api/v1/agents", json={"name": _unique("agent")})
    assert response.status_code == 201, response.text
    return response.json()["id"]


async def _create_agent_version(
    client: httpx.AsyncClient, agent_id: str, *, runnable: bool = True
) -> str:
    body: dict[str, Any] = {}
    if runnable:
        body["run_spec"] = {"command": "echo ok"}
    response = await client.post(f"/api/v1/agents/{agent_id}/versions", json=body)
    assert response.status_code == 201, response.text
    return response.json()["id"]


async def _create_session(
    client: httpx.AsyncClient,
    agent_id: str,
    *,
    agent_version_id: str | None = None,
    status: str = "completed",
) -> str:
    body: dict[str, Any] = {
        "agent_id": agent_id,
        "origin": "recorded",
        "status": status,
        "inputs": {"prompt": "hi"},
        "outputs": {"answer": "ok"},
    }
    if agent_version_id is not None:
        body["agent_version_id"] = agent_version_id
    response = await client.post("/api/v1/sessions", json=body)
    assert response.status_code == 201, response.text
    return response.json()["id"]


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


async def _create_standalone_replay(client: httpx.AsyncClient) -> dict[str, Any]:
    agent_id = await _create_agent(client)
    version_id = await _create_agent_version(client, agent_id)
    session_id = await _create_session(client, agent_id, agent_version_id=version_id)
    _, evaluator_name = await _create_script_evaluator(client, agent_id=agent_id)
    response = await client.post(
        "/api/v1/replays",
        json={
            "baseline_session_id": session_id,
            "agent_version_id": version_id,
            "evaluators": [{"evaluator": evaluator_name}],
        },
    )
    assert response.status_code == 201, response.text
    return response.json()


async def _create_experiment_and_run(client: httpx.AsyncClient) -> tuple[str, str]:
    agent_id = await _create_agent(client)
    version_id = await _create_agent_version(client, agent_id)
    session_id = await _create_session(client, agent_id, agent_version_id=version_id)
    _, evaluator_name = await _create_script_evaluator(client, agent_id=agent_id)

    cohort_resp = await client.post(
        "/api/v1/cohorts",
        json={"name": _unique("cohort"), "agent_id": agent_id},
    )
    assert cohort_resp.status_code == 201, cohort_resp.text
    cohort_id = cohort_resp.json()["id"]

    cohort_version_resp = await client.post(
        f"/api/v1/cohorts/{cohort_id}/versions",
        json={"add_session_ids": [session_id]},
    )
    assert cohort_version_resp.status_code == 201, cohort_version_resp.text
    cohort_version_id = cohort_version_resp.json()["id"]

    experiment_resp = await client.post(
        "/api/v1/experiments",
        json={
            "name": _unique("exp"),
            "agent_id": agent_id,
            "evaluators": [{"evaluator": evaluator_name}],
        },
    )
    assert experiment_resp.status_code == 201, experiment_resp.text
    experiment_id = experiment_resp.json()["id"]

    run_resp = await client.post(
        f"/api/v1/experiments/{experiment_id}/runs",
        json={
            "cohort_version_id": cohort_version_id,
            "agent_version_id": version_id,
            "baseline_evaluation_mode": "none",
        },
    )
    assert run_resp.status_code == 201, run_resp.text
    return experiment_id, run_resp.json()["id"]


async def test_concurrent_delete_standalone_replay(
    pg_client: httpx.AsyncClient,
) -> None:
    """Elect one 204 winner when racing deletes of one standalone replay."""
    replay = await _create_standalone_replay(pg_client)
    replay_id = replay["id"]
    await _race_delete(pg_client, f"/api/v1/replays/{replay_id}")
    assert (await pg_client.get(f"/api/v1/replays/{replay_id}")).status_code == 404


async def test_concurrent_delete_session(pg_client: httpx.AsyncClient) -> None:
    """Prove concurrent deletes of one session elect exactly one 204 winner."""
    agent_id = await _create_agent(pg_client)
    session_id = await _create_session(pg_client, agent_id)
    await _race_delete(pg_client, f"/api/v1/sessions/{session_id}")
    assert (await pg_client.get(f"/api/v1/sessions/{session_id}")).status_code == 404


async def test_concurrent_delete_experiment(pg_client: httpx.AsyncClient) -> None:
    """Elect one 204 winner when racing deletes of an experiment with a run."""
    experiment_id, _ = await _create_experiment_and_run(pg_client)
    await _race_delete(pg_client, f"/api/v1/experiments/{experiment_id}")
    assert (
        await pg_client.get(f"/api/v1/experiments/{experiment_id}")
    ).status_code == 404


async def test_concurrent_delete_experiment_run(pg_client: httpx.AsyncClient) -> None:
    """Elect one 204 winner when racing deletes of a run with backing jobs."""
    _, run_id = await _create_experiment_and_run(pg_client)
    jobs_resp = await pg_client.get(f"/api/v1/experiment-runs/{run_id}/jobs")
    assert jobs_resp.status_code == 200, jobs_resp.text
    job_ids = [item["id"] for item in jobs_resp.json()["items"]]
    assert job_ids

    await _race_delete(pg_client, f"/api/v1/experiment-runs/{run_id}")
    assert (await pg_client.get(f"/api/v1/experiment-runs/{run_id}")).status_code == 404


async def test_concurrent_delete_settled_canceled_job(
    pg_client: httpx.AsyncClient,
) -> None:
    """Elect one 204 winner when racing deletes of a settled canceled job."""
    replay = await _create_standalone_replay(pg_client)
    job_id = replay["job_id"]
    assert job_id is not None

    cancel_resp = await pg_client.post(f"/api/v1/jobs/{job_id}/cancel")
    assert cancel_resp.status_code == 200, cancel_resp.text

    job_resp = await pg_client.get(f"/api/v1/jobs/{job_id}")
    assert job_resp.status_code == 200, job_resp.text
    job = job_resp.json()
    assert job["status"] == "canceled", job
    assert job["ended_at"] is not None, job

    await _race_delete(pg_client, f"/api/v1/jobs/{job_id}")
    assert (await pg_client.get(f"/api/v1/jobs/{job_id}")).status_code == 404


async def test_concurrent_delete_agent(pg_client: httpx.AsyncClient) -> None:
    """Elect one 204 winner when racing deletes of an agent with a version."""
    agent_id = await _create_agent(pg_client)
    await _create_agent_version(pg_client, agent_id)
    await _race_delete(pg_client, f"/api/v1/agents/{agent_id}")
    assert (await pg_client.get(f"/api/v1/agents/{agent_id}")).status_code == 404


async def test_concurrent_delete_agent_version(pg_client: httpx.AsyncClient) -> None:
    """Elect one 204 winner when racing deletes of a runnable agent version."""
    agent_id = await _create_agent(pg_client)
    version_id = await _create_agent_version(pg_client, agent_id)
    await _race_delete(pg_client, f"/api/v1/agent-versions/{version_id}")
    assert (
        await pg_client.get(f"/api/v1/agent-versions/{version_id}")
    ).status_code == 404


async def test_concurrent_delete_cohort(pg_client: httpx.AsyncClient) -> None:
    """Prove concurrent deletes of one cohort elect exactly one 204 winner."""
    agent_id = await _create_agent(pg_client)
    cohort_resp = await pg_client.post(
        "/api/v1/cohorts",
        json={"name": _unique("cohort"), "agent_id": agent_id},
    )
    assert cohort_resp.status_code == 201, cohort_resp.text
    cohort_id = cohort_resp.json()["id"]

    await _race_delete(pg_client, f"/api/v1/cohorts/{cohort_id}")
    assert (await pg_client.get(f"/api/v1/cohorts/{cohort_id}")).status_code == 404


async def test_concurrent_delete_cohort_version(pg_client: httpx.AsyncClient) -> None:
    """Prove concurrent deletes of one cohort version elect exactly one 204 winner."""
    agent_id = await _create_agent(pg_client)
    session_id = await _create_session(pg_client, agent_id)
    cohort_resp = await pg_client.post(
        "/api/v1/cohorts",
        json={"name": _unique("cohort"), "agent_id": agent_id},
    )
    assert cohort_resp.status_code == 201, cohort_resp.text
    cohort_id = cohort_resp.json()["id"]

    version_resp = await pg_client.post(
        f"/api/v1/cohorts/{cohort_id}/versions",
        json={"add_session_ids": [session_id]},
    )
    assert version_resp.status_code == 201, version_resp.text
    version_id = version_resp.json()["id"]

    await _race_delete(pg_client, f"/api/v1/cohort-versions/{version_id}")
    assert (
        await pg_client.get(f"/api/v1/cohort-versions/{version_id}")
    ).status_code == 404


async def test_concurrent_delete_secret(pg_client: httpx.AsyncClient) -> None:
    """Prove concurrent deletes of one secret elect exactly one 204 winner."""
    secret_resp = await pg_client.post(
        "/api/v1/secrets",
        json={"name": _unique("secret"), "values": {"KEY": "val"}},
    )
    assert secret_resp.status_code == 201, secret_resp.text
    secret_id = secret_resp.json()["id"]

    await _race_delete(pg_client, f"/api/v1/secrets/{secret_id}")
    assert (await pg_client.get(f"/api/v1/secrets/{secret_id}")).status_code == 404


async def test_concurrent_delete_investigation(pg_client: httpx.AsyncClient) -> None:
    """Prove concurrent deletes of one investigation elect exactly one 204 winner."""
    agent_id = await _create_agent(pg_client)
    session_id = await _create_session(pg_client, agent_id)
    inv_resp = await pg_client.post(
        "/api/v1/investigations",
        json={
            "agent_id": agent_id,
            "name": _unique("inv"),
            "sessions": [
                {
                    "session_id": session_id,
                    "questions": [{"key": "q1", "question": "Was it accurate?"}],
                }
            ],
        },
    )
    assert inv_resp.status_code == 201, inv_resp.text
    inv_id = inv_resp.json()["id"]

    await _race_delete(pg_client, f"/api/v1/investigations/{inv_id}")
    assert (await pg_client.get(f"/api/v1/investigations/{inv_id}")).status_code == 404


async def test_concurrent_delete_tag(pg_client: httpx.AsyncClient) -> None:
    """Prove concurrent deletes of one tag elect exactly one 204 winner."""
    tag_resp = await pg_client.post("/api/v1/tags", json={"name": _unique("tag")})
    assert tag_resp.status_code == 201, tag_resp.text
    tag_id = tag_resp.json()["id"]

    await _race_delete(pg_client, f"/api/v1/tags/{tag_id}")
    patch_resp = await pg_client.patch(
        f"/api/v1/tags/{tag_id}", json={"name": _unique("renamed")}
    )
    assert patch_resp.status_code == 404


async def test_concurrent_delete_tag_link(pg_client: httpx.AsyncClient) -> None:
    """Elect one 204 winner on tag-link deletes while keeping the tag intact."""
    agent_id = await _create_agent(pg_client)
    session_id = await _create_session(pg_client, agent_id)
    tag_resp = await pg_client.post("/api/v1/tags", json={"name": _unique("tag")})
    assert tag_resp.status_code == 201, tag_resp.text
    tag_id = tag_resp.json()["id"]

    link_resp = await pg_client.post(
        f"/api/v1/tags/{tag_id}/links",
        json={"resource_type": "session", "resource_id": session_id},
    )
    assert link_resp.status_code == 201, link_resp.text

    await _race_delete(pg_client, f"/api/v1/tags/{tag_id}/links/session/{session_id}")
    survive_resp = await pg_client.patch(
        f"/api/v1/tags/{tag_id}", json={"name": _unique("still-here")}
    )
    assert survive_resp.status_code == 200, survive_resp.text


async def test_concurrent_delete_unattached_blob(pg_client: httpx.AsyncClient) -> None:
    """Prove concurrent deletes of one unattached blob elect exactly one 204 winner."""
    blob_id = await _upload_blob(pg_client, f"unattached-{uuid.uuid4().hex}".encode())
    await _race_delete(pg_client, f"/api/v1/blobs/{blob_id}")
    assert (await pg_client.get(f"/api/v1/blobs/{blob_id}")).status_code == 404


async def test_concurrent_delete_evaluator(pg_client: httpx.AsyncClient) -> None:
    """Prove concurrent deletes of one evaluator plugin elect exactly one 204 winner."""
    eval_resp = await pg_client.post(
        "/api/v1/evaluators", json={"name": _unique("eval")}
    )
    assert eval_resp.status_code == 201, eval_resp.text
    evaluator_id = eval_resp.json()["id"]

    await _race_delete(pg_client, f"/api/v1/evaluators/{evaluator_id}")
    assert (
        await pg_client.get(f"/api/v1/evaluators/{evaluator_id}")
    ).status_code == 404


async def test_concurrent_delete_api_key(pg_client: httpx.AsyncClient) -> None:
    """Prove concurrent deletes of one API key elect exactly one 204 winner."""
    key_resp = await pg_client.post("/api/v1/api-keys", json={"name": _unique("key")})
    assert key_resp.status_code == 201, key_resp.text
    key_id = key_resp.json()["id"]

    await _race_delete(pg_client, f"/api/v1/api-keys/{key_id}")
    assert (await pg_client.get(f"/api/v1/api-keys/{key_id}")).status_code == 404


async def test_concurrent_delete_worker(pg_client: httpx.AsyncClient) -> None:
    """Prove concurrent deletes of one worker elect exactly one 204 winner."""
    worker_resp = await pg_client.post(
        "/api/v1/workers",
        json={
            "name": _unique("worker"),
            "scope": {"claims": [{"kind": "agent"}]},
            "runtime": {"platform": "bare"},
        },
    )
    assert worker_resp.status_code == 200, worker_resp.text
    worker_id = worker_resp.json()["worker"]["id"]

    await _race_delete(pg_client, f"/api/v1/workers/{worker_id}")
    assert (await pg_client.get(f"/api/v1/workers/{worker_id}")).status_code == 404


async def test_concurrent_delete_annotation(pg_client: httpx.AsyncClient) -> None:
    """Prove concurrent deletes of one annotation elect exactly one 204 winner."""
    agent_id = await _create_agent(pg_client)
    session_id = await _create_session(pg_client, agent_id, status="in_progress")
    nodes_resp = await pg_client.post(
        f"/api/v1/sessions/{session_id}/nodes",
        json={
            "nodes": [
                {
                    "external_id": _unique("node"),
                    "node_type": "llm_call",
                    "name": "chat",
                    "status": "completed",
                    "inputs": {"text": "hi"},
                    "outputs": {"text": "hello"},
                    "attributes": {},
                }
            ]
        },
    )
    assert nodes_resp.status_code == 200, nodes_resp.text
    node_id = nodes_resp.json()[0]["id"]

    ann_resp = await pg_client.post(
        "/api/v1/annotations",
        json={
            "session_id": session_id,
            "selector": {"node_id": node_id},
            "value": {"note": "check this"},
        },
    )
    assert ann_resp.status_code == 201, ann_resp.text
    ann_id = ann_resp.json()["id"]

    await _race_delete(pg_client, f"/api/v1/annotations/{ann_id}")
    assert (await pg_client.get(f"/api/v1/annotations/{ann_id}")).status_code == 404


async def test_session_evaluation_merge_races_session_delete(
    pg_client: httpx.AsyncClient,
) -> None:
    """Race manual evaluation merges against a session delete without 5xx.

    The evaluation insert references the session, so a delete landing mid-merge
    must surface as a clean 404 rather than an unmapped foreign-key 500. Running
    30 rounds keeps that narrow race window from hiding behind a lucky schedule.
    """
    agent_id = await _create_agent(pg_client)

    for _round in range(30):
        session_id = await _create_session(pg_client, agent_id, status="completed")
        async with asyncio.TaskGroup() as group:
            delete_task = group.create_task(
                pg_client.delete(f"/api/v1/sessions/{session_id}")
            )
            eval_tasks = [
                group.create_task(
                    pg_client.post(
                        f"/api/v1/sessions/{session_id}/evaluations",
                        json={
                            "evaluations": [{"name": f"metric_{idx}", "score": 0.75}]
                        },
                    )
                )
                for idx in range(_RACERS)
            ]

        delete_resp = delete_task.result()
        assert delete_resp.status_code == 204, delete_resp.text
        for eval_task in eval_tasks:
            response = eval_task.result()
            assert response.status_code < 500, response.text
            assert response.status_code in {200, 404}
