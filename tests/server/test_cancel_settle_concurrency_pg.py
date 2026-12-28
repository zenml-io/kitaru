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
"""PostgreSQL concurrency tests for inline job cancellation and settlement."""

import asyncio
import uuid
from collections.abc import AsyncGenerator
from dataclasses import dataclass
from typing import Any

import httpx
import pytest
import pytest_asyncio
from fastapi import FastAPI

from conftest import db_settings, drop_test_database, postgres_available
from kitaru.server.api import task_sweeper
from kitaru.server.api.app import create_app
from kitaru.server.api.config import APISettings
from kitaru.server.database.service import DatabaseService

pytestmark = pytest.mark.asyncio(loop_scope="module")

_TERMINAL_TASK_STATUSES = frozenset({"completed", "failed", "canceled"})
_EVALUATOR_SCRIPT = b"def score(session):\n    return [{'name': 'ok', 'score': 1.0}]\n"


@dataclass(frozen=True)
class ServerContext:
    """Running FastAPI app and HTTP client backed by one PostgreSQL database."""

    client: httpx.AsyncClient
    app: FastAPI
    settings: APISettings


@pytest_asyncio.fixture(scope="module", loop_scope="module")
async def server() -> AsyncGenerator[ServerContext, None]:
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
                yield ServerContext(client=client, app=app, settings=settings)
    finally:
        await drop_test_database(settings)


def _unique(prefix: str) -> str:
    return f"{prefix}-{uuid.uuid4().hex[:10]}"


async def _sweep(ctx: ServerContext) -> None:
    await task_sweeper.sweep_once(
        ctx.app.state.database,
        ctx.settings,
        ctx.app.state.analytics,
    )


async def _upload_blob(
    client: httpx.AsyncClient, content: bytes, filename: str = "eval.py"
) -> str:
    response = await client.post(
        "/api/v1/blobs",
        files={"file": (filename, content, "text/x-python")},
    )
    assert response.status_code in {200, 201}, response.text
    return response.json()["id"]


async def _create_agent_and_version(client: httpx.AsyncClient) -> tuple[str, str]:
    agent_resp = await client.post(
        "/api/v1/agents",
        json={"name": _unique("agent"), "description": "cancel concurrency"},
    )
    assert agent_resp.status_code == 201, agent_resp.text
    agent_id = agent_resp.json()["id"]

    version_resp = await client.post(
        f"/api/v1/agents/{agent_id}/versions",
        json={"run_spec": {"command": "echo ok"}},
    )
    assert version_resp.status_code == 201, version_resp.text
    return agent_id, version_resp.json()["id"]


async def _create_recorded_session(
    client: httpx.AsyncClient, agent_id: str, agent_version_id: str
) -> str:
    response = await client.post(
        "/api/v1/sessions",
        json={
            "agent_id": agent_id,
            "agent_version_id": agent_version_id,
            "origin": "recorded",
            "status": "completed",
            "inputs": {"prompt": "hello"},
            "outputs": {"answer": "world"},
        },
    )
    assert response.status_code == 201, response.text
    return response.json()["id"]


async def _create_script_evaluator(
    client: httpx.AsyncClient, agent_id: str | None = None
) -> str:
    blob_id = await _upload_blob(client, _EVALUATOR_SCRIPT)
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
    return name


async def _create_standalone_replay(
    client: httpx.AsyncClient,
    baseline_session_id: str,
    agent_version_id: str,
    evaluator_name: str,
) -> dict[str, Any]:
    response = await client.post(
        "/api/v1/replays",
        json={
            "baseline_session_id": baseline_session_id,
            "agent_version_id": agent_version_id,
            "evaluators": [{"evaluator": evaluator_name}],
        },
    )
    assert response.status_code == 201, response.text
    return response.json()


async def _list_job_tasks(
    client: httpx.AsyncClient, job_id: str
) -> list[dict[str, Any]]:
    response = await client.get(f"/api/v1/jobs/{job_id}/tasks", params={"size": 100})
    assert response.status_code == 200, response.text
    return response.json()["items"]


async def _register_agent_worker(
    client: httpx.AsyncClient, agent_version_id: str, job_id: str
) -> tuple[str, str]:
    response = await client.post(
        "/api/v1/workers",
        json={
            "name": _unique("worker"),
            "scope": {
                "claims": [{"kind": "agent", "agent_version_id": agent_version_id}],
                "job_id": job_id,
            },
            "runtime": {"platform": "bare"},
        },
    )
    assert response.status_code == 200, response.text
    data = response.json()
    return data["worker"]["id"], data["token"]


async def test_concurrent_cancels_on_pending_replay_job_settle_once(
    server: ServerContext,
) -> None:
    """Settle a pending replay job once under 24 concurrent cancels and sweeps."""
    client = server.client
    agent_id, version_id = await _create_agent_and_version(client)
    session_id = await _create_recorded_session(client, agent_id, version_id)
    evaluator_name = await _create_script_evaluator(client, agent_id=agent_id)
    replay = await _create_standalone_replay(
        client, session_id, version_id, evaluator_name
    )
    job_id = replay["job_id"]
    assert job_id is not None

    initial_tasks = await _list_job_tasks(client, job_id)
    assert {task["kind"] for task in initial_tasks} == {"agent", "evaluator"}

    async with asyncio.TaskGroup() as group:
        cancel_tasks = [
            group.create_task(client.post(f"/api/v1/jobs/{job_id}/cancel"))
            for _ in range(24)
        ]
        for _ in range(3):
            group.create_task(_sweep(server))
    responses = [task.result() for task in cancel_tasks]

    assert len(responses) == 24
    for response in responses:
        assert response.status_code < 500, response.text
        assert response.status_code in {200, 404, 409}

    await _sweep(server)
    job_resp = await client.get(f"/api/v1/jobs/{job_id}")
    assert job_resp.status_code == 200, job_resp.text
    job = job_resp.json()
    assert job["status"] == "canceled"
    assert job["ended_at"] is not None
    settled_ended_at = job["ended_at"]

    final_tasks = await _list_job_tasks(client, job_id)
    assert final_tasks
    assert all(task["status"] in _TERMINAL_TASK_STATUSES for task in final_tasks)

    await _sweep(server)
    async with asyncio.TaskGroup() as group:
        followup_tasks = [
            group.create_task(client.post(f"/api/v1/jobs/{job_id}/cancel"))
            for _ in range(10)
        ]
        group.create_task(_sweep(server))
    followup_responses = [task.result() for task in followup_tasks]
    assert len(followup_responses) == 10
    for response in followup_responses:
        assert response.status_code < 500, response.text
        assert response.status_code in {200, 404, 409}

    after_resp = await client.get(f"/api/v1/jobs/{job_id}")
    assert after_resp.status_code == 200, after_resp.text
    after_job = after_resp.json()
    assert after_job["status"] == "canceled"
    assert after_job["ended_at"] == settled_ended_at


async def test_many_jobs_canceled_concurrently_by_multiple_racers(
    server: ServerContext,
) -> None:
    """Settle 24 replay jobs canceled concurrently by multiple racers."""
    client = server.client
    agent_id, version_id = await _create_agent_and_version(client)
    evaluator_name = await _create_script_evaluator(client, agent_id=agent_id)

    async with asyncio.TaskGroup() as group:
        session_tasks = [
            group.create_task(_create_recorded_session(client, agent_id, version_id))
            for _ in range(24)
        ]
    session_ids = [task.result() for task in session_tasks]

    async with asyncio.TaskGroup() as group:
        replay_tasks = [
            group.create_task(
                _create_standalone_replay(
                    client, session_id, version_id, evaluator_name
                )
            )
            for session_id in session_ids
        ]
    job_ids = [task.result()["job_id"] for task in replay_tasks]
    assert all(job_id is not None for job_id in job_ids)

    async with asyncio.TaskGroup() as group:
        initial_task_lists = [
            group.create_task(_list_job_tasks(client, job_id)) for job_id in job_ids
        ]
    for task_list in initial_task_lists:
        assert {task["kind"] for task in task_list.result()} == {"agent", "evaluator"}

    async with asyncio.TaskGroup() as group:
        cancel_tasks = [
            group.create_task(client.post(f"/api/v1/jobs/{job_id}/cancel"))
            for job_id in job_ids
            for _ in range(3)
        ]
    for cancel_task in cancel_tasks:
        response = cancel_task.result()
        assert response.status_code < 500, response.text
        assert response.status_code in {200, 404, 409}

    async with asyncio.TaskGroup() as group:
        job_tasks = [
            group.create_task(client.get(f"/api/v1/jobs/{job_id}"))
            for job_id in job_ids
        ]
        final_task_lists = [
            group.create_task(_list_job_tasks(client, job_id)) for job_id in job_ids
        ]
    for job_task, final_tasks_task in zip(job_tasks, final_task_lists, strict=True):
        response = job_task.result()
        assert response.status_code == 200, response.text
        job = response.json()
        assert job["status"] == "canceled"
        assert job["ended_at"] is not None
        tasks = final_tasks_task.result()
        assert tasks
        assert all(task["status"] in _TERMINAL_TASK_STATUSES for task in tasks)


async def test_experiment_and_run_deletes_race_cancel_and_sweeper(
    server: ServerContext,
) -> None:
    """Race experiment/run deletes against job cancels and sweeps without 5xx.

    Every job that belonged to the run must settle canceled with all tasks
    in terminal states.
    """
    client = server.client
    agent_id, version_id = await _create_agent_and_version(client)
    evaluator_name = await _create_script_evaluator(client, agent_id=agent_id)
    session_ids = [
        await _create_recorded_session(client, agent_id, version_id) for _ in range(6)
    ]

    cohort_resp = await client.post(
        "/api/v1/cohorts",
        json={"name": _unique("cohort"), "agent_id": agent_id},
    )
    assert cohort_resp.status_code == 201, cohort_resp.text
    cohort_id = cohort_resp.json()["id"]

    cohort_version_resp = await client.post(
        f"/api/v1/cohorts/{cohort_id}/versions",
        json={"add_session_ids": session_ids},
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
    run_id = run_resp.json()["id"]

    jobs_resp = await client.get(
        f"/api/v1/experiment-runs/{run_id}/jobs", params={"size": 100}
    )
    assert jobs_resp.status_code == 200, jobs_resp.text
    job_ids = [item["id"] for item in jobs_resp.json()["items"]]
    assert len(job_ids) == 6

    async with asyncio.TaskGroup() as group:
        http_tasks = [
            group.create_task(client.delete(f"/api/v1/experiment-runs/{run_id}")),
            group.create_task(client.delete(f"/api/v1/experiments/{experiment_id}")),
            group.create_task(client.post(f"/api/v1/experiment-runs/{run_id}/cancel")),
            *(
                group.create_task(client.post(f"/api/v1/jobs/{job_id}/cancel"))
                for job_id in job_ids
                for _ in range(2)
            ),
        ]
        for _ in range(3):
            group.create_task(_sweep(server))

    for task in http_tasks:
        response = task.result()
        assert response.status_code < 500, response.text
        assert response.status_code in {200, 204, 404, 409}

    await _sweep(server)

    for job_id in job_ids:
        job_resp = await client.get(f"/api/v1/jobs/{job_id}")
        assert job_resp.status_code == 200, job_resp.text
        job = job_resp.json()
        assert job["status"] == "canceled"
        assert job["ended_at"] is not None

        tasks = await _list_job_tasks(client, job_id)
        assert tasks
        for task in tasks:
            assert task["status"] in _TERMINAL_TASK_STATUSES


async def test_mixed_pending_and_running_task_cancel_races_worker_completion(
    server: ServerContext,
) -> None:
    """Cancel a mixed running/pending job while the worker completes a task.

    The job must settle once to a terminal status consistent with its tasks'
    final statuses, with no non-terminal task remaining.
    """
    client = server.client
    agent_id, version_id = await _create_agent_and_version(client)
    evaluator_name = await _create_script_evaluator(client, agent_id=agent_id)
    baseline_session_id = await _create_recorded_session(client, agent_id, version_id)

    cohort_resp = await client.post(
        "/api/v1/cohorts",
        json={"name": _unique("cohort"), "agent_id": agent_id},
    )
    assert cohort_resp.status_code == 201, cohort_resp.text
    cohort_id = cohort_resp.json()["id"]

    cohort_version_resp = await client.post(
        f"/api/v1/cohorts/{cohort_id}/versions",
        json={"add_session_ids": [baseline_session_id]},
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

    for _round in range(10):
        run_resp = await client.post(
            f"/api/v1/experiments/{experiment_id}/runs",
            json={
                "cohort_version_id": cohort_version_id,
                "agent_version_id": version_id,
                "baseline_evaluation_mode": "force",
            },
        )
        assert run_resp.status_code == 201, run_resp.text
        run_id = run_resp.json()["id"]

        jobs_resp = await client.get(f"/api/v1/experiment-runs/{run_id}/jobs")
        assert jobs_resp.status_code == 200, jobs_resp.text
        jobs = jobs_resp.json()["items"]
        assert len(jobs) == 1
        job_id = jobs[0]["id"]

        initial_tasks = await _list_job_tasks(client, job_id)
        assert len(initial_tasks) == 2, initial_tasks
        assert {task["kind"] for task in initial_tasks} == {"agent", "evaluator"}

        _, worker_token = await _register_agent_worker(client, version_id, job_id)
        claim_resp = await client.post(
            "/api/v1/tasks/claim",
            json={"max_tasks": 1},
            headers={"Authorization": f"Bearer {worker_token}"},
        )
        assert claim_resp.status_code == 200, claim_resp.text
        claimed = claim_resp.json()["tasks"]
        assert len(claimed) == 1
        agent_task = claimed[0]["task"]
        assert agent_task["kind"] == "agent"
        assert agent_task["job_id"] == job_id
        agent_task_id = agent_task["id"]
        task_token = claimed[0]["token"]
        task_headers = {"Authorization": f"Bearer {task_token}"}

        running_resp = await client.patch(
            f"/api/v1/tasks/{agent_task_id}",
            json={"status": "running"},
            headers=task_headers,
        )
        assert running_resp.status_code == 200, running_resp.text

        result_session_resp = await client.post(
            "/api/v1/sessions",
            json={
                "origin": "replay",
                "status": "completed",
                "inputs": {"prompt": "hello"},
                "outputs": {"answer": "replayed"},
            },
            headers=task_headers,
        )
        assert result_session_resp.status_code == 201, result_session_resp.text

        async with asyncio.TaskGroup() as group:
            patch_task = group.create_task(
                client.patch(
                    f"/api/v1/tasks/{agent_task_id}",
                    json={"status": "completed"},
                    headers=task_headers,
                )
            )
            cancel_tasks = [
                group.create_task(client.post(f"/api/v1/jobs/{job_id}/cancel"))
                for _ in range(16)
            ]
            group.create_task(_sweep(server))
            group.create_task(_sweep(server))

        patch_resp = patch_task.result()
        assert patch_resp.status_code < 500, patch_resp.text
        assert patch_resp.status_code in {200, 409}

        cancel_responses = [task.result() for task in cancel_tasks]
        assert len(cancel_responses) == 16
        for response in cancel_responses:
            assert response.status_code < 500, response.text
            assert response.status_code in {200, 404, 409}

        await _sweep(server)

        job_resp = await client.get(f"/api/v1/jobs/{job_id}")
        assert job_resp.status_code == 200, job_resp.text
        job = job_resp.json()
        assert job["status"] in ("completed", "failed", "canceled"), job
        assert job["ended_at"] is not None, job

        final_tasks = await _list_job_tasks(client, job_id)
        assert final_tasks
        final_statuses = {task["status"] for task in final_tasks}
        assert final_statuses <= _TERMINAL_TASK_STATUSES, (job, final_tasks)
        if final_statuses == {"completed"}:
            assert job["status"] == "completed", (job, final_tasks)
        elif "canceled" in final_statuses and "failed" not in final_statuses:
            assert job["status"] == "canceled", (job, final_tasks)

        settled_ended_at = job["ended_at"]
        await _sweep(server)
        recheck_resp = await client.get(f"/api/v1/jobs/{job_id}")
        assert recheck_resp.status_code == 200, recheck_resp.text
        recheck = recheck_resp.json()
        assert recheck["status"] == job["status"]
        assert recheck["ended_at"] == settled_ended_at


async def test_sustained_cancel_spam_overlapping_multiple_sweep_ticks(
    server: ServerContext,
) -> None:
    """Hammer 20 jobs with rapid cancels overlapping concurrent sweep ticks.

    Sustained lock contention between HTTP cancels and sweep propagation must
    never produce 5xx responses and must settle every job and task.
    """
    client = server.client
    agent_id, version_id = await _create_agent_and_version(client)
    evaluator_name = await _create_script_evaluator(client, agent_id=agent_id)

    async with asyncio.TaskGroup() as group:
        session_tasks = [
            group.create_task(_create_recorded_session(client, agent_id, version_id))
            for _ in range(20)
        ]
    session_ids = [task.result() for task in session_tasks]

    async with asyncio.TaskGroup() as group:
        replay_tasks = [
            group.create_task(
                _create_standalone_replay(
                    client, session_id, version_id, evaluator_name
                )
            )
            for session_id in session_ids
        ]
    job_ids = [task.result()["job_id"] for task in replay_tasks]
    assert all(job_id is not None for job_id in job_ids)

    async with asyncio.TaskGroup() as group:
        initial_task_lists = [
            group.create_task(_list_job_tasks(client, job_id)) for job_id in job_ids
        ]
    for task_list in initial_task_lists:
        assert {task["kind"] for task in task_list.result()} == {"agent", "evaluator"}

    hammer_done = asyncio.Event()
    sweep_ticks = 0

    async def hammer_job(job_id: str) -> list[httpx.Response]:
        responses: list[httpx.Response] = []
        for _ in range(25):
            responses.append(await client.post(f"/api/v1/jobs/{job_id}/cancel"))
        return responses

    async def run_all_hammers() -> list[httpx.Response]:
        try:
            async with asyncio.TaskGroup() as hammer_group:
                tasks = [
                    hammer_group.create_task(hammer_job(job_id)) for job_id in job_ids
                ]
            return [response for task in tasks for response in task.result()]
        finally:
            hammer_done.set()

    async def sweep_while_hammering() -> None:
        nonlocal sweep_ticks
        while not hammer_done.is_set() or sweep_ticks < 6:
            await _sweep(server)
            sweep_ticks += 1
            if not hammer_done.is_set():
                await asyncio.sleep(0.01)

    async with asyncio.TaskGroup() as group:
        hammer_task = group.create_task(run_all_hammers())
        group.create_task(sweep_while_hammering())
        group.create_task(sweep_while_hammering())

    all_responses = hammer_task.result()
    assert len(all_responses) == 20 * 25
    for response in all_responses:
        assert response.status_code < 500, response.text
        assert response.status_code in {200, 404, 409}

    await _sweep(server)

    for job_id in job_ids:
        job_resp = await client.get(f"/api/v1/jobs/{job_id}")
        assert job_resp.status_code == 200, job_resp.text
        job = job_resp.json()
        assert job["status"] == "canceled"
        assert job["ended_at"] is not None

        tasks = await _list_job_tasks(client, job_id)
        assert tasks
        assert all(task["status"] in _TERMINAL_TASK_STATUSES for task in tasks)
