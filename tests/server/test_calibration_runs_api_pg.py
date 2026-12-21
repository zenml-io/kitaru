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
"""Postgres-backed integration tests for the calibration run routes."""

import asyncio
import itertools
import uuid
from collections.abc import AsyncGenerator
from dataclasses import dataclass

import httpx
import pytest
from sqlalchemy.ext.asyncio import AsyncEngine, async_sessionmaker, create_async_engine

from conftest import db_settings, lifespan_client
from kitaru.api_models.v1.evaluation import EvaluationResult
from kitaru.server.adapters.db.orm.evaluation import EvaluationORM
from kitaru.server.database.service import DatabaseService
from kitaru.server.domain.evaluation import Evaluation
from kitaru.server.utils import hash_params
from kitaru_test_support import OPEN_EVALUATOR_SPEC_JSON

VERSION_BODY = {
    "spec": OPEN_EVALUATOR_SPEC_JSON,
    "source": {
        "type": "package",
        "requirement": "kitaru-scorer==1.0.0",
        "entrypoint": "pkg:score",
    },
}


@dataclass
class App:
    """HTTP client and database engine of one app instance."""

    client: httpx.AsyncClient
    engine: AsyncEngine


@pytest.fixture
async def app() -> AsyncGenerator[App, None]:
    """Provide the app over its full lifespan and an engine on its database."""
    settings = db_settings()
    async with lifespan_client(settings) as client:
        engine = create_async_engine(DatabaseService.generate_database_uri(settings))
        try:
            yield App(client, engine)
        finally:
            await engine.dispose()


async def _create_session(client: httpx.AsyncClient, agent_name: str) -> str:
    """Store a completed session under a new agent and return its id."""
    agent = (await client.post("/api/v1/agents", json={"name": agent_name})).json()
    session = (
        await client.post(
            "/api/v1/sessions",
            json={
                "agent_id": agent["id"],
                "origin": "recorded",
                "status": "completed",
                "inputs": {"prompt": "hi"},
                "outputs": None,
                "metadata": {},
            },
        )
    ).json()
    return session["id"]


async def _score(
    app: App, owner_id: str, version: dict[str, object], session_id: str, passed: bool
) -> None:
    """Store an evaluation of a version without params."""
    result = EvaluationResult(name="accuracy", score=passed)
    evaluation = Evaluation(
        owner_id=uuid.UUID(owner_id),
        evaluator_version_id=uuid.UUID(str(version["id"])),
        session_id=uuid.UUID(session_id),
        name=result.name,
        data_type=result.data_type,
        score=result.score,
        evaluator_params={},
        params_hash=hash_params({}),
    )
    async with async_sessionmaker(app.engine)() as session, session.begin():
        session.add(EvaluationORM(**EvaluationORM.column_values(evaluation)))


async def test_label_edit_leaves_an_old_run_unchanged(app: App) -> None:
    """Read a run's results against its snapshot after a label changes."""
    client = app.client
    evaluator = (
        await client.post("/api/v1/evaluators", json={"name": "accuracy"})
    ).json()
    base = f"/api/v1/evaluators/{evaluator['id']}"
    first = (await client.post(f"{base}/versions", json=VERSION_BODY)).json()
    second = (
        await client.post(
            f"{base}/versions", json={**VERSION_BODY, "calibrated_from": 1}
        )
    ).json()
    expectations = []
    for number in range(3):
        session_id = await _create_session(client, f"agent-{number}")
        response = await client.post(
            f"{base}/expectations",
            json={
                "session_id": session_id,
                "name": "accuracy",
                "passed": True,
                "split": "validation",
            },
        )
        assert response.status_code == 201
        expectations.append(response.json())
        await _score(app, evaluator["owner_id"], first, session_id, passed=False)
        await _score(app, evaluator["owner_id"], second, session_id, passed=True)

    response = await client.post(
        f"{base}/versions/2/calibrate", json={"split": "validation"}
    )
    assert response.status_code == 201
    body = response.json()
    assert body["jobs"] == []
    run = body["run"]
    assert run["status"] == "completed"
    assert (run["version"], run["compared_version"], run["split"]) == (
        2,
        1,
        "validation",
    )
    assert run["labels"] == 3
    assert run["previous_run_id"] is None
    assert run["label_changes"] is None

    frozen_path = f"{base}/calibration-runs/{run['id']}/calibration"
    before = (await client.get(frozen_path)).json()
    assert before["split"] == "validation"
    assert [item["split"] for item in before["splits"]] == ["validation"]
    assert before["splits"][0]["changes"]["fixed"] == 3
    assert [item["version"] for item in before["versions"]] == [1, 2]

    repeated = (
        await client.post(f"{base}/versions/2/calibrate", json={"split": "validation"})
    ).json()
    assert repeated["run"] == run

    response = await client.patch(
        f"{base}/expectations/{expectations[0]['id']}", json={"passed": False}
    )
    assert response.status_code == 200
    live = (
        await client.get(
            f"{base}/versions/2/calibration", params={"split": "validation"}
        )
    ).json()
    assert live["splits"][0]["changes"]["fixed"] == 2
    assert live["splits"][0]["changes"]["regressed"] == 1

    assert (await client.get(frozen_path)).json() == before

    response = await client.post(
        f"{base}/versions/2/calibrate", json={"split": "validation"}
    )
    rerun = response.json()["run"]
    assert rerun["id"] != run["id"]
    assert rerun["previous_run_id"] == run["id"]
    assert rerun["label_changes"] == {"added": 0, "removed": 0, "changed": 1}
    changes = (
        await client.get(f"{base}/calibration-runs/{rerun['id']}/label-changes")
    ).json()
    assert changes["previous_run_id"] == run["id"]
    assert changes["changes"] == [
        {
            "expectation_id": expectations[0]["id"],
            "session_id": expectations[0]["session_id"],
            "name": "accuracy",
            "split": "validation",
            "kind": "changed",
            "before": {"score": None, "value": None, "passed": True, "tolerance": None},
            "after": {"score": None, "value": None, "passed": False, "tolerance": None},
        }
    ]

    listed = (await client.get(f"{base}/calibration-runs")).json()
    assert [item["id"] for item in listed["items"]] == [rerun["id"], run["id"]]
    assert listed["next_cursor"] is None
    filtered = (
        await client.get(f"{base}/calibration-runs", params={"version": 1})
    ).json()
    assert filtered["items"] == []
    fetched = (await client.get(f"{base}/calibration-runs/{run['id']}")).json()
    assert fetched == run

    missing = await client.get(f"{base}/calibration-runs/{uuid.uuid4()}")
    assert missing.status_code == 404


async def test_calibration_with_jobs_links_them_to_the_run(app: App) -> None:
    """Wait on the created jobs, and join the run while they are in flight."""
    client = app.client
    evaluator = (
        await client.post("/api/v1/evaluators", json={"name": "accuracy"})
    ).json()
    base = f"/api/v1/evaluators/{evaluator['id']}"
    await client.post(f"{base}/versions", json=VERSION_BODY)
    session_id = await _create_session(client, "assistant")
    await client.post(
        f"{base}/expectations",
        json={
            "session_id": session_id,
            "name": "accuracy",
            "passed": True,
            "split": "train",
        },
    )
    created = (await client.post(f"{base}/versions/1/calibrate")).json()
    run = created["run"]
    assert run["job_ids"] == [job["id"] for job in created["jobs"]]
    assert run["status"] == "pending"
    assert run["started_at"] is None
    assert run["finished_at"] is None

    joined = (await client.post(f"{base}/versions/1/calibrate")).json()
    assert joined["jobs"] == []
    assert joined["run"]["id"] == run["id"]

    response = await client.post(f"/api/v1/jobs/{created['jobs'][0]['id']}/cancel")
    assert response.status_code == 200
    fetched = (await client.get(f"{base}/calibration-runs/{run['id']}")).json()
    assert fetched["status"] == "canceled"
    assert fetched["finished_at"] is not None


async def test_settled_run_survives_job_and_session_deletion(app: App) -> None:
    """Keep a settled run's status and results after its jobs are deleted."""
    client = app.client
    evaluator = (
        await client.post("/api/v1/evaluators", json={"name": "accuracy"})
    ).json()
    base = f"/api/v1/evaluators/{evaluator['id']}"
    version = (await client.post(f"{base}/versions", json=VERSION_BODY)).json()
    session_ids = [await _create_session(client, f"agent-{n}") for n in range(2)]
    for session_id in session_ids:
        await client.post(
            f"{base}/expectations",
            json={
                "session_id": session_id,
                "name": "accuracy",
                "passed": True,
                "split": "train",
            },
        )
    created = (await client.post(f"{base}/versions/1/calibrate")).json()
    run = created["run"]
    assert len(run["job_ids"]) == 2
    for session_id in session_ids:
        await _score(app, evaluator["owner_id"], version, session_id, passed=True)
    for job_id in run["job_ids"]:
        response = await client.post(f"/api/v1/jobs/{job_id}/cancel")
        assert response.status_code == 200

    run_path = f"{base}/calibration-runs/{run['id']}"
    settled = (await client.get(run_path)).json()
    assert settled["status"] == "canceled"
    assert settled["finished_at"] is not None
    before = (await client.get(f"{run_path}/calibration")).json()
    assert before["splits"][0]["summary"]["matches"] == 2

    for job_id in run["job_ids"]:
        response = await client.delete(f"/api/v1/jobs/{job_id}")
        assert response.status_code == 204
    await _score(app, evaluator["owner_id"], version, session_ids[0], passed=False)
    assert (await client.get(run_path)).json() == settled
    assert (await client.get(f"{run_path}/calibration")).json() == before

    response = await client.delete(f"/api/v1/sessions/{session_ids[0]}")
    assert response.status_code == 204
    assert (await client.get(run_path)).json() == settled
    after = (await client.get(f"{run_path}/calibration")).json()
    assert [row["expectation"]["session_id"] for row in after["rows"]] == [
        session_ids[1]
    ]
    assert after["splits"][0]["summary"]["matches"] == 1


async def test_concurrent_calibrations_chain_their_runs(app: App) -> None:
    """Diff each of several concurrent runs against the run just before it."""
    client = app.client
    evaluator = (
        await client.post("/api/v1/evaluators", json={"name": "accuracy"})
    ).json()
    base = f"/api/v1/evaluators/{evaluator['id']}"
    versions = 4
    for _ in range(versions):
        await client.post(f"{base}/versions", json=VERSION_BODY)
    session_id = await _create_session(client, "assistant")
    await client.post(
        f"{base}/expectations",
        json={
            "session_id": session_id,
            "name": "accuracy",
            "passed": True,
            "split": "train",
        },
    )
    responses = await asyncio.gather(
        *(
            client.post(f"{base}/versions/{number}/calibrate")
            for number in range(1, versions + 1)
        )
    )
    assert [response.status_code for response in responses] == [201] * versions
    listed = (await client.get(f"{base}/calibration-runs")).json()["items"]
    runs = sorted(listed, key=lambda item: item["id"])
    assert len(runs) == versions
    assert runs[0]["previous_run_id"] is None
    assert runs[0]["label_changes"] is None
    for previous, run in itertools.pairwise(runs):
        assert run["previous_run_id"] == previous["id"]
        assert run["label_changes"] == {"added": 0, "removed": 0, "changed": 0}
