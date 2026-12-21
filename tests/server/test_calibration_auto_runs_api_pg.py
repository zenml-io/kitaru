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
"""Postgres-backed integration tests for the calibration auto run routes."""

import asyncio
import uuid
from collections.abc import AsyncGenerator
from dataclasses import dataclass, field

import httpx
import pytest
from sqlalchemy import update
from sqlalchemy.ext.asyncio import AsyncEngine, async_sessionmaker, create_async_engine

from conftest import db_settings, lifespan_client
from kitaru.api_models.v1.evaluation import EvaluationResult
from kitaru.server.adapters.db.orm.evaluation import EvaluationORM
from kitaru.server.adapters.db.orm.session import SessionORM
from kitaru.server.database.service import DatabaseService
from kitaru.server.domain.evaluation import Evaluation
from kitaru.server.utils import hash_params
from kitaru_test_support import OPEN_EVALUATOR_SPEC_JSON

SOURCE = {
    "type": "package",
    "requirement": "kitaru-scorer==1.0.0",
    "entrypoint": "pkg:score",
}
SPLITS = {"train": 6, "validation": 20, "test": 5}


@dataclass
class App:
    """HTTP client, database engine, and one evaluator's labeled sessions."""

    client: httpx.AsyncClient
    engine: AsyncEngine
    base: str = ""
    owner_id: str = ""
    sessions: dict[str, list[str]] = field(default_factory=dict)


@pytest.fixture
async def app() -> AsyncGenerator[App, None]:
    """Provide the app with an evaluator whose labels all expect a pass."""
    settings = db_settings()
    async with lifespan_client(settings) as client:
        engine = create_async_engine(DatabaseService.generate_database_uri(settings))
        try:
            app = App(client, engine)
            evaluator = (
                await client.post("/api/v1/evaluators", json={"name": "accuracy"})
            ).json()
            app.base = f"/api/v1/evaluators/{evaluator['id']}"
            app.owner_id = evaluator["owner_id"]
            agent = (await client.post("/api/v1/agents", json={"name": "bot"})).json()
            for split, count in SPLITS.items():
                app.sessions[split] = []
                for _ in range(count):
                    session = (
                        await client.post(
                            "/api/v1/sessions",
                            json={
                                "agent_id": agent["id"],
                                "origin": "recorded",
                                "status": "completed",
                                "inputs": {},
                                "outputs": None,
                                "metadata": {},
                            },
                        )
                    ).json()
                    response = await client.post(
                        f"{app.base}/expectations",
                        json={
                            "session_id": session["id"],
                            "name": "accuracy",
                            "passed": True,
                            "split": split,
                        },
                    )
                    assert response.status_code == 201
                    app.sessions[split].append(session["id"])
            yield app
        finally:
            await engine.dispose()


async def _write_version(
    app: App,
    calibrated_from: int | None,
    train_wrong: int,
    validation_right: int,
    test_right: int = 0,
) -> int:
    """Write a version, score every set, and calibrate it on train and validation.

    Scores go straight to the database, so the calibration runs create no
    jobs and complete at once.
    """
    if calibrated_from is None:
        response = await app.client.post(
            f"{app.base}/versions",
            json={"spec": OPEN_EVALUATOR_SPEC_JSON, "source": SOURCE},
        )
    else:
        response = await app.client.post(
            f"{app.base}/drafts",
            json={
                "calibrated_from": calibrated_from,
                "description": f"try {validation_right}",
            },
        )
    assert response.status_code == 201, response.text
    version = response.json()
    if calibrated_from is not None:
        ready = await app.client.post(f"{app.base}/versions/{version['version']}/ready")
        assert ready.status_code == 200, ready.text
    right = {
        "train": len(app.sessions["train"]) - train_wrong,
        "validation": validation_right,
        "test": test_right,
    }
    async with async_sessionmaker(app.engine)() as session, session.begin():
        for split, session_ids in app.sessions.items():
            for index, session_id in enumerate(session_ids):
                result = EvaluationResult(name="accuracy", score=index < right[split])
                evaluation = Evaluation(
                    owner_id=uuid.UUID(app.owner_id),
                    evaluator_version_id=uuid.UUID(version["id"]),
                    session_id=uuid.UUID(session_id),
                    name=result.name,
                    data_type=result.data_type,
                    score=result.score,
                    evaluator_params={},
                    params_hash=hash_params({}),
                )
                session.add(EvaluationORM(**EvaluationORM.column_values(evaluation)))
    for split in ("train", "validation"):
        response = await app.client.post(
            f"{app.base}/versions/{version['version']}/calibrate",
            json={"split": split},
        )
        assert response.status_code == 201, response.text
        assert response.json()["run"]["status"] == "completed"
    return version["version"]


async def test_preflight_lists_failed_checks_before_calibration(app: App) -> None:
    """Fail the calibration and disagreement checks for an uncalibrated version."""
    await app.client.post(
        f"{app.base}/versions",
        json={"spec": OPEN_EVALUATOR_SPEC_JSON, "source": SOURCE},
    )
    response = await app.client.get(
        f"{app.base}/calibration-auto-runs/preflight", params={"max_rounds": 2}
    )
    assert response.status_code == 200
    body = response.json()
    assert body["ok"] is False
    failed = [check["check"] for check in body["checks"] if not check["passed"]]
    assert failed == ["start_version_calibrated", "train_disagreements"]
    assert body["estimate"] == {
        "max_rounds": 2,
        "scorings_per_round": 26,
        "test_scorings": 5,
        "total_scorings": 57,
    }
    response = await app.client.post(f"{app.base}/calibration-auto-runs", json={})
    assert response.status_code == 409


async def test_auto_run_loop_ends_with_a_test_of_the_best_version(app: App) -> None:
    """Drive rounds over REST until the target is reached, then read the result."""
    await _write_version(app, None, train_wrong=4, validation_right=10)
    response = await app.client.post(
        f"{app.base}/calibration-auto-runs",
        json={"max_rounds": 4, "target_agreement": 0.9},
    )
    assert response.status_code == 201, response.text
    auto_run = response.json()
    assert auto_run["status"] == "running"
    assert [item["version"] for item in auto_run["rounds"]] == [1]
    path = f"{app.base}/calibration-auto-runs/{auto_run['id']}"

    step = (await app.client.post(f"{path}/next", json={})).json()
    assert (step["action"], step["round"], step["base_version"]) == ("continue", 1, 1)

    version = await _write_version(app, 1, train_wrong=3, validation_right=15)
    step = (await app.client.post(f"{path}/next", json={"version": version})).json()
    assert (step["action"], step["base_version"]) == ("continue", 2)

    paused = await app.client.post(f"{path}/pause")
    assert paused.status_code == 200
    assert paused.json()["status"] == "paused"
    step = (await app.client.post(f"{path}/next", json={})).json()
    assert (step["action"], step["reason"]) == ("stop", "paused")
    resumed = await app.client.post(f"{path}/resume")
    assert resumed.status_code == 200
    assert resumed.json()["action"] == "continue"

    version = await _write_version(
        app, 2, train_wrong=3, validation_right=19, test_right=4
    )
    step = (await app.client.post(f"{path}/next", json={"version": version})).json()
    assert (step["action"], step["reason"], step["base_version"]) == (
        "stop",
        "target_reached",
        3,
    )
    final = step["auto_run"]
    # The test runs already exist as evaluations, so the scoring completes.
    assert final["status"] == "completed"
    assert final["stop_reason"] == "target_reached"
    assert final["test"]["version"] == 3
    assert (final["test"]["matches"], final["test"]["labels"]) == (4, 5)
    assert final["generalizes"] is False
    assert [
        (item["version"], item["validation_matches"], item["best"])
        for item in final["rounds"]
    ] == [(1, 10, False), (2, 15, False), (3, 19, True)]
    assert final["rounds"][2]["description"] == "try 19"
    assert final["rounds"][2]["calibrated_from"] == 2

    again = (await app.client.post(f"{path}/next", json={"version": version})).json()
    assert again["auto_run"]["test"]["run_id"] == final["test"]["run_id"]
    test_runs = (
        await app.client.get(f"{app.base}/calibration-runs", params={"split": "test"})
    ).json()
    assert len(test_runs["items"]) == 1
    assert (await app.client.post(f"{path}/pause")).status_code == 409
    version_body = (await app.client.get(f"{app.base}/versions/3")).json()
    assert version_body["state"] == "tested"

    listed = (await app.client.get(f"{app.base}/calibration-auto-runs")).json()
    assert [item["id"] for item in listed["items"]] == [auto_run["id"]]


async def test_concurrent_starts_let_one_win(app: App) -> None:
    """Start once when two starts race for the same evaluator."""
    await _write_version(app, None, train_wrong=4, validation_right=10)
    responses = await asyncio.gather(
        *(
            app.client.post(f"{app.base}/calibration-auto-runs", json={})
            for _ in range(2)
        )
    )
    assert sorted(response.status_code for response in responses) == [201, 409]


async def test_unknown_version_and_foreign_draft(app: App) -> None:
    """Answer 404 for a missing version and 422 for a version of another line."""
    await _write_version(app, None, train_wrong=4, validation_right=10)
    other = await _write_version(app, None, train_wrong=4, validation_right=10)
    auto_run = (
        await app.client.post(f"{app.base}/calibration-auto-runs", json={"version": 1})
    ).json()
    path = f"{app.base}/calibration-auto-runs/{auto_run['id']}"
    assert (
        await app.client.post(f"{path}/next", json={"version": 9})
    ).status_code == 404
    draft = await _write_version(app, other, train_wrong=3, validation_right=11)
    response = await app.client.post(f"{path}/next", json={"version": draft})
    assert response.status_code == 422
    missing = f"{app.base}/calibration-auto-runs/{uuid.uuid4()}"
    assert (await app.client.get(missing)).status_code == 404


async def test_test_scoring_that_cannot_start_still_stops_the_run(app: App) -> None:
    """Commit the stop, record the error, and let a new auto run start."""
    await _write_version(app, None, train_wrong=4, validation_right=10)
    first = (await app.client.get(f"/api/v1/sessions/{app.sessions['test'][0]}")).json()
    running = (
        await app.client.post(
            "/api/v1/sessions",
            json={
                "agent_id": first["agent_id"],
                "origin": "recorded",
                "status": "completed",
                "inputs": {},
                "outputs": None,
                "metadata": {},
            },
        )
    ).json()
    response = await app.client.post(
        f"{app.base}/expectations",
        json={
            "session_id": running["id"],
            "name": "accuracy",
            "passed": True,
            "split": "test",
        },
    )
    assert response.status_code == 201, response.text
    # A session back in progress cannot be scored, so the test jobs fail.
    async with async_sessionmaker(app.engine)() as session, session.begin():
        await session.execute(
            update(SessionORM)
            .where(SessionORM.id == uuid.UUID(running["id"]))
            .values(status="in_progress")
        )
    created = await app.client.post(
        f"{app.base}/calibration-auto-runs", json={"max_rounds": 1}
    )
    assert created.status_code == 201, created.text
    path = f"{app.base}/calibration-auto-runs/{created.json()['id']}"
    version = await _write_version(app, 1, train_wrong=3, validation_right=12)

    step = await app.client.post(f"{path}/next", json={"version": version})
    assert step.status_code == 200, step.text
    assert step.json()["reason"] == "budget"
    stored = (await app.client.get(path)).json()
    assert stored["status"] == "failed"
    assert stored["stop_reason"] == "budget"
    assert stored["test"] is None
    assert stored["test_error"]
    test_runs = (
        await app.client.get(f"{app.base}/calibration-runs", params={"split": "test"})
    ).json()
    assert test_runs["items"] == []

    restarted = await app.client.post(
        f"{app.base}/calibration-auto-runs", json={"max_rounds": 1}
    )
    assert restarted.status_code == 201, restarted.text
