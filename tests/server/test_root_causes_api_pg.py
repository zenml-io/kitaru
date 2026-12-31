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
"""Postgres-backed integration tests for the root cause routes."""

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
    app: App, owner_id: str, version_id: str, session_id: str, passed: bool
) -> None:
    """Store an evaluation of a version without params."""
    result = EvaluationResult(name="accuracy", score=passed)
    evaluation = Evaluation(
        owner_id=uuid.UUID(owner_id),
        evaluator_version_id=uuid.UUID(version_id),
        session_id=uuid.UUID(session_id),
        name=result.name,
        data_type=result.data_type,
        score=result.score,
        evaluator_params={},
        params_hash=hash_params({}),
    )
    async with async_sessionmaker(app.engine)() as session, session.begin():
        session.add(EvaluationORM(**EvaluationORM.column_values(evaluation)))


async def test_root_causes_follow_a_draft_from_v1_to_v2(app: App) -> None:
    """Group v1's disagreements, record v2's changes, and compare v2's groups."""
    client = app.client
    evaluator = (
        await client.post("/api/v1/evaluators", json={"name": "accuracy"})
    ).json()
    base = f"/api/v1/evaluators/{evaluator['id']}"
    first = (await client.post(f"{base}/versions", json=VERSION_BODY)).json()
    labels = []
    # v1 fails labels 0 and 1 and passes 2; the draft fixes 0, still fails
    # 1, and regresses 2.
    scores = [(False, True), (False, False), (True, False)]
    sessions = []
    for number in range(3):
        session_id = await _create_session(client, f"agent-{number}")
        sessions.append(session_id)
        labels.append(
            (
                await client.post(
                    f"{base}/expectations",
                    json={
                        "session_id": session_id,
                        "name": "accuracy",
                        "passed": True,
                        "split": "train",
                    },
                )
            ).json()["id"]
        )
        await _score(
            app, evaluator["owner_id"], first["id"], session_id, scores[number][0]
        )

    first_run = (
        await client.post(f"{base}/versions/1/calibrate", json={"split": "train"})
    ).json()["run"]
    response = await client.post(
        f"{base}/calibration-runs/{first_run['id']}/root-causes",
        json={
            "root_causes": [
                {"title": "Accepts any policy", "expectation_ids": labels[:2]}
            ],
            "source": "agent",
        },
    )
    assert response.status_code == 200
    root_cause = response.json()["root_causes"][0]

    draft = (await client.post(f"{base}/drafts", json={"calibrated_from": 1})).json()
    assert draft["version"] == 2
    response = await client.post(
        f"{base}/versions/2/changes",
        json={
            "changes": [
                {"root_cause_id": root_cause["id"], "change": "Checks the order"}
            ]
        },
    )
    assert response.status_code == 200
    assert (await client.post(f"{base}/versions/2/ready")).status_code == 200
    for number, session_id in enumerate(sessions):
        await _score(
            app, evaluator["owner_id"], draft["id"], session_id, scores[number][1]
        )
    second_run = (
        await client.post(f"{base}/versions/2/calibrate", json={"split": "train"})
    ).json()["run"]
    assert second_run["compared_version"] == 1

    locked = await client.post(
        f"{base}/versions/2/changes",
        json={"changes": [{"root_cause_id": root_cause["id"], "change": "Later"}]},
    )
    assert locked.status_code == 409
    changes = (await client.get(f"{base}/versions/2/changes")).json()
    assert changes["editable"] is False
    assert [item["change"] for item in changes["changes"]] == ["Checks the order"]

    response = await client.post(
        f"{base}/calibration-runs/{second_run['id']}/root-causes",
        json={
            "root_causes": [
                {"title": "Accepts any policy", "expectation_ids": labels[1:]}
            ]
        },
    )
    assert response.status_code == 200
    assert [item["id"] for item in response.json()["root_causes"]] == [root_cause["id"]]

    frozen = (
        await client.get(f"{base}/calibration-runs/{second_run['id']}/calibration")
    ).json()
    live = (
        await client.get(f"{base}/versions/2/calibration", params={"split": "train"})
    ).json()
    for calibration in (frozen, live):
        summary = next(
            item for item in calibration["splits"] if item["split"] == "train"
        )
        assert summary["root_causes"] == [
            {
                "id": root_cause["id"],
                "title": "Accepts any policy",
                "disagreements": 2,
                "compared_disagreements": 2,
                "fixed": 1,
                "regressed": 1,
            }
        ]
        first_row = calibration["rows"][0]
        assert first_row["expectation"]["id"] == labels[2]
        assert first_row["change"] == "regressed"
        assert first_row["root_cause"]["id"] == root_cause["id"]
        fixed = next(
            row for row in calibration["rows"] if row["expectation"]["id"] == labels[0]
        )
        assert fixed["root_cause"] is None
        assert fixed["compared_root_cause"]["title"] == "Accepts any policy"

    in_use = await client.delete(f"{base}/root-causes/{root_cause['id']}")
    assert in_use.status_code == 409
    renamed = await client.patch(
        f"{base}/root-causes/{root_cause['id']}",
        json={"title": "Accepts any policy lookup"},
    )
    assert renamed.status_code == 200
    changes = (await client.get(f"{base}/versions/2/changes")).json()
    assert changes["changes"][0]["root_cause_title"] == "Accepts any policy lookup"


async def test_test_set_runs_take_no_root_causes(app: App) -> None:
    """Reject assignments on a run of the held-out set."""
    client = app.client
    evaluator = (
        await client.post("/api/v1/evaluators", json={"name": "accuracy"})
    ).json()
    base = f"/api/v1/evaluators/{evaluator['id']}"
    version = (await client.post(f"{base}/versions", json=VERSION_BODY)).json()
    session_id = await _create_session(client, "assistant")
    label = (
        await client.post(
            f"{base}/expectations",
            json={
                "session_id": session_id,
                "name": "accuracy",
                "passed": True,
                "split": "test",
            },
        )
    ).json()
    await _score(app, evaluator["owner_id"], version["id"], session_id, False)
    run = (
        await client.post(f"{base}/versions/1/calibrate", json={"split": "test"})
    ).json()["run"]
    response = await client.post(
        f"{base}/calibration-runs/{run['id']}/root-causes",
        json={"root_causes": [{"title": "Held out", "expectation_ids": [label["id"]]}]},
    )
    assert response.status_code == 422
    listed = (await client.get(f"{base}/root-causes")).json()
    assert listed["items"] == []
