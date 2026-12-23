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
"""Postgres-backed integration tests for the calibration sessions UI route."""

import uuid
from collections.abc import AsyncGenerator
from dataclasses import dataclass
from typing import Any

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


async def _create_session(
    client: httpx.AsyncClient, agent_id: str, name: str, status: str = "completed"
) -> dict[str, Any]:
    """Store a session under an agent."""
    response = await client.post(
        "/api/v1/sessions",
        json={
            "agent_id": agent_id,
            "name": name,
            "origin": "recorded",
            "status": status,
            "inputs": {"prompt": "hi"},
            "outputs": None,
            "metadata": {},
        },
    )
    assert response.status_code == 201
    return response.json()


async def _score(
    app: App, version_id: str, session: dict[str, Any], passed: bool
) -> None:
    """Store an evaluation of a version without params."""
    result = EvaluationResult(name="accuracy", score=passed)
    evaluation = Evaluation(
        owner_id=uuid.UUID(session["owner_id"]),
        evaluator_version_id=uuid.UUID(version_id),
        session_id=uuid.UUID(session["id"]),
        name=result.name,
        data_type=result.data_type,
        score=result.score,
        evaluator_params={},
        params_hash=hash_params({}),
    )
    async with async_sessionmaker(app.engine)() as session, session.begin():
        session.add(EvaluationORM(**EvaluationORM.column_values(evaluation)))


def _ids(body: dict[str, Any]) -> list[str]:
    """Get the session ids of a page."""
    return [item["session_id"] for item in body["items"]]


async def test_calibration_sessions(app: App) -> None:
    """List the pool with labels, verdicts, filters, pages, and counts."""
    client = app.client
    agent_id = (await client.post("/api/v1/agents", json={"name": "support"})).json()[
        "id"
    ]
    other_agent_id = (
        await client.post("/api/v1/agents", json={"name": "other"})
    ).json()["id"]
    evaluator_id = (
        await client.post(
            "/api/v1/evaluators", json={"name": "accuracy", "agent_id": agent_id}
        )
    ).json()["id"]
    version = (
        await client.post(
            f"/api/v1/evaluators/{evaluator_id}/versions", json=VERSION_BODY
        )
    ).json()
    s1, s2, s3, s4, s5 = [
        await _create_session(client, agent_id, f"session {index}")
        for index in range(1, 6)
    ]
    await _create_session(client, agent_id, "running", status="in_progress")
    await _create_session(client, other_agent_id, "elsewhere")

    expectations = f"/api/v1/evaluators/{evaluator_id}/expectations"
    for session, split in ((s1, "validation"), (s4, "train")):
        response = await client.post(
            expectations,
            json={
                "session_id": session["id"],
                "name": "accuracy",
                "passed": True,
                "split": split,
            },
        )
        assert response.status_code == 201
    response = await client.post(
        expectations,
        json={
            "session_id": s2["id"],
            "name": "accuracy",
            "passed": True,
            "note": "hidden-proposal-note",
            "status": "proposed",
            "source": "agent",
            "split": "test",
        },
    )
    assert response.status_code == 201
    await _score(app, version["id"], s1, True)
    await _score(app, version["id"], s2, False)
    await _score(app, version["id"], s3, False)
    await _score(app, version["id"], s3, True)
    tag = (await client.post("/api/v1/tags", json={"name": "flagged"})).json()
    await client.post(
        f"/api/v1/tags/{tag['id']}/links",
        json={"resource_type": "session", "resource_id": s4["id"]},
    )

    path = f"/api/v1/ui/evaluators/{evaluator_id}/calibration-sessions"
    response = await client.get(path)
    assert response.status_code == 200
    body = response.json()
    assert _ids(body) == [s["id"] for s in (s5, s4, s3, s2, s1)]
    assert body["next_cursor"] is None
    assert body["counts"] == {
        "total": 5,
        "labeled": 2,
        "unlabeled": 2,
        "pass": 2,
        "fail": 1,
    }
    by_id = {item["session_id"]: item for item in body["items"]}
    assert by_id[s1["id"]] == {
        "session_id": s1["id"],
        "title": "session 1",
        "number": s1["number"],
        "created": s1["created"],
        "split": "validation",
        "label_status": "confirmed",
        "verdict": "pass",
    }
    assert [
        (
            by_id[s["id"]]["split"],
            by_id[s["id"]]["label_status"],
            by_id[s["id"]]["verdict"],
        )
        for s in (s2, s3, s4, s5)
    ] == [
        ("test", "proposed", "fail"),
        (None, "none", "pass"),
        ("train", "confirmed", None),
        (None, "none", None),
    ]
    assert "hidden-proposal-note" not in response.text

    pages = []
    cursor = None
    while True:
        params: dict[str, Any] = {"size": 2}
        if cursor is not None:
            params["cursor"] = cursor
        page = (await client.get(path, params=params)).json()
        assert page["counts"]["total"] == 5
        pages.append(_ids(page))
        cursor = page["next_cursor"]
        if cursor is None:
            break
    assert pages == [[s5["id"], s4["id"]], [s3["id"], s2["id"]], [s1["id"]]]

    cases = [
        (
            {"verdict": "pass"},
            [s3, s1],
            {"total": 2, "labeled": 1, "unlabeled": 1, "pass": 2, "fail": 0},
        ),
        (
            {"verdict": "fail"},
            [s2],
            {"total": 1, "labeled": 0, "unlabeled": 0, "pass": 0, "fail": 1},
        ),
        (
            {"labeled": "true"},
            [s4, s1],
            {"total": 2, "labeled": 2, "unlabeled": 0, "pass": 1, "fail": 0},
        ),
        (
            {"labeled": "false"},
            [s5, s3, s2],
            {"total": 3, "labeled": 0, "unlabeled": 2, "pass": 1, "fail": 1},
        ),
        (
            {"tag": "flagged"},
            [s4],
            {"total": 1, "labeled": 1, "unlabeled": 0, "pass": 0, "fail": 0},
        ),
        (
            {"tag": "missing"},
            [],
            {"total": 0, "labeled": 0, "unlabeled": 0, "pass": 0, "fail": 0},
        ),
    ]
    for params, sessions, counts in cases:
        filtered = (await client.get(path, params=params)).json()
        assert _ids(filtered) == [s["id"] for s in sessions], params
        assert filtered["counts"] == counts, params

    response = await client.get(path, params={"agent_id": other_agent_id})
    assert response.status_code == 422
    response = await client.get(path, params={"size": 201})
    assert response.status_code == 422
    response = await client.get(
        f"/api/v1/ui/evaluators/{uuid.uuid4()}/calibration-sessions"
    )
    assert response.status_code == 404


async def test_global_evaluator_needs_an_agent(app: App) -> None:
    """Require agent_id for an evaluator scoped to no agent."""
    client = app.client
    agent_id = (await client.post("/api/v1/agents", json={"name": "support"})).json()[
        "id"
    ]
    session = await _create_session(client, agent_id, "only")
    evaluator_id = (
        await client.post("/api/v1/evaluators", json={"name": "accuracy"})
    ).json()["id"]
    path = f"/api/v1/ui/evaluators/{evaluator_id}/calibration-sessions"

    response = await client.get(path)
    assert response.status_code == 422

    response = await client.get(path, params={"agent_id": agent_id})
    assert response.status_code == 200
    body = response.json()
    assert _ids(body) == [session["id"]]
    assert body["items"][0]["label_status"] == "none"
    assert body["items"][0]["verdict"] is None
    assert body["counts"] == {
        "total": 1,
        "labeled": 0,
        "unlabeled": 1,
        "pass": 0,
        "fail": 0,
    }
