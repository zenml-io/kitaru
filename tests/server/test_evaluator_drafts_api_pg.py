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
"""Postgres-backed tests for the evaluator draft and version decision routes."""

from collections.abc import AsyncGenerator
from typing import Any

import httpx
import pytest

from conftest import db_settings, lifespan_client
from kitaru_test_support import OPEN_EVALUATOR_SPEC_JSON

VERSION_BODY = {
    "spec": OPEN_EVALUATOR_SPEC_JSON,
    "source": {
        "type": "package",
        "requirement": "kitaru-scorer==1.0.0",
        "entrypoint": "pkg:score",
    },
}
DRAFT_SOURCE = {
    "type": "package",
    "requirement": "kitaru-scorer==2.0.0",
    "entrypoint": "pkg:score",
}


@pytest.fixture
async def client() -> AsyncGenerator[httpx.AsyncClient, None]:
    """Provide an HTTP client for the app running its full lifespan."""
    async with lifespan_client(db_settings()) as client:
        yield client


async def _create_evaluator(client: httpx.AsyncClient) -> str:
    """Store an evaluator with one registered version and return its id."""
    created = (
        await client.post("/api/v1/evaluators", json={"name": "accuracy"})
    ).json()
    response = await client.post(
        f"/api/v1/evaluators/{created['id']}/versions", json=VERSION_BODY
    )
    assert response.status_code == 201
    assert response.json()["state"] == "accepted"
    return created["id"]


async def _get_evaluator(
    client: httpx.AsyncClient, evaluator_id: str
) -> dict[str, Any]:
    """Fetch an evaluator."""
    response = await client.get(f"/api/v1/evaluators/{evaluator_id}")
    assert response.status_code == 200
    return response.json()


async def _create_expected_session(client: httpx.AsyncClient, evaluator_id: str) -> str:
    """Store a session with a confirmed expectation in the test set."""
    agent = (await client.post("/api/v1/agents", json={"name": "assistant"})).json()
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
    response = await client.post(
        f"/api/v1/evaluators/{evaluator_id}/expectations",
        json={
            "session_id": session["id"],
            "name": "accuracy",
            "passed": True,
            "split": "test",
        },
    )
    assert response.status_code == 201
    return session["id"]


async def test_draft_lifecycle_across_requests(client: httpx.AsyncClient) -> None:
    """Write, run, lock, and accept a draft, then discard the next one."""
    evaluator_id = await _create_evaluator(client)
    await _create_expected_session(client, evaluator_id)
    base = f"/api/v1/evaluators/{evaluator_id}"

    response = await client.post(
        f"{base}/drafts", json={"calibrated_from": 1, "description": "Stricter"}
    )
    assert response.status_code == 201
    draft = response.json()
    assert draft["version"] == 2
    assert draft["state"] == "writing"
    assert draft["calibrated_from"] == 1
    assert draft["source"] == VERSION_BODY["source"]
    assert draft["spec"] == OPEN_EVALUATOR_SPEC_JSON
    evaluator = await _get_evaluator(client, evaluator_id)
    assert (evaluator["latest_version"], evaluator["current_version"]) == (2, 1)

    response = await client.post(f"{base}/versions/2/calibrate", json={"split": "test"})
    assert response.status_code == 409

    response = await client.patch(
        f"{base}/versions/2", json={"source": DRAFT_SOURCE, "description": "v2"}
    )
    assert response.status_code == 200
    assert response.json()["source"] == DRAFT_SOURCE
    response = await client.post(f"{base}/versions/2/ready")
    assert response.status_code == 200
    assert response.json()["state"] == "draft"
    response = await client.post(f"{base}/versions/2/accept")
    assert response.status_code == 409

    response = await client.post(f"{base}/versions/2/calibrate", json={"split": "test"})
    assert response.status_code == 201
    assert len(response.json()["jobs"]) == 1
    response = await client.get(f"{base}/versions/2")
    assert response.json()["state"] == "tested"
    response = await client.patch(
        f"{base}/versions/2", json={"source": VERSION_BODY["source"]}
    )
    assert response.status_code == 409
    response = await client.post(f"{base}/versions/2/ready")
    assert response.status_code == 409

    response = await client.post(f"{base}/versions/2/accept")
    assert response.status_code == 200
    assert response.json()["state"] == "accepted"
    evaluator = await _get_evaluator(client, evaluator_id)
    assert evaluator["current_version"] == 2
    response = await client.post(f"{base}/versions/2/reject")
    assert response.status_code == 409

    response = await client.post(f"{base}/drafts", json={"calibrated_from": 2})
    assert response.status_code == 201
    assert response.json()["version"] == 3
    response = await client.post(f"{base}/versions/3/reject")
    assert response.status_code == 409
    response = await client.post(f"{base}/versions/3/discard")
    assert response.status_code == 200
    assert response.json()["state"] == "discarded"

    response = await client.get(f"{base}/versions")
    history = sorted(
        (item["version"], item["state"], item["calibrated_from"])
        for item in response.json()["items"]
    )
    assert history == [
        (1, "accepted", None),
        (2, "accepted", 1),
        (3, "discarded", 2),
    ]


async def test_registration_after_drafts_becomes_current(
    client: httpx.AsyncClient,
) -> None:
    """Keep registration unchanged: a registered version is current at once."""
    evaluator_id = await _create_evaluator(client)
    base = f"/api/v1/evaluators/{evaluator_id}"
    await client.post(f"{base}/drafts", json={"calibrated_from": 1})

    response = await client.post(f"{base}/versions", json=VERSION_BODY)

    assert response.status_code == 201
    assert response.json()["version"] == 3
    assert response.json()["state"] == "accepted"
    evaluator = await _get_evaluator(client, evaluator_id)
    assert (evaluator["latest_version"], evaluator["current_version"]) == (3, 3)


async def test_unversioned_evaluation_runs_current_not_draft(
    client: httpx.AsyncClient,
) -> None:
    """Run the current version when a job names none, even with a newer draft."""
    evaluator_id = await _create_evaluator(client)
    session_id = await _create_expected_session(client, evaluator_id)
    base = f"/api/v1/evaluators/{evaluator_id}"
    await client.post(f"{base}/drafts", json={"calibrated_from": 1})
    await client.post(f"{base}/versions/2/ready")

    response = await client.post(
        "/api/v1/evaluations",
        json={
            "input_session_ids": [session_id],
            "evaluators": [{"evaluator": "accuracy"}],
        },
    )
    assert response.status_code == 201, response.text
    tasks = (await client.get(f"/api/v1/jobs/{response.json()['id']}/tasks")).json()
    current = (await client.get(f"{base}/versions/1")).json()
    assert [task["plugin_version_id"] for task in tasks["items"]] == [current["id"]]

    response = await client.post(
        "/api/v1/evaluations",
        json={
            "input_session_ids": [session_id],
            "evaluators": [{"evaluator": "accuracy", "version": 2}],
        },
    )
    assert response.status_code == 409
