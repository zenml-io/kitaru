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
"""End-to-end evaluation tests against PostgreSQL."""

import json
import uuid
from collections.abc import AsyncGenerator

import httpx
import pytest
import pytest_asyncio

from conftest import db_settings, lifespan_client

pytestmark = pytest.mark.asyncio(loop_scope="module")


@pytest_asyncio.fixture(scope="module", loop_scope="module")
async def client() -> AsyncGenerator[httpx.AsyncClient, None]:
    """Provide an HTTP client for the app running its full lifespan."""
    async with lifespan_client(db_settings(TASK_SWEEP_INTERVAL_SECONDS=0)) as client:
        yield client


def _unique(prefix: str) -> str:
    return f"{prefix}-{uuid.uuid4().hex[:8]}"


@pytest_asyncio.fixture(loop_scope="module")
async def session_id(client: httpx.AsyncClient) -> str:
    """Provide the id of a session to merge evaluations into."""
    agent = (
        await client.post("/api/v1/agents", json={"name": _unique("assistant")})
    ).json()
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


async def test_create_and_list_persist_across_requests(
    client: httpx.AsyncClient, session_id: str
) -> None:
    """Prove the per-request commit through separate requests."""
    response = await client.post(
        f"/api/v1/sessions/{session_id}/evaluations",
        json={"evaluations": [{"name": "accuracy", "score": 0.9}]},
    )
    assert response.status_code == 200
    created = response.json()[0]

    response = await client.get(f"/api/v1/evaluations/{created['id']}")
    assert response.status_code == 200
    assert response.json() == created

    filter_expression = {"field": "session_id", "op": "eq", "value": session_id}
    response = await client.get(
        "/api/v1/evaluations", params={"filter": json.dumps(filter_expression)}
    )
    assert response.status_code == 200
    body = response.json()
    assert body["next_cursor"] is None
    assert body["items"][0] == created


async def test_create_rejects_a_name_already_stored_for_the_session(
    client: httpx.AsyncClient, session_id: str
) -> None:
    """Observe HTTP 409 when resending a name already stored for the session."""
    first = (
        await client.post(
            f"/api/v1/sessions/{session_id}/evaluations",
            json={"evaluations": [{"name": "accuracy", "score": 0.5}]},
        )
    ).json()[0]

    response = await client.post(
        f"/api/v1/sessions/{session_id}/evaluations",
        json={"evaluations": [{"name": "accuracy", "value": "high"}]},
    )
    assert response.status_code == 409

    response = await client.get(f"/api/v1/evaluations/{first['id']}")
    assert response.status_code == 200
    body = response.json()
    assert body["score"] == 0.5
    assert body["data_type"] == "float"


async def test_create_round_trips_the_passed_flag(
    client: httpx.AsyncClient, session_id: str
) -> None:
    """Persist the pass flag across requests."""
    created = (
        await client.post(
            f"/api/v1/sessions/{session_id}/evaluations",
            json={"evaluations": [{"name": "accuracy", "score": 0.9, "passed": True}]},
        )
    ).json()[0]

    response = await client.get(f"/api/v1/evaluations/{created['id']}")
    assert response.status_code == 200
    assert response.json()["passed"] is True


async def test_create_round_trips_the_score_bounds(
    client: httpx.AsyncClient, session_id: str
) -> None:
    """Persist min_score, max_score, and target_score across requests."""
    created = (
        await client.post(
            f"/api/v1/sessions/{session_id}/evaluations",
            json={
                "evaluations": [
                    {
                        "name": "accuracy",
                        "score": 0.9,
                        "min_score": 0.0,
                        "max_score": 1.0,
                        "target_score": 0.95,
                    }
                ]
            },
        )
    ).json()[0]

    response = await client.get(f"/api/v1/evaluations/{created['id']}")
    assert response.status_code == 200
    body = response.json()
    assert body["min_score"] == 0.0
    assert body["max_score"] == 1.0
    assert body["target_score"] == 0.95


async def test_create_not_found(client: httpx.AsyncClient) -> None:
    """Observe HTTP 404 for a missing session."""
    response = await client.post(
        "/api/v1/sessions/019632fa-0000-7000-8000-000000000000/evaluations",
        json={"evaluations": [{"name": "accuracy", "score": 0.9}]},
    )
    assert response.status_code == 404


async def test_create_rejects_duplicate_name_in_batch(
    client: httpx.AsyncClient, session_id: str
) -> None:
    """Observe HTTP 422 when the request names the same evaluation twice."""
    response = await client.post(
        f"/api/v1/sessions/{session_id}/evaluations",
        json={
            "evaluations": [
                {"name": "accuracy", "score": 0.9},
                {"name": "accuracy", "score": 0.1},
            ]
        },
    )
    assert response.status_code == 422
