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
"""End-to-end investigation tests against PostgreSQL."""

import json
import uuid
from collections.abc import AsyncGenerator

import httpx
import pytest
import pytest_asyncio

from conftest import db_settings, drop_test_database, postgres_available
from kitaru.server.api.app import create_app
from kitaru.server.database.service import DatabaseService

pytestmark = pytest.mark.asyncio(loop_scope="module")


@pytest_asyncio.fixture(scope="module", loop_scope="module")
async def client() -> AsyncGenerator[httpx.AsyncClient, None]:
    """Boot the FastAPI lifespan once on a dedicated PostgreSQL database."""
    if not await postgres_available():
        pytest.skip("PostgreSQL is not reachable")
    settings = db_settings(TASK_SWEEP_INTERVAL_SECONDS=0)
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


@pytest_asyncio.fixture(loop_scope="module")
async def agent_id(client: httpx.AsyncClient) -> str:
    """Provide the id of an agent to investigate sessions of."""
    created = (
        await client.post("/api/v1/agents", json={"name": _unique("assistant")})
    ).json()
    return created["id"]


async def _create_session(client: httpx.AsyncClient, agent_id: str) -> str:
    """Store a session on the given agent and return its id."""
    response = await client.post(
        "/api/v1/sessions",
        json={
            "agent_id": agent_id,
            "origin": "recorded",
            "inputs": {"prompt": "hi"},
            "outputs": None,
            "metadata": {},
        },
    )
    return response.json()["id"]


def _highlights() -> list[dict[str, object]]:
    """Build one highlight for a question payload."""
    return [
        {
            "selector": {"node_id": None, "path": None, "span": None},
            "description": "Retried without backoff.",
        }
    ]


async def _create_investigation(
    client: httpx.AsyncClient, agent_id: str, session_ids: list[str]
) -> dict[str, object]:
    """Create an investigation linking the given sessions.

    The first session carries a question with highlights.
    """
    response = await client.post(
        "/api/v1/investigations",
        json={
            "agent_id": agent_id,
            "name": _unique("payment-failures"),
            "description": "Investigate silent payment failures",
            "sessions": [
                {
                    "session_id": session_ids[0],
                    "questions": [
                        {
                            "key": "cause",
                            "question": "What caused the failure?",
                            "highlights": _highlights(),
                        }
                    ],
                },
                *[
                    {
                        "session_id": session_id,
                        "questions": [
                            {"key": "cause", "question": "What caused the failure?"}
                        ],
                    }
                    for session_id in session_ids[1:]
                ],
            ],
        },
    )
    assert response.status_code == 201
    return response.json()


async def test_investigation_persists_across_requests(
    client: httpx.AsyncClient, agent_id: str
) -> None:
    """Prove the per-request commit through separate requests."""
    session_ids = [await _create_session(client, agent_id) for _ in range(2)]
    created = await _create_investigation(client, agent_id, session_ids)
    assert created["status"] == "pending"
    assert created["total_sessions"] == 2
    assert created["completed_sessions"] == 0

    response = await client.get(f"/api/v1/investigations/{created['id']}")
    assert response.status_code == 200
    assert response.json() == created

    filter_expression = {"field": "agent_id", "op": "eq", "value": agent_id}
    response = await client.get(
        "/api/v1/investigations", params={"filter": json.dumps(filter_expression)}
    )
    assert response.status_code == 200
    body = response.json()
    assert body["next_cursor"] is None
    assert [item["id"] for item in body["items"]] == [created["id"]]

    name_filter = {"field": "name", "op": "eq", "value": created["name"]}
    response = await client.get(
        "/api/v1/investigations", params={"filter": json.dumps(name_filter)}
    )
    assert response.status_code == 200
    assert [item["id"] for item in response.json()["items"]] == [created["id"]]


async def test_update_persists_across_requests(
    client: httpx.AsyncClient, agent_id: str
) -> None:
    """Persist a name and description update across requests."""
    session_ids = [await _create_session(client, agent_id) for _ in range(2)]
    created = await _create_investigation(client, agent_id, session_ids)
    renamed = _unique("renamed")

    response = await client.patch(
        f"/api/v1/investigations/{created['id']}",
        json={"name": renamed, "description": "updated rationale"},
    )
    assert response.status_code == 200

    response = await client.get(f"/api/v1/investigations/{created['id']}")
    assert response.status_code == 200
    body = response.json()
    assert body["name"] == renamed
    assert body["description"] == "updated rationale"
    assert body["updated"] > created["updated"]


async def test_list_sessions_ordered_by_position(
    client: httpx.AsyncClient, agent_id: str
) -> None:
    """List an investigation's sessions in position order, with their questions."""
    session_ids = [await _create_session(client, agent_id) for _ in range(2)]
    created = await _create_investigation(client, agent_id, session_ids)

    response = await client.get(f"/api/v1/investigations/{created['id']}/sessions")
    assert response.status_code == 200
    body = response.json()
    items = body["items"]
    assert [item["session_id"] for item in items] == session_ids
    assert [item["position"] for item in items] == [0, 1]
    assert [item["verdict"] for item in items] == [None, None]
    assert items[0]["questions"][0]["question"] == "What caused the failure?"
    assert items[0]["questions"][0]["highlights"] == _highlights()
    assert items[1]["questions"][0]["highlights"] == []


async def test_verdict_update_leaves_questions_untouched(
    client: httpx.AsyncClient, agent_id: str
) -> None:
    """Leave a session's questions, set at create, untouched by a verdict PATCH."""
    session_ids = [await _create_session(client, agent_id) for _ in range(1)]
    created = await _create_investigation(client, agent_id, session_ids)

    response = await client.patch(
        f"/api/v1/investigations/{created['id']}/sessions/{session_ids[0]}",
        json={"verdict": "acceptable"},
    )
    assert response.status_code == 200
    body = response.json()
    assert body["verdict"] == "acceptable"
    assert body["questions"][0]["highlights"] == _highlights()

    response = await client.get(f"/api/v1/investigations/{created['id']}/sessions")
    assert response.status_code == 200
    loaded = response.json()["items"][0]
    assert loaded["verdict"] == "acceptable"
    assert loaded["questions"][0]["highlights"] == _highlights()


async def test_manual_completion_after_verdicts(
    client: httpx.AsyncClient, agent_id: str
) -> None:
    """Complete the investigation manually after every session got a verdict."""
    session_ids = [await _create_session(client, agent_id) for _ in range(2)]
    created = await _create_investigation(client, agent_id, session_ids)

    response = await client.patch(
        f"/api/v1/investigations/{created['id']}/sessions/{session_ids[0]}",
        json={"verdict": "acceptable"},
    )
    assert response.status_code == 200
    assert response.json()["verdict"] == "acceptable"

    response = await client.patch(
        f"/api/v1/investigations/{created['id']}/sessions/{session_ids[1]}",
        json={"verdict": "problematic"},
    )
    assert response.status_code == 200
    assert response.json()["verdict"] == "problematic"

    # Verdicts alone never complete the investigation.
    response = await client.get(f"/api/v1/investigations/{created['id']}")
    assert response.json()["status"] == "pending"
    assert response.json()["completed_sessions"] == 2

    response = await client.patch(
        f"/api/v1/investigations/{created['id']}", json={"status": "completed"}
    )
    assert response.status_code == 200

    response = await client.get(f"/api/v1/investigations/{created['id']}")
    assert response.status_code == 200
    body = response.json()
    assert body["status"] == "completed"
    assert body["ended_at"] is not None
    assert body["completed_sessions"] == 2


async def test_create_investigation_missing_agent(client: httpx.AsyncClient) -> None:
    """Observe HTTP 404 when the agent does not exist."""
    response = await client.post(
        "/api/v1/investigations",
        json={
            "agent_id": "00000000-0000-0000-0000-000000000000",
            "name": "investigation",
            "sessions": [],
        },
    )
    assert response.status_code == 404
