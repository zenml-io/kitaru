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
"""End-to-end cohort tests against PostgreSQL."""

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
async def agent_id(client: httpx.AsyncClient) -> str:
    """Provide the id of an agent to own cohorts."""
    created = (
        await client.post("/api/v1/agents", json={"name": _unique("assistant")})
    ).json()
    return created["id"]


async def test_cohorts_persist_across_requests(
    client: httpx.AsyncClient, agent_id: str
) -> None:
    """Prove the per-request commit through separate requests."""
    response = await client.post(
        "/api/v1/cohorts",
        json={
            "name": _unique("smoke-test"),
            "description": "A cohort",
            "agent_id": agent_id,
            "metadata": {"team": "eval"},
        },
    )
    assert response.status_code == 201
    created = response.json()

    response = await client.get(f"/api/v1/cohorts/{created['id']}")
    assert response.status_code == 200
    assert response.json() == created

    response = await client.get("/api/v1/cohorts")
    assert response.status_code == 200
    body = response.json()
    assert body["next_cursor"] is None
    assert created in body["items"]


async def test_duplicate_name_conflict(
    client: httpx.AsyncClient, agent_id: str
) -> None:
    """Translate the database constraint into HTTP 409."""
    name = _unique("smoke-test")
    body = {"name": name, "agent_id": agent_id}
    response = await client.post("/api/v1/cohorts", json=body)
    assert response.status_code == 201
    response = await client.post("/api/v1/cohorts", json=body)
    assert response.status_code == 409
    assert response.json() == {"detail": f"Cohort name '{name}' is already registered"}


async def test_same_name_different_agent(
    client: httpx.AsyncClient, agent_id: str
) -> None:
    """Accept the same cohort name under another agent."""
    name = _unique("smoke-test")
    other = (
        await client.post("/api/v1/agents", json={"name": _unique("reviewer")})
    ).json()
    response = await client.post(
        "/api/v1/cohorts", json={"name": name, "agent_id": agent_id}
    )
    assert response.status_code == 201
    response = await client.post(
        "/api/v1/cohorts", json={"name": name, "agent_id": other["id"]}
    )
    assert response.status_code == 201


async def test_update_persists_across_requests(
    client: httpx.AsyncClient, agent_id: str
) -> None:
    """Persist an update across requests."""
    created = (
        await client.post(
            "/api/v1/cohorts",
            json={"name": _unique("smoke-test"), "agent_id": agent_id},
        )
    ).json()
    response = await client.patch(
        f"/api/v1/cohorts/{created['id']}", json={"description": "Reviews"}
    )
    assert response.status_code == 200

    response = await client.get(f"/api/v1/cohorts/{created['id']}")
    assert response.status_code == 200
    body = response.json()
    assert body["description"] == "Reviews"
    assert body["updated"] > created["updated"]


async def test_delete_persists_across_requests(
    client: httpx.AsyncClient, agent_id: str
) -> None:
    """Persist a deletion across requests."""
    created = (
        await client.post(
            "/api/v1/cohorts",
            json={"name": _unique("smoke-test"), "agent_id": agent_id},
        )
    ).json()
    response = await client.delete(f"/api/v1/cohorts/{created['id']}")
    assert response.status_code == 204

    response = await client.get(f"/api/v1/cohorts/{created['id']}")
    assert response.status_code == 404


async def test_delete_cascades_versions(
    client: httpx.AsyncClient, agent_id: str
) -> None:
    """Cascade a cohort's versions when the cohort is deleted."""
    created = (
        await client.post(
            "/api/v1/cohorts",
            json={"name": _unique("smoke-test"), "agent_id": agent_id},
        )
    ).json()
    version = (
        await client.post(f"/api/v1/cohorts/{created['id']}/versions", json={})
    ).json()

    response = await client.delete(f"/api/v1/cohorts/{created['id']}")
    assert response.status_code == 204

    response = await client.get(f"/api/v1/cohort-versions/{version['id']}")
    assert response.status_code == 404


async def test_create_cohort_missing_agent(client: httpx.AsyncClient) -> None:
    """Observe HTTP 404 when the agent does not exist."""
    response = await client.post(
        "/api/v1/cohorts",
        json={
            "name": _unique("cohort"),
            "agent_id": "00000000-0000-0000-0000-000000000000",
        },
    )
    assert response.status_code == 404
