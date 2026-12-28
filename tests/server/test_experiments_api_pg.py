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
"""End-to-end experiment tests against PostgreSQL."""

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
    # Under the none auth scheme every request runs as the account
    # bootstrapped at startup, which owns all created experiments.
    async with lifespan_client(db_settings(TASK_SWEEP_INTERVAL_SECONDS=0)) as client:
        yield client


def _unique(prefix: str) -> str:
    return f"{prefix}-{uuid.uuid4().hex[:8]}"


@pytest_asyncio.fixture(loop_scope="module")
async def agent_id(client: httpx.AsyncClient) -> str:
    """Provide the id of an agent for experiments to belong to."""
    created = (
        await client.post("/api/v1/agents", json={"name": _unique("assistant")})
    ).json()
    return created["id"]


async def _create_evaluator(client: httpx.AsyncClient, prefix: str = "accuracy") -> str:
    name = _unique(prefix)
    evaluator = (await client.post("/api/v1/evaluators", json={"name": name})).json()
    await client.post(
        f"/api/v1/evaluators/{evaluator['id']}/versions",
        json={
            "source": {
                "type": "package",
                "requirement": "kitaru-scorer==1.0.0",
                "entrypoint": "pkg:score",
            }
        },
    )
    return name


async def test_experiments_persist_across_requests(
    client: httpx.AsyncClient, agent_id: str
) -> None:
    """Prove the per-request commit through separate requests."""
    evaluator_name = await _create_evaluator(client)
    response = await client.post(
        "/api/v1/experiments",
        json={
            "name": _unique("exp"),
            "agent_id": agent_id,
            "evaluators": [{"evaluator": evaluator_name}],
        },
    )
    assert response.status_code == 201
    created = response.json()

    response = await client.get(f"/api/v1/experiments/{created['id']}")
    assert response.status_code == 200
    assert response.json() == created

    response = await client.get("/api/v1/experiments")
    assert response.status_code == 200
    body = response.json()
    assert body["next_cursor"] is None
    assert created in body["items"]


async def test_duplicate_name_conflict(
    client: httpx.AsyncClient, agent_id: str
) -> None:
    """Translate the database constraint into HTTP 409."""
    evaluator_name = await _create_evaluator(client)
    name = _unique("exp")
    body = {
        "name": name,
        "agent_id": agent_id,
        "evaluators": [{"evaluator": evaluator_name}],
    }
    response = await client.post("/api/v1/experiments", json=body)
    assert response.status_code == 201
    response = await client.post("/api/v1/experiments", json=body)
    assert response.status_code == 409
    assert response.json() == {
        "detail": f"Experiment name '{name}' is already registered"
    }


async def test_same_name_different_agent(
    client: httpx.AsyncClient, agent_id: str
) -> None:
    """Accept the same experiment name under another agent."""
    evaluator_name = await _create_evaluator(client)
    name = _unique("exp")
    other = (
        await client.post("/api/v1/agents", json={"name": _unique("reviewer")})
    ).json()
    response = await client.post(
        "/api/v1/experiments",
        json={
            "name": name,
            "agent_id": agent_id,
            "evaluators": [{"evaluator": evaluator_name}],
        },
    )
    assert response.status_code == 201
    response = await client.post(
        "/api/v1/experiments",
        json={
            "name": name,
            "agent_id": other["id"],
            "evaluators": [{"evaluator": evaluator_name}],
        },
    )
    assert response.status_code == 201


async def test_update_persists_across_requests(
    client: httpx.AsyncClient, agent_id: str
) -> None:
    """Persist an update across requests."""
    evaluator_name = await _create_evaluator(client)
    created = (
        await client.post(
            "/api/v1/experiments",
            json={
                "name": _unique("exp"),
                "agent_id": agent_id,
                "evaluators": [{"evaluator": evaluator_name}],
            },
        )
    ).json()
    response = await client.patch(
        f"/api/v1/experiments/{created['id']}", json={"description": "Reviews"}
    )
    assert response.status_code == 200

    response = await client.get(f"/api/v1/experiments/{created['id']}")
    assert response.status_code == 200
    body = response.json()
    assert body["description"] == "Reviews"
    assert body["updated"] > created["updated"]


async def test_update_new_evaluators_replaces_config_across_requests(
    client: httpx.AsyncClient, agent_id: str
) -> None:
    """Persist a new replay config across requests when evaluators change."""
    accuracy_name = await _create_evaluator(client, prefix="accuracy")
    relevance_name = await _create_evaluator(client, prefix="relevance")
    created = (
        await client.post(
            "/api/v1/experiments",
            json={
                "name": _unique("exp"),
                "agent_id": agent_id,
                "evaluators": [{"evaluator": accuracy_name}],
            },
        )
    ).json()

    response = await client.patch(
        f"/api/v1/experiments/{created['id']}",
        json={"evaluators": [{"evaluator": relevance_name}]},
    )
    assert response.status_code == 200

    response = await client.get(f"/api/v1/experiments/{created['id']}")
    assert response.status_code == 200
    body = response.json()
    assert body["evaluators"] == [
        {
            "evaluator": relevance_name,
            "version": 1,
            "params": {},
            "connection_id": None,
        }
    ]


async def test_delete_persists_across_requests(
    client: httpx.AsyncClient, agent_id: str
) -> None:
    """Persist a deletion across requests."""
    evaluator_name = await _create_evaluator(client)
    created = (
        await client.post(
            "/api/v1/experiments",
            json={
                "name": _unique("exp"),
                "agent_id": agent_id,
                "evaluators": [{"evaluator": evaluator_name}],
            },
        )
    ).json()
    response = await client.delete(f"/api/v1/experiments/{created['id']}")
    assert response.status_code == 204

    response = await client.get(f"/api/v1/experiments/{created['id']}")
    assert response.status_code == 404


async def test_query_by_tag(client: httpx.AsyncClient, agent_id: str) -> None:
    """Filter experiments by a tag linked to the resource."""
    evaluator_name = await _create_evaluator(client)
    tagged = (
        await client.post(
            "/api/v1/experiments",
            json={
                "name": _unique("tagged-exp"),
                "agent_id": agent_id,
                "evaluators": [{"evaluator": evaluator_name}],
            },
        )
    ).json()
    await client.post(
        "/api/v1/experiments",
        json={
            "name": _unique("untagged-exp"),
            "agent_id": agent_id,
            "evaluators": [{"evaluator": evaluator_name}],
        },
    )

    tag_name = _unique("smoke")
    tag = (await client.post("/api/v1/tags", json={"name": tag_name})).json()
    await client.post(
        f"/api/v1/tags/{tag['id']}/links",
        json={"resource_type": "experiment", "resource_id": tagged["id"]},
    )

    filter_expression = {"field": "tag", "op": "eq", "value": tag_name}
    response = await client.get(
        "/api/v1/experiments", params={"filter": json.dumps(filter_expression)}
    )
    assert response.status_code == 200
    body = response.json()
    assert [item["id"] for item in body["items"]] == [tagged["id"]]
