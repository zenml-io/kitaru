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
"""End-to-end sample data seeding tests against PostgreSQL."""

import json
from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager

import httpx
import pytest
import pytest_asyncio
from sqlalchemy import text
from sqlalchemy.ext.asyncio import create_async_engine

from conftest import db_settings, drop_test_database, postgres_available
from kitaru.server.api.app import create_app
from kitaru.server.application.services.sample_data_seeding import (
    SampleDataSeeder,
    load_sample_data,
)
from kitaru.server.database.service import DatabaseService

pytestmark = pytest.mark.asyncio(loop_scope="module")


@pytest_asyncio.fixture(scope="module", loop_scope="module")
async def migrated_template_db() -> AsyncGenerator[str, None]:
    """Create one Alembic-migrated template database for this module."""
    if not await postgres_available():
        pytest.skip("PostgreSQL is not reachable")
    template_settings = db_settings()
    await DatabaseService.create_db(template_settings)
    try:
        database = DatabaseService(template_settings)
        try:
            await database.create_db_and_tables()
        finally:
            # PostgreSQL requires zero open connections to copy a template database.
            await database.cleanup()
        yield DatabaseService.application_database_name(template_settings)
    finally:
        await drop_test_database(template_settings)


@asynccontextmanager
async def _cloned_client(template_name: str) -> AsyncGenerator[httpx.AsyncClient, None]:
    """Clone the migrated template database and run the app lifespan."""
    settings = db_settings(
        SKIP_DB_MIGRATION=True,
        TASK_SWEEP_INTERVAL_SECONDS=0,
    )
    database_name = DatabaseService.application_database_name(settings)
    admin_engine = create_async_engine(
        DatabaseService.generate_database_uri(settings, use_default_db=True)
    )
    try:
        async with admin_engine.execution_options(
            isolation_level="AUTOCOMMIT"
        ).begin() as connection:
            await connection.execute(
                text(f'CREATE DATABASE "{database_name}" TEMPLATE "{template_name}"')
            )
    finally:
        await admin_engine.dispose()
    try:
        app = create_app(settings)
        async with app.router.lifespan_context(app):
            transport = httpx.ASGITransport(app=app)
            async with httpx.AsyncClient(
                transport=transport, base_url="http://test"
            ) as client:
                yield client
    finally:
        await drop_test_database(settings)


@pytest_asyncio.fixture(scope="module", loop_scope="module")
async def client(
    migrated_template_db: str,
) -> AsyncGenerator[httpx.AsyncClient, None]:
    """Provide a shared HTTP client backed by one seeded database."""
    async with _cloned_client(migrated_template_db) as client:
        yield client


@pytest_asyncio.fixture(scope="module", loop_scope="module")
async def seeded(client: httpx.AsyncClient) -> dict[str, str]:
    """Seed the shared workspace once for read-only and conflict tests."""
    response = await client.post("/api/v1/ui/sample-data")
    assert response.status_code == 201
    return response.json()


@pytest_asyncio.fixture(loop_scope="module")
async def fresh_client(
    migrated_template_db: str,
) -> AsyncGenerator[httpx.AsyncClient, None]:
    """Provide an HTTP client backed by a clean, unseeded database."""
    async with _cloned_client(migrated_template_db) as client:
        yield client


def _agent_filter(agent_id: str) -> dict[str, str]:
    """Build query params selecting the resources of one agent."""
    return {
        "filter": json.dumps({"field": "agent_id", "op": "eq", "value": agent_id}),
        "size": "100",
    }


async def test_seed_sample_data(
    client: httpx.AsyncClient, seeded: dict[str, str]
) -> None:
    """Seed an agent with sessions, evaluations, and derived resources."""
    data = load_sample_data()

    agent = (await client.get(f"/api/v1/agents/{seeded['agent_id']}")).json()
    assert agent["name"] == data.agent.name

    sessions = (
        await client.get("/api/v1/ui/sessions", params=_agent_filter(agent["id"]))
    ).json()
    assert len(sessions["items"]) == len(data.sessions)
    failing = [
        (item["session"]["external_id"], evaluation["name"])
        for item in sessions["items"]
        for evaluation in item["evaluations"]
        if evaluation["passed"] is False
    ]
    assert failing == [("kitaru-template:returns-ticket-007", "policy_grounded_refund")]


async def test_seed_sample_data_stores_session_nodes(
    client: httpx.AsyncClient, seeded: dict[str, str]
) -> None:
    """Store every recorded node of every seeded session."""
    data = load_sample_data()

    sessions = (
        await client.get(
            "/api/v1/ui/sessions", params=_agent_filter(seeded["agent_id"])
        )
    ).json()
    counts = {}
    for item in sessions["items"]:
        nodes = (
            await client.get(
                f"/api/v1/sessions/{item['session']['id']}/nodes",
                params={"size": "100"},
            )
        ).json()
        counts[item["session"]["external_id"]] = len(nodes["items"])
    assert counts == {
        item.session.external_id: len(item.nodes) for item in data.sessions
    }


async def test_seed_sample_data_tags_sessions(
    client: httpx.AsyncClient, seeded: dict[str, str]
) -> None:
    """Tag every seeded session with the sample data tag."""
    data = load_sample_data()

    tagged = (
        await client.get(
            "/api/v1/sessions",
            params={
                "filter": json.dumps(
                    {"field": "tag", "op": "eq", "value": data.session_tag}
                ),
                "size": "100",
            },
        )
    ).json()
    assert {item["id"] for item in tagged["items"]} == {
        item["session"]["id"]
        for item in (
            await client.get(
                "/api/v1/ui/sessions", params=_agent_filter(seeded["agent_id"])
            )
        ).json()["items"]
    }


async def test_seed_sample_data_freezes_the_cohort(
    client: httpx.AsyncClient, seeded: dict[str, str]
) -> None:
    """Freeze the reviewed sessions into the cohort's first version."""
    data = load_sample_data()

    cohorts = (
        await client.get("/api/v1/cohorts", params=_agent_filter(seeded["agent_id"]))
    ).json()
    assert [item["name"] for item in cohorts["items"]] == [data.cohort.name]
    versions = (
        await client.get(f"/api/v1/cohorts/{cohorts['items'][0]['id']}/versions")
    ).json()
    assert [item["display_version"] for item in versions["items"]] == [
        data.cohort.display_version
    ]
    assert versions["items"][0]["session_count"] == len(data.cohort.member_external_ids)


async def test_seed_sample_data_registers_the_evaluator(
    client: httpx.AsyncClient, seeded: dict[str, str]
) -> None:
    """Register the evaluator script as a runnable script version."""
    data = load_sample_data()

    evaluators = (await client.get("/api/v1/evaluators", params={"size": "100"})).json()
    evaluator = next(
        item for item in evaluators["items"] if item["name"] == data.evaluator.name
    )
    versions = (
        await client.get(f"/api/v1/evaluators/{evaluator['id']}/versions")
    ).json()
    assert [item["display_version"] for item in versions["items"]] == [
        data.evaluator.display_version
    ]
    source = versions["items"][0]["source"]
    assert source["type"] == "script"
    content = await client.get(f"/api/v1/blobs/{source['blob_id']}/content")
    assert content.text == data.evaluator.source


async def test_seed_sample_data_defines_an_unstarted_experiment(
    client: httpx.AsyncClient, seeded: dict[str, str]
) -> None:
    """Define the experiment without starting a run."""
    data = load_sample_data()

    experiments = (
        await client.get(
            "/api/v1/experiments", params=_agent_filter(seeded["agent_id"])
        )
    ).json()
    assert [item["name"] for item in experiments["items"]] == [data.experiment.name]
    runs = (
        await client.get(
            "/api/v1/experiment-runs",
            params={
                "filter": json.dumps(
                    {
                        "field": "experiment_id",
                        "op": "eq",
                        "value": experiments["items"][0]["id"],
                    }
                )
            },
        )
    ).json()
    assert runs["items"] == []


async def test_seed_sample_data_pins_investigation_highlights(
    client: httpx.AsyncClient, seeded: dict[str, str]
) -> None:
    """Pin every investigation highlight to a node of its own session."""
    data = load_sample_data()

    investigations = (
        await client.get(
            "/api/v1/investigations", params=_agent_filter(seeded["agent_id"])
        )
    ).json()
    assert [item["name"] for item in investigations["items"]] == [
        data.investigation.name
    ]
    linked = (
        await client.get(
            f"/api/v1/investigations/{investigations['items'][0]['id']}/sessions"
        )
    ).json()
    assert len(linked["items"]) == len(data.investigation.sessions)
    for item in linked["items"]:
        nodes = (
            await client.get(
                f"/api/v1/sessions/{item['session_id']}/nodes", params={"size": "100"}
            )
        ).json()
        node_ids = {node["id"] for node in nodes["items"]}
        highlights = [
            highlight
            for question in item["questions"]
            for highlight in question["highlights"]
        ]
        assert highlights
        assert all(
            highlight["selector"]["node_id"] in node_ids for highlight in highlights
        )


async def test_seed_sample_data_twice_conflicts(
    client: httpx.AsyncClient, seeded: dict[str, str]
) -> None:
    """Reject a second seed while the sample agent is registered."""
    response = await client.post("/api/v1/ui/sample-data")

    assert response.status_code == 409


async def test_seed_sample_data_with_agent_name(
    fresh_client: httpx.AsyncClient,
) -> None:
    """Seed under the agent name the request carries."""
    response = await fresh_client.post(
        "/api/v1/ui/sample-data", json={"agent_name": "returns-agent"}
    )

    assert response.status_code == 201
    agent_id = response.json()["agent_id"]
    agent = (await fresh_client.get(f"/api/v1/agents/{agent_id}")).json()
    assert agent["name"] == "returns-agent"


async def test_seed_sample_data_failure_leaves_the_agent(
    fresh_client: httpx.AsyncClient, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Keep the committed agent when the seed fails."""

    async def fail_seed(*args: object, **kwargs: object) -> None:
        raise RuntimeError("seed failed")

    monkeypatch.setattr(SampleDataSeeder, "seed", fail_seed)
    with pytest.raises(RuntimeError, match="seed failed"):
        await fresh_client.post("/api/v1/ui/sample-data")
    monkeypatch.undo()

    data = load_sample_data()
    agents = (await fresh_client.get("/api/v1/agents")).json()
    assert [agent["name"] for agent in agents["items"]] == [data.agent.name]
    response = await fresh_client.post("/api/v1/ui/sample-data")
    assert response.status_code == 409
