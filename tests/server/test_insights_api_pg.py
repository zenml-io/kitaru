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
"""End-to-end insight tests against PostgreSQL."""

import json
import uuid
from collections.abc import AsyncGenerator
from dataclasses import dataclass

import httpx
import pytest
import pytest_asyncio
from fastapi import FastAPI
from sqlalchemy import text

from conftest import db_settings, drop_test_database, postgres_available
from kitaru.api_models.v1.insight import InsightFinding, TextArtifact
from kitaru.api_models.v1.job import JobKind
from kitaru.server.adapters.db.repositories.agent_version_repository import (
    SQLAgentVersionRepository,
)
from kitaru.server.adapters.db.repositories.blob_repository import SQLBlobRepository
from kitaru.server.adapters.db.repositories.cohort_repository import SQLCohortRepository
from kitaru.server.adapters.db.repositories.cohort_version_repository import (
    SQLCohortVersionRepository,
)
from kitaru.server.adapters.db.repositories.experiment_repository import (
    SQLExperimentRepository,
)
from kitaru.server.adapters.db.repositories.experiment_run_repository import (
    SQLExperimentRunRepository,
)
from kitaru.server.adapters.db.repositories.import_repository import SQLImportRepository
from kitaru.server.adapters.db.repositories.insight_repository import (
    SQLInsightRepository,
)
from kitaru.server.adapters.db.repositories.job_repository import SQLJobRepository
from kitaru.server.adapters.db.repositories.plugin_repository import (
    SQLPluginRepository,
)
from kitaru.server.adapters.db.repositories.task_repository import SQLTaskRepository
from kitaru.server.api.app import create_app
from kitaru.server.database.service import DatabaseService
from kitaru.server.domain.agent_version import AgentVersion
from kitaru.server.domain.blob import Blob, BlobStorageBackend
from kitaru.server.domain.cohort import Cohort
from kitaru.server.domain.cohort_version import CohortVersion
from kitaru.server.domain.experiment import Experiment
from kitaru.server.domain.experiment_run import ExperimentRun
from kitaru.server.domain.imports import Import
from kitaru.server.domain.insight import Insight
from kitaru.server.domain.job import Job
from kitaru.server.domain.plugin import Plugin, PluginKind, ScriptPluginSource
from kitaru.server.domain.replay_config import (
    PassthroughConfig,
    ReplayConfig,
    ToolPolicy,
)
from kitaru.server.domain.task import AnalysisTask

pytestmark = pytest.mark.asyncio(loop_scope="module")


@dataclass(frozen=True)
class ServerContext:
    """Running FastAPI app and HTTP client backed by one PostgreSQL database."""

    client: httpx.AsyncClient
    app: FastAPI


@pytest_asyncio.fixture(scope="module", loop_scope="module")
async def server() -> AsyncGenerator[ServerContext, None]:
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
                yield ServerContext(client=http_client, app=app)
    finally:
        await drop_test_database(settings)


@pytest.fixture
def client(server: ServerContext) -> httpx.AsyncClient:
    """Provide the shared HTTP client for the running app."""
    return server.client


def _unique(prefix: str) -> str:
    return f"{prefix}-{uuid.uuid4().hex[:10]}"


@pytest_asyncio.fixture(loop_scope="module")
async def agent_id(client: httpx.AsyncClient) -> str:
    """Provide the id of an agent to own insights."""
    created = (
        await client.post("/api/v1/agents", json={"name": _unique("assistant")})
    ).json()
    return created["id"]


async def _create_insights(
    client: httpx.AsyncClient, agent_id: str
) -> list[dict[str, object]]:
    """Store two structured insights on the given agent and return their responses."""
    response = await client.post(
        "/api/v1/insights",
        json={
            "agent_id": agent_id,
            "insights": [
                {
                    "name": "first",
                    "title": "first",
                    "findings": [
                        {
                            "id": "f1",
                            "title": "first",
                            "artifacts": [
                                {"type": "text", "content": "Latency regressed."}
                            ],
                        }
                    ],
                },
                {
                    "name": "second",
                    "title": "second",
                    "findings": [
                        {
                            "id": "f1",
                            "title": "second",
                            "artifacts": [
                                {"type": "text", "content": "Error rate dropped."}
                            ],
                        }
                    ],
                },
            ],
        },
    )
    assert response.status_code == 201
    return response.json()


async def test_batch_create_persists_across_requests(
    client: httpx.AsyncClient, agent_id: str
) -> None:
    """Prove the per-request commit through separate requests."""
    created = await _create_insights(client, agent_id)
    assert [item["title"] for item in created] == ["first", "second"]

    for item in created:
        response = await client.get(f"/api/v1/insights/{item['id']}")
        assert response.status_code == 200
        assert response.json() == item


async def test_list_by_agent_persists_across_requests(
    client: httpx.AsyncClient, agent_id: str
) -> None:
    """List insights scoped to their agent through a separate request."""
    created = await _create_insights(client, agent_id)

    filter_expression = {"field": "agent_id", "op": "eq", "value": agent_id}
    response = await client.get(
        "/api/v1/insights", params={"filter": json.dumps(filter_expression)}
    )
    assert response.status_code == 200
    body = response.json()
    assert body["next_cursor"] is None
    assert {item["id"] for item in body["items"]} == {item["id"] for item in created}


async def test_update_persists_across_requests(
    client: httpx.AsyncClient, agent_id: str
) -> None:
    """Persist title, summary, and status updates across requests."""
    created = await _create_insights(client, agent_id)

    response = await client.patch(
        f"/api/v1/insights/{created[0]['id']}",
        json={
            "title": "renamed",
            "summary": "updated rationale",
            "status": "reviewed",
        },
    )
    assert response.status_code == 200

    response = await client.get(f"/api/v1/insights/{created[0]['id']}")
    assert response.status_code == 200
    body = response.json()
    assert body["title"] == "renamed"
    assert body["summary"] == "updated rationale"
    assert body["status"] == "reviewed"
    assert body["updated"] > created[0]["updated"]


async def test_delete_persists_across_requests(
    client: httpx.AsyncClient, agent_id: str
) -> None:
    """Delete an insight and observe its absence in a separate request."""
    created = await _create_insights(client, agent_id)

    response = await client.delete(f"/api/v1/insights/{created[0]['id']}")
    assert response.status_code == 204

    response = await client.get(f"/api/v1/insights/{created[0]['id']}")
    assert response.status_code == 404


async def test_create_insights_missing_agent(client: httpx.AsyncClient) -> None:
    """Observe HTTP 404 when the agent does not exist."""
    response = await client.post(
        "/api/v1/insights",
        json={
            "agent_id": "00000000-0000-0000-0000-000000000000",
            "insights": [
                {
                    "name": "insight",
                    "title": "insight",
                    "findings": [
                        {
                            "id": "f1",
                            "title": "insight",
                            "artifacts": [{"type": "text", "content": "x"}],
                        }
                    ],
                }
            ],
        },
    )
    assert response.status_code == 404


async def test_get_insight_carries_analyzer_provenance_for_a_task_born_insight(
    server: ServerContext,
) -> None:
    """Carry the analyzer name and version for an insight produced by a task."""
    client = server.client
    agent = (
        await client.post("/api/v1/agents", json={"name": _unique("assistant")})
    ).json()

    async for session in server.app.state.database.get_async_session():
        owner_id = uuid.UUID(agent["owner_id"])
        code_blob, _ = await SQLBlobRepository(session).create(
            Blob(
                owner_id=owner_id,
                sha256=uuid.uuid4().hex * 2,
                size=4,
                media_type="text/x-python",
                stored_in=BlobStorageBackend.DATABASE,
            )
        )
        plugins = SQLPluginRepository(session)
        plugin = await plugins.create(
            Plugin(
                owner_id=owner_id,
                kind=PluginKind.ANALYZER,
                name=_unique("trends"),
            )
        )
        version = await plugins.create_version(
            plugin.id,
            ScriptPluginSource(blob_id=code_blob.id, entrypoint="analyze"),
            display_version=None,
        )
        import_ = await SQLImportRepository(session).create(
            Import(owner_id=owner_id, agent_id=uuid.UUID(agent["id"]), fetch_query={})
        )
        import_id = import_.id
        job = await SQLJobRepository(session).create(
            Job(owner_id=owner_id, kind=JobKind.IMPORT)
        )
        task = await SQLTaskRepository(session).create(
            AnalysisTask(
                job_id=job.id,
                agent_id=uuid.UUID(agent["id"]),
                import_id=import_id,
                plugin_version_id=version.id,
            )
        )
        stored = await SQLInsightRepository(session).create_many(
            [
                Insight(
                    owner_id=owner_id,
                    agent_id=uuid.UUID(agent["id"]),
                    name="insight",
                    title="insight",
                    findings=[
                        InsightFinding(
                            id="f1",
                            title="insight",
                            artifacts=[TextArtifact(content="Latency regressed.")],
                        )
                    ],
                    analyzer_version_id=version.id,
                    task_id=task.id,
                    import_id=import_id,
                    analyzer_params={"window_days": 7},
                )
            ]
        )
        await session.commit()

    response = await client.get(f"/api/v1/insights/{stored[0].id}")
    assert response.status_code == 200
    body = response.json()
    assert body["analyzer_version_id"] == str(version.id)
    assert body["task_id"] == str(task.id)
    assert body["analyzer_params"] == {"window_days": 7}
    assert body["import_id"] == str(import_id)
    # Job cleanup cascades to the analysis task, but leaves its insights.
    async for session in server.app.state.database.get_async_session():
        await SQLJobRepository(session).delete(job.id)
        await session.commit()
    async for session in server.app.state.database.get_async_session():
        retained = await SQLInsightRepository(session).get(stored[0].id)
        assert retained.task_id is None
        assert retained.import_id == import_id
    await _create_insights(client, agent["id"])
    response = await client.get(
        "/api/v1/insights",
        params={
            "filter": json.dumps(
                {"field": "import_id", "op": "eq", "value": str(import_id)}
            )
        },
    )
    assert response.status_code == 200
    assert [item["id"] for item in response.json()["items"]] == [str(stored[0].id)]
    async for session in server.app.state.database.get_async_session():
        await session.execute(
            text('DELETE FROM "import" WHERE id = :import_id'),
            {"import_id": import_id},
        )
        await session.commit()
    response = await client.get(f"/api/v1/insights/{stored[0].id}")
    assert response.status_code == 200
    assert response.json()["import_id"] is None
    assert response.json()["analyzer_params"] == {"window_days": 7}


async def test_experiment_run_insights_filter_and_cascade_delete(
    server: ServerContext,
) -> None:
    """Persist experiment_run_id, filter by experiment/run, and cascade on delete."""
    client = server.client
    agent = (
        await client.post("/api/v1/agents", json={"name": _unique("assistant")})
    ).json()
    agent_uuid = uuid.UUID(agent["id"])
    owner_id = uuid.UUID(agent["owner_id"])

    async for session in server.app.state.database.get_async_session():
        agent_version = await SQLAgentVersionRepository(session).create(
            AgentVersion(owner_id=owner_id, agent_id=agent_uuid, version=1)
        )
        cohort = await SQLCohortRepository(session).create(
            Cohort(owner_id=owner_id, agent_id=agent_uuid, name=_unique("baseline"))
        )
        cohort_version = await SQLCohortVersionRepository(session).create(
            CohortVersion(
                owner_id=owner_id,
                cohort_id=cohort.id,
                version=1,
                session_count=0,
            ),
            session_ids=[],
        )
        experiment_repo = SQLExperimentRepository(session)
        replay_config = await experiment_repo.create_replay_config(
            ReplayConfig(
                owner_id=owner_id,
                tool_policy=ToolPolicy(default=PassthroughConfig()),
                evaluators=[],
            )
        )
        experiment = await experiment_repo.create(
            Experiment(
                owner_id=owner_id,
                name=_unique("prompt-ab"),
                agent_id=agent_uuid,
                replay_config_id=replay_config.id,
            )
        )
        run = await SQLExperimentRunRepository(session).create(
            ExperimentRun(
                owner_id=owner_id,
                experiment_id=experiment.id,
                number=1,
                cohort_version_id=cohort_version.id,
                agent_version_id=agent_version.id,
            )
        )
        await session.commit()

    plain = await _create_insights(client, agent["id"])
    plain_ids = {item["id"] for item in plain}
    linked_resp = await client.post(
        "/api/v1/insights",
        json={
            "agent_id": agent["id"],
            "experiment_run_id": str(run.id),
            "insights": [
                {
                    "name": "run-1-summary",
                    "title": "Run #1 summary",
                    "findings": [
                        {
                            "id": "f1",
                            "title": "Pass rate jumped",
                            "artifacts": [
                                {"type": "text", "content": "+12pp on baseline."}
                            ],
                        }
                    ],
                }
            ],
        },
    )
    assert linked_resp.status_code == 201
    linked = linked_resp.json()[0]
    assert linked["experiment_run_id"] == str(run.id)

    by_run = await client.get(
        "/api/v1/insights",
        params={
            "filter": json.dumps(
                {
                    "field": "experiment_run_id",
                    "op": "in",
                    "value": [str(run.id), str(uuid.uuid4())],
                }
            )
        },
    )
    assert [item["id"] for item in by_run.json()["items"]] == [linked["id"]]

    by_experiment = await client.get(
        "/api/v1/insights",
        params={
            "filter": json.dumps(
                {
                    "field": "experiment_id",
                    "op": "eq",
                    "value": str(experiment.id),
                }
            )
        },
    )
    assert [item["id"] for item in by_experiment.json()["items"]] == [linked["id"]]

    agent_clause = {"field": "agent_id", "op": "eq", "value": agent["id"]}

    not_experiment = await client.get(
        "/api/v1/insights",
        params={
            "filter": json.dumps(
                {
                    "and": [
                        agent_clause,
                        {
                            "not": {
                                "field": "experiment_id",
                                "op": "eq",
                                "value": str(experiment.id),
                            }
                        },
                    ]
                }
            )
        },
    )
    assert {item["id"] for item in not_experiment.json()["items"]} == plain_ids

    non_experiment = await client.get(
        "/api/v1/insights",
        params={
            "filter": json.dumps(
                {
                    "and": [
                        agent_clause,
                        {"field": "experiment_run_id", "op": "is_null"},
                    ]
                }
            )
        },
    )
    assert {item["id"] for item in non_experiment.json()["items"]} == plain_ids

    only_experiment = await client.get(
        "/api/v1/insights",
        params={
            "filter": json.dumps(
                {
                    "and": [
                        agent_clause,
                        {"not": {"field": "experiment_run_id", "op": "is_null"}},
                    ]
                }
            )
        },
    )
    assert [item["id"] for item in only_experiment.json()["items"]] == [linked["id"]]

    deleted = await client.delete(f"/api/v1/experiment-runs/{run.id}")
    assert deleted.status_code == 204
    gone = await client.get(f"/api/v1/insights/{linked['id']}")
    assert gone.status_code == 404
