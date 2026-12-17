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
"""Tests for the insight routes."""

import json
import uuid
from collections.abc import AsyncGenerator

import httpx
import pytest

from kitaru.api_models.v1.insight import (
    MAX_INSIGHT_BATCH_SIZE,
    InsightFinding,
    TextArtifact,
)
from kitaru.server.adapters.rest.dependencies import authorize, get_insight_service
from kitaru.server.api.app import create_app
from kitaru.server.api.config import APISettings
from kitaru.server.application.models.auth import AuthContext
from kitaru.server.application.services.insight_service import InsightService
from kitaru.server.domain.account import Account
from kitaru.server.domain.experiment import Experiment
from kitaru.server.domain.experiment_run import ExperimentRun
from kitaru.server.domain.insight import Insight
from kitaru.server.domain.plugin import Plugin, PluginKind, ScriptPluginSource
from kitaru_test_support import (
    FakeAgentRepository,
    FakeExperimentRepository,
    FakeExperimentRunRepository,
    FakeInsightRepository,
    FakePluginRepository,
    create_agent,
    override_idempotency,
)

ACCOUNT = Account(id=uuid.uuid4(), name="ann")


def _text_insight(
    title: str = "insight",
    name: str = "insight",
    *,
    summary: str | None = None,
    source_provider: str | None = None,
) -> dict[str, object]:
    """Build a structured insight input payload."""
    payload: dict[str, object] = {
        "name": name,
        "title": title,
        "findings": [
            {
                "id": "f1",
                "title": title,
                "artifacts": [
                    {"type": "text", "style": "body", "content": "Latency regressed."}
                ],
            }
        ],
    }
    if summary is not None:
        payload["summary"] = summary
    if source_provider is not None:
        payload["source_provider"] = source_provider
    return payload


@pytest.fixture
def agent_repository() -> FakeAgentRepository:
    """Provide the fake agent repository backing the app."""
    return FakeAgentRepository()


@pytest.fixture
def plugin_repository() -> FakePluginRepository:
    """Provide the fake plugin repository backing analyzer resolution."""
    return FakePluginRepository()


@pytest.fixture
def experiment_repository() -> FakeExperimentRepository:
    """Provide the fake experiment repository backing the app."""
    return FakeExperimentRepository()


@pytest.fixture
def experiment_run_repository() -> FakeExperimentRunRepository:
    """Provide the fake experiment run repository backing the app."""
    return FakeExperimentRunRepository()


@pytest.fixture
def insight_repository(
    plugin_repository: FakePluginRepository,
    experiment_run_repository: FakeExperimentRunRepository,
) -> FakeInsightRepository:
    """Provide the fake insight repository backing the app."""
    return FakeInsightRepository(
        plugin_repository=plugin_repository,
        experiment_run_repository=experiment_run_repository,
    )


@pytest.fixture
async def client(
    agent_repository: FakeAgentRepository,
    experiment_repository: FakeExperimentRepository,
    experiment_run_repository: FakeExperimentRunRepository,
    insight_repository: FakeInsightRepository,
) -> AsyncGenerator[httpx.AsyncClient, None]:
    """Provide an HTTP client for the app with fake-backed insight services."""
    app = create_app(
        APISettings(
            DB_HOST="localhost",
            SECRET_ENCRYPTION_KEY="test-encryption-key",
            JWT_SIGNING_KEY="test-signing-key-0123456789abcdef",
        )
    )
    insight_service = InsightService(
        repository=insight_repository,
        agent_repository=agent_repository,
        experiment_run_repository=experiment_run_repository,
        experiment_repository=experiment_repository,
    )
    app.dependency_overrides[get_insight_service] = lambda: insight_service
    app.dependency_overrides[authorize] = lambda: AuthContext(account=ACCOUNT)
    override_idempotency(app, ACCOUNT)
    transport = httpx.ASGITransport(app=app)
    async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
        yield client


@pytest.fixture
async def agent_id(agent_repository: FakeAgentRepository) -> str:
    """Provide the id of an agent to own insights."""
    agent = await create_agent(agent_repository, ACCOUNT.id)
    return str(agent.id)


async def test_create_insights(client: httpx.AsyncClient, agent_id: str) -> None:
    """Create a batch of insights and observe HTTP 201 with items in input order."""
    response = await client.post(
        "/api/v1/insights",
        json={
            "agent_id": agent_id,
            "insights": [_text_insight("first"), _text_insight("second")],
        },
    )
    assert response.status_code == 201
    body = response.json()
    assert [item["title"] for item in body] == ["first", "second"]
    for item in body:
        assert uuid.UUID(item["id"])
        assert item["owner_id"] == str(ACCOUNT.id)
        assert item["agent_id"] == agent_id
        assert item["status"] == "new"
        assert item["task_id"] is None
        assert len(item["findings"]) == 1
        assert item["created"] is not None
        assert item["updated"] is not None


async def test_create_insights_missing_agent(client: httpx.AsyncClient) -> None:
    """Observe HTTP 404 when the agent does not exist."""
    response = await client.post(
        "/api/v1/insights",
        json={"agent_id": str(uuid.uuid4()), "insights": [_text_insight()]},
    )
    assert response.status_code == 404


async def test_create_insights_empty_batch(
    client: httpx.AsyncClient, agent_id: str
) -> None:
    """Observe HTTP 422 for an empty insight batch."""
    response = await client.post(
        "/api/v1/insights", json={"agent_id": agent_id, "insights": []}
    )
    assert response.status_code == 422


async def test_create_insights_empty_title(
    client: httpx.AsyncClient, agent_id: str
) -> None:
    """Observe HTTP 422 for an insight with an empty title."""
    response = await client.post(
        "/api/v1/insights",
        json={
            "agent_id": agent_id,
            "insights": [_text_insight(title="")],
        },
    )
    assert response.status_code == 422


async def test_create_insights_empty_name(
    client: httpx.AsyncClient, agent_id: str
) -> None:
    """Observe HTTP 422 for an insight with an empty name."""
    response = await client.post(
        "/api/v1/insights",
        json={
            "agent_id": agent_id,
            "insights": [_text_insight(name="")],
        },
    )
    assert response.status_code == 422


async def test_create_insights_over_batch_limit(
    client: httpx.AsyncClient, agent_id: str
) -> None:
    """Observe HTTP 422 when the batch exceeds the maximum size."""
    insights = [
        _text_insight(f"insight-{i}") for i in range(MAX_INSIGHT_BATCH_SIZE + 1)
    ]
    response = await client.post(
        "/api/v1/insights", json={"agent_id": agent_id, "insights": insights}
    )
    assert response.status_code == 422


async def test_create_insights_duplicate_category_labels(
    client: httpx.AsyncClient, agent_id: str
) -> None:
    """Observe HTTP 422 when a categorical artifact repeats a category label."""
    response = await client.post(
        "/api/v1/insights",
        json={
            "agent_id": agent_id,
            "insights": [
                {
                    "name": "categories",
                    "title": "categories",
                    "findings": [
                        {
                            "id": "f1",
                            "title": "categories",
                            "artifacts": [
                                {
                                    "type": "categorical",
                                    "unit": "sessions",
                                    "values": [
                                        {"label": "a", "value": 1.0},
                                        {"label": "a", "value": 2.0},
                                    ],
                                }
                            ],
                        }
                    ],
                }
            ],
        },
    )
    assert response.status_code == 422


async def test_create_insights_non_contiguous_bins(
    client: httpx.AsyncClient, agent_id: str
) -> None:
    """Observe HTTP 422 when bins are not contiguous."""
    response = await client.post(
        "/api/v1/insights",
        json={
            "agent_id": agent_id,
            "insights": [
                {
                    "name": "latency",
                    "title": "latency",
                    "findings": [
                        {
                            "id": "f1",
                            "title": "latency",
                            "artifacts": [
                                {
                                    "type": "binned",
                                    "unit": "seconds",
                                    "bins": [
                                        {
                                            "lower_bound": None,
                                            "upper_bound": 1.0,
                                            "count": 3,
                                        },
                                        {
                                            "lower_bound": 2.0,
                                            "upper_bound": None,
                                            "count": 1,
                                        },
                                    ],
                                }
                            ],
                        }
                    ],
                }
            ],
        },
    )
    assert response.status_code == 422


async def test_get_insight(client: httpx.AsyncClient, agent_id: str) -> None:
    """Get an insight by id."""
    created = (
        await client.post(
            "/api/v1/insights",
            json={"agent_id": agent_id, "insights": [_text_insight()]},
        )
    ).json()[0]
    response = await client.get(f"/api/v1/insights/{created['id']}")
    assert response.status_code == 200
    body = response.json()
    assert body == created
    assert body["analyzer_version_id"] is None
    assert body["analyzer_params"] is None
    assert body["task_id"] is None
    assert body["import_id"] is None


async def test_get_insight_not_found(client: httpx.AsyncClient) -> None:
    """Observe HTTP 404 for a missing insight."""
    response = await client.get(f"/api/v1/insights/{uuid.uuid4()}")
    assert response.status_code == 404


async def test_get_insight_carries_analyzer_provenance_for_a_task_born_insight(
    client: httpx.AsyncClient,
    insight_repository: FakeInsightRepository,
    plugin_repository: FakePluginRepository,
    agent_id: str,
) -> None:
    """Carry the analyzer version, task id, and params for a task-born insight."""
    plugin = await plugin_repository.create(
        Plugin(owner_id=ACCOUNT.id, kind=PluginKind.ANALYZER, name="trends")
    )
    version = await plugin_repository.create_version(
        plugin.id,
        ScriptPluginSource(blob_id=uuid.uuid4(), entrypoint="analyze"),
        display_version=None,
    )
    task_id = uuid.uuid4()
    stored = await insight_repository.create_many(
        [
            Insight(
                owner_id=ACCOUNT.id,
                agent_id=uuid.UUID(agent_id),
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
                task_id=task_id,
                analyzer_params={"window_days": 7},
                import_id=uuid.uuid4(),
            )
        ]
    )

    response = await client.get(f"/api/v1/insights/{stored[0].id}")
    assert response.status_code == 200
    body = response.json()
    assert body["analyzer_version_id"] == str(version.id)
    assert body["task_id"] == str(task_id)
    assert body["analyzer_params"] == {"window_days": 7}
    assert body["import_id"] == str(stored[0].import_id)


async def test_list_insights_filters_by_agent_id(
    client: httpx.AsyncClient, agent_repository: FakeAgentRepository, agent_id: str
) -> None:
    """Filter insights scoped to one agent."""
    await client.post(
        "/api/v1/insights",
        json={"agent_id": agent_id, "insights": [_text_insight()]},
    )
    other_agent = await create_agent(agent_repository, ACCOUNT.id, name="other")
    await client.post(
        "/api/v1/insights",
        json={"agent_id": str(other_agent.id), "insights": [_text_insight()]},
    )

    filter_expression = {"field": "agent_id", "op": "eq", "value": agent_id}
    response = await client.get(
        "/api/v1/insights", params={"filter": json.dumps(filter_expression)}
    )
    body = response.json()
    assert len(body["items"]) == 1
    assert body["items"][0]["agent_id"] == agent_id


@pytest.mark.parametrize(
    "value, status",
    [
        pytest.param(str(uuid.uuid4()), 200, id="valid-import-id"),
        pytest.param("bad-id", 422, id="invalid-import-id"),
    ],
)
async def test_list_insights_validates_import_filter(
    client: httpx.AsyncClient, value: str, status: int
) -> None:
    """Accept an import scope and reject malformed import identifiers."""
    response = await client.get(
        "/api/v1/insights",
        params={
            "filter": json.dumps({"field": "import_id", "op": "eq", "value": value})
        },
    )
    assert response.status_code == status
    if status == 200:
        assert response.json()["items"] == []


async def test_list_insights_filters_by_name(
    client: httpx.AsyncClient, agent_id: str
) -> None:
    """Filter insights by exact name."""
    await client.post(
        "/api/v1/insights",
        json={"agent_id": agent_id, "insights": [_text_insight(name="first")]},
    )
    await client.post(
        "/api/v1/insights",
        json={"agent_id": agent_id, "insights": [_text_insight(name="second")]},
    )

    filter_expression = {"field": "name", "op": "eq", "value": "first"}
    response = await client.get(
        "/api/v1/insights", params={"filter": json.dumps(filter_expression)}
    )
    body = response.json()
    assert len(body["items"]) == 1
    assert body["items"][0]["name"] == "first"


async def test_list_insights_filters_by_status_and_source_provider(
    client: httpx.AsyncClient, agent_id: str
) -> None:
    """Filter insights by status and source_provider."""
    created = (
        await client.post(
            "/api/v1/insights",
            json={
                "agent_id": agent_id,
                "insights": [
                    _text_insight("first", name="first", source_provider="Langfuse"),
                    _text_insight("second", name="second", source_provider="LangSmith"),
                ],
            },
        )
    ).json()
    await client.patch(
        f"/api/v1/insights/{created[0]['id']}", json={"status": "reviewed"}
    )

    by_status = (
        await client.get(
            "/api/v1/insights",
            params={
                "filter": json.dumps(
                    {"field": "status", "op": "eq", "value": "reviewed"}
                )
            },
        )
    ).json()
    assert [item["id"] for item in by_status["items"]] == [created[0]["id"]]

    by_provider = (
        await client.get(
            "/api/v1/insights",
            params={
                "filter": json.dumps(
                    {"field": "source_provider", "op": "eq", "value": "LangSmith"}
                )
            },
        )
    ).json()
    assert [item["id"] for item in by_provider["items"]] == [created[1]["id"]]


async def test_list_insights_filters_by_name_and_title_contains(
    client: httpx.AsyncClient, agent_id: str
) -> None:
    """Support substring search on both insight name and title via REST filter."""
    created = (
        await client.post(
            "/api/v1/insights",
            json={
                "agent_id": agent_id,
                "insights": [
                    _text_insight("Refunded final-sale item", name="post-import-audit"),
                    _text_insight("Slow lookup tool", name="latency-report"),
                ],
            },
        )
    ).json()

    by_name = (
        await client.get(
            "/api/v1/insights",
            params={
                "filter": json.dumps(
                    {"field": "name", "op": "contains", "value": "import"}
                )
            },
        )
    ).json()
    assert [item["id"] for item in by_name["items"]] == [created[0]["id"]]

    by_title = (
        await client.get(
            "/api/v1/insights",
            params={
                "filter": json.dumps(
                    {"field": "title", "op": "contains", "value": "final-sale"}
                )
            },
        )
    ).json()
    assert [item["id"] for item in by_title["items"]] == [created[0]["id"]]

    by_either = (
        await client.get(
            "/api/v1/insights",
            params={
                "filter": json.dumps(
                    {
                        "or": [
                            {"field": "name", "op": "contains", "value": "latency"},
                            {"field": "title", "op": "contains", "value": "final-sale"},
                        ]
                    }
                )
            },
        )
    ).json()
    assert {item["id"] for item in by_either["items"]} == {
        created[0]["id"],
        created[1]["id"],
    }


async def test_list_insights_walks_pages(
    client: httpx.AsyncClient, agent_id: str
) -> None:
    """Walk every page of insights via next_cursor."""
    await client.post(
        "/api/v1/insights",
        json={
            "agent_id": agent_id,
            "insights": [_text_insight("a"), _text_insight("b"), _text_insight("c")],
        },
    )

    collected: list[str] = []
    cursor = None
    while True:
        params = {"size": 1}
        if cursor is not None:
            params["cursor"] = cursor
        response = await client.get("/api/v1/insights", params=params)
        body = response.json()
        collected.extend(item["id"] for item in body["items"])
        if body["next_cursor"] is None:
            break
        cursor = body["next_cursor"]

    assert len(collected) == 3
    assert len(set(collected)) == 3


async def test_update_insight_title_summary_and_status(
    client: httpx.AsyncClient, agent_id: str
) -> None:
    """Update an insight's title, summary, and status."""
    created = (
        await client.post(
            "/api/v1/insights",
            json={"agent_id": agent_id, "insights": [_text_insight()]},
        )
    ).json()[0]
    response = await client.patch(
        f"/api/v1/insights/{created['id']}",
        json={"title": "renamed", "summary": "new summary", "status": "reviewed"},
    )
    assert response.status_code == 200
    body = response.json()
    assert body["title"] == "renamed"
    assert body["summary"] == "new summary"
    assert body["status"] == "reviewed"


async def test_update_insight_clears_summary_with_explicit_null(
    client: httpx.AsyncClient, agent_id: str
) -> None:
    """Clear an insight's summary with an explicit null."""
    created = (
        await client.post(
            "/api/v1/insights",
            json={
                "agent_id": agent_id,
                "insights": [_text_insight(summary="old summary")],
            },
        )
    ).json()[0]
    assert created["summary"] == "old summary"

    response = await client.patch(
        f"/api/v1/insights/{created['id']}", json={"summary": None}
    )
    assert response.status_code == 200
    assert response.json()["summary"] is None


async def test_update_insight_omitted_summary_leaves_it_unchanged(
    client: httpx.AsyncClient, agent_id: str
) -> None:
    """Leave an insight's summary untouched when the field is omitted."""
    created = (
        await client.post(
            "/api/v1/insights",
            json={
                "agent_id": agent_id,
                "insights": [_text_insight(summary="old summary")],
            },
        )
    ).json()[0]

    response = await client.patch(
        f"/api/v1/insights/{created['id']}", json={"title": "renamed"}
    )
    assert response.status_code == 200
    body = response.json()
    assert body["title"] == "renamed"
    assert body["summary"] == "old summary"


async def test_update_insight_replaces_full_report_content(
    client: httpx.AsyncClient, agent_id: str
) -> None:
    """Replace full report content via PATCH while keeping the insight id."""
    created = (
        await client.post(
            "/api/v1/insights",
            json={
                "agent_id": agent_id,
                "insights": [
                    {
                        **_text_insight(
                            "original",
                            name="original",
                            summary="old summary",
                            source_provider="Langfuse",
                        ),
                        "highlight": {"finding_id": "f1", "artifact_index": 0},
                        "next_step": {"label": "Check", "prompt": "Check traces."},
                    }
                ],
            },
        )
    ).json()[0]

    response = await client.patch(
        f"/api/v1/insights/{created['id']}",
        json={
            "name": "updated-report",
            "title": "Updated report",
            "summary": None,
            "source_provider": None,
            "coverage": {"sessions_analyzed": 42, "caveats": ["sampled"]},
            "highlight": {"finding_id": "f2", "artifact_index": 0},
            "next_step": None,
            "findings": [
                {
                    "id": "f2",
                    "title": "Revised finding",
                    "artifacts": [{"type": "text", "content": "Updated details."}],
                }
            ],
            "suggested_questions": [{"label": "What changed?"}],
            "metadata": {"revision": 2},
        },
    )
    assert response.status_code == 200
    body = response.json()
    assert body["id"] == created["id"]
    assert body["status"] == "new"
    assert body["name"] == "updated-report"
    assert body["title"] == "Updated report"
    assert body["summary"] is None
    assert body["source_provider"] is None
    assert body["coverage"]["sessions_analyzed"] == 42
    assert body["highlight"] == {"finding_id": "f2", "artifact_index": 0}
    assert body["next_step"] is None
    assert [finding["id"] for finding in body["findings"]] == ["f2"]
    assert body["suggested_questions"] == [{"label": "What changed?", "prompt": None}]
    assert body["metadata"] == {"revision": 2}


async def test_update_insight_rejects_dangling_highlight_and_unknown_field(
    client: httpx.AsyncClient, agent_id: str
) -> None:
    """Observe HTTP 422 for an unknown field or dangling highlight pointer."""
    created = (
        await client.post(
            "/api/v1/insights",
            json={
                "agent_id": agent_id,
                "insights": [
                    {
                        **_text_insight(),
                        "highlight": {"finding_id": "f1", "artifact_index": 0},
                    }
                ],
            },
        )
    ).json()[0]

    unknown = await client.patch(
        f"/api/v1/insights/{created['id']}", json={"agent_id": agent_id}
    )
    assert unknown.status_code == 422

    dangling = await client.patch(
        f"/api/v1/insights/{created['id']}",
        json={
            "findings": [
                {
                    "id": "f2",
                    "title": "Different finding",
                    "artifacts": [{"type": "text", "content": "Different."}],
                }
            ]
        },
    )
    assert dangling.status_code == 422
    assert "Stored Highlight finding_id 'f1'" in dangling.json()["detail"]
    assert "Pass highlight (or null) alongside findings." in dangling.json()["detail"]

    long_summary = "x" * 400
    sparse = await client.patch(
        f"/api/v1/insights/{created['id']}", json={"summary": long_summary}
    )
    assert sparse.status_code == 200
    assert sparse.json()["summary"] == long_summary

    empty_title = await client.patch(
        f"/api/v1/insights/{created['id']}", json={"title": ""}
    )
    assert empty_title.status_code == 422


async def test_update_insight_not_found(client: httpx.AsyncClient) -> None:
    """Observe HTTP 404 for a missing insight."""
    response = await client.patch(
        f"/api/v1/insights/{uuid.uuid4()}", json={"title": "renamed"}
    )
    assert response.status_code == 404


async def test_delete_insight(client: httpx.AsyncClient, agent_id: str) -> None:
    """Delete an insight."""
    created = (
        await client.post(
            "/api/v1/insights",
            json={"agent_id": agent_id, "insights": [_text_insight()]},
        )
    ).json()[0]
    response = await client.delete(f"/api/v1/insights/{created['id']}")
    assert response.status_code == 204
    response = await client.get(f"/api/v1/insights/{created['id']}")
    assert response.status_code == 404


async def test_delete_insight_not_found(client: httpx.AsyncClient) -> None:
    """Observe HTTP 404 for a missing insight."""
    response = await client.delete(f"/api/v1/insights/{uuid.uuid4()}")
    assert response.status_code == 404


async def test_create_insights_is_idempotent(
    client: httpx.AsyncClient, agent_id: str
) -> None:
    """Replay a stored response for a repeated idempotency key and identical body."""
    headers = {"Idempotency-Key": "create-insights"}
    body = {"agent_id": agent_id, "insights": [_text_insight()]}

    first = await client.post("/api/v1/insights", json=body, headers=headers)
    assert first.status_code == 201
    assert "Idempotent-Replayed" not in first.headers

    second = await client.post("/api/v1/insights", json=body, headers=headers)
    assert second.status_code == 201
    assert second.headers["Idempotent-Replayed"] == "true"
    assert second.json() == first.json()

    listing = await client.get("/api/v1/insights")
    assert len(listing.json()["items"]) == 1


async def test_create_and_filter_insights_by_experiment_run(
    client: httpx.AsyncClient,
    agent_id: str,
    experiment_repository: FakeExperimentRepository,
    experiment_run_repository: FakeExperimentRunRepository,
) -> None:
    """Create run-linked insights and filter by run, experiment, and nullability."""
    experiment = await experiment_repository.create(
        Experiment(
            owner_id=ACCOUNT.id,
            name="prompt-ab",
            agent_id=uuid.UUID(agent_id),
            replay_config_id=uuid.uuid4(),
        )
    )
    run = await experiment_run_repository.create(
        ExperimentRun(
            owner_id=ACCOUNT.id,
            experiment_id=experiment.id,
            number=1,
            cohort_version_id=uuid.uuid4(),
            agent_version_id=uuid.uuid4(),
        )
    )

    plain = await client.post(
        "/api/v1/insights",
        json={"agent_id": agent_id, "insights": [_text_insight("plain", "plain")]},
    )
    assert plain.status_code == 201
    assert plain.json()[0]["experiment_run_id"] is None

    linked = await client.post(
        "/api/v1/insights",
        json={
            "agent_id": agent_id,
            "experiment_run_id": str(run.id),
            "insights": [_text_insight("run-report", "run-report")],
        },
    )
    assert linked.status_code == 201
    assert linked.json()[0]["experiment_run_id"] == str(run.id)

    by_run = await client.get(
        "/api/v1/insights",
        params={
            "filter": json.dumps(
                {"field": "experiment_run_id", "op": "eq", "value": str(run.id)}
            )
        },
    )
    assert [item["id"] for item in by_run.json()["items"]] == [linked.json()[0]["id"]]

    by_experiment = await client.get(
        "/api/v1/insights",
        params={
            "filter": json.dumps(
                {"field": "experiment_id", "op": "eq", "value": str(experiment.id)}
            )
        },
    )
    assert [item["id"] for item in by_experiment.json()["items"]] == [
        linked.json()[0]["id"]
    ]

    non_experiment = await client.get(
        "/api/v1/insights",
        params={"filter": json.dumps({"field": "experiment_run_id", "op": "is_null"})},
    )
    assert [item["id"] for item in non_experiment.json()["items"]] == [
        plain.json()[0]["id"]
    ]

    only_experiment = await client.get(
        "/api/v1/insights",
        params={
            "filter": json.dumps(
                {"not": {"field": "experiment_run_id", "op": "is_null"}}
            )
        },
    )
    assert [item["id"] for item in only_experiment.json()["items"]] == [
        linked.json()[0]["id"]
    ]


async def test_create_insights_experiment_run_errors(
    client: httpx.AsyncClient,
    agent_id: str,
    agent_repository: FakeAgentRepository,
    experiment_repository: FakeExperimentRepository,
    experiment_run_repository: FakeExperimentRunRepository,
) -> None:
    """Observe 404 for unknown experiment run and 422 for cross-agent mismatch."""
    missing = await client.post(
        "/api/v1/insights",
        json={
            "agent_id": agent_id,
            "experiment_run_id": str(uuid.uuid4()),
            "insights": [_text_insight()],
        },
    )
    assert missing.status_code == 404

    other_agent = await create_agent(agent_repository, ACCOUNT.id, name="other")
    other_experiment = await experiment_repository.create(
        Experiment(
            owner_id=ACCOUNT.id,
            name="other-exp",
            agent_id=other_agent.id,
            replay_config_id=uuid.uuid4(),
        )
    )
    other_run = await experiment_run_repository.create(
        ExperimentRun(
            owner_id=ACCOUNT.id,
            experiment_id=other_experiment.id,
            number=1,
            cohort_version_id=uuid.uuid4(),
            agent_version_id=uuid.uuid4(),
        )
    )
    mismatch = await client.post(
        "/api/v1/insights",
        json={
            "agent_id": agent_id,
            "experiment_run_id": str(other_run.id),
            "insights": [_text_insight()],
        },
    )
    assert mismatch.status_code == 422
