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
"""Round-trip tests for the insights SDK resource."""

import uuid
from collections.abc import AsyncGenerator
from typing import Any

import pytest

from conftest import asgi_api_client
from kitaru.api_models.v1.agent import AgentCreateRequest
from kitaru.api_models.v1.filter import FilterCondition, FilterOp, NotFilter
from kitaru.api_models.v1.insight import (
    InsightFinding,
    InsightInput,
    InsightListParams,
    InsightResponse,
    InsightUpdateRequest,
    TextArtifact,
)
from kitaru.client.api_client import KitaruAPIClient
from kitaru.client.exceptions import NotFoundError
from kitaru.server.adapters.rest.dependencies import (
    authorize,
    get_agent_service,
    get_insight_service,
)
from kitaru.server.api.app import create_app
from kitaru.server.api.config import APISettings
from kitaru.server.application.models.auth import AuthContext
from kitaru.server.application.services.agent_service import AgentService
from kitaru.server.application.services.insight_service import InsightService
from kitaru.server.domain.account import Account
from kitaru_test_support import (
    FakeAgentRepository,
    FakeExperimentRepository,
    FakeExperimentRunRepository,
    FakeInsightRepository,
    override_idempotency,
)

ACCOUNT = Account(id=uuid.uuid4(), name="ann")


@pytest.fixture
async def api_client() -> AsyncGenerator[KitaruAPIClient, None]:
    """Provide an API client routed to the app with a fake-backed insight service."""
    app = create_app(
        APISettings(
            DB_HOST="localhost",
            SECRET_ENCRYPTION_KEY="test-encryption-key",
            JWT_SIGNING_KEY="test-signing-key-0123456789abcdef",
        )
    )
    agent_repository = FakeAgentRepository()
    experiment_repository = FakeExperimentRepository()
    experiment_run_repository = FakeExperimentRunRepository()
    insight_repository = FakeInsightRepository(
        experiment_run_repository=experiment_run_repository
    )
    app.dependency_overrides[get_agent_service] = lambda: AgentService(
        repository=agent_repository
    )
    app.dependency_overrides[get_insight_service] = lambda: InsightService(
        repository=insight_repository,
        agent_repository=agent_repository,
        experiment_run_repository=experiment_run_repository,
        experiment_repository=experiment_repository,
    )
    app.dependency_overrides[authorize] = lambda: AuthContext(account=ACCOUNT)
    override_idempotency(app, ACCOUNT)
    async with asgi_api_client(app) as client:
        yield client


async def _make_agent(api_client: KitaruAPIClient) -> uuid.UUID:
    """Create an agent through the SDK."""
    agent = await api_client.agents.create(
        AgentCreateRequest(name=f"assistant-{uuid.uuid4().hex[:8]}")
    )
    return agent.id


def _insight_input(
    name: str = "insight", title: str = "insight", summary: str | None = None
) -> InsightInput:
    """Build a minimal structured insight input."""
    return InsightInput(
        name=name,
        title=title,
        summary=summary,
        findings=[
            InsightFinding(
                id="f1",
                title=title,
                artifacts=[TextArtifact(content="root cause")],
            )
        ],
    )


async def test_create(api_client: KitaruAPIClient) -> None:
    """Create a batch of insights through the SDK."""
    agent_id = await _make_agent(api_client)
    insights = await api_client.insights.create(
        agent_id,
        [
            _insight_input(title="first", summary="rationale"),
            _insight_input(title="second"),
        ],
    )
    assert [insight.title for insight in insights] == ["first", "second"]
    assert isinstance(insights[0], InsightResponse)
    assert insights[0].owner_id == ACCOUNT.id
    assert insights[0].agent_id == agent_id
    assert insights[0].summary == "rationale"
    assert insights[0].status == "new"
    assert insights[1].summary is None


async def test_create_missing_agent(api_client: KitaruAPIClient) -> None:
    """Surface HTTP 404 as a typed error."""
    with pytest.raises(NotFoundError):
        await api_client.insights.create(uuid.uuid4(), [_insight_input()])


async def test_get(api_client: KitaruAPIClient) -> None:
    """Get an insight by id through the SDK."""
    agent_id = await _make_agent(api_client)
    created = (await api_client.insights.create(agent_id, [_insight_input()]))[0]
    loaded = await api_client.insights.get(created.id)
    assert loaded == created


async def test_get_not_found(api_client: KitaruAPIClient) -> None:
    """Surface HTTP 404 as a typed error."""
    with pytest.raises(NotFoundError):
        await api_client.insights.get(uuid.uuid4())


async def test_list_and_iter(api_client: KitaruAPIClient) -> None:
    """List and iterate insights through the SDK."""
    agent_id = await _make_agent(api_client)
    await api_client.insights.create(
        agent_id,
        [_insight_input(title=title) for title in ["alpha", "beta", "gamma"]],
    )

    page = await api_client.insights.list(InsightListParams(size=2))
    assert len(page.items) == 2

    collected = [item.title async for item in api_client.insights.iter()]
    assert collected == ["gamma", "beta", "alpha"]


async def test_import_scope_excludes_manual_insights(
    api_client: KitaruAPIClient,
) -> None:
    """Round-trip import scope and its complement through the SDK."""
    agent_id = await _make_agent(api_client)
    created = (await api_client.insights.create(agent_id, [_insight_input()]))[0]
    condition = FilterCondition(
        field="import_id", op=FilterOp.EQ, value=str(uuid.uuid4())
    )
    page = await api_client.insights.list(InsightListParams(filter=condition))
    assert page.items == []
    page = await api_client.insights.list(
        InsightListParams(filter=NotFilter.model_validate({"not": condition}))
    )
    assert [item.id for item in page.items] == [created.id]


async def test_update(api_client: KitaruAPIClient) -> None:
    """Update an insight's title, summary, and status through the SDK."""
    agent_id = await _make_agent(api_client)
    created = (
        await api_client.insights.create(agent_id, [_insight_input(summary="old")])
    )[0]
    updated = await api_client.insights.update(
        created.id, InsightUpdateRequest(summary="new", status="reviewed")
    )
    assert updated.title == created.title
    assert updated.summary == "new"
    assert updated.status == "reviewed"

    updated = await api_client.insights.update(
        created.id, InsightUpdateRequest(title="renamed")
    )
    assert updated.title == "renamed"
    assert updated.summary == "new"
    assert updated.status == "reviewed"

    replaced = await api_client.insights.update(
        created.id,
        InsightUpdateRequest(
            name="insight-v2",
            title="Insight v2",
            summary=None,
            findings=[
                InsightFinding(
                    id="f2",
                    title="Revised finding",
                    artifacts=[TextArtifact(content="updated")],
                )
            ],
            metadata={"revision": 2},
        ),
    )
    assert replaced.id == created.id
    assert replaced.name == "insight-v2"
    assert replaced.title == "Insight v2"
    assert replaced.summary is None
    assert replaced.status == "reviewed"
    assert [finding.id for finding in replaced.findings] == ["f2"]
    assert replaced.metadata == {"revision": 2}


async def test_delete(api_client: KitaruAPIClient) -> None:
    """Delete an insight through the SDK."""
    agent_id = await _make_agent(api_client)
    created = (await api_client.insights.create(agent_id, [_insight_input()]))[0]
    await api_client.insights.delete(created.id)
    with pytest.raises(NotFoundError):
        await api_client.insights.get(created.id)


async def test_create_omits_unset_experiment_run_id_on_wire(
    api_client: KitaruAPIClient, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Omit experiment_run_id from the JSON body when None for older servers."""
    agent_id = await _make_agent(api_client)
    sent_bodies: list[dict[str, object]] = []
    original_request = api_client.request

    async def recording_request(method: str, path: str, **kwargs: Any) -> Any:
        if method == "POST" and path == "/api/v1/insights":
            body = kwargs.get("json")
            assert isinstance(body, dict)
            sent_bodies.append(body)
        return await original_request(method, path, **kwargs)

    monkeypatch.setattr(api_client, "request", recording_request)
    await api_client.insights.create(agent_id, [_insight_input()])

    assert len(sent_bodies) == 1
    assert "experiment_run_id" not in sent_bodies[0]
