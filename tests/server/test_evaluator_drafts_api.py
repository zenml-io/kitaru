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
"""Tests for the evaluator draft and version decision routes."""

import uuid
from collections.abc import AsyncGenerator

import httpx
import pytest

from kitaru.server.adapters.rest.dependencies import (
    authorize,
    get_evaluator_service,
)
from kitaru.server.api.app import create_app
from kitaru.server.api.config import APISettings
from kitaru.server.application.models.auth import AuthContext
from kitaru.server.application.services.plugin_service import PluginService
from kitaru.server.domain.account import Account
from kitaru.server.domain.plugin import PluginKind
from kitaru_test_support import (
    OPEN_EVALUATOR_SPEC_JSON,
    FakeAgentRepository,
    FakeBlobRepository,
    FakePluginRepository,
    override_idempotency,
)

ACCOUNT = Account(id=uuid.uuid4(), name="ann")


@pytest.fixture
def blob_repository() -> FakeBlobRepository:
    """Provide a fake blob repository."""
    return FakeBlobRepository()


@pytest.fixture
def agent_repository() -> FakeAgentRepository:
    """Provide the fake agent repository backing the app."""
    return FakeAgentRepository()


@pytest.fixture
def repository(
    blob_repository: FakeBlobRepository, agent_repository: FakeAgentRepository
) -> FakePluginRepository:
    """Provide the fake plugin repository backing the app."""
    return FakePluginRepository(
        blob_repository=blob_repository, agent_repository=agent_repository
    )


@pytest.fixture
async def client(
    repository: FakePluginRepository,
    blob_repository: FakeBlobRepository,
) -> AsyncGenerator[httpx.AsyncClient, None]:
    """Provide an HTTP client for the app with a fake-backed evaluator service."""
    app = create_app(
        APISettings(
            DB_HOST="localhost",
            SECRET_ENCRYPTION_KEY="test-encryption-key",
            JWT_SIGNING_KEY="test-signing-key-0123456789abcdef",
        )
    )
    service = PluginService(
        kind=PluginKind.EVALUATOR,
        repository=repository,
        blob_repository=blob_repository,
    )
    app.dependency_overrides[get_evaluator_service] = lambda: service
    app.dependency_overrides[authorize] = lambda: AuthContext(account=ACCOUNT)
    override_idempotency(app, ACCOUNT)
    transport = httpx.ASGITransport(app=app)
    async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
        yield client


VERSION_BODY = {
    "spec": OPEN_EVALUATOR_SPEC_JSON,
    "source": {
        "type": "package",
        "requirement": "judge==1.0.0",
        "entrypoint": "judge:run",
    },
}


async def _create_evaluator(client: httpx.AsyncClient) -> str:
    """Create an evaluator with one registered version and return its id."""
    created = (await client.post("/api/v1/evaluators", json={"name": "judge"})).json()
    response = await client.post(
        f"/api/v1/evaluators/{created['id']}/versions", json=VERSION_BODY
    )
    assert response.status_code == 201
    return created["id"]


async def test_create_draft(client: httpx.AsyncClient) -> None:
    """Create a writing draft and observe HTTP 201 and the evaluator pointers."""
    evaluator_id = await _create_evaluator(client)

    response = await client.post(
        f"/api/v1/evaluators/{evaluator_id}/drafts",
        json={"calibrated_from": 1, "display_version": "2.0.0-draft"},
    )

    assert response.status_code == 201
    body = response.json()
    assert (body["version"], body["state"], body["calibrated_from"]) == (
        2,
        "writing",
        1,
    )
    assert body["display_version"] == "2.0.0-draft"
    evaluator = (await client.get(f"/api/v1/evaluators/{evaluator_id}")).json()
    assert (evaluator["latest_version"], evaluator["current_version"]) == (2, 1)


async def test_create_draft_missing_base(client: httpx.AsyncClient) -> None:
    """Observe HTTP 404 for a draft from a version that does not exist."""
    evaluator_id = await _create_evaluator(client)

    response = await client.post(
        f"/api/v1/evaluators/{evaluator_id}/drafts", json={"calibrated_from": 5}
    )

    assert response.status_code == 404


async def test_create_draft_requires_base(client: httpx.AsyncClient) -> None:
    """Observe HTTP 422 for a draft without a base version."""
    evaluator_id = await _create_evaluator(client)

    response = await client.post(f"/api/v1/evaluators/{evaluator_id}/drafts", json={})

    assert response.status_code == 422


@pytest.mark.parametrize("field", ["source", "spec"])
async def test_update_version_rejects_null_code(
    client: httpx.AsyncClient, field: str
) -> None:
    """Observe HTTP 422 for a null source or spec, which cannot be cleared."""
    evaluator_id = await _create_evaluator(client)

    response = await client.patch(
        f"/api/v1/evaluators/{evaluator_id}/versions/1", json={field: None}
    )

    assert response.status_code == 422


async def test_update_accepted_version_code_conflicts(
    client: httpx.AsyncClient,
) -> None:
    """Observe HTTP 409 for a code change to a registered version."""
    evaluator_id = await _create_evaluator(client)

    response = await client.patch(
        f"/api/v1/evaluators/{evaluator_id}/versions/1",
        json={"spec": OPEN_EVALUATOR_SPEC_JSON},
    )

    assert response.status_code == 409


async def test_update_draft_spec(client: httpx.AsyncClient) -> None:
    """Replace a draft's spec in place and keep its number."""
    evaluator_id = await _create_evaluator(client)
    await client.post(
        f"/api/v1/evaluators/{evaluator_id}/drafts", json={"calibrated_from": 1}
    )

    response = await client.patch(
        f"/api/v1/evaluators/{evaluator_id}/versions/2",
        json={"spec": OPEN_EVALUATOR_SPEC_JSON, "description": "Changed"},
    )

    assert response.status_code == 200
    assert response.json()["version"] == 2
    assert response.json()["spec_origin"] == "declared"
    assert response.json()["description"] == "Changed"


async def test_lifecycle_actions(client: httpx.AsyncClient) -> None:
    """Mark ready, refuse an unrun accept or reject, discard, refuse the current."""
    evaluator_id = await _create_evaluator(client)
    base = f"/api/v1/evaluators/{evaluator_id}/versions"
    await client.post(
        f"/api/v1/evaluators/{evaluator_id}/drafts", json={"calibrated_from": 1}
    )

    response = await client.post(f"{base}/2/ready")
    assert response.status_code == 200
    assert response.json()["state"] == "draft"
    response = await client.post(f"{base}/2/accept")
    assert response.status_code == 409
    response = await client.post(f"{base}/2/reject")
    assert response.status_code == 409
    response = await client.post(f"{base}/2/discard")
    assert response.status_code == 200
    assert response.json()["state"] == "discarded"
    response = await client.post(f"{base}/2/accept", json={"rollback": True})
    assert response.status_code == 409
    response = await client.post(f"{base}/1/discard")
    assert response.status_code == 409
    response = await client.post(f"{base}/1/reject")
    assert response.status_code == 409
    response = await client.post(f"{base}/9/accept")
    assert response.status_code == 404


async def test_request_changes_sends_a_draft_back_to_writing(
    client: httpx.AsyncClient,
) -> None:
    """Store the request until the draft is ready again; refuse run versions."""
    evaluator_id = await _create_evaluator(client)
    base = f"/api/v1/evaluators/{evaluator_id}/versions"
    await client.post(
        f"/api/v1/evaluators/{evaluator_id}/drafts", json={"calibrated_from": 1}
    )
    await client.post(f"{base}/2/ready")

    response = await client.post(
        f"{base}/2/request-changes", json={"request": "Fail refunds without a policy"}
    )
    assert response.status_code == 200
    body = response.json()
    assert (body["state"], body["change_request"]) == (
        "writing",
        "Fail refunds without a policy",
    )
    response = await client.post(f"{base}/2/ready")
    assert (response.json()["state"], response.json()["change_request"]) == (
        "draft",
        None,
    )
    response = await client.post(f"{base}/2/request-changes", json={"request": ""})
    assert response.status_code == 422
    response = await client.post(f"{base}/1/request-changes", json={"request": "x"})
    assert response.status_code == 409


async def test_registered_version_reports_accepted(client: httpx.AsyncClient) -> None:
    """Report registered versions as accepted and current."""
    evaluator_id = await _create_evaluator(client)

    version = (await client.get(f"/api/v1/evaluators/{evaluator_id}/versions/1")).json()
    evaluator = (await client.get(f"/api/v1/evaluators/{evaluator_id}")).json()

    assert version["state"] == "accepted"
    assert evaluator["current_version"] == 1
