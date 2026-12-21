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
"""Round-trip tests for the evaluators SDK resource."""

import uuid
from collections.abc import AsyncGenerator

import pytest

from conftest import asgi_api_client
from kitaru.api_models.v1.agent import AgentCreateRequest
from kitaru.api_models.v1.evaluator import (
    EvaluatorCreateRequest,
    EvaluatorDraftCreateRequest,
    EvaluatorUpdateRequest,
    EvaluatorVersionCreateRequest,
    EvaluatorVersionUpdateRequest,
)
from kitaru.api_models.v1.plugin import PackagePluginSource
from kitaru.client.api_client import KitaruAPIClient
from kitaru.client.exceptions import APIError, NotFoundError
from kitaru.server.adapters.rest.dependencies import (
    authorize,
    get_agent_service,
    get_evaluator_service,
)
from kitaru.server.api.app import create_app
from kitaru.server.api.config import APISettings
from kitaru.server.application.models.auth import AuthContext
from kitaru.server.application.services.agent_service import AgentService
from kitaru.server.application.services.plugin_service import PluginService
from kitaru.server.domain.account import Account
from kitaru.server.domain.plugin import PluginKind
from kitaru_test_support import (
    OPEN_EVALUATOR_SPEC,
    FakeAgentRepository,
    FakeBlobRepository,
    FakePluginRepository,
    override_idempotency,
)

ACCOUNT = Account(id=uuid.uuid4(), name="ann")


@pytest.fixture
async def api_client() -> AsyncGenerator[KitaruAPIClient, None]:
    """Provide an API client routed to the app with a fake-backed service."""
    app = create_app(
        APISettings(
            DB_HOST="localhost",
            SECRET_ENCRYPTION_KEY="test-encryption-key",
            JWT_SIGNING_KEY="test-signing-key-0123456789abcdef",
        )
    )
    agent_repository = FakeAgentRepository()
    service = PluginService(
        kind=PluginKind.EVALUATOR,
        repository=FakePluginRepository(agent_repository=agent_repository),
        blob_repository=FakeBlobRepository(),
    )
    app.dependency_overrides[get_evaluator_service] = lambda: service
    app.dependency_overrides[get_agent_service] = lambda: AgentService(
        repository=agent_repository
    )
    app.dependency_overrides[authorize] = lambda: AuthContext(account=ACCOUNT)
    override_idempotency(app, ACCOUNT)
    async with asgi_api_client(app) as client:
        yield client


async def test_create(api_client: KitaruAPIClient) -> None:
    """Create an evaluator through the SDK."""
    evaluator = await api_client.evaluators.create(
        EvaluatorCreateRequest(name="accuracy", metadata={"a": 1})
    )
    assert evaluator.name == "accuracy"
    assert evaluator.metadata == {"a": 1}


async def test_create_scoped_to_agent(api_client: KitaruAPIClient) -> None:
    """Round-trip an evaluator's agent scoping through the SDK."""
    agent = await api_client.agents.create(AgentCreateRequest(name="assistant"))
    evaluator = await api_client.evaluators.create(
        EvaluatorCreateRequest(name="accuracy", agent_id=agent.id)
    )
    assert evaluator.agent_id == agent.id

    loaded = await api_client.evaluators.get(evaluator.id)
    assert loaded.agent_id == agent.id


async def test_create_duplicate_name(api_client: KitaruAPIClient) -> None:
    """Surface HTTP 409 as a typed error."""
    await api_client.evaluators.create(EvaluatorCreateRequest(name="accuracy"))
    with pytest.raises(APIError) as exc_info:
        await api_client.evaluators.create(EvaluatorCreateRequest(name="accuracy"))
    assert exc_info.value.status_code == 409


async def test_get(api_client: KitaruAPIClient) -> None:
    """Get an evaluator by id through the SDK."""
    created = await api_client.evaluators.create(
        EvaluatorCreateRequest(name="accuracy")
    )
    loaded = await api_client.evaluators.get(created.id)
    assert loaded == created


async def test_get_not_found(api_client: KitaruAPIClient) -> None:
    """Surface HTTP 404 as a typed error."""
    with pytest.raises(NotFoundError):
        await api_client.evaluators.get(uuid.uuid4())


async def test_list_and_iter(api_client: KitaruAPIClient) -> None:
    """List and iterate evaluators through the SDK."""
    for name in ["accuracy", "relevance"]:
        await api_client.evaluators.create(EvaluatorCreateRequest(name=name))

    page = await api_client.evaluators.list()
    assert [item.name for item in page.items] == ["relevance", "accuracy"]

    collected = [item.name async for item in api_client.evaluators.iter()]
    assert collected == ["relevance", "accuracy"]


async def test_update(api_client: KitaruAPIClient) -> None:
    """Update an evaluator through the SDK."""
    created = await api_client.evaluators.create(
        EvaluatorCreateRequest(name="accuracy")
    )
    updated = await api_client.evaluators.update(
        created.id, EvaluatorUpdateRequest(description="Scores accuracy")
    )
    assert updated.description == "Scores accuracy"


async def test_delete(api_client: KitaruAPIClient) -> None:
    """Delete an evaluator through the SDK."""
    created = await api_client.evaluators.create(
        EvaluatorCreateRequest(name="accuracy")
    )
    await api_client.evaluators.delete(created.id)
    with pytest.raises(NotFoundError):
        await api_client.evaluators.get(created.id)


async def test_create_and_get_version(api_client: KitaruAPIClient) -> None:
    """Create and get an evaluator version through the SDK."""
    created = await api_client.evaluators.create(
        EvaluatorCreateRequest(name="accuracy")
    )
    version = await api_client.evaluators.create_version(
        created.id,
        EvaluatorVersionCreateRequest(
            spec=OPEN_EVALUATOR_SPEC,
            source=PackagePluginSource(
                requirement="kitaru-scorer==1.0.0", entrypoint="pkg:score"
            ),
            display_version="v1",
        ),
    )
    assert version.version == 1
    assert version.evaluator_id == created.id

    loaded = await api_client.evaluators.get_version(created.id, version.version)
    assert loaded == version


async def test_list_and_iter_versions(api_client: KitaruAPIClient) -> None:
    """List and iterate an evaluator's versions through the SDK."""
    created = await api_client.evaluators.create(
        EvaluatorCreateRequest(name="accuracy")
    )
    request = EvaluatorVersionCreateRequest(
        spec=OPEN_EVALUATOR_SPEC,
        source=PackagePluginSource(
            requirement="kitaru-scorer==1.0.0", entrypoint="pkg:score"
        ),
    )
    await api_client.evaluators.create_version(created.id, request)
    await api_client.evaluators.create_version(created.id, request)

    page = await api_client.evaluators.list_versions(created.id)
    assert sorted(item.version for item in page.items) == [1, 2]

    collected = [
        item.version async for item in api_client.evaluators.iter_versions(created.id)
    ]
    assert sorted(collected) == [1, 2]


async def test_update_version(api_client: KitaruAPIClient) -> None:
    """Update an evaluator version's display version through the SDK."""
    created = await api_client.evaluators.create(
        EvaluatorCreateRequest(name="accuracy")
    )
    version = await api_client.evaluators.create_version(
        created.id,
        EvaluatorVersionCreateRequest(
            spec=OPEN_EVALUATOR_SPEC,
            source=PackagePluginSource(
                requirement="kitaru-scorer==1.0.0", entrypoint="pkg:score"
            ),
            display_version="v1",
        ),
    )
    updated = await api_client.evaluators.update_version(
        created.id,
        version.version,
        EvaluatorVersionUpdateRequest(display_version="v1.0.1"),
    )
    assert updated.display_version == "v1.0.1"


async def test_create_version_calibrated_from(api_client: KitaruAPIClient) -> None:
    """Send and read back the version a calibrated version was made from."""
    created = await api_client.evaluators.create(
        EvaluatorCreateRequest(name="accuracy")
    )
    request = EvaluatorVersionCreateRequest(
        spec=OPEN_EVALUATOR_SPEC,
        source=PackagePluginSource(
            requirement="kitaru-scorer==1.0.0", entrypoint="pkg:score"
        ),
    )
    await api_client.evaluators.create_version(created.id, request)
    calibrated = await api_client.evaluators.create_version(
        created.id, request.model_copy(update={"calibrated_from": 1})
    )
    assert calibrated.calibrated_from == 1
    loaded = await api_client.evaluators.get_version(created.id, 2)
    assert loaded.calibrated_from == 1

    with pytest.raises(APIError) as error:
        await api_client.evaluators.create_version(
            created.id, request.model_copy(update={"calibrated_from": 7})
        )
    assert error.value.status_code == 422


async def test_draft_round_trip(api_client: KitaruAPIClient) -> None:
    """Create, edit, and decide on a draft; @latest stays on the current version."""
    created = await api_client.evaluators.create(
        EvaluatorCreateRequest(name="accuracy")
    )
    source = PackagePluginSource(
        requirement="kitaru-scorer==1.0.0", entrypoint="pkg:score"
    )
    await api_client.evaluators.create_version(
        created.id,
        EvaluatorVersionCreateRequest(spec=OPEN_EVALUATOR_SPEC, source=source),
    )

    draft = await api_client.evaluators.create_draft(
        created.id, EvaluatorDraftCreateRequest(calibrated_from=1)
    )
    assert (draft.version, draft.state, draft.calibrated_from) == (2, "writing", 1)
    edited = await api_client.evaluators.update_version(
        created.id,
        2,
        EvaluatorVersionUpdateRequest(
            source=source.model_copy(update={"requirement": "kitaru-scorer==2.0.0"})
        ),
    )
    assert isinstance(edited.source, PackagePluginSource)
    assert edited.source.requirement == "kitaru-scorer==2.0.0"
    ready = await api_client.evaluators.mark_version_ready(created.id, 2)
    assert ready.state == "draft"

    latest = await api_client.evaluators.resolve_version("accuracy@latest")
    assert latest.version == 1

    with pytest.raises(APIError) as error:
        await api_client.evaluators.accept_version(created.id, 2)
    assert error.value.status_code == 409
    with pytest.raises(APIError) as error:
        await api_client.evaluators.reject_version(created.id, 2)
    assert error.value.status_code == 409
    discarded = await api_client.evaluators.discard_version(created.id, 2)
    assert discarded.state == "discarded"

    accepted = await api_client.evaluators.accept_version(created.id, 1)
    assert accepted.state == "accepted"

    await api_client.evaluators.create_version(
        created.id,
        EvaluatorVersionCreateRequest(spec=OPEN_EVALUATOR_SPEC, source=source),
    )
    with pytest.raises(APIError) as error:
        await api_client.evaluators.accept_version(created.id, 1)
    assert error.value.status_code == 409
    assert "rollback=true" in str(error.value)
    rolled_back = await api_client.evaluators.accept_version(
        created.id, 1, rollback=True
    )
    assert rolled_back.state == "accepted"
    assert (await api_client.evaluators.get(created.id)).current_version == 1
