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
#  WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
#  See the License for the specific language governing permissions and
#  limitations under the License.
"""Tests for bounded UUID, name, and version lookup in the Python SDK."""

import uuid
from collections.abc import AsyncGenerator
from datetime import UTC, datetime
from unittest.mock import AsyncMock

import pytest

from conftest import asgi_api_client
from kitaru.api_models.v1.agent import AgentCreateRequest, AgentResponse
from kitaru.api_models.v1.agent_version import (
    AgentVersionCreateRequest,
    RunSpec,
)
from kitaru.api_models.v1.analyzer import (
    AnalyzerResponse,
    AnalyzerVersionResponse,
)
from kitaru.api_models.v1.base import Page
from kitaru.api_models.v1.cohort import CohortCreateRequest
from kitaru.api_models.v1.cohort_version import CohortVersionCreateRequest
from kitaru.api_models.v1.connection import ConnectionResponse
from kitaru.api_models.v1.evaluator import (
    EvaluatorResponse,
    EvaluatorVersionResponse,
)
from kitaru.api_models.v1.evaluator_spec import EvaluatorMethod, EvaluatorSpecOrigin
from kitaru.api_models.v1.experiment import ExperimentResponse
from kitaru.api_models.v1.importer import (
    ImporterResponse,
    ImporterVersionResponse,
)
from kitaru.api_models.v1.plugin import EvaluatorConfig, PackagePluginSource
from kitaru.api_models.v1.replay_config import PassthroughConfig, ToolPolicy
from kitaru.api_models.v1.session import SessionCreateRequest, SessionOrigin
from kitaru.client.api_client import KitaruAPIClient
from kitaru.client.exceptions import (
    AmbiguousReferenceError,
    InvalidReferenceError,
    NotFoundError,
    ReferenceNotFoundError,
)
from kitaru.client.references import parse_uuid, parse_version_reference
from kitaru.server.adapters.rest.dependencies import (
    authorize,
    authorize_with_task,
    get_agent_service,
    get_agent_version_service,
    get_cohort_service,
    get_cohort_version_service,
    get_session_service,
)
from kitaru.server.api.app import create_app
from kitaru.server.api.config import APISettings
from kitaru.server.application.models.auth import AuthContext
from kitaru.server.application.services.agent_service import AgentService
from kitaru.server.application.services.agent_version_service import (
    AgentVersionService,
)
from kitaru.server.application.services.cohort_service import CohortService
from kitaru.server.application.services.cohort_version_service import (
    CohortVersionService,
)
from kitaru.server.application.services.session_service import SessionService
from kitaru.server.domain.account import Account
from kitaru_test_support import (
    OPEN_EVALUATOR_SPEC,
    FakeAgentRepository,
    FakeAgentVersionRepository,
    FakeCohortRepository,
    FakeCohortVersionRepository,
    FakeImportRepository,
    FakeReplayRepository,
    FakeSessionRepository,
    FakeTaskRepository,
    build_payload_store,
    override_idempotency,
)

ACCOUNT = Account(id=uuid.uuid4(), name="ann")


@pytest.fixture
async def api_client() -> AsyncGenerator[KitaruAPIClient, None]:
    """Provide an API client routed to the app with fake-backed services."""
    app = create_app(
        APISettings(
            DB_HOST="localhost",
            SECRET_ENCRYPTION_KEY="test-encryption-key",
            JWT_SIGNING_KEY="test-signing-key-0123456789abcdef",
        )
    )
    agent_repo = FakeAgentRepository()
    agent_version_repo = FakeAgentVersionRepository(agent_repo)
    session_repo = FakeSessionRepository()
    cohort_repo = FakeCohortRepository()
    cohort_version_repo = FakeCohortVersionRepository(cohort_repo, session_repo)
    payload_store = build_payload_store().store

    app.dependency_overrides[get_agent_service] = lambda: AgentService(
        repository=agent_repo
    )
    app.dependency_overrides[get_agent_version_service] = lambda: AgentVersionService(
        repository=agent_version_repo
    )
    app.dependency_overrides[get_session_service] = lambda: SessionService(
        repository=session_repo,
        task_repository=FakeTaskRepository(),
        agent_version_repository=agent_version_repo,
        replay_repository=FakeReplayRepository(),
        import_repository=FakeImportRepository(),
        payload_store=payload_store,
    )
    app.dependency_overrides[get_cohort_service] = lambda: CohortService(
        repository=cohort_repo, agent_repository=agent_repo
    )
    app.dependency_overrides[get_cohort_version_service] = lambda: CohortVersionService(
        repository=cohort_version_repo,
        cohort_repository=cohort_repo,
        session_repository=session_repo,
    )
    app.dependency_overrides[authorize] = lambda: AuthContext(account=ACCOUNT)
    app.dependency_overrides[authorize_with_task] = lambda: AuthContext(account=ACCOUNT)
    override_idempotency(app, ACCOUNT)
    async with asgi_api_client(app) as client:
        yield client


def test_parse_uuid_handles_uuid_strings_and_names() -> None:
    """Accept canonical UUIDs and reject names or non-canonical UUID shapes."""
    item_id = uuid.uuid4()
    assert parse_uuid(item_id) == item_id
    assert parse_uuid(f" {item_id} ") == item_id
    assert parse_uuid(str(item_id).upper()) == item_id
    assert parse_uuid("assistant") is None
    assert parse_uuid("assistant@latest") is None
    assert parse_uuid("d41d8cd98f00b204e9800998ecf8427e") is None
    assert parse_uuid("aaaaaaaa-bbbbbbbbbbbbbbbbbbbbbbbb") is None
    assert parse_uuid(f"{{{item_id}}}") is None
    assert parse_uuid(f"urn:uuid:{item_id}") is None


async def test_resolve_treats_hex_hash_names_as_exact_names(
    api_client: KitaruAPIClient,
) -> None:
    """Resolve 32-hex agent names by name rather than parsing them as UUIDs."""
    hex_name = "d41d8cd98f00b204e9800998ecf8427e"
    created = await api_client.agents.create(AgentCreateRequest(name=hex_name))
    assert await api_client.agents.resolve(hex_name) == created


@pytest.mark.parametrize(
    ("reference", "expected"),
    [
        ("assistant@1", ("assistant", 1)),
        ("assistant@42", ("assistant", 42)),
        ("assistant@latest", ("assistant", "latest")),
        ("  kitaru/cost@latest  ", ("kitaru/cost", "latest")),
        ("org@team@2", ("org@team", 2)),
    ],
)
def test_parse_version_reference_valid(
    reference: str, expected: tuple[str, int | str]
) -> None:
    """Parse canonical version numbers and @latest references."""
    assert parse_version_reference(reference, "Agent") == expected


@pytest.mark.parametrize(
    ("reference", "fragment"),
    [
        ("assistant", "must be PARENT@VERSION"),
        ("assistant@", "must be PARENT@VERSION"),
        ("@1", "must be PARENT@VERSION"),
        ("   @latest", "must be PARENT@VERSION"),
        ("assistant@two", "positive integer or 'latest'"),
        ("assistant@0", "canonical positive integer"),
        ("assistant@01", "canonical positive integer"),
        ("assistant@-1", "canonical positive integer"),
    ],
)
def test_parse_version_reference_invalid(reference: str, fragment: str) -> None:
    """Reject missing, non-numeric, or non-canonical version references."""
    with pytest.raises(InvalidReferenceError, match=fragment):
        parse_version_reference(reference, "Agent")


async def test_agents_resolve_and_resolve_version_round_trip(
    api_client: KitaruAPIClient,
) -> None:
    """Resolve agents and agent versions by UUID, name, @N, and @latest."""
    agent = await api_client.agents.create(AgentCreateRequest(name="assistant"))
    v1 = await api_client.agents.create_version(
        agent.id, AgentVersionCreateRequest(run_spec=RunSpec(command="python v1.py"))
    )
    v2 = await api_client.agents.create_version(
        agent.id, AgentVersionCreateRequest(run_spec=RunSpec(command="python v2.py"))
    )
    v3 = await api_client.agents.create_version(
        agent.id, AgentVersionCreateRequest(run_spec=RunSpec(command="python v3.py"))
    )

    expected_agent = await api_client.agents.get(agent.id)
    assert await api_client.agents.resolve(agent.id) == expected_agent
    assert await api_client.agents.resolve(str(agent.id)) == expected_agent
    assert await api_client.agents.resolve("assistant") == expected_agent
    assert await api_client.agents.resolve("  assistant  ") == expected_agent

    assert await api_client.agents.resolve_version(v1.id) == v1
    assert await api_client.agents.resolve_version(str(v1.id)) == v1
    assert await api_client.agents.resolve_version("assistant@1") == v1
    assert await api_client.agents.resolve_version(f"{agent.id}@2") == v2
    assert await api_client.agents.resolve_version("assistant@latest") == v3

    # Deleting the highest version still resolves @latest to the highest surviving one.
    await api_client.agent_versions.delete(v3.id)
    assert await api_client.agents.resolve_version("assistant@latest") == v2

    with pytest.raises(ReferenceNotFoundError, match="has no version 3"):
        await api_client.agents.resolve_version("assistant@3")
    with pytest.raises(ReferenceNotFoundError, match="was not found"):
        await api_client.agents.resolve("ASSISTANT")
    with pytest.raises(InvalidReferenceError, match="cannot be blank"):
        await api_client.agents.resolve("   ")
    with pytest.raises(InvalidReferenceError, match="cannot be blank"):
        await api_client.agents.resolve_version("   ")


async def test_agents_resolve_version_latest_with_no_versions_raises_not_found(
    api_client: KitaruAPIClient,
) -> None:
    """Raise NotFoundError when resolving @latest on an agent with no versions."""
    await api_client.agents.create(AgentCreateRequest(name="empty-agent"))

    with pytest.raises(NotFoundError, match="has no versions"):
        await api_client.agents.resolve_version("empty-agent@latest")


async def test_cohorts_resolve_and_resolve_version_round_trip(
    api_client: KitaruAPIClient,
) -> None:
    """Resolve cohorts and cohort versions by UUID, name, @N, and @latest."""
    agent = await api_client.agents.create(AgentCreateRequest(name="assistant"))
    session = await api_client.sessions.create(
        SessionCreateRequest(
            agent_id=agent.id,
            origin=SessionOrigin.RECORDED,
            inputs={},
            outputs=None,
        )
    )
    cohort = await api_client.cohorts.create(
        CohortCreateRequest(name="smoke", agent_id=agent.id)
    )
    v1 = await api_client.cohorts.create_version(
        cohort.id, CohortVersionCreateRequest(add_session_ids=[session.id])
    )
    v2 = await api_client.cohorts.create_version(
        cohort.id, CohortVersionCreateRequest(baseline_id=v1.id, display_version="v2")
    )

    expected_cohort = await api_client.cohorts.get(cohort.id)
    assert await api_client.cohorts.resolve(cohort.id) == expected_cohort
    assert await api_client.cohorts.resolve(str(cohort.id)) == expected_cohort
    assert await api_client.cohorts.resolve("smoke") == expected_cohort

    assert await api_client.cohorts.resolve_version(v1.id) == v1
    assert await api_client.cohorts.resolve_version(str(v1.id)) == v1
    assert await api_client.cohorts.resolve_version("smoke@1") == v1
    assert await api_client.cohorts.resolve_version("smoke@latest") == v2

    await api_client.cohort_versions.delete(v2.id)
    assert await api_client.cohorts.resolve_version("smoke@latest") == v1


async def test_resolve_reports_ambiguous_names() -> None:
    """Raise AmbiguousReferenceError with conflicting ids when names collide."""
    client = KitaruAPIClient(base_url="http://test", api_key="k")
    now = datetime.now(UTC)
    first = AgentResponse(
        id=uuid.uuid4(),
        owner_id=uuid.uuid4(),
        created=now,
        updated=now,
        name="dup",
        description=None,
        latest_version=1,
    )
    second = first.model_copy(update={"id": uuid.uuid4()})
    client.agents.list = AsyncMock(
        return_value=Page(items=[first, second], next_cursor=None)
    )

    with pytest.raises(AmbiguousReferenceError, match="More than one agent") as exc:
        await client.agents.resolve("dup")

    assert exc.value.ids == (first.id, second.id)
    await client.close()


async def test_resolve_supports_experiments_connections_and_plugins() -> None:
    """Resolve experiments, connections, and plugin parents and versions."""
    client = KitaruAPIClient(base_url="http://test", api_key="k")
    now = datetime.now(UTC)
    owner_id = uuid.uuid4()
    source = PackagePluginSource(requirement="pkg==1.0.0", entrypoint="pkg:run")

    experiment = ExperimentResponse(
        id=uuid.uuid4(),
        owner_id=owner_id,
        created=now,
        updated=now,
        name="regression",
        description=None,
        agent_id=uuid.uuid4(),
        override=None,
        tool_policy=ToolPolicy(default=PassthroughConfig()),
        evaluators=[EvaluatorConfig(evaluator="accuracy", version=1)],
    )
    connection = ConnectionResponse(
        id=uuid.uuid4(),
        owner_id=owner_id,
        created=now,
        updated=now,
        name="langfuse-prod",
        provider="langfuse",
        env={},
        secret_id=uuid.uuid4(),
        secret_keys=["secret_key"],
        default=True,
    )
    evaluator = EvaluatorResponse(
        id=uuid.uuid4(),
        owner_id=owner_id,
        created=now,
        updated=now,
        name="quality",
        description=None,
        provider=None,
        logo_url=None,
        metadata={},
        connection_schema=None,
        latest_version=2,
        agent_id=None,
    )
    evaluator_version = EvaluatorVersionResponse(
        id=uuid.uuid4(),
        created=now,
        updated=now,
        evaluator_id=evaluator.id,
        version=2,
        display_version="v2",
        source=source,
        spec=OPEN_EVALUATOR_SPEC,
        spec_origin=EvaluatorSpecOrigin.DECLARED,
        method=EvaluatorMethod.DETERMINISTIC,
    )
    analyzer = AnalyzerResponse(
        id=uuid.uuid4(),
        owner_id=owner_id,
        created=now,
        updated=now,
        name="insights",
        description=None,
        provider=None,
        logo_url=None,
        metadata={},
        connection_schema=None,
        latest_version=1,
    )
    analyzer_version = AnalyzerVersionResponse(
        id=uuid.uuid4(),
        created=now,
        updated=now,
        analyzer_id=analyzer.id,
        version=1,
        display_version=None,
        source=source,
    )
    importer = ImporterResponse(
        id=uuid.uuid4(),
        owner_id=owner_id,
        created=now,
        updated=now,
        name="jsonl",
        description=None,
        provider=None,
        logo_url=None,
        metadata={},
        connection_schema=None,
        latest_version=0,
    )
    importer_version = ImporterVersionResponse(
        id=uuid.uuid4(),
        created=now,
        updated=now,
        importer_id=importer.id,
        version=1,
        display_version=None,
        source=source,
    )

    client.experiments.list = AsyncMock(
        return_value=Page(items=[experiment], next_cursor=None)
    )
    client.connections.list = AsyncMock(
        return_value=Page(items=[connection], next_cursor=None)
    )
    client.evaluators.list = AsyncMock(
        return_value=Page(items=[evaluator], next_cursor=None)
    )
    client.evaluators.get_version = AsyncMock(return_value=evaluator_version)
    client.analyzers.list = AsyncMock(
        return_value=Page(items=[analyzer], next_cursor=None)
    )
    client.analyzers.get_version = AsyncMock(return_value=analyzer_version)
    client.importers.list = AsyncMock(
        return_value=Page(items=[importer], next_cursor=None)
    )
    client.importers.get_version = AsyncMock(return_value=importer_version)

    assert await client.experiments.resolve("regression") == experiment
    assert await client.connections.resolve("langfuse-prod") == connection
    assert (
        await client.evaluators.resolve_version("quality@latest") == evaluator_version
    )
    client.evaluators.get_version.assert_awaited_once_with(evaluator.id, 2)
    assert await client.analyzers.resolve_version("insights@1") == analyzer_version
    client.analyzers.get_version.assert_awaited_once_with(analyzer.id, 1)

    with pytest.raises(NotFoundError, match="has no versions"):
        await client.importers.resolve_version("jsonl@latest")
    client.importers.get_version.assert_not_awaited()

    assert await client.importers.resolve_version("jsonl@1") == importer_version
    await client.close()
