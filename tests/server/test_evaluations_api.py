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
"""Tests for the evaluation routes."""

import json
import uuid
from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager

import httpx
import pytest

from kitaru.api_models.v1.session import SessionStatus
from kitaru.server.adapters.auth.auth_service import AuthService
from kitaru.server.adapters.rest.dependencies import (
    authorize,
    authorize_with_task,
    get_auth_service,
    get_ephemeral_workers,
    get_evaluation_service,
    get_job_service,
    get_worker_service,
)
from kitaru.server.api.app import create_app
from kitaru.server.api.config import APISettings
from kitaru.server.application.events import EventDispatcher
from kitaru.server.application.models.auth import AuthContext
from kitaru.server.application.models.task import TaskPolicy
from kitaru.server.application.services.evaluation_service import EvaluationService
from kitaru.server.application.services.job_service import JobService
from kitaru.server.application.services.task_transitions import TaskTransitions
from kitaru.server.application.services.worker_service import WorkerService
from kitaru.server.domain.account import Account
from kitaru.server.domain.plugin import PackagePluginSource, PluginKind
from kitaru.server.domain.task import EvaluationTask
from kitaru.server.ephemeral_worker_settings import (
    EphemeralWorkerBackend,
    EphemeralWorkerSettings,
    ModalEphemeralWorkerSettings,
)
from kitaru_test_support import (
    FakeAgentRepository,
    FakeAgentVersionRepository,
    FakeCohortRepository,
    FakeCohortVersionRepository,
    FakeConnectionRepository,
    FakeEphemeralWorkers,
    FakeEvaluationRepository,
    FakeJobRepository,
    FakePluginRepository,
    FakeSessionRepository,
    FakeTaskRepository,
    FakeWorkerRepository,
    create_cohort,
    create_cohort_version,
    create_plugin,
    create_session,
    override_idempotency,
)

ACCOUNT = Account(id=uuid.uuid4(), name="ann")


@pytest.fixture
def session_repository() -> FakeSessionRepository:
    """Provide the fake session repository backing the app."""
    return FakeSessionRepository()


@pytest.fixture
def evaluation_repository() -> FakeEvaluationRepository:
    """Provide the fake evaluation repository backing the app."""
    return FakeEvaluationRepository()


@pytest.fixture
def plugin_repository() -> FakePluginRepository:
    """Provide the fake plugin repository backing the app."""
    return FakePluginRepository()


@pytest.fixture
def task_repository(session_repository: FakeSessionRepository) -> FakeTaskRepository:
    """Provide the fake task repository backing the app."""
    return FakeTaskRepository(sessions=session_repository)


@pytest.fixture
def cohort_repository() -> FakeCohortRepository:
    """Provide the fake cohort repository backing the app."""
    return FakeCohortRepository()


@pytest.fixture
def cohort_version_repository(
    cohort_repository: FakeCohortRepository,
    session_repository: FakeSessionRepository,
) -> FakeCohortVersionRepository:
    """Provide the fake cohort version repository backing the app."""
    return FakeCohortVersionRepository(
        cohorts=cohort_repository, sessions=session_repository
    )


@pytest.fixture
def ephemeral_workers() -> FakeEphemeralWorkers:
    """Provide a fake ephemeral worker backend recording starts."""
    return FakeEphemeralWorkers()


@asynccontextmanager
async def _client(
    evaluation_repository: FakeEvaluationRepository,
    session_repository: FakeSessionRepository,
    plugin_repository: FakePluginRepository,
    cohort_version_repository: FakeCohortVersionRepository,
    tasks: FakeTaskRepository,
    auth_service: AuthService,
    ephemeral_workers: FakeEphemeralWorkers | None = None,
) -> AsyncGenerator[httpx.AsyncClient, None]:
    """Provide an HTTP client with fake-backed evaluation and job services."""
    ephemeral_worker_settings = EphemeralWorkerSettings()
    if ephemeral_workers is not None:
        ephemeral_worker_settings = EphemeralWorkerSettings(
            backend=EphemeralWorkerBackend.MODAL,
            image="zenmldocker/kitaru-worker:1.0.0",
            modal=ModalEphemeralWorkerSettings(
                token_id="ak-test", token_secret="as-test"
            ),
        )
    app = create_app(
        APISettings(
            DB_HOST="localhost",
            SECRET_ENCRYPTION_KEY="test-encryption-key",
            JWT_SIGNING_KEY="test-signing-key-0123456789abcdef",
            SERVER_URL="https://kitaru.example.com",
            EPHEMERAL_WORKER=ephemeral_worker_settings,
        )
    )
    evaluation_service = EvaluationService(
        repository=evaluation_repository, session_repository=session_repository
    )
    agents = FakeAgentRepository()
    jobs = FakeJobRepository(tasks=tasks)
    transitions = TaskTransitions(
        task_repository=tasks, job_repository=jobs, dispatcher=EventDispatcher()
    )
    job_service = JobService(
        repository=jobs,
        task_repository=tasks,
        session_repository=session_repository,
        agent_version_repository=FakeAgentVersionRepository(agents),
        cohort_version_repository=cohort_version_repository,
        plugin_repository=plugin_repository,
        connection_repository=FakeConnectionRepository(),
        transitions=transitions,
        policy=TaskPolicy(),
    )
    workers = FakeWorkerRepository()
    app.dependency_overrides[get_evaluation_service] = lambda: evaluation_service
    app.dependency_overrides[get_job_service] = lambda: job_service
    app.dependency_overrides[get_worker_service] = lambda: WorkerService(
        repository=workers, liveness_timeout_seconds=60
    )
    app.dependency_overrides[get_auth_service] = lambda: auth_service
    app.dependency_overrides[get_ephemeral_workers] = lambda: ephemeral_workers
    app.dependency_overrides[authorize] = lambda: AuthContext(account=ACCOUNT)
    app.dependency_overrides[authorize_with_task] = lambda: AuthContext(account=ACCOUNT)
    override_idempotency(app, ACCOUNT)
    transport = httpx.ASGITransport(app=app)
    async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
        yield client


@pytest.fixture
async def client(
    evaluation_repository: FakeEvaluationRepository,
    session_repository: FakeSessionRepository,
    plugin_repository: FakePluginRepository,
    cohort_version_repository: FakeCohortVersionRepository,
    task_repository: FakeTaskRepository,
    auth_service: AuthService,
) -> AsyncGenerator[httpx.AsyncClient, None]:
    """Provide an HTTP client for the app without an ephemeral worker backend."""
    async with _client(
        evaluation_repository,
        session_repository,
        plugin_repository,
        cohort_version_repository,
        task_repository,
        auth_service,
    ) as client:
        yield client


@pytest.fixture
async def ephemeral_client(
    evaluation_repository: FakeEvaluationRepository,
    session_repository: FakeSessionRepository,
    plugin_repository: FakePluginRepository,
    cohort_version_repository: FakeCohortVersionRepository,
    task_repository: FakeTaskRepository,
    auth_service: AuthService,
    ephemeral_workers: FakeEphemeralWorkers,
) -> AsyncGenerator[httpx.AsyncClient, None]:
    """Provide an HTTP client for the app with a fake ephemeral worker backend."""
    async with _client(
        evaluation_repository,
        session_repository,
        plugin_repository,
        cohort_version_repository,
        task_repository,
        auth_service,
        ephemeral_workers,
    ) as client:
        yield client


async def _create_session(
    session_repository: FakeSessionRepository,
    status: SessionStatus = SessionStatus.COMPLETED,
) -> str:
    session = await create_session(
        session_repository, ACCOUNT.id, agent_id=uuid.uuid4(), status=status
    )
    return str(session.id)


async def test_list_evaluations(
    client: httpx.AsyncClient, session_repository: FakeSessionRepository
) -> None:
    """List evaluations newest-first with a session_id filter."""
    session_id = await _create_session(session_repository)
    other_session_id = await _create_session(session_repository)
    await client.post(
        f"/api/v1/sessions/{session_id}/evaluations",
        json={"evaluations": [{"name": "accuracy", "score": 0.9}]},
    )
    await client.post(
        f"/api/v1/sessions/{other_session_id}/evaluations",
        json={"evaluations": [{"name": "accuracy", "score": 0.5}]},
    )

    response = await client.get("/api/v1/evaluations")
    assert response.status_code == 200
    assert len(response.json()["items"]) == 2

    filter_expression = {"field": "session_id", "op": "eq", "value": session_id}
    response = await client.get(
        "/api/v1/evaluations", params={"filter": json.dumps(filter_expression)}
    )
    assert response.status_code == 200
    items = response.json()["items"]
    assert len(items) == 1
    assert items[0]["session_id"] == session_id


async def test_get_evaluation(
    client: httpx.AsyncClient, session_repository: FakeSessionRepository
) -> None:
    """Get an evaluation by id."""
    session_id = await _create_session(session_repository)
    created = (
        await client.post(
            f"/api/v1/sessions/{session_id}/evaluations",
            json={"evaluations": [{"name": "accuracy", "score": 0.9}]},
        )
    ).json()[0]
    response = await client.get(f"/api/v1/evaluations/{created['id']}")
    assert response.status_code == 200
    assert response.json() == created


async def test_get_evaluation_not_found(client: httpx.AsyncClient) -> None:
    """Observe HTTP 404 for a missing evaluation."""
    response = await client.get(f"/api/v1/evaluations/{uuid.uuid4()}")
    assert response.status_code == 404


async def test_create_evaluations(
    client: httpx.AsyncClient,
    session_repository: FakeSessionRepository,
    plugin_repository: FakePluginRepository,
) -> None:
    """Create a job holding one continue evaluator task per pair."""
    session_id = await _create_session(session_repository)
    plugin = await create_plugin(
        plugin_repository, ACCOUNT.id, PluginKind.EVALUATOR, name="scorer"
    )
    await plugin_repository.create_version(
        plugin.id,
        PackagePluginSource(requirement="kitaru-scorer==1.0.0", entrypoint="pkg:score"),
        display_version=None,
    )

    response = await client.post(
        "/api/v1/evaluations",
        json={
            "input_session_ids": [session_id],
            "evaluators": [{"evaluator": "scorer"}],
        },
    )
    assert response.status_code == 201
    body = response.json()
    assert body["status"] == "pending"


async def test_create_evaluations_rejects_an_incompatible_builtin_version(
    client: httpx.AsyncClient,
    session_repository: FakeSessionRepository,
    plugin_repository: FakePluginRepository,
) -> None:
    """Return the incompatibility as a client error, not a server failure."""
    session_id = await _create_session(session_repository)
    plugin = await create_plugin(
        plugin_repository, None, PluginKind.EVALUATOR, name="kitaru/tool-policy"
    )
    await plugin_repository.create_version(
        plugin.id,
        PackagePluginSource(
            requirement="kitaru-evaluator==0.1.2",
            entrypoint="kitaru_evaluator.deterministic:tool_policy",
        ),
        display_version=None,
    )
    await plugin_repository.create_version(
        plugin.id,
        PackagePluginSource(
            requirement="kitaru-evaluator==0.3.1",
            entrypoint="kitaru_evaluator.deterministic:tool_policy",
        ),
        display_version=None,
    )

    response = await client.post(
        "/api/v1/evaluations",
        json={
            "input_session_ids": [session_id],
            "evaluators": [{"evaluator": "kitaru/tool-policy", "version": 1}],
        },
    )
    assert response.status_code == 422
    detail = response.json()["detail"]
    assert "kitaru/tool-policy@1" in detail
    assert "kitaru-evaluator 0.1.2" in detail
    assert "kitaru/tool-policy@latest" in detail
    assert "(currently @2)" in detail


async def test_create_evaluations_starts_an_ephemeral_worker(
    ephemeral_client: httpx.AsyncClient,
    session_repository: FakeSessionRepository,
    plugin_repository: FakePluginRepository,
    ephemeral_workers: FakeEphemeralWorkers,
) -> None:
    """Start a worker pinned to the evaluation job after the response."""
    session_id = await _create_session(session_repository)
    plugin = await create_plugin(
        plugin_repository, ACCOUNT.id, PluginKind.EVALUATOR, name="scorer"
    )
    await plugin_repository.create_version(
        plugin.id,
        PackagePluginSource(requirement="kitaru-scorer==1.0.0", entrypoint="pkg:score"),
        display_version=None,
    )

    response = await ephemeral_client.post(
        "/api/v1/evaluations",
        json={
            "input_session_ids": [session_id],
            "evaluators": [{"evaluator": "scorer"}],
        },
    )
    assert response.status_code == 201

    [spec] = ephemeral_workers.starts
    assert spec.job_id == uuid.UUID(response.json()["id"])
    assert spec.env == {}


async def _create_scorer(
    plugin_repository: FakePluginRepository, name: str = "scorer"
) -> None:
    plugin = await create_plugin(
        plugin_repository, ACCOUNT.id, PluginKind.EVALUATOR, name=name
    )
    await plugin_repository.create_version(
        plugin.id,
        PackagePluginSource(requirement="kitaru-scorer==1.0.0", entrypoint="pkg:score"),
        display_version=None,
    )


async def _create_cohort_version(
    session_repository: FakeSessionRepository,
    cohort_repository: FakeCohortRepository,
    cohort_version_repository: FakeCohortVersionRepository,
    session_count: int,
    status: SessionStatus = SessionStatus.COMPLETED,
) -> str:
    agent_id = uuid.uuid4()
    sessions = [
        await create_session(
            session_repository, ACCOUNT.id, agent_id=agent_id, status=status
        )
        for _ in range(session_count)
    ]
    cohort = await create_cohort(cohort_repository, ACCOUNT.id, agent_id)
    version = await create_cohort_version(
        cohort_version_repository,
        ACCOUNT.id,
        cohort.id,
        [session.id for session in sessions],
    )
    return str(version.id)


async def test_create_evaluations_for_a_cohort_version(
    client: httpx.AsyncClient,
    session_repository: FakeSessionRepository,
    plugin_repository: FakePluginRepository,
    cohort_repository: FakeCohortRepository,
    cohort_version_repository: FakeCohortVersionRepository,
    task_repository: FakeTaskRepository,
) -> None:
    """Create a job holding one evaluator task per session of a cohort version."""
    cohort_version_id = await _create_cohort_version(
        session_repository, cohort_repository, cohort_version_repository, 2
    )
    await _create_scorer(plugin_repository)

    response = await client.post(
        "/api/v1/evaluations",
        json={
            "cohort_version_id": cohort_version_id,
            "evaluators": [{"evaluator": "scorer"}],
        },
    )
    assert response.status_code == 201

    tasks = await task_repository.list_by_job(uuid.UUID(response.json()["id"]))
    assert all(isinstance(task, EvaluationTask) for task in tasks)
    assert [
        task.input_session_id for task in tasks if isinstance(task, EvaluationTask)
    ] == await cohort_version_repository.list_session_ids(uuid.UUID(cohort_version_id))


async def test_create_evaluations_rejects_a_cohort_version_over_the_pair_cap(
    client: httpx.AsyncClient,
    session_repository: FakeSessionRepository,
    plugin_repository: FakePluginRepository,
    cohort_repository: FakeCohortRepository,
    cohort_version_repository: FakeCohortVersionRepository,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Observe HTTP 422, before any member session is read, over the pair cap."""
    pair_limit = TaskPolicy().evaluation_pair_limit
    cohort_version_id = await _create_cohort_version(
        session_repository,
        cohort_repository,
        cohort_version_repository,
        pair_limit // 2 + 1,
    )
    await _create_scorer(plugin_repository)
    await _create_scorer(plugin_repository, name="grader")

    async def fail_on_read(cohort_version_id: uuid.UUID) -> list[uuid.UUID]:
        raise AssertionError("member sessions were read before the cap check")

    monkeypatch.setattr(cohort_version_repository, "list_session_ids", fail_on_read)

    response = await client.post(
        "/api/v1/evaluations",
        json={
            "cohort_version_id": cohort_version_id,
            "evaluators": [{"evaluator": "scorer"}, {"evaluator": "grader"}],
        },
    )
    assert response.status_code == 422


async def test_create_evaluations_rejects_an_in_progress_cohort_session(
    client: httpx.AsyncClient,
    session_repository: FakeSessionRepository,
    plugin_repository: FakePluginRepository,
    cohort_repository: FakeCohortRepository,
    cohort_version_repository: FakeCohortVersionRepository,
) -> None:
    """Observe HTTP 409 for a cohort version holding an in-progress session."""
    cohort_version_id = await _create_cohort_version(
        session_repository,
        cohort_repository,
        cohort_version_repository,
        1,
        status=SessionStatus.IN_PROGRESS,
    )
    await _create_scorer(plugin_repository)

    response = await client.post(
        "/api/v1/evaluations",
        json={
            "cohort_version_id": cohort_version_id,
            "evaluators": [{"evaluator": "scorer"}],
        },
    )
    assert response.status_code == 409


async def test_create_evaluations_rejects_an_empty_cohort_version(
    client: httpx.AsyncClient,
    session_repository: FakeSessionRepository,
    plugin_repository: FakePluginRepository,
    cohort_repository: FakeCohortRepository,
    cohort_version_repository: FakeCohortVersionRepository,
) -> None:
    """Observe HTTP 422 for a cohort version without sessions."""
    cohort_version_id = await _create_cohort_version(
        session_repository, cohort_repository, cohort_version_repository, 0
    )
    await _create_scorer(plugin_repository)

    response = await client.post(
        "/api/v1/evaluations",
        json={
            "cohort_version_id": cohort_version_id,
            "evaluators": [{"evaluator": "scorer"}],
        },
    )
    assert response.status_code == 422


async def test_create_evaluations_not_found_for_unknown_cohort_version(
    client: httpx.AsyncClient,
    plugin_repository: FakePluginRepository,
) -> None:
    """Observe HTTP 404 for an unknown cohort version."""
    await _create_scorer(plugin_repository)

    response = await client.post(
        "/api/v1/evaluations",
        json={
            "cohort_version_id": str(uuid.uuid4()),
            "evaluators": [{"evaluator": "scorer"}],
        },
    )
    assert response.status_code == 404


@pytest.mark.parametrize(
    "sources",
    [
        {},
        {
            "input_session_ids": [str(uuid.uuid4())],
            "cohort_version_id": str(uuid.uuid4()),
        },
    ],
)
async def test_create_evaluations_requires_exactly_one_session_source(
    client: httpx.AsyncClient, sources: dict[str, object]
) -> None:
    """Observe HTTP 422 unless exactly one session source is given."""
    response = await client.post(
        "/api/v1/evaluations",
        json={**sources, "evaluators": [{"evaluator": "scorer"}]},
    )
    assert response.status_code == 422


async def test_create_evaluations_rejects_an_unknown_session(
    client: httpx.AsyncClient,
    plugin_repository: FakePluginRepository,
) -> None:
    """Observe HTTP 422 for an unknown input session."""
    plugin = await create_plugin(
        plugin_repository, ACCOUNT.id, PluginKind.EVALUATOR, name="scorer"
    )
    await plugin_repository.create_version(
        plugin.id,
        PackagePluginSource(requirement="kitaru-scorer==1.0.0", entrypoint="pkg:score"),
        display_version=None,
    )

    missing_session_id = uuid.uuid4()
    response = await client.post(
        "/api/v1/evaluations",
        json={
            "input_session_ids": [str(missing_session_id)],
            "evaluators": [{"evaluator": "scorer"}],
        },
    )
    assert response.status_code == 422
    assert response.json() == {
        "detail": f"Session {missing_session_id} was not found",
        "code": "session_not_found",
        "details": {"resource": "session", "id": str(missing_session_id)},
    }


async def test_create_evaluations_rejects_an_in_progress_session(
    client: httpx.AsyncClient,
    session_repository: FakeSessionRepository,
    plugin_repository: FakePluginRepository,
) -> None:
    """Observe HTTP 409 for an in-progress input session."""
    session_id = await _create_session(
        session_repository, status=SessionStatus.IN_PROGRESS
    )
    plugin = await create_plugin(
        plugin_repository, ACCOUNT.id, PluginKind.EVALUATOR, name="scorer"
    )
    await plugin_repository.create_version(
        plugin.id,
        PackagePluginSource(requirement="kitaru-scorer==1.0.0", entrypoint="pkg:score"),
        display_version=None,
    )

    response = await client.post(
        "/api/v1/evaluations",
        json={
            "input_session_ids": [session_id],
            "evaluators": [{"evaluator": "scorer"}],
        },
    )
    assert response.status_code == 409


async def test_create_evaluations_not_found_for_unknown_evaluator(
    client: httpx.AsyncClient, session_repository: FakeSessionRepository
) -> None:
    """Observe HTTP 404 for an unknown evaluator name."""
    session_id = await _create_session(session_repository)
    response = await client.post(
        "/api/v1/evaluations",
        json={
            "input_session_ids": [session_id],
            "evaluators": [{"evaluator": "does-not-exist"}],
        },
    )
    assert response.status_code == 404
