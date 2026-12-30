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
"""Tests for the analysis route."""

import uuid
from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager
from datetime import UTC, datetime, timedelta

import httpx
import pytest

from kitaru.api_models.v1.session import SessionOrigin, SessionStatus
from kitaru.api_models.v1.task import TaskStatus
from kitaru.server.adapters.auth.auth_service import AuthService
from kitaru.server.adapters.rest.dependencies import (
    authorize,
    get_auth_service,
    get_ephemeral_workers,
    get_job_service,
    get_worker_service,
)
from kitaru.server.api.app import create_app
from kitaru.server.api.config import APISettings
from kitaru.server.application.models.auth import AuthContext
from kitaru.server.application.models.task import TaskPolicy
from kitaru.server.application.services.worker_service import WorkerService
from kitaru.server.domain.account import Account
from kitaru.server.domain.plugin import PackagePluginSource, PluginKind
from kitaru.server.domain.task import AnalysisTask
from kitaru.server.ephemeral_worker_settings import (
    EphemeralWorkerBackend,
    EphemeralWorkerSettings,
    ModalEphemeralWorkerSettings,
)
from kitaru_test_support import (
    FakeEphemeralWorkers,
    FakeSessionRepository,
    FakeTaskRepository,
    FakeWorkerRepository,
    JobAndTaskServices,
    build_job_and_task_services,
    create_plugin,
    create_session,
    override_idempotency,
)

ACCOUNT = Account(id=uuid.uuid4(), name="ann")
AGENT_ID = uuid.uuid4()
START = datetime(2026, 10, 1, tzinfo=UTC)


@pytest.fixture
def policy() -> TaskPolicy:
    """Provide the task policy, overridden by tests that probe the cap."""
    return TaskPolicy()


@pytest.fixture
async def services(policy: TaskPolicy) -> JobAndTaskServices:
    """Provide fake-backed job and task services with one registered analyzer."""
    services = build_job_and_task_services(policy)
    plugin = await create_plugin(
        services.plugins, None, PluginKind.ANALYZER, name="trends"
    )
    await services.plugins.create_version(
        plugin.id,
        PackagePluginSource(requirement="kitaru-trends==1.0.0", entrypoint="pkg:run"),
        display_version=None,
    )
    return services


@pytest.fixture
def session_repository(services: JobAndTaskServices) -> FakeSessionRepository:
    """Provide the fake session repository backing the app."""
    return services.sessions


@pytest.fixture
def task_repository(services: JobAndTaskServices) -> FakeTaskRepository:
    """Provide the fake task repository backing the app."""
    return services.tasks


@pytest.fixture
def ephemeral_workers() -> FakeEphemeralWorkers:
    """Provide a fake ephemeral worker backend recording starts."""
    return FakeEphemeralWorkers()


@asynccontextmanager
async def _client(
    services: JobAndTaskServices,
    auth_service: AuthService,
    ephemeral_workers: FakeEphemeralWorkers | None = None,
) -> AsyncGenerator[httpx.AsyncClient, None]:
    """Provide an HTTP client with a fake-backed job service."""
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
    app.dependency_overrides[get_job_service] = lambda: services.job_service
    app.dependency_overrides[get_worker_service] = lambda: WorkerService(
        repository=FakeWorkerRepository(), liveness_timeout_seconds=60
    )
    app.dependency_overrides[get_auth_service] = lambda: auth_service
    app.dependency_overrides[get_ephemeral_workers] = lambda: ephemeral_workers
    app.dependency_overrides[authorize] = lambda: AuthContext(account=ACCOUNT)
    override_idempotency(app, ACCOUNT)
    transport = httpx.ASGITransport(app=app)
    async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
        yield client


@pytest.fixture
async def client(
    services: JobAndTaskServices,
    auth_service: AuthService,
) -> AsyncGenerator[httpx.AsyncClient, None]:
    """Provide an HTTP client without an ephemeral worker backend."""
    async with _client(services, auth_service) as client:
        yield client


@pytest.fixture
async def ephemeral_client(
    services: JobAndTaskServices,
    auth_service: AuthService,
    ephemeral_workers: FakeEphemeralWorkers,
) -> AsyncGenerator[httpx.AsyncClient, None]:
    """Provide an HTTP client backed by a fake ephemeral worker backend."""
    async with _client(services, auth_service, ephemeral_workers) as client:
        yield client


async def _create_session(
    repository: FakeSessionRepository,
    *,
    agent_id: uuid.UUID = AGENT_ID,
    status: SessionStatus = SessionStatus.COMPLETED,
    days: int = 0,
    import_id: uuid.UUID | None = None,
) -> uuid.UUID:
    session = await create_session(
        repository,
        ACCOUNT.id,
        agent_id=agent_id,
        status=status,
        started_at=START + timedelta(days=days),
        import_id=import_id,
        origin=SessionOrigin.RECORDED if import_id is None else SessionOrigin.IMPORTED,
    )
    return session.id


async def _get_analysis_tasks(
    task_repository: FakeTaskRepository, job_id: str
) -> list[AnalysisTask]:
    tasks = await task_repository.list_by_job(uuid.UUID(job_id))
    assert all(isinstance(task, AnalysisTask) for task in tasks)
    return [task for task in tasks if isinstance(task, AnalysisTask)]


def _get_group_sessions(
    session_repository: FakeSessionRepository, task: AnalysisTask
) -> set[uuid.UUID]:
    assert task.session_group_id is not None
    return session_repository._groups[task.session_group_id]


async def test_create_analyses_fixes_the_agents_finished_sessions(
    client: httpx.AsyncClient,
    session_repository: FakeSessionRepository,
    task_repository: FakeTaskRepository,
) -> None:
    """Group the agent's finished sessions for the task, without an import."""
    finished = {await _create_session(session_repository, days=day) for day in range(3)}
    await _create_session(session_repository, status=SessionStatus.IN_PROGRESS)
    await _create_session(session_repository, agent_id=uuid.uuid4())

    response = await client.post(
        "/api/v1/analyses",
        json={
            "agent_id": str(AGENT_ID),
            "analyzers": [{"analyzer": "trends", "min_sessions": 1}],
        },
    )

    assert response.status_code == 201
    assert response.json()["kind"] == "analysis"
    (task,) = await _get_analysis_tasks(task_repository, response.json()["id"])
    assert task.agent_id == AGENT_ID
    assert task.import_id is None
    assert _get_group_sessions(session_repository, task) == finished
    assert task.status is TaskStatus.PENDING


async def test_create_analyses_applies_the_filter(
    client: httpx.AsyncClient,
    session_repository: FakeSessionRepository,
    task_repository: FakeTaskRepository,
) -> None:
    """Keep only the agent's sessions the filter matches."""
    import_id = uuid.uuid4()
    early = await _create_session(session_repository, days=0, import_id=import_id)
    late = await _create_session(session_repository, days=5, import_id=import_id)
    live = await _create_session(session_repository, days=5)

    response = await client.post(
        "/api/v1/analyses",
        json={
            "agent_id": str(AGENT_ID),
            "analyzers": [{"analyzer": "trends", "min_sessions": 1}],
            "filter": {
                "and": [
                    {
                        "field": "id",
                        "op": "in",
                        "value": [str(early), str(late), str(live)],
                    },
                    {"field": "import_id", "op": "eq", "value": str(import_id)},
                    {
                        "field": "started_at",
                        "op": "ge",
                        "value": (START + timedelta(days=2)).isoformat(),
                    },
                ]
            },
        },
    )

    assert response.status_code == 201
    (task,) = await _get_analysis_tasks(task_repository, response.json()["id"])
    assert _get_group_sessions(session_repository, task) == {late}
    assert task.import_id is None


async def test_create_analyses_never_records_an_import(
    client: httpx.AsyncClient,
    session_repository: FakeSessionRepository,
    task_repository: FakeTaskRepository,
) -> None:
    """Leave the import unset even when every session came from one import."""
    import_id = uuid.uuid4()
    await _create_session(session_repository, import_id=import_id)
    await _create_session(session_repository, import_id=import_id)

    response = await client.post(
        "/api/v1/analyses",
        json={
            "agent_id": str(AGENT_ID),
            "analyzers": [{"analyzer": "trends", "min_sessions": 1}],
        },
    )

    assert response.status_code == 201
    (task,) = await _get_analysis_tasks(task_repository, response.json()["id"])
    assert task.import_id is None


async def test_create_analyses_accepts_an_id_list_split_across_conditions(
    client: httpx.AsyncClient,
    session_repository: FakeSessionRepository,
    task_repository: FakeTaskRepository,
) -> None:
    """Select an id list longer than one condition holds, split across an `or`."""
    session_ids = [await _create_session(session_repository) for _ in range(150)]
    await _create_session(session_repository)

    response = await client.post(
        "/api/v1/analyses",
        json={
            "agent_id": str(AGENT_ID),
            "analyzers": [{"analyzer": "trends"}],
            "filter": {
                "or": [
                    {
                        "field": "id",
                        "op": "in",
                        "value": [str(session_id) for session_id in chunk],
                    }
                    for chunk in (session_ids[:100], session_ids[100:])
                ]
            },
        },
    )

    assert response.status_code == 201
    (task,) = await _get_analysis_tasks(task_repository, response.json()["id"])
    assert _get_group_sessions(session_repository, task) == set(session_ids)


async def test_create_analyses_skips_below_the_session_minimum(
    client: httpx.AsyncClient,
    session_repository: FakeSessionRepository,
    task_repository: FakeTaskRepository,
) -> None:
    """Record the task as skipped and settle the job when too few sessions match."""
    await _create_session(session_repository)

    response = await client.post(
        "/api/v1/analyses",
        json={
            "agent_id": str(AGENT_ID),
            "analyzers": [{"analyzer": "trends", "min_sessions": 5}],
        },
    )

    assert response.status_code == 201
    assert response.json()["status"] != "pending"
    (task,) = await _get_analysis_tasks(task_repository, response.json()["id"])
    assert task.status is TaskStatus.SKIPPED


async def test_create_analyses_rejects_a_scope_without_sessions(
    client: httpx.AsyncClient, session_repository: FakeSessionRepository
) -> None:
    """Observe HTTP 422 when no finished session of the agent matches."""
    await _create_session(session_repository, status=SessionStatus.IN_PROGRESS)

    response = await client.post(
        "/api/v1/analyses",
        json={"agent_id": str(AGENT_ID), "analyzers": [{"analyzer": "trends"}]},
    )

    assert response.status_code == 422


@pytest.mark.parametrize("policy", [TaskPolicy(analysis_session_limit=1)])
async def test_create_analyses_rejects_more_sessions_than_the_cap(
    client: httpx.AsyncClient, session_repository: FakeSessionRepository
) -> None:
    """Observe HTTP 422 when the scope matches more sessions than the cap."""
    await _create_session(session_repository)
    await _create_session(session_repository)

    response = await client.post(
        "/api/v1/analyses",
        json={"agent_id": str(AGENT_ID), "analyzers": [{"analyzer": "trends"}]},
    )

    assert response.status_code == 422
    assert "cap is 1" in response.text


@pytest.mark.parametrize(
    "session_filter",
    [
        {"field": "no_such_field", "op": "eq", "value": "x"},
        {
            "field": "id",
            "op": "in",
            "value": [str(uuid.UUID(int=n)) for n in range(101)],
        },
    ],
)
async def test_create_analyses_rejects_an_invalid_filter(
    client: httpx.AsyncClient, session_filter: dict[str, object]
) -> None:
    """Observe HTTP 422 for an unknown field and an oversized `in` list."""
    response = await client.post(
        "/api/v1/analyses",
        json={
            "agent_id": str(AGENT_ID),
            "analyzers": [{"analyzer": "trends"}],
            "filter": session_filter,
        },
    )

    assert response.status_code == 422


async def test_create_analyses_starts_a_trusted_ephemeral_worker_for_builtin_analyzer(
    ephemeral_client: httpx.AsyncClient,
    services: JobAndTaskServices,
    ephemeral_workers: FakeEphemeralWorkers,
) -> None:
    """Schedule a trusted ephemeral worker for an unsettled built-in analysis job."""
    plugin = await create_plugin(
        services.plugins,
        None,
        PluginKind.ANALYZER,
        name="kitaru/trends",
    )
    await services.plugins.create_version(
        plugin.id,
        PackagePluginSource(requirement="kitaru-trends==1.0.0", entrypoint="pkg:run"),
        display_version=None,
    )
    await _create_session(services.sessions)

    response = await ephemeral_client.post(
        "/api/v1/analyses",
        json={
            "agent_id": str(AGENT_ID),
            "analyzers": [{"analyzer": "kitaru/trends", "min_sessions": 1}],
        },
    )

    assert response.status_code == 201
    assert len(ephemeral_workers.starts) == 1
    assert str(ephemeral_workers.starts[0].job_id) == response.json()["id"]


async def test_create_analyses_skips_ephemeral_worker_when_job_already_settled(
    ephemeral_client: httpx.AsyncClient,
    services: JobAndTaskServices,
    ephemeral_workers: FakeEphemeralWorkers,
) -> None:
    """Skip starting an ephemeral worker when every analysis task is skipped."""
    plugin = await create_plugin(
        services.plugins,
        None,
        PluginKind.ANALYZER,
        name="kitaru/trends",
    )
    await services.plugins.create_version(
        plugin.id,
        PackagePluginSource(requirement="kitaru-trends==1.0.0", entrypoint="pkg:run"),
        display_version=None,
    )
    await _create_session(services.sessions)

    response = await ephemeral_client.post(
        "/api/v1/analyses",
        json={
            "agent_id": str(AGENT_ID),
            "analyzers": [{"analyzer": "kitaru/trends", "min_sessions": 5}],
        },
    )

    assert response.status_code == 201
    assert ephemeral_workers.starts == []
