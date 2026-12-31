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
"""Looking up which external ids an agent's imported sessions already carry."""

import uuid
from collections.abc import AsyncGenerator
from datetime import UTC, datetime

import httpx
import pytest

from conftest import (
    pg_session_with_engine,
    postgres_available,
    recording_asgi_api_client,
)
from kitaru.api_models.v1.session import (
    MAX_EXTERNAL_ID_LOOKUP,
    SessionExternalIdLookupRequest,
    SessionOrigin,
)
from kitaru.server.adapters.db.repositories.account_repository import (
    SQLAccountRepository,
)
from kitaru.server.adapters.db.repositories.agent_repository import SQLAgentRepository
from kitaru.server.adapters.db.repositories.session_repository import (
    SQLSessionRepository,
)
from kitaru.server.adapters.rest.dependencies import (
    authorize_with_task,
    get_session_service,
)
from kitaru.server.api.app import create_app
from kitaru.server.api.config import APISettings
from kitaru.server.application.interfaces.session_repository import (
    SessionRepository,
)
from kitaru.server.application.models.auth import AuthContext, TaskPrincipal
from kitaru.server.application.services.session_service import SessionService
from kitaru.server.domain.account import Account
from kitaru.server.domain.agent import Agent
from kitaru.server.domain.session import Session, SessionAgentMismatch
from kitaru.server.domain.task import Task, TaskAccessDenied, TaskNotRunning
from kitaru_test_support import (
    FakeAgentRepository,
    FakeAgentVersionRepository,
    FakeImportRepository,
    FakeReplayRepository,
    FakeSessionRepository,
    FakeTaskRepository,
    build_payload_store,
    create_agent_task,
    create_import,
    create_import_task,
    create_session,
)

OWNER = Account(id=uuid.uuid4(), name="ann")
AGENT_ID = uuid.uuid4()


@pytest.fixture
def sessions() -> FakeSessionRepository:
    """Provide a fake session repository."""
    return FakeSessionRepository()


@pytest.fixture
def tasks() -> FakeTaskRepository:
    """Provide a fake task repository."""
    return FakeTaskRepository()


@pytest.fixture
def imports() -> FakeImportRepository:
    """Provide a fake import repository."""
    return FakeImportRepository()


@pytest.fixture
def service(
    sessions: FakeSessionRepository,
    tasks: FakeTaskRepository,
    imports: FakeImportRepository,
) -> SessionService:
    """Provide a session service backed by fake repositories."""
    return SessionService(
        repository=sessions,
        task_repository=tasks,
        agent_version_repository=FakeAgentVersionRepository(FakeAgentRepository()),
        replay_repository=FakeReplayRepository(sessions=sessions),
        import_repository=imports,
        payload_store=build_payload_store().store,
    )


async def _seed(sessions: FakeSessionRepository) -> None:
    """Store imported sessions across sources and agents."""
    for agent_id, source, external_id in (
        (AGENT_ID, "langfuse", "p:a"),
        (AGENT_ID, "langfuse", "p:b"),
        (AGENT_ID, "langsmith", "p:c"),
        (uuid.uuid4(), "langfuse", "p:d"),
    ):
        await create_session(
            sessions, OWNER.id, agent_id, imported_from=source, external_id=external_id
        )


def _actor(task: Task) -> AuthContext:
    """Build the context of a task token for a task."""
    return AuthContext(
        account=OWNER,
        principal=TaskPrincipal(
            task_id=task.id,
            attempt=task.attempt,
            worker_id=uuid.uuid4(),
            job_id=task.job_id,
        ),
    )


async def _start(tasks: FakeTaskRepository, task: Task) -> Task:
    """Claim and start a stored task."""
    task.claim(uuid.uuid4(), datetime.now(UTC))
    task.start(datetime.now(UTC))
    return await tasks.update(task)


async def test_account_finds_only_the_agent_and_source_matches(
    service: SessionService, sessions: FakeSessionRepository
) -> None:
    await _seed(sessions)
    found = await service.find_external_ids(
        AGENT_ID,
        "langfuse",
        ["p:a", "p:c", "p:d", "p:missing"],
        actor=AuthContext(account=OWNER),
    )
    assert found == {"p:a"}


async def test_running_import_task_looks_up_its_own_agent(
    service: SessionService,
    sessions: FakeSessionRepository,
    tasks: FakeTaskRepository,
    imports: FakeImportRepository,
) -> None:
    await _seed(sessions)
    import_ = await create_import(imports, OWNER.id, AGENT_ID)
    task = await _start(
        tasks, await create_import_task(tasks, uuid.uuid4(), import_id=import_.id)
    )
    found = await service.find_external_ids(
        AGENT_ID, "langfuse", ["p:a", "p:b"], actor=_actor(task)
    )
    assert found == {"p:a", "p:b"}
    with pytest.raises(SessionAgentMismatch):
        await service.find_external_ids(
            uuid.uuid4(), "langfuse", ["p:d"], actor=_actor(task)
        )


async def test_other_tasks_cannot_look_up(
    service: SessionService, tasks: FakeTaskRepository, imports: FakeImportRepository
) -> None:
    agent_task = await _start(tasks, await create_agent_task(tasks, uuid.uuid4()))
    with pytest.raises(TaskAccessDenied):
        await service.find_external_ids(
            AGENT_ID, "langfuse", ["p:a"], actor=_actor(agent_task)
        )
    import_ = await create_import(imports, OWNER.id, AGENT_ID)
    pending = await create_import_task(tasks, uuid.uuid4(), import_id=import_.id)
    with pytest.raises(TaskNotRunning):
        await service.find_external_ids(
            AGENT_ID, "langfuse", ["p:a"], actor=_actor(pending)
        )


@pytest.fixture(params=["fake", "postgres"])
async def repository_setup(
    request: pytest.FixtureRequest,
) -> AsyncGenerator[tuple[SessionRepository, uuid.UUID, uuid.UUID, uuid.UUID]]:
    """Provide a session repository, an owner id, and two agent ids."""
    if request.param == "fake":
        yield FakeSessionRepository(), uuid.uuid4(), uuid.uuid4(), uuid.uuid4()
        return
    if not await postgres_available():
        pytest.skip("PostgreSQL is not reachable")
    async with pg_session_with_engine() as (session, engine):
        owner = await SQLAccountRepository(session).create(Account(name="owner"))
        agents = SQLAgentRepository(session)
        first = await agents.create(Agent(owner_id=owner.id, name="first"))
        second = await agents.create(Agent(owner_id=owner.id, name="second"))
        yield SQLSessionRepository(session, engine), owner.id, first.id, second.id


async def test_repository_matches_agent_source_and_ids(
    repository_setup: tuple[SessionRepository, uuid.UUID, uuid.UUID, uuid.UUID],
) -> None:
    repository, owner_id, agent_id, other_agent_id = repository_setup
    for number, (agent, source, external_id) in enumerate(
        (
            (agent_id, "langfuse", "p:a"),
            (agent_id, "langfuse", "p:b"),
            (agent_id, "langsmith", "p:c"),
            (other_agent_id, "langfuse", "p:d"),
            (agent_id, None, None),
        ),
        start=1,
    ):
        await repository.create(
            Session(
                owner_id=owner_id,
                agent_id=agent,
                number=number,
                origin=SessionOrigin.IMPORTED,
                imported_from=source,
                external_id=external_id,
            )
        )
    found = await repository.find_external_ids(
        agent_id, "langfuse", ["p:a", "p:c", "p:d", "p:x"]
    )
    assert found == {"p:a"}
    assert await repository.find_external_ids(agent_id, "langfuse", []) == set()


async def test_route_and_client_return_found_ids_in_request_order(
    service: SessionService, sessions: FakeSessionRepository
) -> None:
    await _seed(sessions)
    app = create_app(
        APISettings(
            DB_HOST="localhost",
            SECRET_ENCRYPTION_KEY="test-encryption-key",
            JWT_SIGNING_KEY="test-signing-key-0123456789abcdef",
        )
    )
    app.dependency_overrides[get_session_service] = lambda: service
    app.dependency_overrides[authorize_with_task] = lambda: AuthContext(account=OWNER)
    client, _ = recording_asgi_api_client(app)
    request = SessionExternalIdLookupRequest(
        agent_id=AGENT_ID,
        imported_from="langfuse",
        external_ids=["p:b", "p:x", "p:a", "p:b"],
    )
    assert await client.sessions.lookup_external_ids(request) == ["p:b", "p:a"]
    too_many = request.model_dump(mode="json") | {
        "external_ids": [str(index) for index in range(MAX_EXTERNAL_ID_LOOKUP + 1)]
    }
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://test"
    ) as http:
        response = await http.post(
            "/api/v1/sessions/external-ids/lookup", json=too_many
        )
    assert response.status_code == 422
