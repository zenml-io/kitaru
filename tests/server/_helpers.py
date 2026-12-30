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
"""Shared test helpers for the server test suite."""

import itertools
import uuid
from collections.abc import AsyncGenerator, Awaitable, Callable
from contextlib import asynccontextmanager
from typing import Any

import httpx
from sqlalchemy.ext.asyncio import (
    AsyncSession,
    async_sessionmaker,
    create_async_engine,
)

from conftest import local_settings
from kitaru.analytics.events import AnalyticsEvent
from kitaru.server.adapters.db.repositories.experiment_repository import (
    SQLExperimentRepository,
)
from kitaru.server.adapters.db.repositories.experiment_run_repository import (
    SQLExperimentRunRepository,
)
from kitaru.server.adapters.permissions.admin_flag import AdminFlagPermissionProvider
from kitaru.server.adapters.rest.dependencies import (
    authorize,
    authorize_with_task,
    get_account_service,
    get_evaluation_service,
    get_session_node_service,
    get_session_service,
    get_tag_service,
)
from kitaru.server.api.app import create_app
from kitaru.server.api.config import APISettings
from kitaru.server.application.interfaces.password_hasher import PasswordHasher
from kitaru.server.application.interfaces.session_repository import SessionRepository
from kitaru.server.application.models.auth import AuthContext, GrantKind, TaskPrincipal
from kitaru.server.application.models.workspace_identity import WorkspaceIdentity
from kitaru.server.application.services.account_service import AccountService
from kitaru.server.application.services.evaluation_service import EvaluationService
from kitaru.server.application.services.permission_service import PermissionService
from kitaru.server.application.services.server_analytics import ServerAnalytics
from kitaru.server.application.services.session_node_service import SessionNodeService
from kitaru.server.application.services.session_service import SessionService
from kitaru.server.application.services.tag_service import TagService
from kitaru.server.database.service import DatabaseService
from kitaru.server.domain.account import Account
from kitaru.server.domain.experiment import Experiment
from kitaru.server.domain.experiment_run import ExperimentRun
from kitaru.server.domain.replay_config import (
    PassthroughConfig,
    ReplayConfig,
    ToolPolicy,
)
from kitaru.server.domain.session import Session, SessionOrigin
from kitaru_test_support import (
    FakeAccountRepository,
    FakeAgentRepository,
    FakeAgentVersionRepository,
    FakeEvaluationRepository,
    FakeImportRepository,
    FakePasswordHasher,
    FakeReplayRepository,
    FakeSessionNodeRepository,
    FakeSessionRepository,
    FakeTagRepository,
    FakeTaskRepository,
    build_payload_store,
    override_idempotency,
)


class RecordingAnalytics(ServerAnalytics):
    """Analytics tracker recording calls instead of buffering them."""

    def __init__(self) -> None:
        """Initialize the tracker."""
        self.identified: list[tuple[uuid.UUID, dict[str, Any]]] = []
        self.tracked: list[tuple[uuid.UUID, AnalyticsEvent | str, dict[str, Any]]] = []
        self.aliased: list[tuple[uuid.UUID, uuid.UUID]] = []
        self.workspaces: list[WorkspaceIdentity] = []

    def set_workspace(self, workspace: WorkspaceIdentity) -> None:
        """Record the workspace instead of buffering it.

        Args:
            workspace: Workspace identity to record.
        """
        self.workspaces.append(workspace)

    def track(
        self,
        user_id: uuid.UUID,
        event: AnalyticsEvent | str,
        properties: dict[str, Any] | None = None,
    ) -> None:
        """Record a track call instead of buffering it.

        Args:
            user_id: User id.
            event: Event name.
            properties: Event properties.
        """
        self.tracked.append((user_id, event, properties or {}))

    def identify(
        self, user_id: uuid.UUID, traits: dict[str, Any] | None = None
    ) -> None:
        """Record an identify call instead of buffering it.

        Args:
            user_id: User id.
            traits: User traits.
        """
        self.identified.append((user_id, traits or {}))

    def alias(self, user_id: uuid.UUID, previous_id: uuid.UUID) -> None:
        """Record an alias call instead of buffering it.

        Args:
            user_id: User id the alias points to.
            previous_id: User id the events were recorded under.
        """
        self.aliased.append((user_id, previous_id))


@asynccontextmanager
async def raw_session(
    settings: APISettings,
) -> AsyncGenerator[AsyncSession, None]:
    """Open a session bound to the same database a lifespan_client migrated.

    Args:
        settings: Settings naming the database, matching the ones passed to
            lifespan_client.

    Yields:
        Session on the shared database.
    """
    engine = create_async_engine(DatabaseService.generate_database_uri(settings))
    try:
        session_factory = async_sessionmaker(
            bind=engine, class_=AsyncSession, expire_on_commit=False
        )
        async with session_factory() as session:
            yield session
    finally:
        await engine.dispose()


def assert_no_server_error(responses: list[httpx.Response]) -> None:
    """Fail with the response bodies when any racer got a server error.

    Args:
        responses: Responses collected from a race.
    """
    failures = [
        (
            response.request.method,
            str(response.request.url),
            response.status_code,
            response.text,
        )
        for response in responses
        if response.status_code >= 500
    ]
    assert not failures, failures


def make_task_principal(
    task_id: uuid.UUID,
    granted_session_id: uuid.UUID | None = None,
    attempt: int = 1,
) -> AuthContext:
    """Build an auth context for a task principal owning the given task."""
    grants: dict[GrantKind, frozenset[uuid.UUID]] = {}
    if granted_session_id is not None:
        grants[GrantKind.SESSION] = frozenset({granted_session_id})
    return AuthContext(
        account=Account(id=uuid.uuid4(), name="job-owner"),
        principal=TaskPrincipal(
            task_id=task_id,
            attempt=attempt,
            worker_id=uuid.uuid4(),
            job_id=uuid.uuid4(),
            grants=grants,
        ),
    )


def make_session_id_factory(
    sessions_repository: SessionRepository,
    owner_id: uuid.UUID,
    agent_id: uuid.UUID | None = None,
) -> Callable[[], Awaitable[uuid.UUID]]:
    """Build a factory creating sequentially numbered sessions and their ids."""
    session_numbers = itertools.count(1)

    async def make_session_id() -> uuid.UUID:
        created = await sessions_repository.create(
            Session(
                owner_id=owner_id,
                agent_id=agent_id if agent_id is not None else uuid.uuid4(),
                number=next(session_numbers),
                origin=SessionOrigin.RECORDED,
            )
        )
        return created.id

    return make_session_id


async def attach_sql_experiment_run(
    session: AsyncSession,
    owner_id: uuid.UUID,
    agent_id: uuid.UUID,
    *,
    cohort_version_id: uuid.UUID,
    agent_version_id: uuid.UUID,
) -> None:
    """Create a minimal replay config, experiment, and run referencing the versions."""
    experiments_repository = SQLExperimentRepository(session)
    experiment_run_repository = SQLExperimentRunRepository(session)
    config = await experiments_repository.create_replay_config(
        ReplayConfig(
            owner_id=owner_id,
            tool_policy=ToolPolicy(default=PassthroughConfig()),
            evaluators=[],
        )
    )
    experiment = await experiments_repository.create(
        Experiment(
            owner_id=owner_id,
            name=f"exp-{uuid.uuid4().hex[:8]}",
            agent_id=agent_id,
            replay_config_id=config.id,
        )
    )
    await experiment_run_repository.create(
        ExperimentRun(
            owner_id=owner_id,
            experiment_id=experiment.id,
            number=1,
            cohort_version_id=cohort_version_id,
            agent_version_id=agent_version_id,
        )
    )


@asynccontextmanager
async def account_api_client(
    actor: AuthContext | None = None,
    *,
    repository: FakeAccountRepository | None = None,
    password_hasher: PasswordHasher | None = None,
) -> AsyncGenerator[httpx.AsyncClient, None]:
    """Open an HTTP client backed by a fake AccountService.

    When ``actor`` is None, authorization and idempotency dependencies are left
    unoverridden so routes can be tested without credentials.
    """
    app = create_app(local_settings())
    service = AccountService(
        repository=repository if repository is not None else FakeAccountRepository(),
        password_hasher=(
            password_hasher if password_hasher is not None else FakePasswordHasher()
        ),
        permission_service=PermissionService(AdminFlagPermissionProvider()),
    )
    app.dependency_overrides[get_account_service] = lambda: service
    if actor is not None:
        app.dependency_overrides[authorize] = lambda: actor
        override_idempotency(app, actor.account)
    transport = httpx.ASGITransport(app=app)
    async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
        yield client


@asynccontextmanager
async def session_api_client(
    account: Account,
    *,
    session_repository: FakeSessionRepository | None = None,
    node_repository: FakeSessionNodeRepository | None = None,
    tag_repository: FakeTagRepository | None = None,
    evaluation_repository: FakeEvaluationRepository | None = None,
    task_repository: FakeTaskRepository | None = None,
    agent_version_repository: FakeAgentVersionRepository | None = None,
) -> AsyncGenerator[httpx.AsyncClient, None]:
    """Open an HTTP client backed by fake session, node, tag, and eval services."""
    tags = tag_repository if tag_repository is not None else FakeTagRepository()
    evaluations = (
        evaluation_repository
        if evaluation_repository is not None
        else FakeEvaluationRepository()
    )
    sessions = (
        session_repository
        if session_repository is not None
        else FakeSessionRepository(tags=tags, evaluations=evaluations)
    )
    nodes = (
        node_repository if node_repository is not None else FakeSessionNodeRepository()
    )
    tasks = task_repository if task_repository is not None else FakeTaskRepository()
    agent_versions = (
        agent_version_repository
        if agent_version_repository is not None
        else FakeAgentVersionRepository(FakeAgentRepository())
    )
    app = create_app(
        APISettings(
            DB_HOST="localhost",
            SECRET_ENCRYPTION_KEY="test-encryption-key",
            JWT_SIGNING_KEY="test-signing-key-0123456789abcdef",
        )
    )
    payload_store = build_payload_store().store
    session_service = SessionService(
        repository=sessions,
        task_repository=tasks,
        agent_version_repository=agent_versions,
        replay_repository=FakeReplayRepository(),
        import_repository=FakeImportRepository(),
        payload_store=payload_store,
    )
    node_service = SessionNodeService(
        repository=nodes,
        session_repository=sessions,
        task_repository=tasks,
        payload_store=payload_store,
    )
    tag_service = TagService(repository=tags)
    evaluation_service = EvaluationService(
        repository=evaluations, session_repository=sessions
    )
    app.dependency_overrides[get_session_service] = lambda: session_service
    app.dependency_overrides[get_session_node_service] = lambda: node_service
    app.dependency_overrides[get_tag_service] = lambda: tag_service
    app.dependency_overrides[get_evaluation_service] = lambda: evaluation_service
    app.dependency_overrides[authorize] = lambda: AuthContext(account=account)
    app.dependency_overrides[authorize_with_task] = lambda: AuthContext(account=account)
    override_idempotency(app, account)
    transport = httpx.ASGITransport(app=app)
    async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
        yield client
