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
"""In-memory insight fake and builders that wire services to the fakes."""

import uuid
from collections.abc import Callable, Sequence
from datetime import UTC, datetime
from typing import Any, NamedTuple

from fastapi import FastAPI

from kitaru.api_models.v1.session import SessionOrigin, SessionStatus
from kitaru.server.adapters.permissions.admin_flag import AdminFlagPermissionProvider
from kitaru.server.adapters.rest.dependencies import (
    authorize,
    authorize_with_task,
    get_account_service,
    get_agent_service,
    get_cohort_service,
    get_cohort_version_service,
    get_session_service,
    get_tag_service,
)
from kitaru.server.api.app import create_app
from kitaru.server.api.composition import register_subscribers
from kitaru.server.api.config import APISettings, AuthScheme
from kitaru.server.application.events import EventDispatcher
from kitaru.server.application.models.auth import (
    AuthContext,
    GrantKind,
    TaskAuthContext,
    TaskPrincipal,
    WorkerAuthContext,
    WorkerPrincipal,
)
from kitaru.server.application.models.insight import InsightFilter
from kitaru.server.application.models.task import TaskPolicy
from kitaru.server.application.payload_store import PayloadStore
from kitaru.server.application.services.account_service import AccountService
from kitaru.server.application.services.agent_service import AgentService
from kitaru.server.application.services.cohort_service import CohortService
from kitaru.server.application.services.cohort_version_service import (
    CohortVersionService,
)
from kitaru.server.application.services.experiment_run_service import (
    ExperimentRunService,
)
from kitaru.server.application.services.experiment_service import ExperimentService
from kitaru.server.application.services.import_service import ImportService
from kitaru.server.application.services.job_service import JobService
from kitaru.server.application.services.permission_service import PermissionService
from kitaru.server.application.services.replay_service import ReplayService
from kitaru.server.application.services.session_service import SessionService
from kitaru.server.application.services.tag_service import TagService
from kitaru.server.application.services.task_service import TaskService
from kitaru.server.application.services.task_spec import TaskSpecBuilder
from kitaru.server.application.services.task_transitions import TaskTransitions
from kitaru.server.domain.account import Account
from kitaru.server.domain.agent_version import RunSpec
from kitaru.server.domain.experiment_run import ExperimentRunNotFound
from kitaru.server.domain.insight import Insight, InsightNotFound
from kitaru.server.domain.plugin import (
    PluginKind,
    PluginVersionIdNotFound,
    ScriptPluginSource,
)
from kitaru.server.filtering import FilterCondition
from kitaru_test_support.accounts import FakeAccountRepository, override_idempotency
from kitaru_test_support.blobs_plugins import (
    FakeBlobRepository,
    FakePluginRepository,
    build_payload_store,
    create_blob,
    create_plugin,
)
from kitaru_test_support.cohorts_workers import (
    FakeCohortRepository,
    FakeCohortVersionRepository,
    FakeWorkerRepository,
)
from kitaru_test_support.common import (
    FakePasswordHasher,
    _evaluate_filter_expression,
    _matches_condition,
    _paginate_fake,
    _renewed_timestamp,
)
from kitaru_test_support.evaluations import (
    FakeEvaluationRepository,
    FakeExperimentRunRepository,
)
from kitaru_test_support.experiments_replays import (
    FakeExperimentRepository,
    FakeImportRepository,
    FakeReplayRepository,
)
from kitaru_test_support.jobs_tasks import FakeJobRepository, FakeTaskRepository
from kitaru_test_support.secrets_agents import (
    FakeAgentRepository,
    FakeAgentVersionRepository,
    FakeConnectionRepository,
    FakeSecretRepository,
    create_agent,
    create_agent_version,
)
from kitaru_test_support.session_nodes import FakeSessionNodeRepository
from kitaru_test_support.sessions import (
    FakeSessionRepository,
    FakeTagRepository,
    create_session,
)


class FakeInsightRepository:
    """In-memory insight repository."""

    def __init__(
        self,
        plugin_repository: FakePluginRepository | None = None,
        experiment_run_repository: FakeExperimentRunRepository | None = None,
    ) -> None:
        """Initialize the repository.

        Args:
            plugin_repository: Fake plugin repository, consulted to mirror
                the analyzer version foreign key.
            experiment_run_repository: Fake experiment run repository,
                consulted for experiment run foreign key checks and
                ``experiment_id`` filtering.
        """
        self._insights: dict[uuid.UUID, Insight] = {}
        self._plugin_repository = plugin_repository
        self._experiment_run_repository = experiment_run_repository

    async def create_many(self, insights: list[Insight]) -> list[Insight]:
        """Persist a batch of new insights in one transaction.

        Args:
            insights: Insights to store, in input order.

        Raises:
            PluginVersionIdNotFound: No plugin version has the analyzer
                version id.
            ExperimentRunNotFound: No experiment run has the experiment run id.

        Returns:
            Stored insights in input order, with timestamps set.
        """
        if not insights:
            return []
        analyzer_version_id = insights[0].analyzer_version_id
        if (
            analyzer_version_id is not None
            and self._plugin_repository is not None
            and analyzer_version_id not in self._plugin_repository._versions
        ):
            raise PluginVersionIdNotFound(analyzer_version_id)
        experiment_run_id = insights[0].experiment_run_id
        if (
            experiment_run_id is not None
            and self._experiment_run_repository is not None
            and experiment_run_id not in self._experiment_run_repository._runs
        ):
            raise ExperimentRunNotFound(experiment_run_id)
        now = datetime.now(UTC)
        stored = [
            insight.model_copy(update={"created": now, "updated": now})
            for insight in insights
        ]
        for insight in stored:
            self._insights[insight.id] = insight
        return [insight.model_copy() for insight in stored]

    async def get(self, insight_id: uuid.UUID) -> Insight:
        """Load an insight by id.

        Args:
            insight_id: Id of the insight.

        Raises:
            InsightNotFound: No insight has this id.

        Returns:
            Stored insight.
        """
        stored = self._insights.get(insight_id)
        if stored is None:
            raise InsightNotFound(insight_id)
        return stored.model_copy()

    async def query(
        self, insight_filter: InsightFilter
    ) -> tuple[list[Insight], str | None]:
        """Query insights matching a filter.

        Args:
            insight_filter: Filter and pagination parameters.

        Returns:
            Page of matching insights and the next cursor.
        """
        insights = list(self._insights.values())
        if insight_filter.expression is not None:
            resolvers = {"experiment_id": self._evaluate_experiment_condition}
            insights = [
                insight
                for insight in insights
                if _evaluate_filter_expression(
                    insight, insight_filter.expression, resolvers
                )
            ]
        page, next_cursor = _paginate_fake(insights, insight_filter)
        return [insight.model_copy() for insight in page], next_cursor

    def _evaluate_experiment_condition(
        self, insight: Insight, condition: FilterCondition
    ) -> bool:
        """Evaluate an experiment_id condition against an insight."""
        if insight.experiment_run_id is None or self._experiment_run_repository is None:
            return False
        run = self._experiment_run_repository._runs.get(insight.experiment_run_id)
        if run is None:
            return False
        return _matches_condition(run.experiment_id, condition)

    async def update(self, insight: Insight) -> Insight:
        """Persist changes to an existing insight.

        Args:
            insight: Insight with modified fields.

        Raises:
            InsightNotFound: No insight has this id.

        Returns:
            Stored insight with the updated timestamp renewed.
        """
        stored = self._insights.get(insight.id)
        if stored is None:
            raise InsightNotFound(insight.id)
        now = _renewed_timestamp(stored.updated)
        updated = insight.model_copy(update={"created": stored.created, "updated": now})
        self._insights[insight.id] = updated
        return updated.model_copy()

    async def delete(self, insight_id: uuid.UUID) -> None:
        """Delete an insight by id.

        Args:
            insight_id: Id of the insight.

        Raises:
            InsightNotFound: No insight has this id.
        """
        if insight_id not in self._insights:
            raise InsightNotFound(insight_id)
        del self._insights[insight_id]


class TaskSubstrate(NamedTuple):
    """Fake repositories shared by every job- and task-driving service builder."""

    sessions: FakeSessionRepository
    agents: FakeAgentRepository
    agent_versions: FakeAgentVersionRepository
    blobs: FakeBlobRepository
    plugins: FakePluginRepository
    secrets: FakeSecretRepository
    workers: FakeWorkerRepository
    tasks: FakeTaskRepository
    jobs: FakeJobRepository
    imports: FakeImportRepository
    insights: FakeInsightRepository
    connections: FakeConnectionRepository


def _build_task_substrate() -> TaskSubstrate:
    """Wire the fake repositories every job- and task-driving service needs.

    Returns:
        Fake repositories shared by job, task, and replay service builders.
    """
    sessions = FakeSessionRepository()
    agents = FakeAgentRepository()
    agent_versions = FakeAgentVersionRepository(agents)
    blobs = FakeBlobRepository()
    plugins = FakePluginRepository(blob_repository=blobs)
    secrets = FakeSecretRepository()
    workers = FakeWorkerRepository()
    tasks = FakeTaskRepository(sessions=sessions)
    jobs = FakeJobRepository(tasks=tasks)
    tasks.jobs = jobs
    imports = FakeImportRepository()
    insights = FakeInsightRepository(plugin_repository=plugins)
    connections = FakeConnectionRepository()
    return TaskSubstrate(
        sessions=sessions,
        agents=agents,
        agent_versions=agent_versions,
        blobs=blobs,
        plugins=plugins,
        secrets=secrets,
        workers=workers,
        tasks=tasks,
        jobs=jobs,
        imports=imports,
        insights=insights,
        connections=connections,
    )


class JobAndTaskServices(NamedTuple):
    """Job and task services sharing one set of fake repositories."""

    job_service: JobService
    task_service: TaskService
    import_service: ImportService
    jobs: FakeJobRepository
    tasks: FakeTaskRepository
    sessions: FakeSessionRepository
    agents: FakeAgentRepository
    agent_versions: FakeAgentVersionRepository
    plugins: FakePluginRepository
    blobs: FakeBlobRepository
    secrets: FakeSecretRepository
    workers: FakeWorkerRepository
    imports: FakeImportRepository
    connections: FakeConnectionRepository


def _build_task_and_job_services(
    substrate: TaskSubstrate,
    *,
    dispatcher: EventDispatcher,
    replays: FakeReplayRepository,
    cohort_versions: FakeCohortVersionRepository,
    policy: TaskPolicy | None,
) -> tuple[TaskTransitions, TaskService, JobService]:
    """Wire TaskTransitions, TaskService, and JobService over a shared substrate."""
    transitions = TaskTransitions(
        task_repository=substrate.tasks,
        job_repository=substrate.jobs,
        dispatcher=dispatcher,
        import_repository=substrate.imports,
    )
    task_policy = policy if policy is not None else TaskPolicy()
    spec_builder = TaskSpecBuilder(
        agent_version_repository=substrate.agent_versions,
        plugin_repository=substrate.plugins,
        blob_repository=substrate.blobs,
        secret_repository=substrate.secrets,
        replay_repository=replays,
        import_repository=substrate.imports,
        connection_repository=substrate.connections,
        session_repository=substrate.sessions,
        policy=task_policy,
    )
    task_service = TaskService(
        repository=substrate.tasks,
        worker_repository=substrate.workers,
        session_repository=substrate.sessions,
        job_repository=substrate.jobs,
        replay_repository=replays,
        spec_builder=spec_builder,
        transitions=transitions,
        policy=task_policy,
    )
    job_service = JobService(
        repository=substrate.jobs,
        task_repository=substrate.tasks,
        session_repository=substrate.sessions,
        agent_version_repository=substrate.agent_versions,
        cohort_version_repository=cohort_versions,
        plugin_repository=substrate.plugins,
        connection_repository=substrate.connections,
        transitions=transitions,
        policy=task_policy,
    )
    return transitions, task_service, job_service


def build_job_and_task_services(
    policy: TaskPolicy | None = None,
) -> JobAndTaskServices:
    """Wire fake-backed job and task services sharing one event dispatcher.

    Mirrors the production wiring in ``dependencies.py``: both services share
    one ``TaskTransitions`` dispatch, so a transition applied through one
    service is visible to the other's repositories.

    Args:
        policy: Task execution policy, defaults applied when omitted.

    Returns:
        Job and task services plus their backing fake repositories.
    """
    substrate = _build_task_substrate()
    transitions, task_service, job_service = _build_task_and_job_services(
        substrate,
        dispatcher=EventDispatcher(),
        replays=FakeReplayRepository(),
        cohort_versions=FakeCohortVersionRepository(
            cohorts=FakeCohortRepository(), sessions=substrate.sessions
        ),
        policy=policy,
    )
    import_service = ImportService(
        repository=substrate.imports,
        job_repository=substrate.jobs,
        task_repository=substrate.tasks,
        session_repository=substrate.sessions,
        agent_repository=substrate.agents,
        agent_version_repository=substrate.agent_versions,
        plugin_repository=substrate.plugins,
        blob_repository=substrate.blobs,
        connection_repository=substrate.connections,
        transitions=transitions,
    )
    return JobAndTaskServices(
        job_service=job_service,
        task_service=task_service,
        import_service=import_service,
        jobs=substrate.jobs,
        tasks=substrate.tasks,
        sessions=substrate.sessions,
        agents=substrate.agents,
        agent_versions=substrate.agent_versions,
        plugins=substrate.plugins,
        blobs=substrate.blobs,
        secrets=substrate.secrets,
        workers=substrate.workers,
        imports=substrate.imports,
        connections=substrate.connections,
    )


class ReplayServices(NamedTuple):
    """Replay, experiment, and experiment run services sharing one set of fakes."""

    experiment_service: ExperimentService
    experiment_run_service: ExperimentRunService
    replay_service: ReplayService
    job_service: JobService
    task_service: TaskService
    experiments: FakeExperimentRepository
    experiment_runs: FakeExperimentRunRepository
    replays: FakeReplayRepository
    jobs: FakeJobRepository
    tasks: FakeTaskRepository
    sessions: FakeSessionRepository
    session_nodes: FakeSessionNodeRepository
    agents: FakeAgentRepository
    agent_versions: FakeAgentVersionRepository
    cohorts: FakeCohortRepository
    cohort_versions: FakeCohortVersionRepository
    plugins: FakePluginRepository
    blobs: FakeBlobRepository
    secrets: FakeSecretRepository
    workers: FakeWorkerRepository
    evaluations: FakeEvaluationRepository
    tags: FakeTagRepository
    imports: FakeImportRepository
    insights: FakeInsightRepository
    connections: FakeConnectionRepository
    transitions: TaskTransitions
    payload_store: PayloadStore


def build_replay_services(policy: TaskPolicy | None = None) -> ReplayServices:
    """Wire fake-backed replay, experiment, and run services sharing one dispatcher.

    Mirrors the production wiring in ``composition.py`` and
    ``dependencies.py``: the event dispatcher carries the same subscribers
    registered on the request-scoped dispatcher, so a task transition applied
    through one service drives the replay pipeline and run finalization the
    same way it does in production.

    Args:
        policy: Task execution policy, defaults applied when omitted.

    Returns:
        Replay, experiment, and run services plus their backing fake
        repositories.
    """
    substrate = _build_task_substrate()
    sessions = substrate.sessions
    agents = substrate.agents
    agent_versions = substrate.agent_versions
    blobs = substrate.blobs
    plugins = substrate.plugins
    secrets = substrate.secrets
    workers = substrate.workers
    tasks = substrate.tasks
    jobs = substrate.jobs
    imports = substrate.imports
    insights = substrate.insights
    connections = substrate.connections
    tags = FakeTagRepository()
    cohorts = FakeCohortRepository(tags=tags)
    experiment_runs = FakeExperimentRunRepository(tag_repository=tags)
    replays = FakeReplayRepository(experiment_runs=experiment_runs)
    cohort_versions = FakeCohortVersionRepository(
        cohorts=cohorts, sessions=sessions, experiment_runs=experiment_runs, tags=tags
    )
    session_nodes = FakeSessionNodeRepository(
        sessions=sessions, cohort_versions=cohort_versions
    )
    experiments = FakeExperimentRepository(
        tag_repository=tags,
        experiment_run_repository=experiment_runs,
        replay_repository=replays,
    )
    evaluations = FakeEvaluationRepository(plugin_repository=plugins)

    dispatcher = EventDispatcher()
    register_subscribers(
        dispatcher,
        job_repository=jobs,
        task_repository=tasks,
        replay_repository=replays,
        experiment_repository=experiments,
        experiment_run_repository=experiment_runs,
        evaluation_repository=evaluations,
        session_repository=sessions,
        import_repository=imports,
        insight_repository=insights,
    )
    transitions, task_service, job_service = _build_task_and_job_services(
        substrate,
        dispatcher=dispatcher,
        replays=replays,
        cohort_versions=cohort_versions,
        policy=policy,
    )
    payload_store = build_payload_store(blob_repository=blobs).store
    experiment_service = ExperimentService(
        repository=experiments,
        plugin_repository=plugins,
        connection_repository=connections,
        experiment_run_repository=experiment_runs,
        agent_repository=agents,
        cohort_version_repository=cohort_versions,
        session_repository=sessions,
        agent_version_repository=agent_versions,
        replay_repository=replays,
        job_repository=jobs,
        task_repository=tasks,
        evaluation_repository=evaluations,
        transitions=transitions,
        payload_store=payload_store,
    )
    replay_service = ReplayService(
        repository=replays,
        experiment_repository=experiments,
        experiment_run_repository=experiment_runs,
        job_repository=jobs,
        task_repository=tasks,
        evaluation_repository=evaluations,
        session_repository=sessions,
        session_node_repository=session_nodes,
        agent_version_repository=agent_versions,
        plugin_repository=plugins,
        connection_repository=connections,
        payload_store=payload_store,
    )
    experiment_run_service = ExperimentRunService(
        repository=experiment_runs,
        replay_repository=replays,
        job_repository=jobs,
        transitions=transitions,
    )
    return ReplayServices(
        experiment_service=experiment_service,
        experiment_run_service=experiment_run_service,
        replay_service=replay_service,
        job_service=job_service,
        task_service=task_service,
        experiments=experiments,
        experiment_runs=experiment_runs,
        replays=replays,
        jobs=jobs,
        tasks=tasks,
        sessions=sessions,
        session_nodes=session_nodes,
        agents=agents,
        agent_versions=agent_versions,
        cohorts=cohorts,
        cohort_versions=cohort_versions,
        plugins=plugins,
        blobs=blobs,
        secrets=secrets,
        workers=workers,
        evaluations=evaluations,
        tags=tags,
        imports=imports,
        insights=insights,
        connections=connections,
        transitions=transitions,
        payload_store=payload_store,
    )


def build_worker_actor(account: Account, worker_id: uuid.UUID) -> WorkerAuthContext:
    """Build a worker-principal context for a worker owned by the account.

    Args:
        account: Account the context acts as.
        worker_id: Id of the worker the principal claims to be.

    Returns:
        Context carrying a worker principal.
    """
    return WorkerAuthContext(
        account=account, principal=WorkerPrincipal(worker_id=worker_id)
    )


def build_task_actor(
    account: Account,
    task_id: uuid.UUID,
    attempt: int,
    worker_id: uuid.UUID,
    job_id: uuid.UUID | None = None,
    granted_session_ids: Sequence[uuid.UUID] = (),
) -> TaskAuthContext:
    """Build a task-principal context fenced by attempt.

    Args:
        account: Account the context acts as.
        task_id: Id of the task the principal claims to run.
        attempt: Attempt the principal is fenced by.
        worker_id: Id of the worker holding the attempt.
        job_id: Id of the job the task belongs to, defaulting to an unrelated
            job so job-scoped checks fail closed.
        granted_session_ids: Ids of the sessions the task reads without owning.

    Returns:
        Context carrying a task principal.
    """
    grants: dict[GrantKind, frozenset[uuid.UUID]] = {}
    if granted_session_ids:
        grants[GrantKind.SESSION] = frozenset(granted_session_ids)
    return TaskAuthContext(
        account=account,
        principal=TaskPrincipal(
            task_id=task_id,
            attempt=attempt,
            worker_id=worker_id,
            job_id=job_id if job_id is not None else uuid.uuid4(),
            grants=grants,
        ),
    )


def _provide_service(service: Any) -> Callable[[], Any]:
    """Return a FastAPI dependency override yielding one shared service."""
    return lambda: service


def build_cohort_test_app(account: Account | None = None) -> FastAPI:
    """Build a fake-backed FastAPI app wired for agent, session, and cohort APIs."""
    active_account = account or Account(id=uuid.uuid4(), name="ann")
    app = create_app(
        APISettings(
            DB_HOST="localhost",
            SECRET_ENCRYPTION_KEY="test-encryption-key",
            JWT_SIGNING_KEY="test-signing-key-0123456789abcdef",
        )
    )
    agent_repository = FakeAgentRepository()
    session_repository = FakeSessionRepository()
    cohort_repository = FakeCohortRepository()
    tag_repository = FakeTagRepository()
    cohort_version_repository = FakeCohortVersionRepository(
        cohorts=cohort_repository,
        sessions=session_repository,
        tags=tag_repository,
    )
    services: dict[Any, Any] = {
        get_agent_service: AgentService(repository=agent_repository),
        get_session_service: SessionService(
            repository=session_repository,
            task_repository=FakeTaskRepository(),
            agent_version_repository=FakeAgentVersionRepository(agent_repository),
            replay_repository=FakeReplayRepository(),
            import_repository=FakeImportRepository(),
            payload_store=build_payload_store().store,
        ),
        get_cohort_service: CohortService(
            repository=cohort_repository, agent_repository=agent_repository
        ),
        get_cohort_version_service: CohortVersionService(
            repository=cohort_version_repository,
            cohort_repository=cohort_repository,
            session_repository=session_repository,
        ),
        get_tag_service: TagService(repository=tag_repository),
    }
    for dependency, service in services.items():
        app.dependency_overrides[dependency] = _provide_service(service)
    auth_context = AuthContext(account=active_account)
    app.dependency_overrides[authorize] = _provide_service(auth_context)
    app.dependency_overrides[authorize_with_task] = _provide_service(auth_context)
    override_idempotency(app, active_account)
    return app


def build_account_test_app(actor: AuthContext) -> FastAPI:
    """Build a fake-backed FastAPI app wired for account and user APIs."""
    app = create_app(
        APISettings(
            AUTH_SCHEME=AuthScheme.LOCAL,
            DB_HOST="localhost",
            SECRET_ENCRYPTION_KEY="test-encryption-key",
            JWT_SIGNING_KEY="test-signing-key-0123456789abcdef",
        )
    )
    service = AccountService(
        repository=FakeAccountRepository(),
        password_hasher=FakePasswordHasher(),
        permission_service=PermissionService(AdminFlagPermissionProvider()),
    )
    app.dependency_overrides[get_account_service] = _provide_service(service)
    app.dependency_overrides[authorize] = _provide_service(actor)
    override_idempotency(app, actor.account)
    return app


async def seed_replay_baseline_session(
    services: ReplayServices, owner_id: uuid.UUID
) -> uuid.UUID:
    """Seed a recorded session with a runnable agent version and accuracy evaluator."""
    agent = await create_agent(services.agents, owner_id)
    version = await create_agent_version(
        services.agent_versions,
        agent_id=agent.id,
        owner_id=owner_id,
        run_spec=RunSpec(command="run.sh"),
    )
    plugin = await create_plugin(
        services.plugins, owner_id, kind=PluginKind.EVALUATOR, name="accuracy"
    )
    blob = await create_blob(services.blobs, owner_id, content=b"score")
    await services.plugins.create_version(
        plugin.id,
        ScriptPluginSource(blob_id=blob.id, entrypoint="score"),
        display_version=None,
    )
    session = await create_session(
        services.sessions,
        owner_id,
        agent_id=agent.id,
        agent_version_id=version.id,
        origin=SessionOrigin.RECORDED,
        status=SessionStatus.COMPLETED,
        inputs={"q": "hi"},
    )
    return session.id
