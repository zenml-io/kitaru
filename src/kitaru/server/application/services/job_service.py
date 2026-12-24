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
"""Job use cases and the job-and-task composition the command endpoints run."""

import uuid
from collections.abc import Sequence
from datetime import datetime

from kitaru.api_models.v1.filter import FilterOp
from kitaru.api_models.v1.job import JobKind
from kitaru.api_models.v1.session import SessionStatus
from kitaru.api_models.v1.task import TaskOnFailure
from kitaru.server.application.interfaces.agent_version_repository import (
    AgentVersionRepository,
)
from kitaru.server.application.interfaces.cohort_version_repository import (
    CohortVersionRepository,
)
from kitaru.server.application.interfaces.connection_repository import (
    ConnectionRepository,
)
from kitaru.server.application.interfaces.job_repository import JobRepository
from kitaru.server.application.interfaces.plugin_repository import PluginRepository
from kitaru.server.application.interfaces.session_repository import SessionRepository
from kitaru.server.application.interfaces.task_repository import TaskRepository
from kitaru.server.application.models.auth import AuthContext
from kitaru.server.application.models.job import (
    AnalysisCreate,
    EvaluationBatchCreate,
    JobFilter,
    SessionRunCreate,
)
from kitaru.server.application.models.session import SessionFilter
from kitaru.server.application.models.task import TaskFilter, TaskPolicy
from kitaru.server.application.services.agent_version_resolution import (
    resolve_runnable_agent_version,
)
from kitaru.server.application.services.analyzer_resolution import validate_analyzers
from kitaru.server.application.services.evaluator_resolution import validate_evaluators
from kitaru.server.application.services.import_pipeline import build_analysis_task
from kitaru.server.application.services.plugin_resolution import get_plugin_task_labels
from kitaru.server.application.services.task_transitions import TaskTransitions
from kitaru.server.domain.base import ValidationError
from kitaru.server.domain.job import Job, JobAlreadySettled, JobNotSettled
from kitaru.server.domain.session import Session
from kitaru.server.domain.task import (
    RESERVED_LABEL_PREFIX,
    AgentTask,
    EvaluationTask,
    Task,
)
from kitaru.server.filtering import (
    AndExpression,
    FilterCondition,
)

AGENT_VERSION_LABEL = f"{RESERVED_LABEL_PREFIX}agent_version"
LEGACY_AGENT_VERSION_LABEL = "agent_version"
SESSION_NAME_ENV = "KITARU_SESSION_NAME"


def get_agent_task_labels(agent_version_id: uuid.UUID) -> dict[str, str]:
    """Build the labels stamped on a task running an agent version.

    Args:
        agent_version_id: Id of the agent version.

    Returns:
        Labels.
    """
    value = str(agent_version_id)
    return {AGENT_VERSION_LABEL: value, LEGACY_AGENT_VERSION_LABEL: value}


async def add_tasks(
    tasks: list[Task], repository: JobRepository, task_repository: TaskRepository
) -> list[Task]:
    """Append many tasks to an unsettled job under one job row lock.

    Shared with the replay pipeline, which appends tasks to a replay's job
    from outside the request that created it. Every task must belong to the
    same job, so the settled check taken under the one lock covers all of
    them.

    Args:
        tasks: Tasks to append, every one belonging to the same job.
        repository: Job repository.
        task_repository: Task repository.

    Raises:
        JobNotFound: No job has the tasks' job id.
        JobAlreadySettled: The job already reached a terminal status.

    Returns:
        Created tasks, in the given order.
    """
    if not tasks:
        return []
    job = await repository.get(tasks[0].job_id, exclusive=True)
    if job.settled:
        raise JobAlreadySettled(job.id)
    return [await task_repository.create(task) for task in tasks]


async def add_task(
    task: Task, repository: JobRepository, task_repository: TaskRepository
) -> Task:
    """Append a task to an unsettled job.

    Args:
        task: Task to append.
        repository: Job repository.
        task_repository: Task repository.

    Raises:
        JobNotFound: No job has the task's job id.
        JobAlreadySettled: The job already reached a terminal status.

    Returns:
        Created task.
    """
    created = await add_tasks([task], repository, task_repository)
    return created[0]


class JobService:
    """Job use cases."""

    def __init__(
        self,
        repository: JobRepository,
        task_repository: TaskRepository,
        session_repository: SessionRepository,
        agent_version_repository: AgentVersionRepository,
        cohort_version_repository: CohortVersionRepository,
        plugin_repository: PluginRepository,
        connection_repository: ConnectionRepository,
        transitions: TaskTransitions,
        policy: TaskPolicy,
    ) -> None:
        """Initialize the service.

        Args:
            repository: Job repository.
            task_repository: Task repository.
            session_repository: Session repository.
            agent_version_repository: Agent version repository.
            cohort_version_repository: Cohort version repository, for the
                sessions of a cohort version being evaluated.
            plugin_repository: Plugin repository, for evaluator resolution.
            connection_repository: Connection repository, for evaluator
                resolution.
            transitions: Task transition dispatch.
            policy: Task execution policy.
        """
        self._repository = repository
        self._tasks = task_repository
        self._sessions = session_repository
        self._agent_versions = agent_version_repository
        self._cohort_versions = cohort_version_repository
        self._plugins = plugin_repository
        self._connections = connection_repository
        self._transitions = transitions
        self._policy = policy

    @property
    def evaluation_pair_limit(self) -> int:
        """Most session and evaluator pairs one evaluation job may hold."""
        return self._policy.evaluation_pair_limit

    async def get_job(self, job_id: uuid.UUID, actor: AuthContext) -> Job:
        """Get a job by id.

        Args:
            job_id: Id of the job.
            actor: Caller context.

        Raises:
            JobNotFound: No job has this id.

        Returns:
            Stored job.
        """
        _ = actor
        return await self._repository.get(job_id)

    async def get_jobs(
        self, job_ids: Sequence[uuid.UUID], actor: AuthContext
    ) -> list[Job]:
        """Get jobs by id.

        Args:
            job_ids: Ids of the jobs.
            actor: Caller context.

        Returns:
            Stored jobs in the order of the ids, leaving out missing ones.
        """
        _ = actor
        jobs = await self._repository.get_many(job_ids)
        return [jobs[job_id] for job_id in job_ids if job_id in jobs]

    async def list_jobs(
        self, job_filter: JobFilter, actor: AuthContext
    ) -> tuple[list[Job], str | None]:
        """List jobs matching a filter.

        Args:
            job_filter: Filter and pagination parameters.
            actor: Caller context.

        Returns:
            Page of matching jobs and the next cursor.
        """
        _ = actor
        return await self._repository.query(job_filter)

    async def list_job_tasks(
        self, job_id: uuid.UUID, task_filter: TaskFilter, actor: AuthContext
    ) -> tuple[list[Task], str | None]:
        """List the tasks of a job.

        Args:
            job_id: Id of the job.
            task_filter: Filter and pagination parameters.
            actor: Caller context.

        Raises:
            JobNotFound: No job has this id.

        Returns:
            Page of matching tasks and the next cursor.
        """
        _ = actor
        await self._repository.get(job_id)
        return await self._tasks.query(
            task_filter.model_copy(update={"job_id": job_id})
        )

    async def cancel_job(self, job_id: uuid.UUID, actor: AuthContext) -> Job:
        """Request cancellation of a job and cancel its pending tasks.

        Claimed and running tasks keep their status and carry the request
        until their worker or the staleness sweep writes a terminal value.

        Args:
            job_id: Id of the job.
            actor: Caller context.

        Raises:
            JobNotFound: No job has this id.
            JobAlreadySettled: The job already reached a terminal status.

        Returns:
            Job carrying the cancel request.
        """
        _ = actor
        job = await self._repository.get(job_id)
        if job.settled:
            raise JobAlreadySettled(job_id)
        return await self._transitions.cancel_job(job_id)

    async def list_expired_pending_job_ids(self, cutoff: datetime) -> list[uuid.UUID]:
        """Read the ids of pending jobs created before a cutoff.

        Takes no lock.

        Args:
            cutoff: Bound the job's creation must be older than.

        Returns:
            Ids of the expired pending jobs in ascending order.
        """
        return await self._repository.list_expired_pending_ids(
            cutoff, self._policy.sweep_batch_limit
        )

    async def expire_pending_job(
        self, job_id: uuid.UUID, cutoff: datetime, error: str, now: datetime
    ) -> None:
        """Cancel one pending job's tasks and settle it if still unclaimed.

        Locks the job's live task rows, then its job row. A job a worker
        claimed, or one created after the cutoff, is left alone.

        Args:
            job_id: Id of the candidate job.
            cutoff: Bound the job's creation must be older than.
            error: Error the job settles with.
            now: Current time.

        Raises:
            DBAPIError: Another transaction holds one of the task rows.
        """
        await self._transitions.expire_pending_job(job_id, cutoff, error, now)

    async def delete_job(self, job_id: uuid.UUID, actor: AuthContext) -> None:
        """Delete a settled job, cascading its tasks.

        Args:
            job_id: Id of the job.
            actor: Caller context.

        Raises:
            JobNotFound: No job has this id.
            JobNotSettled: The job has not reached a terminal status.
        """
        _ = actor
        job = await self._repository.get(job_id)
        if not job.settled:
            raise JobNotSettled(job_id)
        await self._repository.delete(job_id)

    async def create_job(self, kind: JobKind, actor: AuthContext) -> Job:
        """Create an empty pending job owned by the caller.

        Args:
            kind: Workflow creating the job.
            actor: Caller context.

        Returns:
            Created job.
        """
        return await self._repository.create(Job(owner_id=actor.account.id, kind=kind))

    async def add_task(self, task: Task) -> Task:
        """Append a task to an unsettled job.

        Args:
            task: Task to append.

        Raises:
            JobNotFound: No job has the task's job id.
            JobAlreadySettled: The job already reached a terminal status.

        Returns:
            Created task.
        """
        return await add_task(task, self._repository, self._tasks)

    async def create_session_run(
        self, command: SessionRunCreate, actor: AuthContext
    ) -> Job:
        """Create a job running one agent task on an agent version.

        Args:
            command: Fields for the run.
            actor: Caller context.

        Raises:
            AgentVersionNotFound: No agent version has this id.
            AgentVersionWithoutRunSpec: The agent version carries no run spec.

        Returns:
            Created job.
        """
        agent_version = await resolve_runnable_agent_version(
            command.agent_version_id, self._agent_versions
        )
        job = await self.create_job(JobKind.SESSION_RUN, actor)
        env = {SESSION_NAME_ENV: command.name} if command.name is not None else {}
        await self.add_task(
            AgentTask(
                job_id=job.id,
                agent_version_id=agent_version.id,
                inputs=command.inputs,
                labels=get_agent_task_labels(agent_version.id),
                env=env,
            )
        )
        return job

    async def create_evaluations(
        self, command: EvaluationBatchCreate, actor: AuthContext
    ) -> Job:
        """Create a job scoring every input session with every evaluator.

        Every pair is a `continue` task, so one failed scoring never cancels
        the rest and the job outcome reports whether all of them scored.

        Args:
            command: Sessions to score and evaluators to score them with.
            actor: Caller context.

        Raises:
            ValidationError: The pair count exceeds the cap, the cohort
                version has no sessions, an input session does not exist,
                the input sessions do not all belong to one agent, or a
                config is scoped to another agent.
            CohortVersionIdNotFound: No cohort version has the given id.
            SessionNotEvaluatable: An input session is in progress.
            PluginNotFound: A config names an unknown evaluator.
            PluginVersionNotFound: A config names an unknown version.

        Returns:
            Created job.
        """
        session_count = len(command.input_session_ids)
        if command.cohort_version_id is not None:
            cohort_version = await self._cohort_versions.get(command.cohort_version_id)
            if cohort_version.session_count == 0:
                raise ValidationError(
                    f"Cohort version {cohort_version.id} has no sessions"
                )
            session_count = cohort_version.session_count
        pairs = session_count * len(command.evaluators)
        if pairs > self._policy.evaluation_pair_limit:
            raise ValidationError(
                f"Evaluation request holds {pairs} pairs, the cap is "
                f"{self._policy.evaluation_pair_limit}"
            )
        input_session_ids = (
            await self._cohort_versions.list_session_ids(command.cohort_version_id)
            if command.cohort_version_id is not None
            else command.input_session_ids
        )
        stored = await self._sessions.get_many(
            input_session_ids, include_payloads=False
        )
        for session_id in input_session_ids:
            session = stored.get(session_id)
            if session is None:
                raise ValidationError(f"Session {session_id} was not found")
            session.check_evaluate()
        agent_ids = {session.agent_id for session in stored.values()}
        if len(agent_ids) > 1:
            raise ValidationError("Input sessions must belong to a single agent")
        evaluators = await validate_evaluators(
            command.evaluators,
            self._plugins,
            self._connections,
            next(iter(agent_ids)),
            actor,
        )
        job = await self.create_job(JobKind.EVALUATION, actor)
        # The job was just created in this call and cannot have settled yet, so
        # the pair tasks skip add_task's redundant settled check.
        tasks: list[Task] = [
            EvaluationTask(
                job_id=job.id,
                plugin_version_id=evaluator.evaluator_version_id,
                input_session_id=session_id,
                connection_id=evaluator.connection_id,
                labels=get_plugin_task_labels(
                    evaluator.evaluator,
                    evaluator.provider,
                    evaluator.requires_credentials,
                ),
                params=evaluator.params,
                on_failure=TaskOnFailure.CONTINUE,
            )
            for session_id in input_session_ids
            for evaluator in evaluators
        ]
        await self._tasks.create_many(tasks)
        return job

    async def create_analyses(self, command: AnalysisCreate, actor: AuthContext) -> Job:
        """Create a job running every analyzer over one agent's selected sessions.

        The selection is resolved once, here, into a session group every task
        reads, so a job that waits in the queue still reads the sessions that
        matched when it was created. Sessions still in progress are left out.

        Args:
            command: Agent, session filter, and analyzers to run.
            actor: Caller context.

        Raises:
            ValidationError: No finished session of the agent matches the
                filter, more sessions match than the cap allows, or two
                analyzer configs resolve to the same plugin version.
            PluginNotFound: An analyzer config names an unknown plugin.
            PluginVersionNotFound: An analyzer config names an unknown
                version.
            ConnectionNotFound: An analyzer config names an unknown
                connection.

        Returns:
            Created job.
        """
        analyzers = await validate_analyzers(
            command.analyzers, self._plugins, self._connections, actor
        )
        expression = AndExpression(
            operands=(
                FilterCondition(
                    field="agent_id", op=FilterOp.EQ, value=command.agent_id
                ),
                FilterCondition(
                    field="status", op=FilterOp.NE, value=SessionStatus.IN_PROGRESS
                ),
                *(() if command.filter is None else (command.filter,)),
            )
        )
        sessions = await self._get_capped_sessions(
            expression, self._policy.analysis_session_limit
        )
        if not sessions:
            raise ValidationError(
                f"No finished session of agent {command.agent_id} matches the filter"
            )
        job = await self.create_job(JobKind.ANALYSIS, actor)
        session_group_id = await self._sessions.create_group(
            job.id, [session.id for session in sessions]
        )
        # The job was just created in this call and cannot have settled yet, so
        # the tasks skip add_tasks' settled check.
        tasks: list[Task] = [
            await build_analysis_task(
                analyzer,
                job.id,
                len(sessions),
                agent_id=command.agent_id,
                import_id=None,
                session_group_id=session_group_id,
            )
            for analyzer in analyzers
        ]
        await self._tasks.create_many(tasks)
        if all(task.terminal for task in tasks):
            return await self._transitions.advance_job(job.id)
        return job

    async def _get_capped_sessions(
        self, expression: AndExpression, limit: int
    ) -> list[Session]:
        """List the sessions matching a filter, refusing more than a cap.

        Args:
            expression: Session filter expression.
            limit: Most sessions the caller may select.

        Raises:
            ValidationError: More sessions match than the cap allows.

        Returns:
            Matching sessions, without payloads.
        """
        sessions: list[Session] = []
        cursor: str | None = None
        while True:
            page, cursor = await self._sessions.query(
                SessionFilter(expression=expression, cursor=cursor, size=1000),
                include_payloads=False,
            )
            sessions.extend(page)
            if len(sessions) > limit:
                raise ValidationError(
                    f"The filter matches more than {limit} sessions, the cap is {limit}"
                )
            if not page or cursor is None:
                return sessions
