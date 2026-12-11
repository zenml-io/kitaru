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
"""Task use cases."""

import json
import logging
import uuid
from collections.abc import Callable, Sequence
from datetime import UTC, datetime, timedelta
from functools import partial
from typing import Any

from kitaru.api_models.v1.filter import FilterOp
from kitaru.api_models.v1.session import SessionStatus
from kitaru.api_models.v1.task import TaskStatus, TaskWaitReason
from kitaru.server.application.interfaces.job_repository import JobRepository
from kitaru.server.application.interfaces.plugin_repository import PluginRepository
from kitaru.server.application.interfaces.replay_repository import ReplayRepository
from kitaru.server.application.interfaces.session_repository import SessionRepository
from kitaru.server.application.interfaces.task_repository import TaskRepository
from kitaru.server.application.interfaces.worker_repository import WorkerRepository
from kitaru.server.application.models.auth import (
    AuthContext,
    TaskAuthContext,
    TaskPrincipal,
    WorkerAuthContext,
    WorkerPrincipal,
)
from kitaru.server.application.models.task import (
    ClaimedTask,
    TaskFilter,
    TaskPolicy,
    TaskUpdate,
)
from kitaru.server.application.services.resource_access import check_task_attempt
from kitaru.server.application.services.task_spec import TaskSpecBuilder
from kitaru.server.application.services.task_transitions import TaskTransitions
from kitaru.server.domain.base import NotFoundError, ValidationError
from kitaru.server.domain.plugin import IncompatiblePluginVersion
from kitaru.server.domain.task import (
    AgentTask,
    EvaluationTask,
    IllegalTaskStatusTransition,
    Task,
    TaskAccessDenied,
    TaskResultSessionMissing,
    TaskResultSessionNotCompleted,
    TaskResultTooLarge,
    TaskSpec,
    TaskUpdateRequiresStatus,
    stale_abandon_error,
)
from kitaru.server.domain.task_diagnostics import TaskDiagnostic, TaskDiagnostics
from kitaru.server.domain.worker import (
    WorkerAccessDenied,
    WorkerCredentialRequired,
    get_scope_mismatch,
)
from kitaru.server.filtering import FilterCondition

logger = logging.getLogger(__name__)


class TaskService:
    """Task use cases."""

    def __init__(
        self,
        repository: TaskRepository,
        worker_repository: WorkerRepository,
        session_repository: SessionRepository,
        job_repository: JobRepository,
        replay_repository: ReplayRepository,
        plugin_repository: PluginRepository,
        spec_builder: TaskSpecBuilder,
        transitions: TaskTransitions,
        policy: TaskPolicy,
        liveness_timeout_seconds: int = 60,
    ) -> None:
        """Initialize the service.

        Args:
            repository: Task repository.
            worker_repository: Worker repository.
            session_repository: Session repository.
            job_repository: Job repository.
            replay_repository: Replay repository.
            plugin_repository: Plugin repository, for evaluator specs.
            spec_builder: Task execution spec builder.
            transitions: Task transition dispatch.
            policy: Task execution policy.
            liveness_timeout_seconds: Worker heartbeat liveness window.
        """
        self._repository = repository
        self._workers = worker_repository
        self._sessions = session_repository
        self._jobs = job_repository
        self._plugins = plugin_repository
        self._replays = replay_repository
        self._spec_builder = spec_builder
        self._transitions = transitions
        self._policy = policy
        self._liveness_timeout_seconds = liveness_timeout_seconds

    async def get_diagnostics(
        self,
        job_id: uuid.UUID | None,
        experiment_run_id: uuid.UUID | None,
        actor: AuthContext,
    ) -> TaskDiagnostics:
        """Summarize pending work and incompatible worker requirements.

        Args:
            job_id: Restrict to one job.
            experiment_run_id: Restrict to a run's replay jobs.
            actor: Caller context.

        Raises:
            ValidationError: Both scope filters were supplied.
            JobNotFound: The requested job does not exist.

        Returns:
            Current coverage with bounded example ids and groups.
        """
        _ = actor
        if job_id is not None and experiment_run_id is not None:
            raise ValidationError("Specify job_id or experiment_run_id, not both")
        if job_id is not None:
            await self._jobs.get(job_id)
        run_jobs = None
        if experiment_run_id is not None:
            run_jobs = {
                replay.job_id
                for replay in await self._replays.list_by_experiment_run(
                    experiment_run_id
                )
                if replay.job_id is not None
            }
        cutoff = datetime.now(UTC) - timedelta(seconds=self._liveness_timeout_seconds)
        workers = await self._workers.list_live(cutoff)
        groups: dict[str, TaskDiagnostic] = {}
        pending_count = 0
        truncated = False
        cursor = None
        while True:
            tasks, cursor = await self._repository.query(
                TaskFilter(
                    job_id=job_id,
                    job_ids=sorted(run_jobs) if run_jobs is not None else None,
                    size=1000,
                    cursor=cursor,
                    sort="created:asc",
                    expression=FilterCondition(
                        field="status", op=FilterOp.EQ, value=TaskStatus.PENDING
                    ),
                )
            )
            for task in tasks:
                if task.cancel_requested_at is not None:
                    continue
                pending_count += 1
                mismatches = {
                    get_scope_mismatch(worker.scope, task) for worker in workers
                }
                reasons = (
                    []
                    if None in mismatches
                    else sorted(reason for reason in mismatches if reason is not None)
                    if workers
                    else [TaskWaitReason.NO_LIVE_WORKERS]
                )
                version_id = (
                    task.agent_version_id if isinstance(task, AgentTask) else None
                )
                key = json.dumps(
                    [task.kind, str(version_id), task.labels, reasons], sort_keys=True
                )
                group = groups.get(key)
                if group is None:
                    if len(groups) >= 100:
                        truncated = True
                        continue
                    group = TaskDiagnostic(
                        kind=task.kind,
                        agent_version_id=version_id,
                        labels=task.labels,
                        reasons=reasons,
                        task_ids=[],
                        job_ids=[],
                    )
                    groups[key] = group
                group.task_count += 1
                if len(group.task_ids) < 3:
                    group.task_ids.append(task.id)
                if len(group.job_ids) < 3 and task.job_id not in group.job_ids:
                    group.job_ids.append(task.job_id)
            if cursor is None:
                break
        return TaskDiagnostics(
            live_worker_count=len(workers),
            pending_task_count=pending_count,
            groups=list(groups.values()),
            truncated=truncated,
        )

    async def claim_tasks(
        self, max_tasks: int, actor: WorkerAuthContext
    ) -> list[ClaimedTask]:
        """Claim pending tasks matching the worker's scope.

        A claimed task whose inputs no longer resolve is canceled and left out
        of the batch. A claimed task pinned to a built-in plugin version this
        server cannot run is failed with that reason and left out of the batch.

        Args:
            max_tasks: Maximum number of tasks to claim.
            actor: Caller context.

        Raises:
            WorkerCredentialRequired: The caller holds no worker token.
            WorkerNotFound: No worker has the claiming principal's id.

        Returns:
            Claimed tasks paired with their execution specs and job owners.
        """
        if not isinstance(actor.principal, WorkerPrincipal):
            raise WorkerCredentialRequired()
        worker_id = actor.principal.worker_id
        worker = await self._workers.get(worker_id)
        now = datetime.now(UTC)
        await self._workers.update_last_seen_at(worker_id, now)
        claimed = await self._repository.claim_pending(
            worker.scope, worker_id, max_tasks, now
        )
        job_ids = sorted({task.job_id for task in claimed})
        owners = await self._jobs.get_many(job_ids)
        # Start the jobs in ascending id order so this transaction locks job
        # rows in the order the cancellation path locks them in.
        for job_id in job_ids:
            await self._transitions.start_job(job_id)
        results: list[ClaimedTask] = []
        for task in claimed:
            try:
                spec = await self._spec_builder.build_spec(task)
            except NotFoundError:
                # A task names its inputs by id, so one of them can be deleted
                # between the enqueue and this claim. The task is canceled and
                # left out of the batch, which drains its job the same way any
                # other terminal task does.
                await self._transitions.apply_status(
                    task, partial(Task.cancel, now=now)
                )
                continue
            except IncompatiblePluginVersion as exc:
                # The stored version stays readable. Fail the task so the
                # caller sees why it cannot run, and leave it out of the batch.
                await self._transitions.apply_status(
                    task,
                    partial(Task.fail, error=str(exc), result=None, now=now),
                )
                continue
            results.append(
                ClaimedTask(
                    task=task,
                    spec=spec,
                    job_owner_id=owners[task.job_id].owner_id,
                )
            )
        return results

    async def heartbeat_worker(
        self,
        worker_id: uuid.UUID,
        task_ids: Sequence[uuid.UUID],
        actor: WorkerAuthContext,
    ) -> list[uuid.UUID]:
        """Stamp the heartbeat on the tasks the caller still owns.

        A reported task the caller no longer owns, that no longer exists, that
        already reached a terminal status, or whose cancellation was requested
        on the task or on its job comes back for the worker to stop. A task
        the caller owns and is in flight but whose row a settlement
        transaction holds locked keeps running, unstamped for this tick.

        Args:
            worker_id: Id of the reporting worker.
            task_ids: Tasks the worker currently holds.
            actor: Caller context.

        Raises:
            WorkerAccessDenied: The caller's worker token does not name this
                worker.
            WorkerNotFound: No worker has this id.

        Returns:
            Ids of the reported tasks the worker should stop running.
        """
        if (
            not isinstance(actor.principal, WorkerPrincipal)
            or actor.principal.worker_id != worker_id
        ):
            raise WorkerAccessDenied(worker_id)
        now = datetime.now(UTC)
        await self._workers.update_last_seen_at(worker_id, now)
        stamped, skipped = await self._repository.stamp_heartbeats(
            task_ids, worker_id, now
        )
        cancel_task_ids: list[uuid.UUID] = []
        for task_id in task_ids:
            if task_id in skipped:
                continue
            if task_id not in stamped or stamped[task_id] is not None:
                cancel_task_ids.append(task_id)
        return cancel_task_ids

    async def get_task(self, task_id: uuid.UUID, actor: AuthContext) -> Task:
        """Get a task by id, carrying its effective status.

        An account principal reads any task. A task principal reads only its
        own task.

        Args:
            task_id: Id of the task.
            actor: Caller context.

        Raises:
            TaskAccessDenied: The caller's task token names a different task.
            TaskNotFound: No task has this id.

        Returns:
            Stored task.
        """
        if isinstance(actor.principal, TaskPrincipal) and (
            actor.principal.task_id != task_id
        ):
            raise TaskAccessDenied(task_id)
        task = await self._repository.get(task_id)
        return self._with_staleness(task, datetime.now(UTC))

    async def list_tasks(
        self, task_filter: TaskFilter, actor: AuthContext
    ) -> tuple[list[Task], str | None]:
        """List tasks matching a filter, each carrying its effective status.

        Args:
            task_filter: Filter and pagination parameters.
            actor: Caller context.

        Returns:
            Page of matching tasks and the next cursor.
        """
        _ = actor
        tasks, next_cursor = await self._repository.query(task_filter)
        now = datetime.now(UTC)
        return [self._with_staleness(task, now) for task in tasks], next_cursor

    async def get_spec(self, task_id: uuid.UUID, actor: AuthContext) -> TaskSpec:
        """Get the execution spec of a task.

        An account principal reads any spec. A task principal reads only its
        own task's spec.

        Args:
            task_id: Id of the task.
            actor: Caller context.

        Raises:
            TaskAccessDenied: The caller's task token names a different task.
            TaskNotFound: No task has this id.
            IncompatiblePluginVersion: The task names a built-in plugin
                version this server cannot run.

        Returns:
            Execution spec.
        """
        if isinstance(actor.principal, TaskPrincipal) and (
            actor.principal.task_id != task_id
        ):
            raise TaskAccessDenied(task_id)
        await check_task_attempt(actor, self._repository)
        task = await self._repository.get(task_id)
        return await self._spec_builder.build_spec(task)

    async def update_task(
        self, task_id: uuid.UUID, command: TaskUpdate, actor: TaskAuthContext
    ) -> Task:
        """Apply an executor transition, fenced by the caller's claimed attempt.

        Args:
            task_id: Id of the task.
            command: Transition to apply, built from the request's set fields.
            actor: Caller context.

        Raises:
            TaskAccessDenied: The caller holds no task token, or its task
                token names a different task.
            TaskNotFound: No task has this id.
            TaskUpdateRequiresStatus: The command carries no status.
            TaskAttemptMismatch: The token is fenced by an attempt the task
                has moved past.
            TaskResultTooLarge: The completion result exceeds the size cap.
            IllegalTaskStatusTransition: The status is not one an executor
                writes, or the transition is not allowed from the task's
                current status.

        Returns:
            Task carrying its new status.
        """
        if not isinstance(actor.principal, TaskPrincipal) or (
            actor.principal.task_id != task_id
        ):
            raise TaskAccessDenied(task_id)
        task = await self._repository.get(task_id, exclusive=True)
        if command.status is None:
            raise TaskUpdateRequiresStatus(task_id)
        task.check_attempt(actor.principal.attempt)
        now = datetime.now(UTC)
        transition: Callable[[Task], None]
        if command.status is TaskStatus.RUNNING:
            transition = partial(Task.start, now=now)
        elif command.status is TaskStatus.COMPLETED:
            self._check_result_size(command.result)
            await self._check_result_session(task)
            await self._check_result_spec(task, command.result)
            transition = partial(Task.complete, result=command.result, now=now)
        elif command.status is TaskStatus.FAILED:
            self._check_result_size(command.result)
            transition = partial(
                Task.fail, error=command.error, result=command.result, now=now
            )
        elif command.status is TaskStatus.TIMED_OUT:
            transition = partial(Task.time_out, error=command.error, now=now)
        elif command.status is TaskStatus.CANCELED:
            transition = partial(Task.cancel, now=now)
        else:
            raise IllegalTaskStatusTransition(task_id, task.status, command.status)
        return await self._apply_status(task, transition)

    async def list_stale_task_ids(self, now: datetime) -> list[uuid.UUID]:
        """Read the ids of in-flight tasks that stopped heartbeating.

        Takes no lock.

        Args:
            now: Current time.

        Returns:
            Ids of the stale tasks in ascending order.
        """
        cutoff = now - timedelta(seconds=self._policy.heartbeat_timeout_seconds)
        return await self._repository.list_stale_ids(
            cutoff, self._policy.sweep_batch_limit
        )

    async def sweep_stale_task(self, task_id: uuid.UUID, now: datetime) -> None:
        """Settle or requeue one in-flight task that stopped heartbeating.

        Locks the task row, then the result session row a requeue frees, then
        the job row. A task another sweep holds, or one that resumed
        reporting, is left alone.

        Args:
            task_id: Id of the candidate task.
            now: Current time.
        """
        cutoff = now - timedelta(seconds=self._policy.heartbeat_timeout_seconds)
        task = await self._repository.claim_stale(task_id, cutoff)
        if task is None:
            return
        if task.cancel_requested_at is not None:
            await self._apply_status(task, partial(Task.cancel, now=now))
        elif task.attempt < self._policy.retry_limit:
            await self._unlink_result_session(task)
            await self._apply_status(task, Task.requeue)
        else:
            await self._apply_status(
                task,
                partial(Task.abandon, error=stale_abandon_error(task.attempt), now=now),
            )

    async def list_unpropagated_cancel_job_ids(self) -> list[uuid.UUID]:
        """Read the ids of canceling jobs whose live tasks still owe the stamp.

        Takes no lock.

        Returns:
            Ids of the canceling jobs in ascending order.
        """
        return await self._jobs.list_unpropagated_cancel_ids(
            self._policy.sweep_batch_limit
        )

    async def propagate_job_cancel(self, job_id: uuid.UUID) -> None:
        """Carry a job's cancel request to its live tasks and settle it if drained.

        Locks the job's live task rows in one id-ordered acquisition, then
        the job row.

        Args:
            job_id: Id of the job.

        Raises:
            DBAPIError: Another transaction holds one of the task rows.
        """
        await self._transitions.request_jobs_cancel([job_id], nowait=True)

    async def _apply_status(
        self, task: Task, transition: Callable[[Task], None]
    ) -> Task:
        """Route a task transition through the single status write point.

        Args:
            task: Task to transition.
            transition: Domain method application deciding the new status.

        Returns:
            Stored task carrying its new status.
        """
        return await self._transitions.apply_status(task, transition)

    def _with_staleness(self, task: Task, now: datetime) -> Task:
        """Return a task carrying the status the next sweep would write.

        A read between the heartbeat timeout and the sweep tick that acts on
        it reports what the stored row will become rather than the attempt
        that stopped reporting.

        Args:
            task: Stored task.
            now: Current time.

        Returns:
            Task carrying its effective status.
        """
        return task.with_staleness(
            now, self._policy.heartbeat_timeout_seconds, self._policy.retry_limit
        )

    def _check_result_size(self, result: Any) -> None:
        """Require a result to stay within the configured size cap.

        Args:
            result: Result the transition carries.

        Raises:
            TaskResultTooLarge: The encoded result exceeds the cap.
        """
        if result is None:
            return
        encoded = json.dumps(result).encode("utf-8")
        if len(encoded) > self._policy.max_result_bytes:
            raise TaskResultTooLarge(self._policy.max_result_bytes)

    async def _check_result_spec(self, task: Task, result: Any) -> None:
        """Check an evaluator task's results against its version's spec.

        Args:
            task: Task about to complete.
            result: Result the completion carries.

        Raises:
            InvalidTaskResult: The result is not a list of valid evaluation
                results.
            EvaluationResultsBreakSpec: The version's spec is declared and the
                results break it.
        """
        if not isinstance(task, EvaluationTask):
            return
        try:
            version = await self._plugins.get_version_by_id(task.plugin_version_id)
        except NotFoundError:
            # The evaluator was deleted while its task ran, so no row will be
            # recorded and there is no spec left to hold the results to.
            return
        if version.spec is None or version.spec_origin is None:
            return
        violations = task.check_result_spec(result, version.spec, version.spec_origin)
        if violations:
            logger.warning(
                "Evaluator task %s returned results outside the inferred spec of "
                "evaluator version %s: %s",
                task.id,
                version.id,
                "; ".join(violations),
            )

    async def _check_result_session(self, task: Task) -> None:
        """Require an agent task's linked result session to exist and be completed.

        Args:
            task: Task about to complete.

        Raises:
            TaskResultSessionMissing: No session is linked.
            TaskResultSessionNotCompleted: The linked session is still in
                progress or failed.
        """
        if not isinstance(task, AgentTask):
            return
        session = await self._sessions.get_by_task_id(task.id, include_payloads=False)
        if session is None:
            raise TaskResultSessionMissing(task.id)
        if session.status is not SessionStatus.COMPLETED:
            raise TaskResultSessionNotCompleted(task.id, session.id)

    async def _unlink_result_session(self, task: Task) -> None:
        """Free the result session slot a requeued attempt left behind.

        Clears the replay's result session link too, when the task's job
        holds a replay.

        Args:
            task: Task about to be requeued.
        """
        if not isinstance(task, AgentTask):
            return
        # The replay's link is written together with the session, so no
        # session means nothing to clear on the replay either.
        session = await self._sessions.get_by_task_id(
            task.id, include_payloads=False, exclusive=True
        )
        if session is None:
            return
        session.unlink_task()
        await self._sessions.update(session)
        replay = await self._replays.get_by_job_id(task.job_id)
        if replay is not None:
            replay.unlink_result_session()
            await self._replays.update(replay)
