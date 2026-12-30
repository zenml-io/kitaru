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
"""Task status transition dispatch and job settlement."""

import uuid
from collections.abc import Callable, Sequence
from datetime import UTC, datetime

from kitaru.analytics.events import AnalyticsEvent
from kitaru.api_models.v1.job import JobStatus
from kitaru.api_models.v1.task import TaskOnFailure, TaskStatus
from kitaru.server.application.events import (
    EventDispatcher,
    JobsSettled,
    TaskTerminal,
)
from kitaru.server.application.interfaces.import_repository import ImportRepository
from kitaru.server.application.interfaces.job_repository import JobRepository
from kitaru.server.application.interfaces.plugin_repository import PluginRepository
from kitaru.server.application.interfaces.task_repository import TaskRepository
from kitaru.server.application.services import analytics_events
from kitaru.server.application.services.server_analytics import ServerAnalytics
from kitaru.server.domain.base import NotFoundError
from kitaru.server.domain.imports import Import
from kitaru.server.domain.job import Job
from kitaru.server.domain.plugin import Plugin
from kitaru.server.domain.task import AnalysisTask, EvaluationTask, ImportTask, Task


def _settlement_outcome(tasks: list[Task]) -> tuple[JobStatus, str | None]:
    """Decide the terminal status of a drained job.

    Args:
        tasks: Every task of the job, in creation order.

    Returns:
        Terminal job status and the error of the first counted failure.
    """
    for task in tasks:
        if task.counted_hard_failure:
            return JobStatus.FAILED, task.error
    for task in tasks:
        if task.status is TaskStatus.CANCELED:
            return JobStatus.CANCELED, None
    return JobStatus.COMPLETED, None


class TaskTransitions:
    """Single write point for task statuses and the job settlement it drives."""

    def __init__(
        self,
        task_repository: TaskRepository,
        job_repository: JobRepository,
        dispatcher: EventDispatcher,
        analytics: ServerAnalytics | None = None,
        plugin_repository: PluginRepository | None = None,
        import_repository: ImportRepository | None = None,
    ) -> None:
        """Initialize the dispatch.

        Args:
            task_repository: Task repository.
            job_repository: Job repository.
            dispatcher: Event dispatcher the transitions publish on.
            analytics: Analytics tracker, None skips tracking.
            plugin_repository: Plugin repository, None skips the plugin
                properties on tracked events.
            import_repository: Import repository, None skips tracking import
                task events.
        """
        self._tasks = task_repository
        self._jobs = job_repository
        self._dispatcher = dispatcher
        self._analytics = analytics
        self._plugins = plugin_repository
        self._imports = import_repository

    async def apply_status(
        self, task: Task, transition: Callable[[Task], None]
    ) -> Task:
        """Apply a task transition, publish it, and advance the owning job.

        The ordered sequence runs inside the caller's transaction: the
        transition is persisted, a terminal status publishes ``TaskTerminal``
        so subscribers can append work before the job is checked, and the job
        advances afterward, publishing ``JobsSettled`` when it settles. A
        non-terminal transition (running, requeued) never drains the job and
        never trips its abort-on-hard-failure check, so it skips the job row
        lock entirely.

        Args:
            task: Task to transition.
            transition: Domain method application deciding the new status.

        Raises:
            IllegalTaskStatusTransition: The transition is not allowed from
                the task's current status.

        Returns:
            Stored task carrying its new status.
        """
        stored = await self._write_transition(task, transition)
        if not stored.terminal:
            return stored
        job = await self.advance_job(stored.job_id, triggering_task=stored)
        await self._track_task_terminal(stored, job)
        return stored

    async def _write_transition(
        self, task: Task, transition: Callable[[Task], None]
    ) -> Task:
        """Persist a transition and publish TaskTerminal without advancing the job.

        Args:
            task: Task to transition.
            transition: Domain method application deciding the new status.

        Raises:
            IllegalTaskStatusTransition: The transition is not allowed from
                the task's current status.

        Returns:
            Stored task carrying its new status.
        """
        previous_status = task.status
        transition(task)
        stored = await self._tasks.update(task)
        if stored.terminal:
            await self._dispatcher.dispatch(
                TaskTerminal(task=stored, previous_status=previous_status)
            )
        return stored

    async def start_job(self, job_id: uuid.UUID) -> None:
        """Move a pending job to running, leaving an already started job alone.

        Args:
            job_id: Id of the job.

        Raises:
            JobNotFound: No job has this id.
        """
        job = await self._jobs.get(job_id, exclusive=True)
        if job.status is not JobStatus.PENDING:
            return
        job.start(datetime.now(UTC))
        await self._jobs.update(job)

    async def start_jobs(self, job_ids: Sequence[uuid.UUID]) -> None:
        """Move every pending job among the ids to running in one batch.

        Locks pending job rows in ascending id order so this transaction
        matches the lock order the cancellation path takes. Missing or
        already-started jobs are skipped.

        Args:
            job_ids: Ids of the jobs to start.
        """
        if not job_ids:
            return
        await self._jobs.start_pending(sorted(set(job_ids)), datetime.now(UTC))

    async def advance_job(
        self, job_id: uuid.UUID, *, triggering_task: Task | None = None
    ) -> Job:
        """Stamp an abort failure on the job and settle it once its tasks drain.

        Locks the job row and no task row.

        Args:
            job_id: Id of the job.
            triggering_task: Terminal task whose transition triggered this
                check, when known. Avoids hydrating every sibling task while
                non-terminal tasks remain.

        Raises:
            JobNotFound: No job has this id.

        Returns:
            Loaded job, settled if this call drained its tasks.
        """
        job = await self._jobs.get(job_id, exclusive=True)
        if job.settled:
            return job
        # Check live tasks after acquiring the job row lock so concurrent task
        # settlements serialize on the lock and see committed terminal states.
        if await self._tasks.has_non_terminal(job_id):
            if triggering_task is not None:
                if (
                    job.cancel_requested_at is None
                    and triggering_task.counted_hard_failure
                    and triggering_task.on_failure is TaskOnFailure.ABORT
                ):
                    job.request_cancel(datetime.now(UTC))
                    await self._jobs.update(job)
                return job
            tasks = await self._tasks.list_by_job(job_id)
            await self._request_cancel_on_abort(job, tasks)
            return job
        tasks = await self._tasks.list_by_job(job_id)
        await self._request_cancel_on_abort(job, tasks)
        return await self._settle_drained_job(job, tasks)

    async def _request_cancel_on_abort(self, job: Job, tasks: list[Task]) -> None:
        """Stamp the job's cancel request when one of its aborting tasks failed.

        Locks no task row, so live siblings keep their status until the
        sweep's propagation backstop reaches them.

        Args:
            job: Job loaded under its row lock.
            tasks: Every task of the job.
        """
        if job.settled or job.cancel_requested_at is not None:
            return
        if not any(
            task.counted_hard_failure and task.on_failure is TaskOnFailure.ABORT
            for task in tasks
        ):
            return
        job.request_cancel(datetime.now(UTC))
        await self._jobs.update(job)

    async def _settle_drained_job(self, job: Job, tasks: list[Task]) -> Job:
        """Settle a locked job once every one of its tasks is terminal.

        Args:
            job: Job loaded under its row lock.
            tasks: Every task of the job, read after the job row lock.

        Returns:
            Job, settled if this call drained its tasks.
        """
        if job.settled:
            return job
        if not tasks or not all(task.terminal for task in tasks):
            return job
        status, error = _settlement_outcome(tasks)
        return await self._settle_and_dispatch(job, status, error, tasks)

    async def _settle_and_dispatch(
        self, job: Job, status: JobStatus, error: str | None, tasks: list[Task]
    ) -> Job:
        """Settle a locked job, track its completion, persist it, and dispatch it.

        Args:
            job: Job loaded under its row lock.
            status: Terminal status to settle on.
            error: Error the job settled with.
            tasks: Every task of the job, for the analytics event.

        Returns:
            Stored job, settled.
        """
        job.settle(status, error, datetime.now(UTC))
        if self._analytics is not None:
            self._analytics.track(
                job.owner_id,
                AnalyticsEvent.JOB_COMPLETED,
                analytics_events.build_job_completed_properties(job, tasks),
            )
        settled = await self._jobs.update(job)
        await self._dispatcher.dispatch(JobsSettled(jobs=[settled]))
        return settled

    async def _cancel_pending_tasks(
        self, job_ids: Sequence[uuid.UUID], now: datetime
    ) -> None:
        """Move each still-pending task of the jobs straight to canceled.

        Args:
            job_ids: Ids the tasks belong to.
            now: Current time.
        """
        canceled = await self._tasks.cancel_pending(job_ids, now)
        for task in canceled:
            await self._dispatcher.dispatch(
                TaskTerminal(task=task, previous_status=TaskStatus.PENDING)
            )

    async def request_jobs_cancel(
        self,
        job_ids: Sequence[uuid.UUID],
        nowait: bool = False,
        dispatch_settled: bool = True,
    ) -> None:
        """Stamp the cancel request on each job, cancel pending tasks, and settle.

        Locks the jobs' live task rows in one id-ordered acquisition, then
        their job rows. A job id matching no job, or a settled job, is
        skipped. Cancelling the pending tasks can leave a job with nothing
        live left, so the drained jobs settle here rather than in each caller.

        Args:
            job_ids: Ids of the jobs.
            nowait: Whether to fail instead of waiting when another
                transaction holds one of the task rows.
            dispatch_settled: Whether the settlement of the drained jobs
                publishes ``JobsSettled``.

        Raises:
            DBAPIError: ``nowait`` is set and a task row is held elsewhere.
        """
        now = datetime.now(UTC)
        await self._tasks.lock_by_jobs(job_ids, nowait=nowait)
        await self._tasks.stamp_cancel_requested(job_ids, now)
        await self._cancel_pending_tasks(job_ids, now)
        jobs = await self._jobs.get_many_locked(job_ids)
        canceling: list[Job] = []
        for job_id in job_ids:
            job = jobs.get(job_id)
            if job is None or job.settled:
                continue
            job.request_cancel(now)
            canceling.append(job)
        if canceling:
            await self._jobs.update_many(canceling)
        await self.settle_jobs_if_drained(job_ids, dispatch=dispatch_settled)

    async def settle_jobs_if_drained(
        self, job_ids: Sequence[uuid.UUID], dispatch: bool = True
    ) -> None:
        """Settle every drained job among many in one bulk read and one bulk write.

        Locks the job rows in one id-ordered acquisition and no task row. A
        job that already settled, or still has a non-terminal task, is left
        untouched.

        Args:
            job_ids: Ids of the jobs.
            dispatch: Whether the newly settled jobs publish a single
                ``JobsSettled``.
        """
        if not job_ids:
            return
        jobs = await self._jobs.get_many_locked(job_ids)
        tasks_by_job = await self._tasks.list_by_jobs(job_ids)
        settled: list[Job] = []
        for job_id in job_ids:
            job = jobs.get(job_id)
            if job is None or job.settled:
                continue
            tasks = tasks_by_job.get(job_id, [])
            if not tasks or not all(task.terminal for task in tasks):
                continue
            status, error = _settlement_outcome(tasks)
            job.settle(status, error, datetime.now(UTC))
            if self._analytics is not None:
                self._analytics.track(
                    job.owner_id,
                    AnalyticsEvent.JOB_COMPLETED,
                    analytics_events.build_job_completed_properties(job, tasks),
                )
            settled.append(job)
        if not settled:
            return
        stored = await self._jobs.update_many(settled)
        if dispatch:
            await self._dispatcher.dispatch(JobsSettled(jobs=stored))

    async def expire_pending_job(
        self, job_id: uuid.UUID, cutoff: datetime, error: str, now: datetime
    ) -> None:
        """Cancel a job's pending tasks and settle it canceled if still unclaimed.

        Locks the job's live task rows in the same order as
        ``request_jobs_cancel``, then its job row. A job no longer pending, or
        one created after the cutoff, is left untouched.

        Args:
            job_id: Id of the job.
            cutoff: Bound the job's creation must be older than.
            error: Error the job settles with.
            now: Current time.

        Raises:
            DBAPIError: Another transaction holds one of the task rows.
        """
        await self._tasks.lock_by_jobs([job_id], nowait=True)
        job = await self._jobs.get(job_id, exclusive=True)
        assert job.created is not None
        if job.status is not JobStatus.PENDING or job.created >= cutoff:
            return
        await self._tasks.stamp_cancel_requested([job_id], now)
        await self._cancel_pending_tasks([job_id], now)
        job.request_cancel(now)
        tasks = await self._tasks.list_by_job(job_id)
        await self._settle_and_dispatch(job, JobStatus.CANCELED, error, tasks)

    async def cancel_job(self, job_id: uuid.UUID) -> Job:
        """Stamp the cancel request on a job and settle it if that drained it.

        Args:
            job_id: Id of the job.

        Raises:
            JobNotFound: No job has this id.

        Returns:
            Stored job carrying the cancel request.
        """
        await self.request_jobs_cancel([job_id])
        # The cancel already settled the job if it drained it, so this reads
        # the stored row back rather than deciding anything.
        return await self._jobs.get(job_id)

    async def _track_task_terminal(self, task: Task, job: Job) -> None:
        """Track a task's transition to a terminal status by kind.

        Args:
            task: Task that just transitioned to a terminal status.
            job: Owning job of the task.
        """
        if self._analytics is None:
            return
        if isinstance(task, ImportTask):
            import_ = await self._get_task_import(task.import_id)
            if import_ is None:
                return
            plugin = (
                await self._get_task_plugin(import_.importer_version_id)
                if import_.importer_version_id is not None
                else None
            )
            self._analytics.track(
                job.owner_id,
                AnalyticsEvent.IMPORT_COMPLETED,
                analytics_events.build_import_completed_properties(
                    task, plugin, import_
                ),
            )
        elif isinstance(task, EvaluationTask):
            self._analytics.track(
                job.owner_id,
                AnalyticsEvent.EVALUATION_COMPLETED,
                analytics_events.build_evaluation_completed_properties(
                    task, await self._get_task_plugin(task.plugin_version_id)
                ),
            )
        elif isinstance(task, AnalysisTask):
            self._analytics.track(
                job.owner_id,
                AnalyticsEvent.ANALYSIS_COMPLETED,
                analytics_events.build_analysis_completed_properties(
                    task,
                    await self._get_task_plugin(task.plugin_version_id),
                    await self._get_task_import(task.import_id),
                ),
            )

    async def _get_task_import(self, import_id: uuid.UUID | None) -> Import | None:
        """Load the import behind an import or analysis task.

        Args:
            import_id: Id of the import the task names, if any.

        Returns:
            Stored import, or None without an import id, without an import
            repository, and when the import has been deleted since the task
            named it.
        """
        if import_id is None or self._imports is None:
            return None
        try:
            return await self._imports.get(import_id)
        except NotFoundError:
            return None

    async def _get_task_plugin(self, plugin_version_id: uuid.UUID) -> Plugin | None:
        """Load the plugin behind a task's plugin version.

        Args:
            plugin_version_id: Id of the plugin version the task ran.

        Returns:
            Stored plugin, or None without a plugin repository and None when
            the version has been deleted since the task named it.
        """
        if self._plugins is None:
            return None
        try:
            version = await self._plugins.get_version_by_id(plugin_version_id)
            return await self._plugins.get(version.plugin_id)
        except NotFoundError:
            return None
