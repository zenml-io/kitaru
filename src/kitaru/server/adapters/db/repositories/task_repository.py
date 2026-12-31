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
"""SQL task repository."""

import uuid
from collections.abc import Mapping, Sequence
from datetime import datetime
from functools import partial

from sqlalchemy import (
    ColumnElement,
    Text,
    and_,
    exists,
    func,
    not_,
    or_,
    select,
    true,
    union_all,
    update,
)
from sqlalchemy.dialects.postgresql import ARRAY, aggregate_order_by

from kitaru.api_models.v1.task import TaskKind, TaskOnFailure, TaskStatus
from kitaru.api_models.v1.worker import WorkerScope
from kitaru.server.adapters.db.filtering import FilterBinding, compile_filter_expression
from kitaru.server.adapters.db.orm.job import JobORM
from kitaru.server.adapters.db.orm.task import (
    HARD_FAILURE_STATUS_VALUES,
    TASK_EVALUATOR_PAIR_UNIQUE_CONSTRAINT,
    TERMINAL_STATUS_VALUES,
    TaskORM,
)
from kitaru.server.adapters.db.pagination import IdOrder, paginate
from kitaru.server.adapters.db.repositories.base import (
    EXCLUSIVE_ROW_LOCK,
    BaseSQLRepository,
    ConstraintErrors,
)
from kitaru.server.application.models.task import TaskFilter, TaskSettlementStats
from kitaru.server.domain.base import NotFoundError
from kitaru.server.domain.task import DuplicateEvaluationTask, Task, TaskNotFound
from kitaru.server.domain.worker import get_effective_selectors

IN_FLIGHT_STATUS_VALUES = [TaskStatus.CLAIMED.value, TaskStatus.RUNNING.value]

_LAST_SEEN = func.coalesce(TaskORM.heartbeat_at, TaskORM.claimed_at)

TASK_FILTER_BINDINGS: Mapping[str, FilterBinding] = {
    "id": TaskORM.id,
    "job_id": TaskORM.job_id,
    "kind": TaskORM.kind,
    "status": TaskORM.status,
    "worker_id": TaskORM.worker_id,
}


def _claim_terms(scope: WorkerScope) -> list[ColumnElement[bool]]:
    """Build the claim conditions of a scope, one per bounded index scan.

    A scope claiming everything collapses to one unconditioned term over the
    whole pending queue.

    Args:
        scope: Claim scope stored on the worker row.

    Returns:
        Conditions, each read by its own bounded index scan.
    """
    if scope.claims_everything:
        return [true()]
    terms: list[ColumnElement[bool]] = []
    for claim in scope.claims:
        if claim.agent_version_id is not None:
            terms.append(TaskORM.agent_version_id == claim.agent_version_id)
        else:
            terms.append(TaskORM.kind == claim.kind.value)
    return terms


def _residual_conditions(scope: WorkerScope) -> list[ColumnElement[bool]]:
    """Build the claim conditions a worker scope adds beyond its claims.

    Args:
        scope: Claim scope stored on the worker row.

    Returns:
        Conditions to AND into every claim term's query.
    """
    conditions: list[ColumnElement[bool]] = []
    if scope.job_id is not None:
        conditions.append(TaskORM.job_id == scope.job_id)
    for selector in get_effective_selectors(scope):
        matches_value = TaskORM.labels[selector.key].astext.in_(selector.values)
        if selector.required:
            conditions.append(matches_value)
        else:
            conditions.append(
                or_(not_(TaskORM.labels.has_key(selector.key)), matches_value)
            )
    return conditions


def _find_repeated_evaluator_pair(
    rows: Sequence[TaskORM],
) -> tuple[uuid.UUID, uuid.UUID, uuid.UUID] | None:
    """Find the first (job_id, input_session_id, plugin_version_id) rows repeat.

    A row with no input session or plugin version is skipped, since the
    unique key treats a NULL as distinct from every other value.

    Args:
        rows: Rows of one insert.

    Returns:
        First repeated key, None when no two rows share one.
    """
    seen: set[tuple[uuid.UUID, uuid.UUID, uuid.UUID]] = set()
    for row in rows:
        if row.input_session_id is None or row.plugin_version_id is None:
            continue
        key = (row.job_id, row.input_session_id, row.plugin_version_id)
        if key in seen:
            return key
        seen.add(key)
    return None


class SQLTaskRepository(BaseSQLRepository[TaskORM]):
    """Task repository backed by the application database."""

    orm_class = TaskORM

    def _not_found(self, entity_id: uuid.UUID) -> NotFoundError:
        """Build the not-found error for an id.

        Args:
            entity_id: Id of the missing row.

        Returns:
            Not-found error.
        """
        return TaskNotFound(entity_id)

    async def create(self, task: Task) -> Task:
        """Persist a new task.

        Args:
            task: Task to store.

        Raises:
            DuplicateEvaluationTask: The job already holds an evaluator task
                for this input session and plugin version.

        Returns:
            Stored task with timestamps set.
        """
        row = TaskORM.from_domain(task)
        await self._add(
            row,
            {
                TASK_EVALUATOR_PAIR_UNIQUE_CONSTRAINT: lambda: DuplicateEvaluationTask(
                    row.job_id, row.input_session_id, row.plugin_version_id
                )
            },
        )
        return row.to_domain()

    async def create_many(self, tasks: list[Task]) -> list[Task]:
        """Persist many new tasks in one round trip.

        Args:
            tasks: Tasks to store.

        Raises:
            DuplicateEvaluationTask: Two of the tasks are evaluator tasks of
                one job for the same input session and plugin version.

        Returns:
            Stored tasks with timestamps set, in the same order.
        """
        if not tasks:
            return []
        rows = [TaskORM.from_domain(task) for task in tasks]
        pair = _find_repeated_evaluator_pair(rows)
        # A clash with a stored task leaves no pair in the batch to name, so it
        # propagates untranslated rather than naming the wrong pair.
        constraints: ConstraintErrors | None = None
        if pair is not None:
            constraints = {
                TASK_EVALUATOR_PAIR_UNIQUE_CONSTRAINT: partial(
                    DuplicateEvaluationTask, *pair
                )
            }
        await self._add_all(rows, constraints)
        return [row.to_domain() for row in rows]

    async def get(self, task_id: uuid.UUID, exclusive: bool = False) -> Task:
        """Load a task by id.

        Args:
            task_id: Id of the task.
            exclusive: Whether to lock the row for the duration of the
                transaction.

        Raises:
            TaskNotFound: No task has this id.

        Returns:
            Stored task.
        """
        row = await self._get_row(task_id, exclusive=exclusive)
        return row.to_domain()

    async def get_many(self, task_ids: Sequence[uuid.UUID]) -> dict[uuid.UUID, Task]:
        """Bulk-load tasks by id, keyed by id, missing ids omitted.

        Args:
            task_ids: Ids of the tasks to load.

        Returns:
            Stored tasks keyed by id.
        """
        rows = await self._load_by_ids(task_ids)
        return {task_id: row.to_domain() for task_id, row in rows.items()}

    async def query(self, task_filter: TaskFilter) -> tuple[list[Task], str | None]:
        """Query tasks matching a filter.

        ``stale_before`` matches in-flight tasks whose last heartbeat, or
        claim time when they never heartbeated, is older than the bound.

        Args:
            task_filter: Filter and pagination parameters.

        Returns:
            Page of matching tasks and the next cursor.
        """
        statement = select(TaskORM)
        if task_filter.job_ids is not None:
            statement = statement.where(TaskORM.job_id.in_(task_filter.job_ids))
        if task_filter.job_id is not None:
            statement = statement.where(TaskORM.job_id == task_filter.job_id)
        if task_filter.stale_before is not None:
            statement = statement.where(
                TaskORM.status.in_(IN_FLIGHT_STATUS_VALUES),
                task_filter.stale_before > _LAST_SEEN,
            )
        if task_filter.expression is not None:
            statement = statement.where(
                compile_filter_expression(task_filter.expression, TASK_FILTER_BINDINGS)
            )
        rows, next_cursor = await paginate(
            self._session, statement, task_filter, IdOrder(TaskORM.id, task_filter.sort)
        )
        return [row.to_domain() for row in rows], next_cursor

    async def list_by_job(self, job_id: uuid.UUID) -> list[Task]:
        """Load every task of a job, ordered by id.

        Args:
            job_id: Id the tasks belong to.

        Returns:
            Tasks of the job in creation order.
        """
        statement = (
            select(TaskORM).where(TaskORM.job_id == job_id).order_by(TaskORM.id.asc())
        )
        rows = (await self._session.scalars(statement)).all()
        return [row.to_domain() for row in rows]

    async def list_by_jobs(
        self, job_ids: Sequence[uuid.UUID]
    ) -> dict[uuid.UUID, list[Task]]:
        """Bulk-load every task of many jobs, grouped by job id in creation order.

        Args:
            job_ids: Ids the tasks belong to.

        Returns:
            Tasks keyed by job id in creation order, jobs without tasks
            omitted.
        """
        if not job_ids:
            return {}
        statement = (
            select(TaskORM)
            .where(TaskORM.job_id.in_(list(job_ids)))
            .order_by(TaskORM.job_id.asc(), TaskORM.id.asc())
        )
        rows = (await self._session.scalars(statement)).all()
        tasks_by_job: dict[uuid.UUID, list[Task]] = {}
        for row in rows:
            tasks_by_job.setdefault(row.job_id, []).append(row.to_domain())
        return tasks_by_job

    async def count_settlement_stats(self, job_id: uuid.UUID) -> TaskSettlementStats:
        """Count a job's tasks into the stats driving its settlement.

        Args:
            job_id: Id the tasks belong to.

        Returns:
            Task settlement stats, zero counts when the job has no tasks.
        """
        stats = await self.count_settlement_stats_many([job_id])
        return stats.get(job_id, TaskSettlementStats())

    async def count_settlement_stats_many(
        self, job_ids: Sequence[uuid.UUID]
    ) -> dict[uuid.UUID, TaskSettlementStats]:
        """Bulk-count many jobs' tasks into the stats driving their settlement.

        Args:
            job_ids: Ids the tasks belong to.

        Returns:
            Task settlement stats keyed by job id, jobs without tasks
            omitted.
        """
        if not job_ids:
            return {}
        hard_failure = TaskORM.status.in_(HARD_FAILURE_STATUS_VALUES)
        counted_failure = and_(
            hard_failure, TaskORM.on_failure != TaskOnFailure.IGNORE.value
        )
        statement = (
            select(
                TaskORM.job_id,
                func.count(),
                func.count().filter(TaskORM.status.not_in(TERMINAL_STATUS_VALUES)),
                func.count().filter(TaskORM.status == TaskStatus.CANCELED.value),
                func.count().filter(TaskORM.status == TaskStatus.COMPLETED.value),
                func.count().filter(counted_failure),
                func.count().filter(
                    and_(
                        hard_failure,
                        TaskORM.on_failure == TaskOnFailure.ABORT.value,
                    )
                ),
                func.array_agg(
                    aggregate_order_by(TaskORM.error, TaskORM.id.asc()),
                    type_=ARRAY(Text),
                ).filter(counted_failure)[1],
                func.array_agg(func.distinct(TaskORM.kind)),
            )
            .where(TaskORM.job_id.in_(list(job_ids)))
            .group_by(TaskORM.job_id)
        )
        rows = (await self._session.execute(statement)).all()
        return {
            job_id: TaskSettlementStats(
                total=total,
                non_terminal=non_terminal,
                canceled=canceled,
                successful=successful,
                counted_failures=counted_failures,
                abort_failures=abort_failures,
                first_failure_error=first_failure_error,
                kinds=tuple(TaskKind(kind) for kind in kinds),
            )
            for (
                job_id,
                total,
                non_terminal,
                canceled,
                successful,
                counted_failures,
                abort_failures,
                first_failure_error,
                kinds,
            ) in rows
        }

    async def update(self, task: Task) -> Task:
        """Persist changes to an existing task.

        Args:
            task: Task with modified fields.

        Raises:
            TaskNotFound: No task has this id.

        Returns:
            Stored task with the updated timestamp renewed.
        """
        row = await self._get_row(task.id)
        row.apply(task)
        await self._flush()
        return row.to_domain()

    async def claim_pending(
        self, scope: WorkerScope, worker_id: uuid.UUID, limit: int, now: datetime
    ) -> list[Task]:
        """Hand pending tasks matching a scope to a worker, oldest first.

        A scope claiming everything runs one id-ordered locking scan. Any
        other scope reads up to ``limit`` candidate ids per claim term
        through the partial indexes and locks the oldest ``limit`` of the
        merged candidates in the same statement, re-checking status because
        the candidate scans run unlocked. Each term is an equality read in
        id order, so the merge is exactly oldest-first across the scope.

        Args:
            scope: Claim scope narrowing the queue.
            worker_id: Worker claiming the tasks.
            limit: Maximum number of tasks to claim.
            now: Current time.

        Returns:
            Claimed tasks carrying their incremented attempt.
        """
        terms = _claim_terms(scope)
        residual = _residual_conditions(scope)
        if len(terms) == 1:
            statement = (
                select(TaskORM)
                .where(
                    TaskORM.status == TaskStatus.PENDING.value,
                    terms[0],
                    *residual,
                )
                .order_by(TaskORM.id.asc())
                .limit(limit)
                .with_for_update(skip_locked=True, **EXCLUSIVE_ROW_LOCK)
            )
            rows = (await self._session.scalars(statement)).all()
        else:
            peeks = [
                select(TaskORM.id)
                .where(TaskORM.status == TaskStatus.PENDING.value, term, *residual)
                .order_by(TaskORM.id.asc())
                .limit(limit)
                for term in terms
            ]
            candidates = union_all(
                *[select(peek.subquery()) for peek in peeks]
            ).subquery()
            oldest = (
                select(candidates.c.id).order_by(candidates.c.id.asc()).limit(limit)
            ).scalar_subquery()
            statement = (
                select(TaskORM)
                .where(
                    TaskORM.id.in_(oldest), TaskORM.status == TaskStatus.PENDING.value
                )
                .order_by(TaskORM.id.asc())
                .with_for_update(skip_locked=True, **EXCLUSIVE_ROW_LOCK)
            )
            rows = (await self._session.scalars(statement)).all()
        if not rows:
            return []
        for row in rows:
            task = row.to_domain()
            task.claim(worker_id, now)
            row.apply(task)
        await self._flush()
        return [row.to_domain() for row in rows]

    async def claim_stale(self, task_id: uuid.UUID, cutoff: datetime) -> Task | None:
        """Lock one task by id if it is still in flight and older than a cutoff.

        The row is locked with ``FOR UPDATE SKIP LOCKED``, so concurrent
        sweeps take disjoint tasks. Staleness is re-checked on the locked
        row because the candidate read ran unlocked.

        Args:
            task_id: Id of the candidate task.
            cutoff: Bound the last heartbeat must be older than.

        Returns:
            Locked stale task, or ``None`` when it is contended or no longer
            stale.
        """
        statement = (
            select(TaskORM)
            .where(
                TaskORM.id == task_id,
                TaskORM.status.in_(IN_FLIGHT_STATUS_VALUES),
                cutoff > _LAST_SEEN,
            )
            .with_for_update(skip_locked=True, **EXCLUSIVE_ROW_LOCK)
        )
        row = (await self._session.scalars(statement)).one_or_none()
        return row.to_domain() if row is not None else None

    async def list_stale_ids(self, cutoff: datetime, limit: int) -> list[uuid.UUID]:
        """Read the ids of in-flight tasks whose last heartbeat is older than a cutoff.

        Args:
            cutoff: Bound the last heartbeat must be older than.
            limit: Maximum number of ids to read.

        Returns:
            Ids of the stale tasks in ascending order.
        """
        statement = (
            select(TaskORM.id)
            .where(TaskORM.status.in_(IN_FLIGHT_STATUS_VALUES), cutoff > _LAST_SEEN)
            .order_by(TaskORM.id.asc())
            .limit(limit)
        )
        return list((await self._session.scalars(statement)).all())

    async def has_in_flight(self) -> bool:
        """Report whether any task is claimed or running.

        Returns:
            Whether at least one task is in flight.
        """
        statement = select(exists().where(TaskORM.status.in_(IN_FLIGHT_STATUS_VALUES)))
        return bool(await self._session.scalar(statement))

    async def stamp_heartbeats(
        self, task_ids: Sequence[uuid.UUID], worker_id: uuid.UUID, now: datetime
    ) -> tuple[dict[uuid.UUID, datetime | None], set[uuid.UUID]]:
        """Stamp heartbeat_at on the worker's in-flight tasks among the ids.

        Writes only the heartbeat column, so a stamp cannot overwrite fields
        concurrent writers committed since the caller last read the tasks.
        Candidates are read unlocked first, then locked in id order with
        ``SKIP LOCKED``, so a row a settlement transaction is mid-mutation on
        is left unstamped for this tick rather than waited on. The candidate
        filter is re-applied on the locked row, so a row that turns terminal
        in the gap between the two reads lands in neither set rather than
        being wrongly stamped. The owning job row is joined for its own
        cancel request, which reaches a task before the sweep stamps it, and
        joining leaves that row unlocked.

        Args:
            task_ids: Candidate task ids.
            worker_id: Worker that must still hold the tasks.
            now: Current time.

        Returns:
            Cancel request time of the task, falling back to its job's, by id
            for every stamped task, and the owned in-flight candidates whose
            lock was held elsewhere and so were left unstamped.
        """
        if not task_ids:
            return {}, set()
        candidate_filter = (
            TaskORM.worker_id == worker_id,
            TaskORM.status.in_(IN_FLIGHT_STATUS_VALUES),
        )
        candidate_ids = set(
            (
                await self._session.scalars(
                    select(TaskORM.id).where(
                        TaskORM.id.in_(list(task_ids)), *candidate_filter
                    )
                )
            ).all()
        )
        if not candidate_ids:
            return {}, set()
        locked = (
            select(TaskORM.id)
            .where(TaskORM.id.in_(candidate_ids), *candidate_filter)
            .order_by(TaskORM.id.asc())
            .with_for_update(skip_locked=True, **EXCLUSIVE_ROW_LOCK)
        )
        statement = (
            update(TaskORM)
            .where(TaskORM.id.in_(locked), JobORM.id == TaskORM.job_id)
            .values(heartbeat_at=now, updated=now)
            .returning(
                TaskORM.id,
                func.coalesce(TaskORM.cancel_requested_at, JobORM.cancel_requested_at),
            )
            .execution_options(synchronize_session=False)
        )
        rows = (await self._session.execute(statement)).all()
        await self._session.flush()
        stamped: dict[uuid.UUID, datetime | None] = {row[0]: row[1] for row in rows}
        return stamped, candidate_ids - stamped.keys()

    async def lock_by_jobs(
        self, job_ids: Sequence[uuid.UUID], nowait: bool = False
    ) -> None:
        """Lock the jobs' non-terminal task rows in id order.

        Args:
            job_ids: Ids the tasks belong to.
            nowait: Whether to fail instead of waiting when another
                transaction holds one of the rows.

        Raises:
            DBAPIError: ``nowait`` is set and a row is held elsewhere.
        """
        if not job_ids:
            return
        statement = (
            select(TaskORM.id)
            .where(
                TaskORM.job_id.in_(list(job_ids)),
                not_(TaskORM.status.in_(TERMINAL_STATUS_VALUES)),
            )
            .order_by(TaskORM.id.asc())
            .with_for_update(nowait=nowait, **EXCLUSIVE_ROW_LOCK)
        )
        await self._session.execute(statement)

    async def stamp_cancel_requested(
        self, job_ids: Sequence[uuid.UUID], now: datetime
    ) -> None:
        """Stamp cancel_requested_at on the jobs' non-terminal tasks lacking it.

        Rows are locked in id order across all jobs.

        Args:
            job_ids: Ids the tasks belong to.
            now: Current time.
        """
        if not job_ids:
            return
        locked = (
            select(TaskORM.id)
            .where(
                TaskORM.job_id.in_(list(job_ids)),
                not_(TaskORM.status.in_(TERMINAL_STATUS_VALUES)),
                TaskORM.cancel_requested_at.is_(None),
            )
            .order_by(TaskORM.id.asc())
            .with_for_update(**EXCLUSIVE_ROW_LOCK)
        )
        statement = (
            update(TaskORM)
            .where(TaskORM.id.in_(locked))
            .values(cancel_requested_at=now, updated=now)
            .execution_options(synchronize_session="fetch")
        )
        await self._session.execute(statement)
        await self._session.flush()

    async def cancel_pending(
        self, job_ids: Sequence[uuid.UUID], now: datetime
    ) -> list[Task]:
        """Move each still-pending task of the jobs straight to canceled.

        Rows are locked in id order across all jobs.

        Args:
            job_ids: Ids the tasks belong to.
            now: Current time.

        Returns:
            Canceled tasks.
        """
        if not job_ids:
            return []
        locked = (
            select(TaskORM.id)
            .where(
                TaskORM.job_id.in_(list(job_ids)),
                TaskORM.status == TaskStatus.PENDING.value,
            )
            .order_by(TaskORM.id.asc())
            .with_for_update(**EXCLUSIVE_ROW_LOCK)
        )
        statement = (
            update(TaskORM)
            .where(TaskORM.id.in_(locked))
            .values(
                status=TaskStatus.CANCELED.value,
                ended_at=now,
                cancel_requested_at=func.coalesce(TaskORM.cancel_requested_at, now),
                updated=now,
            )
            .returning(TaskORM.id)
            .execution_options(synchronize_session="fetch")
        )
        canceled_ids = (await self._session.scalars(statement)).all()
        await self._session.flush()
        if not canceled_ids:
            return []
        rows = await self._session.scalars(
            select(TaskORM)
            .where(TaskORM.id.in_(canceled_ids))
            .order_by(TaskORM.id.asc())
        )
        return [row.to_domain() for row in rows]

    async def get_scored_evaluator_version_ids(
        self, input_session_id: uuid.UUID
    ) -> set[uuid.UUID]:
        """Read the evaluator versions that already completed against a session.

        Args:
            input_session_id: Id of the scored session.

        Returns:
            Plugin version ids of every completed evaluator task scoring the
            session.
        """
        statement = select(TaskORM.plugin_version_id).where(
            TaskORM.input_session_id == input_session_id,
            TaskORM.status == TaskStatus.COMPLETED.value,
            TaskORM.plugin_version_id.is_not(None),
        )
        rows = (await self._session.scalars(statement)).all()
        return {row for row in rows if row is not None}
