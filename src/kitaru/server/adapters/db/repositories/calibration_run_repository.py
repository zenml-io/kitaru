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
"""Calibration run repository backed by the application database."""

import uuid
from collections.abc import Sequence
from datetime import datetime
from typing import Any

from sqlalchemy import (
    ColumnElement,
    CursorResult,
    Select,
    insert,
    literal,
    select,
    update,
)

from kitaru.api_models.v1.evaluator_expectation import (
    ExpectationSplit,
    ExpectationStatus,
)
from kitaru.api_models.v1.job import JobStatus
from kitaru.server.adapters.db.orm.calibration_run import (
    CALIBRATION_RUN_EVALUATOR_ID_FOREIGN_KEY,
    CALIBRATION_RUN_EVALUATOR_VERSION_ID_FOREIGN_KEY,
    CalibrationRunJobORM,
    CalibrationRunLabelORM,
    CalibrationRunORM,
)
from kitaru.server.adapters.db.orm.evaluation import EvaluationORM
from kitaru.server.adapters.db.orm.evaluator_expectation import (
    EvaluatorExpectationORM,
)
from kitaru.server.adapters.db.orm.job import JobORM
from kitaru.server.adapters.db.orm.session import SessionORM
from kitaru.server.adapters.db.orm.task import TaskORM
from kitaru.server.adapters.db.pagination import IdOrder, paginate
from kitaru.server.adapters.db.repositories.base import BaseSQLRepository
from kitaru.server.adapters.db.repositories.evaluation_scoring import (
    get_scoring_conditions,
)
from kitaru.server.application.models.calibration_run import CalibrationRunFilter
from kitaru.server.domain.base import NotFoundError
from kitaru.server.domain.calibration_run import (
    CalibrationRun,
    CalibrationRunJob,
    CalibrationRunLabel,
    CalibrationRunNotFound,
)
from kitaru.server.domain.evaluator_expectation import (
    DEFAULT_PARAMS_HASH,
    CalibrationPair,
)
from kitaru.server.domain.job import Job, JobNotFound
from kitaru.server.domain.plugin import PluginNotFound, PluginVersionNotFound

_LABEL_COLUMNS = (
    "run_id",
    "expectation_id",
    "owner_id",
    "session_id",
    "name",
    "score",
    "value",
    "passed",
    "tolerance",
    "note",
    "source",
    "split",
    "expectation_created",
    "expectation_updated",
)


def _to_run_job(
    link: CalibrationRunJobORM,
    status: str | None,
    started_at: datetime | None,
    ended_at: datetime | None,
) -> CalibrationRunJob:
    """Build a run's job progress from its link and the live job, if any.

    Args:
        link: Link row, carrying the job's outcome once it settled.
        status: Status of the live job, None once deleted.
        started_at: Start of the live job.
        ended_at: End of the live job.

    Returns:
        The copied outcome when present, else the live job's progress. A
        job deleted before its outcome was copied counts as canceled.
    """
    if link.status is not None:
        return CalibrationRunJob(
            job_id=link.job_id,
            status=JobStatus(link.status),
            started_at=link.started_at,
            ended_at=link.ended_at,
        )
    if status is None:
        return CalibrationRunJob(job_id=link.job_id, status=JobStatus.CANCELED)
    return CalibrationRunJob(
        job_id=link.job_id,
        status=JobStatus(status),
        started_at=started_at,
        ended_at=ended_at,
    )


class SQLCalibrationRunRepository(BaseSQLRepository[CalibrationRunORM]):
    """Calibration run repository backed by the application database."""

    orm_class = CalibrationRunORM

    def _not_found(self, entity_id: uuid.UUID) -> NotFoundError:
        """Build the not-found error for an id.

        Args:
            entity_id: Id of the missing row.

        Returns:
            Not-found error.
        """
        return CalibrationRunNotFound(entity_id)

    async def _to_domain(
        self, rows: Sequence[CalibrationRunORM]
    ) -> list[CalibrationRun]:
        """Build domain runs from rows with the progress of their jobs.

        Args:
            rows: Calibration run rows.

        Returns:
            Calibration runs in row order.
        """
        jobs: dict[uuid.UUID, list[CalibrationRunJob]] = {row.id: [] for row in rows}
        if rows:
            link = CalibrationRunJobORM
            statement = (
                select(link, JobORM.status, JobORM.started_at, JobORM.ended_at)
                .outerjoin(JobORM, JobORM.id == link.job_id)
                .where(link.run_id.in_(list(jobs)))
                .order_by(link.job_id)
                .execution_options(populate_existing=True)
            )
            for row, status, started_at, ended_at in (
                await self._session.execute(statement)
            ).all():
                jobs[row.run_id].append(_to_run_job(row, status, started_at, ended_at))
        return [row.to_domain(jobs[row.id]) for row in rows]

    async def lock_runs(self, evaluator_id: uuid.UUID, split: ExpectationSplit) -> None:
        """Lock recording runs of an evaluator on a set until commit.

        Args:
            evaluator_id: Id of the evaluator.
            split: Set the runs score.
        """
        await self._lock_advisory(f"calibration-run:{evaluator_id}:{split.value}")

    async def create(
        self, run: CalibrationRun, job_ids: list[uuid.UUID]
    ) -> CalibrationRun:
        """Persist a new calibration run linked to the jobs it waits on.

        Args:
            run: Calibration run to store.
            job_ids: Ids of the jobs whose scores the run waits on.

        Raises:
            PluginNotFound: No evaluator has the run's evaluator id.
            PluginVersionNotFound: No version has the run's version id.
            JobNotFound: No job has one of the ids.

        Returns:
            Stored calibration run with timestamps and job progress set.
        """
        row = CalibrationRunORM.from_domain(run)
        await self._add(
            row,
            {
                CALIBRATION_RUN_EVALUATOR_ID_FOREIGN_KEY: lambda: PluginNotFound(
                    run.evaluator_id
                ),
                CALIBRATION_RUN_EVALUATOR_VERSION_ID_FOREIGN_KEY: (
                    lambda: PluginVersionNotFound(run.evaluator_id, run.version)
                ),
            },
        )
        await self._insert_job_links(row.id, job_ids)
        return (await self._to_domain([row]))[0]

    async def link_jobs(
        self, run: CalibrationRun, job_ids: list[uuid.UUID]
    ) -> CalibrationRun:
        """Link more jobs to a stored calibration run.

        Args:
            run: Stored calibration run.
            job_ids: Ids of further jobs whose scores the run waits on.

        Raises:
            CalibrationRunNotFound: No calibration run has this id.
            JobNotFound: No job has one of the ids.

        Returns:
            Stored calibration run with the progress of all its jobs.
        """
        row = await self._get_row(run.id)
        await self._insert_job_links(row.id, job_ids)
        return (await self._to_domain([row]))[0]

    async def _insert_job_links(
        self, run_id: uuid.UUID, job_ids: list[uuid.UUID]
    ) -> None:
        """Link jobs to a run, copying the outcome of those already settled.

        Args:
            run_id: Id of the stored calibration run.
            job_ids: Ids of the jobs whose scores the run waits on.

        Raises:
            JobNotFound: No job has one of the ids.
        """
        # Share-lock the jobs until commit, so a job cannot settle unseen
        # between this read and the commit: either it settled before and its
        # outcome is copied here, or its settlement waits and then finds the
        # committed run.
        job_rows = {
            job.id: job
            for job in await self._session.scalars(
                select(JobORM)
                .where(JobORM.id.in_(job_ids))
                .order_by(JobORM.id)
                .with_for_update(read=True)
                .execution_options(populate_existing=True)
            )
        }
        missing = [job_id for job_id in job_ids if job_id not in job_rows]
        if missing:
            raise JobNotFound(missing[0])
        links = []
        for job_id in job_ids:
            link = CalibrationRunJobORM(run_id=run_id, job_id=job_id)
            job = job_rows[job_id].to_domain()
            if job.settled:
                link.status = job.status.value
                link.started_at = job.started_at
                link.ended_at = job.ended_at
            links.append(link)
        self._session.add_all(links)
        await self._flush()

    async def record_job_outcomes(self, jobs: list[Job]) -> list[CalibrationRun]:
        """Copy settled jobs' outcomes onto their runs and lock the unsettled runs.

        Args:
            jobs: Settled jobs.

        Returns:
            Unsettled runs waiting on one of the jobs in id order, locked
            until commit and read after the copy.
        """
        if not jobs:
            return []
        job_ids = [job.id for job in jobs]
        rows = list(
            await self._session.scalars(
                select(CalibrationRunORM)
                .where(
                    CalibrationRunORM.status.is_(None),
                    CalibrationRunORM.id.in_(
                        select(CalibrationRunJobORM.run_id).where(
                            CalibrationRunJobORM.job_id.in_(job_ids)
                        )
                    ),
                )
                .order_by(CalibrationRunORM.id)
                .with_for_update()
                .execution_options(populate_existing=True)
            )
        )
        if not rows:
            return []
        for job in jobs:
            await self._session.execute(
                update(CalibrationRunJobORM)
                .where(
                    CalibrationRunJobORM.job_id == job.id,
                    CalibrationRunJobORM.run_id.in_([row.id for row in rows]),
                )
                .values(
                    status=job.status.value,
                    started_at=job.started_at,
                    ended_at=job.ended_at,
                )
            )
        return await self._to_domain(rows)

    def _select_confirmed_labels(self, run: CalibrationRun) -> Select[*tuple[Any, ...]]:
        """Build the query reading the labels a run copies, in snapshot columns.

        Args:
            run: Calibration run.

        Returns:
            Query over the confirmed expectations of the run's evaluator and
            set, one column per entry of `_LABEL_COLUMNS`.
        """
        expectation = EvaluatorExpectationORM
        return select(
            literal(run.id, CalibrationRunLabelORM.run_id.type),
            expectation.id,
            expectation.owner_id,
            expectation.session_id,
            expectation.name,
            expectation.score,
            expectation.value,
            expectation.passed,
            expectation.tolerance,
            expectation.note,
            expectation.source,
            expectation.split,
            expectation.created,
            expectation.updated,
        ).where(
            expectation.evaluator_id == run.evaluator_id,
            expectation.split == run.split.value,
            expectation.status == ExpectationStatus.CONFIRMED.value,
        )

    async def snapshot_labels(self, run: CalibrationRun) -> int:
        """Copy the confirmed expectations of the run's evaluator and set.

        Args:
            run: Stored calibration run.

        Returns:
            Number of expectations copied.
        """
        result = await self._session.execute(
            insert(CalibrationRunLabelORM).from_select(
                list(_LABEL_COLUMNS), self._select_confirmed_labels(run)
            )
        )
        return result.rowcount if isinstance(result, CursorResult) else 0

    async def list_unqueued_sessions(
        self, run: CalibrationRun
    ) -> list[tuple[uuid.UUID, uuid.UUID]]:
        """List the sessions of a run's snapshot its version neither scored nor queued.

        Args:
            run: Stored calibration run with its snapshot.

        Returns:
            (session_id, agent_id) of every session holding a copied label
            of the run, no evaluation of the run's version without params,
            and no pending or running evaluation task of the version without
            params, in session id order.
        """
        label = CalibrationRunLabelORM
        scored = (
            select(EvaluationORM.id)
            .where(
                EvaluationORM.session_id == label.session_id,
                EvaluationORM.evaluator_version_id == run.evaluator_version_id,
                EvaluationORM.params_hash == DEFAULT_PARAMS_HASH,
            )
            .correlate(label)
            .exists()
        )
        scoring = (
            select(TaskORM.id)
            .where(
                TaskORM.input_session_id == label.session_id,
                *get_scoring_conditions(run.evaluator_version_id),
            )
            .correlate(label)
            .exists()
        )
        statement = (
            select(SessionORM.id, SessionORM.agent_id)
            .join(label, label.session_id == SessionORM.id)
            .where(label.run_id == run.id, ~scored, ~scoring)
            .distinct()
            .order_by(SessionORM.id)
        )
        rows = (await self._session.execute(statement)).all()
        return [(row[0], row[1]) for row in rows]

    async def list_current_labels(
        self, run: CalibrationRun
    ) -> list[CalibrationRunLabel]:
        """Read the labels a snapshot of the run would copy now, without storing.

        Args:
            run: Calibration run.

        Returns:
            Confirmed expectations of the run's evaluator and set as copies
            attributed to the run.
        """
        rows = await self._session.execute(self._select_confirmed_labels(run))
        return [
            CalibrationRunLabel.model_validate(
                dict(zip(_LABEL_COLUMNS, row, strict=True))
            )
            for row in rows
        ]

    async def update(self, run: CalibrationRun) -> CalibrationRun:
        """Persist the snapshot summary and settlement of a calibration run.

        Args:
            run: Calibration run with modified fields.

        Raises:
            CalibrationRunNotFound: No calibration run has this id.

        Returns:
            Stored calibration run with the updated timestamp renewed.
        """
        row = await self._get_row(run.id)
        row.apply(run)
        await self._flush()
        return (await self._to_domain([row]))[0]

    async def get(self, run_id: uuid.UUID) -> CalibrationRun:
        """Load a calibration run by id.

        Args:
            run_id: Id of the calibration run.

        Raises:
            CalibrationRunNotFound: No calibration run has this id.

        Returns:
            Stored calibration run.
        """
        row = await self._get_row(run_id)
        return (await self._to_domain([row]))[0]

    async def query(
        self, run_filter: CalibrationRunFilter
    ) -> tuple[list[CalibrationRun], str | None]:
        """Query the calibration runs of an evaluator matching a filter.

        Args:
            run_filter: Filter and pagination parameters.

        Returns:
            Page of matching calibration runs and the next cursor.
        """
        statement = select(CalibrationRunORM).where(
            CalibrationRunORM.evaluator_id == run_filter.evaluator_id
        )
        if run_filter.version is not None:
            statement = statement.where(CalibrationRunORM.version == run_filter.version)
        if run_filter.split is not None:
            statement = statement.where(
                CalibrationRunORM.split == run_filter.split.value
            )
        rows, next_cursor = await paginate(
            self._session,
            statement,
            run_filter,
            IdOrder(CalibrationRunORM.id, run_filter.sort),
        )
        return await self._to_domain(rows), next_cursor

    async def _get_newest(
        self, conditions: Sequence[ColumnElement[bool]]
    ) -> CalibrationRun | None:
        """Load the newest calibration run matching conditions.

        Args:
            conditions: Conditions on the run row.

        Returns:
            Newest matching run, None when none matches.
        """
        row = (
            await self._session.scalars(
                select(CalibrationRunORM)
                .where(*conditions)
                .order_by(CalibrationRunORM.id.desc())
                .limit(1)
            )
        ).one_or_none()
        return (await self._to_domain([row]))[0] if row is not None else None

    async def get_latest_run(
        self, evaluator_version_id: uuid.UUID, split: ExpectationSplit
    ) -> CalibrationRun | None:
        """Find the newest calibration run of a version on a set.

        Args:
            evaluator_version_id: Id of the evaluator version.
            split: Set the run scored.

        Returns:
            Newest calibration run, None when the version has none on the set.
        """
        return await self._get_newest(
            [
                CalibrationRunORM.evaluator_version_id == evaluator_version_id,
                CalibrationRunORM.split == split.value,
            ]
        )

    async def get_previous_run(self, run: CalibrationRun) -> CalibrationRun | None:
        """Find the calibration run of the same evaluator and set before a run.

        Args:
            run: Stored calibration run.

        Returns:
            Newest earlier run of any version of the evaluator on the run's
            set, None when the run is the first.
        """
        # UUIDv7 ids sort by creation time, so a smaller id is an earlier run.
        return await self._get_newest(
            [
                CalibrationRunORM.evaluator_id == run.evaluator_id,
                CalibrationRunORM.split == run.split.value,
                CalibrationRunORM.id < run.id,
            ]
        )

    async def list_labels(self, run_id: uuid.UUID) -> list[CalibrationRunLabel]:
        """List the label snapshot of a calibration run.

        Args:
            run_id: Id of the calibration run.

        Returns:
            Copied expectations in expectation id order.
        """
        rows = await self._session.scalars(
            select(CalibrationRunLabelORM)
            .where(CalibrationRunLabelORM.run_id == run_id)
            .order_by(CalibrationRunLabelORM.expectation_id)
        )
        return [row.to_domain() for row in rows]

    async def list_label_pairs(
        self,
        run: CalibrationRun,
        evaluator_version_id: uuid.UUID,
        created_before: datetime | None,
    ) -> list[CalibrationPair]:
        """Pair a run's label snapshot with a version's evaluations.

        Args:
            run: Stored calibration run.
            evaluator_version_id: Id of the evaluator version whose
                evaluations to pair.
            created_before: Latest creation time of a paired evaluation,
                None pairs evaluations of any time.

        Returns:
            Every copied expectation in expectation id order, rebuilt as it
            stood when the run started and paired with the version's newest
            evaluation of the same session and name run without params.
        """
        conditions = [
            EvaluationORM.session_id == CalibrationRunLabelORM.session_id,
            EvaluationORM.name == CalibrationRunLabelORM.name,
            EvaluationORM.evaluator_version_id == evaluator_version_id,
            EvaluationORM.params_hash == DEFAULT_PARAMS_HASH,
        ]
        if created_before is not None:
            conditions.append(EvaluationORM.created <= created_before)
        # Order by the UUIDv7 id because it sorts by creation time, which
        # makes the first row the version's newest evaluation.
        newest = (
            select(EvaluationORM.id)
            .where(*conditions)
            .order_by(EvaluationORM.id.desc())
            .limit(1)
            .correlate(CalibrationRunLabelORM)
            .scalar_subquery()
        )
        statement = (
            select(CalibrationRunLabelORM, EvaluationORM)
            .outerjoin(EvaluationORM, EvaluationORM.id == newest)
            .where(CalibrationRunLabelORM.run_id == run.id)
            .order_by(CalibrationRunLabelORM.expectation_id)
        )
        rows = (await self._session.execute(statement)).all()
        return [
            CalibrationPair(
                expectation=row[0].to_domain().to_expectation(run.evaluator_id),
                evaluation=row[1].to_domain() if row[1] is not None else None,
            )
            for row in rows
        ]
