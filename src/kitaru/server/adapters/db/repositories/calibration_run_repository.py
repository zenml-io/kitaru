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

from sqlalchemy import ColumnElement, CursorResult, Select, insert, literal, select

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
from kitaru.server.adapters.db.pagination import IdOrder, paginate
from kitaru.server.adapters.db.repositories.base import BaseSQLRepository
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
            statement = (
                select(
                    CalibrationRunJobORM.run_id,
                    JobORM.id,
                    JobORM.status,
                    JobORM.started_at,
                    JobORM.ended_at,
                )
                .join(JobORM, JobORM.id == CalibrationRunJobORM.job_id)
                .where(CalibrationRunJobORM.run_id.in_(list(jobs)))
                .order_by(JobORM.id)
            )
            for run_id, job_id, status, started_at, ended_at in (
                await self._session.execute(statement)
            ).all():
                jobs[run_id].append(
                    CalibrationRunJob(
                        job_id=job_id,
                        status=JobStatus(status),
                        started_at=started_at,
                        ended_at=ended_at,
                    )
                )
        return [row.to_domain(jobs[row.id]) for row in rows]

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
        self._session.add_all(
            CalibrationRunJobORM(run_id=row.id, job_id=job_id) for job_id in job_ids
        )
        await self._flush()
        return (await self._to_domain([row]))[0]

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
        """Persist the snapshot summary of a calibration run.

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
