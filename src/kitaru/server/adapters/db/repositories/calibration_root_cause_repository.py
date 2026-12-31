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
"""Calibration root cause repository backed by the application database."""

import uuid
from datetime import UTC, datetime

from sqlalchemy import delete, select
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.exc import IntegrityError

from kitaru.api_models.v1.evaluator_expectation import ExpectationSplit
from kitaru.server.adapters.db.orm.calibration_root_cause import (
    CALIBRATION_ROOT_CAUSE_ASSIGNMENT_ROOT_CAUSE_ID_FOREIGN_KEY,
    CALIBRATION_ROOT_CAUSE_EVALUATOR_ID_FOREIGN_KEY,
    CALIBRATION_ROOT_CAUSE_EVALUATOR_ID_TITLE_UNIQUE,
    EVALUATOR_VERSION_CHANGE_ROOT_CAUSE_ID_FOREIGN_KEY,
    CalibrationRootCauseAssignmentORM,
    CalibrationRootCauseORM,
    EvaluatorVersionChangeORM,
)
from kitaru.server.adapters.db.orm.calibration_run import CalibrationRunORM
from kitaru.server.adapters.db.pagination import IdOrder, paginate
from kitaru.server.adapters.db.repositories.base import BaseSQLRepository
from kitaru.server.application.models.calibration_root_cause import (
    CalibrationRootCauseFilter,
)
from kitaru.server.domain.base import NotFoundError
from kitaru.server.domain.calibration_root_cause import (
    CalibrationRootCause,
    CalibrationRootCauseNotFound,
    DuplicateRootCauseTitle,
    EvaluatorVersionChange,
    RootCauseAssignment,
)
from kitaru.server.domain.plugin import PluginNotFound


class SQLCalibrationRootCauseRepository(BaseSQLRepository[CalibrationRootCauseORM]):
    """Calibration root cause repository backed by the application database.

    Assignments and change lines are written with bulk upserts and deletes
    that bypass the session, so their reads repopulate loaded rows.
    """

    orm_class = CalibrationRootCauseORM

    def _not_found(self, entity_id: uuid.UUID) -> NotFoundError:
        """Build the not-found error for an id.

        Args:
            entity_id: Id of the missing row.

        Returns:
            Not-found error.
        """
        return CalibrationRootCauseNotFound(entity_id)

    async def create(self, root_cause: CalibrationRootCause) -> CalibrationRootCause:
        """Persist a new root cause.

        Args:
            root_cause: Root cause to store.

        Raises:
            PluginNotFound: No evaluator has the root cause's evaluator id.
            DuplicateRootCauseTitle: The evaluator already has a root cause
                with this title.

        Returns:
            Stored root cause with timestamps set.
        """
        row = CalibrationRootCauseORM.from_domain(root_cause)
        await self._add(
            row,
            {
                CALIBRATION_ROOT_CAUSE_EVALUATOR_ID_FOREIGN_KEY: lambda: PluginNotFound(
                    root_cause.evaluator_id
                ),
                CALIBRATION_ROOT_CAUSE_EVALUATOR_ID_TITLE_UNIQUE: lambda: (
                    DuplicateRootCauseTitle(root_cause.title)
                ),
            },
        )
        return row.to_domain()

    async def get(self, root_cause_id: uuid.UUID) -> CalibrationRootCause:
        """Load a root cause by id.

        Args:
            root_cause_id: Id of the root cause.

        Raises:
            CalibrationRootCauseNotFound: No root cause has this id.

        Returns:
            Stored root cause.
        """
        return (await self._get_row(root_cause_id)).to_domain()

    async def get_by_title(
        self, evaluator_id: uuid.UUID, title: str
    ) -> CalibrationRootCause | None:
        """Find an evaluator's root cause by title.

        Args:
            evaluator_id: Id of the evaluator.
            title: Exact title.

        Returns:
            Stored root cause, None when the evaluator has none with this
            title.
        """
        row = (
            await self._session.scalars(
                select(CalibrationRootCauseORM).where(
                    CalibrationRootCauseORM.evaluator_id == evaluator_id,
                    CalibrationRootCauseORM.title == title,
                )
            )
        ).one_or_none()
        return row.to_domain() if row is not None else None

    async def get_many(
        self, root_cause_ids: list[uuid.UUID]
    ) -> list[CalibrationRootCause]:
        """Load root causes by id.

        Args:
            root_cause_ids: Ids of the root causes.

        Returns:
            Stored root causes in id order, missing ids left out.
        """
        rows = await self._load_by_ids(root_cause_ids)
        return [rows[key].to_domain() for key in sorted(rows)]

    async def query(
        self, root_cause_filter: CalibrationRootCauseFilter
    ) -> tuple[list[CalibrationRootCause], str | None]:
        """Query the root causes of an evaluator.

        Args:
            root_cause_filter: Filter and pagination parameters.

        Returns:
            Page of matching root causes and the next cursor.
        """
        statement = select(CalibrationRootCauseORM).where(
            CalibrationRootCauseORM.evaluator_id == root_cause_filter.evaluator_id
        )
        rows, next_cursor = await paginate(
            self._session,
            statement,
            root_cause_filter,
            IdOrder(CalibrationRootCauseORM.id, root_cause_filter.sort),
        )
        return [row.to_domain() for row in rows], next_cursor

    async def update(self, root_cause: CalibrationRootCause) -> CalibrationRootCause:
        """Persist a root cause's title, description, and source.

        Args:
            root_cause: Root cause with modified fields.

        Raises:
            CalibrationRootCauseNotFound: No root cause has this id.
            DuplicateRootCauseTitle: The evaluator already has a root cause
                with the new title.

        Returns:
            Stored root cause with the updated timestamp renewed.
        """
        row = await self._get_row(root_cause.id)
        row.apply(root_cause)
        await self._flush(
            {
                CALIBRATION_ROOT_CAUSE_EVALUATOR_ID_TITLE_UNIQUE: lambda: (
                    DuplicateRootCauseTitle(root_cause.title)
                ),
            }
        )
        return row.to_domain()

    async def delete(self, root_cause_id: uuid.UUID) -> None:
        """Delete a root cause with its assignments and change lines.

        Args:
            root_cause_id: Id of the root cause.

        Raises:
            CalibrationRootCauseNotFound: No root cause has this id.
        """
        await self._delete_row(root_cause_id)

    async def list_run_assignments(
        self, run_id: uuid.UUID
    ) -> list[RootCauseAssignment]:
        """List the assignments of a calibration run.

        Args:
            run_id: Id of the calibration run.

        Returns:
            Assignments in expectation id order.
        """
        rows = await self._session.scalars(
            select(CalibrationRootCauseAssignmentORM)
            .where(CalibrationRootCauseAssignmentORM.run_id == run_id)
            .order_by(CalibrationRootCauseAssignmentORM.expectation_id)
            .execution_options(populate_existing=True)
        )
        return [row.to_domain() for row in rows]

    async def list_version_assignments(
        self,
        evaluator_version_id: uuid.UUID,
        split: ExpectationSplit,
        before_run_id: uuid.UUID | None,
    ) -> list[RootCauseAssignment] | None:
        """List the assignments of a version's newest calibration run on a set.

        Args:
            evaluator_version_id: Id of the evaluator version.
            split: Set the run scored.
            before_run_id: Only consider runs created before this one, None
                considers every run.

        Returns:
            Assignments of the newest such run in expectation id order,
            None when the version has no such run.
        """
        statement = select(CalibrationRunORM.id).where(
            CalibrationRunORM.evaluator_version_id == evaluator_version_id,
            CalibrationRunORM.split == split.value,
        )
        # UUIDv7 ids sort by creation time, so a smaller id is an earlier run.
        if before_run_id is not None:
            statement = statement.where(CalibrationRunORM.id < before_run_id)
        run_id = (
            await self._session.scalars(
                statement.order_by(CalibrationRunORM.id.desc()).limit(1)
            )
        ).one_or_none()
        if run_id is None:
            return None
        return await self.list_run_assignments(run_id)

    async def save_assignments(self, assignments: list[RootCauseAssignment]) -> None:
        """Store assignments, replacing an expectation's earlier one in its run.

        Args:
            assignments: Assignments to store.

        Raises:
            CalibrationRootCauseNotFound: No root cause has one of the ids.
        """
        if not assignments:
            return
        statement = insert(CalibrationRootCauseAssignmentORM)
        statement = statement.on_conflict_do_update(
            index_elements=["run_id", "expectation_id"],
            set_={
                "root_cause_id": statement.excluded.root_cause_id,
                "updated": datetime.now(UTC),
            },
        )
        try:
            async with self._session.begin_nested():
                await self._session.execute(
                    statement,
                    [
                        {
                            "run_id": item.run_id,
                            "expectation_id": item.expectation_id,
                            "root_cause_id": item.root_cause_id,
                        }
                        for item in assignments
                    ],
                )
        except IntegrityError as exc:
            root_cause_id = assignments[0].root_cause_id
            foreign_key = CALIBRATION_ROOT_CAUSE_ASSIGNMENT_ROOT_CAUSE_ID_FOREIGN_KEY
            self._raise_translated(
                exc,
                {foreign_key: lambda: CalibrationRootCauseNotFound(root_cause_id)},
            )

    async def delete_assignments(
        self, run_id: uuid.UUID, expectation_ids: list[uuid.UUID] | None
    ) -> None:
        """Remove assignments of a calibration run.

        Args:
            run_id: Id of the calibration run.
            expectation_ids: Expectations to unassign, None unassigns every
                expectation of the run.
        """
        statement = delete(CalibrationRootCauseAssignmentORM).where(
            CalibrationRootCauseAssignmentORM.run_id == run_id
        )
        if expectation_ids is not None:
            statement = statement.where(
                CalibrationRootCauseAssignmentORM.expectation_id.in_(expectation_ids)
            )
        await self._session.execute(
            statement.execution_options(synchronize_session=False)
        )

    async def list_changes(
        self, evaluator_version_id: uuid.UUID
    ) -> list[EvaluatorVersionChange]:
        """List the change lines of an evaluator version.

        Args:
            evaluator_version_id: Id of the evaluator version.

        Returns:
            Change lines in root cause id order.
        """
        rows = await self._session.scalars(
            select(EvaluatorVersionChangeORM)
            .where(
                EvaluatorVersionChangeORM.evaluator_version_id == evaluator_version_id
            )
            .order_by(EvaluatorVersionChangeORM.root_cause_id)
            .execution_options(populate_existing=True)
        )
        return [row.to_domain() for row in rows]

    async def lock_changes(self, evaluator_id: uuid.UUID) -> None:
        """Lock the change lines of an evaluator's versions until commit.

        Args:
            evaluator_id: Id of the evaluator.
        """
        await self._lock_advisory(f"evaluator-version-change:{evaluator_id}")

    async def list_root_cause_changes(
        self, root_cause_id: uuid.UUID
    ) -> list[EvaluatorVersionChange]:
        """List the change lines naming a root cause.

        Args:
            root_cause_id: Id of the root cause.

        Returns:
            Change lines in evaluator version id order.
        """
        rows = await self._session.scalars(
            select(EvaluatorVersionChangeORM)
            .where(EvaluatorVersionChangeORM.root_cause_id == root_cause_id)
            .order_by(EvaluatorVersionChangeORM.evaluator_version_id)
            .execution_options(populate_existing=True)
        )
        return [row.to_domain() for row in rows]

    async def save_changes(self, changes: list[EvaluatorVersionChange]) -> None:
        """Store change lines, replacing a version's earlier line per root cause.

        Args:
            changes: Change lines to store.

        Raises:
            CalibrationRootCauseNotFound: No root cause has one of the ids.
        """
        if not changes:
            return
        statement = insert(EvaluatorVersionChangeORM)
        statement = statement.on_conflict_do_update(
            index_elements=["evaluator_version_id", "root_cause_id"],
            set_={"change": statement.excluded.change, "updated": datetime.now(UTC)},
        )
        try:
            async with self._session.begin_nested():
                await self._session.execute(
                    statement,
                    [
                        {
                            "evaluator_version_id": item.evaluator_version_id,
                            "root_cause_id": item.root_cause_id,
                            "change": item.change,
                        }
                        for item in changes
                    ],
                )
        except IntegrityError as exc:
            root_cause_id = changes[0].root_cause_id
            self._raise_translated(
                exc,
                {
                    EVALUATOR_VERSION_CHANGE_ROOT_CAUSE_ID_FOREIGN_KEY: lambda: (
                        CalibrationRootCauseNotFound(root_cause_id)
                    )
                },
            )

    async def delete_changes(
        self, evaluator_version_id: uuid.UUID, root_cause_ids: list[uuid.UUID]
    ) -> None:
        """Remove change lines of an evaluator version.

        Args:
            evaluator_version_id: Id of the evaluator version.
            root_cause_ids: Root causes whose lines to remove.
        """
        if not root_cause_ids:
            return
        await self._session.execute(
            delete(EvaluatorVersionChangeORM)
            .where(
                EvaluatorVersionChangeORM.evaluator_version_id == evaluator_version_id,
                EvaluatorVersionChangeORM.root_cause_id.in_(root_cause_ids),
            )
            .execution_options(synchronize_session=False)
        )
