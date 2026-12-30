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
"""Calibration root cause repository interface."""

import uuid
from typing import Protocol

from kitaru.api_models.v1.evaluator_expectation import ExpectationSplit
from kitaru.server.application.models.calibration_root_cause import (
    CalibrationRootCauseFilter,
)
from kitaru.server.domain.calibration_root_cause import (
    CalibrationRootCause,
    EvaluatorVersionChange,
    RootCauseAssignment,
)


class CalibrationRootCauseRepository(Protocol):
    """Persistence for root causes, their assignments, and change lines."""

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
        ...

    async def get(self, root_cause_id: uuid.UUID) -> CalibrationRootCause:
        """Load a root cause by id.

        Args:
            root_cause_id: Id of the root cause.

        Raises:
            CalibrationRootCauseNotFound: No root cause has this id.

        Returns:
            Stored root cause.
        """
        ...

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
        ...

    async def get_many(
        self, root_cause_ids: list[uuid.UUID]
    ) -> list[CalibrationRootCause]:
        """Load root causes by id.

        Args:
            root_cause_ids: Ids of the root causes.

        Returns:
            Stored root causes in id order, missing ids left out.
        """
        ...

    async def query(
        self, root_cause_filter: CalibrationRootCauseFilter
    ) -> tuple[list[CalibrationRootCause], str | None]:
        """Query the root causes of an evaluator.

        Args:
            root_cause_filter: Filter and pagination parameters.

        Returns:
            Page of matching root causes and the next cursor.
        """
        ...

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
        ...

    async def delete(self, root_cause_id: uuid.UUID) -> None:
        """Delete a root cause with its assignments and change lines.

        Args:
            root_cause_id: Id of the root cause.

        Raises:
            CalibrationRootCauseNotFound: No root cause has this id.
        """
        ...

    async def list_run_assignments(
        self, run_id: uuid.UUID
    ) -> list[RootCauseAssignment]:
        """List the assignments of a calibration run.

        Args:
            run_id: Id of the calibration run.

        Returns:
            Assignments in expectation id order.
        """
        ...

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
        ...

    async def save_assignments(self, assignments: list[RootCauseAssignment]) -> None:
        """Store assignments, replacing an expectation's earlier one in its run.

        Args:
            assignments: Assignments to store.

        Raises:
            CalibrationRootCauseNotFound: No root cause has one of the ids.
        """
        ...

    async def delete_assignments(
        self, run_id: uuid.UUID, expectation_ids: list[uuid.UUID] | None
    ) -> None:
        """Remove assignments of a calibration run.

        Args:
            run_id: Id of the calibration run.
            expectation_ids: Expectations to unassign, None unassigns every
                expectation of the run.
        """
        ...

    async def list_changes(
        self, evaluator_version_id: uuid.UUID
    ) -> list[EvaluatorVersionChange]:
        """List the change lines of an evaluator version.

        Args:
            evaluator_version_id: Id of the evaluator version.

        Returns:
            Change lines in root cause id order.
        """
        ...

    async def lock_changes(self, evaluator_id: uuid.UUID) -> None:
        """Lock the change lines of an evaluator's versions until commit.

        Args:
            evaluator_id: Id of the evaluator.
        """
        ...

    async def list_root_cause_changes(
        self, root_cause_id: uuid.UUID
    ) -> list[EvaluatorVersionChange]:
        """List the change lines naming a root cause.

        Args:
            root_cause_id: Id of the root cause.

        Returns:
            Change lines in evaluator version id order.
        """
        ...

    async def save_changes(self, changes: list[EvaluatorVersionChange]) -> None:
        """Store change lines, replacing a version's earlier line per root cause.

        Args:
            changes: Change lines to store.

        Raises:
            CalibrationRootCauseNotFound: No root cause has one of the ids.
        """
        ...

    async def delete_changes(
        self, evaluator_version_id: uuid.UUID, root_cause_ids: list[uuid.UUID]
    ) -> None:
        """Remove change lines of an evaluator version.

        Args:
            evaluator_version_id: Id of the evaluator version.
            root_cause_ids: Root causes whose lines to remove.
        """
        ...
