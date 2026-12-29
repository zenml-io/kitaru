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
"""In-memory calibration root cause repository."""

import uuid
from datetime import UTC, datetime

from kitaru.api_models.v1.evaluator_expectation import ExpectationSplit
from kitaru.server.application.models.calibration_root_cause import (
    CalibrationRootCauseFilter,
)
from kitaru.server.domain.calibration_root_cause import (
    CalibrationRootCause,
    CalibrationRootCauseNotFound,
    DuplicateRootCauseTitle,
    EvaluatorVersionChange,
    RootCauseAssignment,
)
from kitaru_test_support.calibration_runs import FakeCalibrationRunRepository
from kitaru_test_support.common import _paginate_fake, _renewed_timestamp


class FakeCalibrationRootCauseRepository:
    """In-memory calibration root cause repository."""

    def __init__(self, runs: FakeCalibrationRunRepository) -> None:
        """Initialize the repository.

        Args:
            runs: Fake calibration run repository, to find a version's runs.
        """
        self._root_causes: dict[uuid.UUID, CalibrationRootCause] = {}
        self._assignments: dict[tuple[uuid.UUID, uuid.UUID], RootCauseAssignment] = {}
        self._changes: dict[tuple[uuid.UUID, uuid.UUID], EvaluatorVersionChange] = {}
        self._runs = runs

    def _check_title(self, root_cause: CalibrationRootCause) -> None:
        """Reject a title another root cause of the evaluator has.

        Args:
            root_cause: Root cause about to be stored.

        Raises:
            DuplicateRootCauseTitle: The title is taken.
        """
        for other in self._root_causes.values():
            if (
                other.id != root_cause.id
                and other.evaluator_id == root_cause.evaluator_id
                and other.title == root_cause.title
            ):
                raise DuplicateRootCauseTitle(root_cause.title)

    def _require(self, root_cause_id: uuid.UUID) -> CalibrationRootCause:
        """Load a stored root cause.

        Args:
            root_cause_id: Id of the root cause.

        Raises:
            CalibrationRootCauseNotFound: No root cause has this id.

        Returns:
            Stored root cause.
        """
        root_cause = self._root_causes.get(root_cause_id)
        if root_cause is None:
            raise CalibrationRootCauseNotFound(root_cause_id)
        return root_cause

    async def create(self, root_cause: CalibrationRootCause) -> CalibrationRootCause:
        """Persist a new root cause.

        Args:
            root_cause: Root cause to store.

        Returns:
            Stored root cause with timestamps set.
        """
        self._check_title(root_cause)
        now = datetime.now(UTC)
        stored = root_cause.model_copy(update={"created": now, "updated": now})
        self._root_causes[stored.id] = stored
        return stored.model_copy()

    async def get(self, root_cause_id: uuid.UUID) -> CalibrationRootCause:
        """Load a root cause by id.

        Args:
            root_cause_id: Id of the root cause.

        Returns:
            Stored root cause.
        """
        return self._require(root_cause_id).model_copy()

    async def get_by_title(
        self, evaluator_id: uuid.UUID, title: str
    ) -> CalibrationRootCause | None:
        """Find an evaluator's root cause by title.

        Args:
            evaluator_id: Id of the evaluator.
            title: Exact title.

        Returns:
            Stored root cause, None when none has this title.
        """
        for root_cause in self._root_causes.values():
            if root_cause.evaluator_id == evaluator_id and root_cause.title == title:
                return root_cause.model_copy()
        return None

    async def get_many(
        self, root_cause_ids: list[uuid.UUID]
    ) -> list[CalibrationRootCause]:
        """Load root causes by id.

        Args:
            root_cause_ids: Ids of the root causes.

        Returns:
            Stored root causes in id order, missing ids left out.
        """
        return [
            self._root_causes[key].model_copy()
            for key in sorted(set(root_cause_ids))
            if key in self._root_causes
        ]

    async def query(
        self, root_cause_filter: CalibrationRootCauseFilter
    ) -> tuple[list[CalibrationRootCause], str | None]:
        """Query the root causes of an evaluator.

        Args:
            root_cause_filter: Filter and pagination parameters.

        Returns:
            Page of matching root causes and the next cursor.
        """
        return _paginate_fake(
            [
                item
                for item in self._root_causes.values()
                if item.evaluator_id == root_cause_filter.evaluator_id
            ],
            root_cause_filter,
        )

    async def update(self, root_cause: CalibrationRootCause) -> CalibrationRootCause:
        """Persist a root cause's title, description, and source.

        Args:
            root_cause: Root cause with modified fields.

        Returns:
            Stored root cause with the updated timestamp renewed.
        """
        stored = self._require(root_cause.id)
        self._check_title(root_cause)
        updated = stored.model_copy(
            update={
                "title": root_cause.title,
                "description": root_cause.description,
                "source": root_cause.source,
                "updated": _renewed_timestamp(stored.updated),
            }
        )
        self._root_causes[root_cause.id] = updated
        return updated.model_copy()

    async def delete(self, root_cause_id: uuid.UUID) -> None:
        """Delete a root cause with its assignments and change lines.

        Args:
            root_cause_id: Id of the root cause.
        """
        self._require(root_cause_id)
        del self._root_causes[root_cause_id]
        self._assignments = {
            key: item
            for key, item in self._assignments.items()
            if item.root_cause_id != root_cause_id
        }
        self._changes = {
            key: item
            for key, item in self._changes.items()
            if item.root_cause_id != root_cause_id
        }

    async def list_run_assignments(
        self, run_id: uuid.UUID
    ) -> list[RootCauseAssignment]:
        """List the assignments of a calibration run.

        Args:
            run_id: Id of the calibration run.

        Returns:
            Assignments in expectation id order.
        """
        return sorted(
            (item for item in self._assignments.values() if item.run_id == run_id),
            key=lambda item: item.expectation_id,
        )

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
            before_run_id: Only consider runs created before this one.

        Returns:
            Assignments of the newest such run, None without a run.
        """
        run_ids = [
            run.id
            for run in self._runs._runs.values()
            if run.evaluator_version_id == evaluator_version_id
            and run.split is split
            and (before_run_id is None or run.id < before_run_id)
        ]
        if not run_ids:
            return None
        return await self.list_run_assignments(max(run_ids))

    async def save_assignments(self, assignments: list[RootCauseAssignment]) -> None:
        """Store assignments, replacing an expectation's earlier one in its run.

        Args:
            assignments: Assignments to store.
        """
        for item in assignments:
            self._require(item.root_cause_id)
        for item in assignments:
            self._assignments[(item.run_id, item.expectation_id)] = item.model_copy()

    async def delete_assignments(
        self, run_id: uuid.UUID, expectation_ids: list[uuid.UUID] | None
    ) -> None:
        """Remove assignments of a calibration run.

        Args:
            run_id: Id of the calibration run.
            expectation_ids: Expectations to unassign, None unassigns all.
        """
        self._assignments = {
            key: item
            for key, item in self._assignments.items()
            if item.run_id != run_id
            or (
                expectation_ids is not None
                and item.expectation_id not in expectation_ids
            )
        }

    async def list_changes(
        self, evaluator_version_id: uuid.UUID
    ) -> list[EvaluatorVersionChange]:
        """List the change lines of an evaluator version.

        Args:
            evaluator_version_id: Id of the evaluator version.

        Returns:
            Change lines in root cause id order.
        """
        return sorted(
            (
                item.model_copy()
                for item in self._changes.values()
                if item.evaluator_version_id == evaluator_version_id
            ),
            key=lambda item: item.root_cause_id,
        )

    async def lock_changes(self, evaluator_id: uuid.UUID) -> None:
        """Do nothing, as one test never writes concurrently."""

    async def list_root_cause_changes(
        self, root_cause_id: uuid.UUID
    ) -> list[EvaluatorVersionChange]:
        """List the change lines naming a root cause.

        Args:
            root_cause_id: Id of the root cause.

        Returns:
            Change lines in evaluator version id order.
        """
        return sorted(
            (
                item.model_copy()
                for item in self._changes.values()
                if item.root_cause_id == root_cause_id
            ),
            key=lambda item: item.evaluator_version_id,
        )

    async def save_changes(self, changes: list[EvaluatorVersionChange]) -> None:
        """Store change lines, replacing a version's earlier line per root cause.

        Args:
            changes: Change lines to store.
        """
        for item in changes:
            self._require(item.root_cause_id)
        now = datetime.now(UTC)
        for item in changes:
            key = (item.evaluator_version_id, item.root_cause_id)
            stored = self._changes.get(key)
            self._changes[key] = item.model_copy(
                update={
                    "created": stored.created if stored is not None else now,
                    "updated": now,
                }
            )

    async def delete_changes(
        self, evaluator_version_id: uuid.UUID, root_cause_ids: list[uuid.UUID]
    ) -> None:
        """Remove change lines of an evaluator version.

        Args:
            evaluator_version_id: Id of the evaluator version.
            root_cause_ids: Root causes whose lines to remove.
        """
        for root_cause_id in root_cause_ids:
            self._changes.pop((evaluator_version_id, root_cause_id), None)
