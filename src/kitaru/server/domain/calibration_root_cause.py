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
"""Calibration root causes, their assignments, and version change lines."""

import uuid
from datetime import datetime

from pydantic import Field

from kitaru.api_models.v1.evaluator_expectation import (
    ExpectationAgreement,
    ExpectationChange,
    ExpectationSource,
    ExpectationSplit,
)
from kitaru.server.domain.base import (
    ConflictError,
    DomainModel,
    NotFoundError,
    ValidationError,
)
from kitaru.server.domain.calibration_run import CalibrationRun
from kitaru.server.domain.evaluator_expectation import (
    CalibrationPair,
    CalibrationRootCauseRef,
    CalibrationRootCauseSummary,
    CalibrationRow,
)
from kitaru.server.domain.ids import uuid7

# Maps an expectation id to the id of the root cause it is assigned to.
AssignmentMap = dict[uuid.UUID, uuid.UUID]


class CalibrationRootCauseNotFound(NotFoundError):
    """Raised when a calibration root cause lookup does not resolve."""

    def __init__(self, root_cause_id: uuid.UUID) -> None:
        """Initialize the error.

        Args:
            root_cause_id: Id of the missing root cause.
        """
        super().__init__(f"Root cause {root_cause_id} was not found")


class CalibrationRootCauseTitleNotFound(NotFoundError):
    """Raised when no root cause of an evaluator has a title."""

    def __init__(self, title: str) -> None:
        """Initialize the error.

        Args:
            title: Title that did not resolve.
        """
        super().__init__(f"Root cause '{title}' was not found")


class DuplicateRootCauseTitle(ConflictError):
    """Raised when an evaluator already has a root cause with a title."""

    def __init__(self, title: str) -> None:
        """Initialize the error.

        Args:
            title: Title already in use.
        """
        super().__init__(f"Root cause title '{title}' is already registered")


class RootCauseInUse(ConflictError):
    """Raised when a root cause is named by a locked version's change line."""

    def __init__(self, root_cause_id: uuid.UUID, version: int) -> None:
        """Initialize the error.

        Args:
            root_cause_id: Id of the root cause.
            version: Locked version number whose change line names it.
        """
        super().__init__(
            f"Root cause {root_cause_id} is named by a change line of version "
            f"{version}, which has already run, and cannot be deleted"
        )


class HeldOutRootCauseAssignment(ValidationError):
    """Raised when disagreements of a test set run are assigned root causes."""

    def __init__(self, run_id: uuid.UUID) -> None:
        """Initialize the error.

        Args:
            run_id: Id of the calibration run.
        """
        super().__init__(
            f"Calibration run {run_id} scored the test set, whose disagreements "
            "take no root causes"
        )


class ExpectationNotInRun(ValidationError):
    """Raised when an expectation is not part of a calibration run's snapshot."""

    def __init__(self, run_id: uuid.UUID, expectation_id: uuid.UUID) -> None:
        """Initialize the error.

        Args:
            run_id: Id of the calibration run.
            expectation_id: Id of the expectation.
        """
        super().__init__(
            f"Expectation {expectation_id} is not in the snapshot of calibration "
            f"run {run_id}"
        )


class NotADisagreement(ConflictError):
    """Raised when a root cause is assigned to an expectation the run agrees with."""

    def __init__(self, run_id: uuid.UUID, expectation_id: uuid.UUID) -> None:
        """Initialize the error.

        Args:
            run_id: Id of the calibration run.
            expectation_id: Id of the expectation.
        """
        super().__init__(
            f"Expectation {expectation_id} is not a disagreement of calibration "
            f"run {run_id}"
        )


class CalibrationRootCause(DomainModel):
    """Recurring reason an evaluator disagrees with its expected results.

    Root causes belong to the evaluator, so one root cause can group the
    disagreements of several runs and versions.
    """

    id: uuid.UUID = Field(default_factory=uuid7)
    owner_id: uuid.UUID
    evaluator_id: uuid.UUID
    title: str
    description: str | None = None
    source: ExpectationSource = ExpectationSource.HUMAN
    created: datetime | None = None
    updated: datetime | None = None

    def to_ref(self) -> CalibrationRootCauseRef:
        """Build the reference a calibration row carries.

        Returns:
            Id and title of the root cause.
        """
        return CalibrationRootCauseRef(id=self.id, title=self.title)


class RootCauseAssignment(DomainModel):
    """Disagreement of a calibration run assigned to a root cause."""

    run_id: uuid.UUID
    expectation_id: uuid.UUID
    root_cause_id: uuid.UUID


class EvaluatorVersionChange(DomainModel):
    """One-line change an evaluator version made for a root cause."""

    evaluator_version_id: uuid.UUID
    root_cause_id: uuid.UUID
    change: str
    created: datetime | None = None
    updated: datetime | None = None


def check_assignable(
    run: CalibrationRun,
    pairs: list[CalibrationPair],
    expectation_ids: list[uuid.UUID],
) -> None:
    """Require each expectation to be a disagreement of a train or validation run.

    Args:
        run: Calibration run the disagreements belong to.
        pairs: The run's snapshot paired with its version's evaluations.
        expectation_ids: Expectations to assign.

    Raises:
        HeldOutRootCauseAssignment: The run scored the test set.
        ExpectationNotInRun: An expectation is not in the run's snapshot.
        NotADisagreement: The run's version agrees with an expectation, or
            has not scored it.
    """
    if run.split is ExpectationSplit.TEST:
        raise HeldOutRootCauseAssignment(run.id)
    agreements = {pair.expectation.id: pair.agreement for pair in pairs}
    for expectation_id in expectation_ids:
        if expectation_id not in agreements:
            raise ExpectationNotInRun(run.id, expectation_id)
        if agreements[expectation_id] is not ExpectationAgreement.MISMATCH:
            raise NotADisagreement(run.id, expectation_id)


class CalibrationAssignments(DomainModel):
    """Root causes assigned in the runs a calibration reads, per set.

    A set missing from compared has no run of the compared version.
    """

    root_causes: dict[uuid.UUID, CalibrationRootCauseRef] = Field(default_factory=dict)
    current: dict[ExpectationSplit, AssignmentMap] = Field(default_factory=dict)
    compared: dict[ExpectationSplit, AssignmentMap] = Field(default_factory=dict)

    def get_root_cause(
        self, assignments: AssignmentMap | None, expectation_id: uuid.UUID
    ) -> CalibrationRootCauseRef | None:
        """Look up the root cause an expectation is assigned to.

        Args:
            assignments: Assignments of one run, None without a run.
            expectation_id: Id of the expectation.

        Returns:
            Assigned root cause, None when unassigned.
        """
        if assignments is None or expectation_id not in assignments:
            return None
        return self.root_causes.get(assignments[expectation_id])


class RootCauseTally:
    """Counts of one set's disagreements per root cause."""

    def __init__(
        self, assignments: CalibrationAssignments, split: ExpectationSplit
    ) -> None:
        """Initialize the tally.

        Args:
            assignments: Assignments of the calibration.
            split: Set to count.
        """
        self._assignments = assignments
        self._current = assignments.current.get(split)
        self._compared = assignments.compared.get(split)
        self._summaries: dict[uuid.UUID, CalibrationRootCauseSummary] = {}
        self.unassigned = 0

    def _get_summary(self, ref: CalibrationRootCauseRef) -> CalibrationRootCauseSummary:
        """Get the summary of a root cause, starting it at zero.

        Args:
            ref: Root cause.

        Returns:
            Summary of the root cause in this set.
        """
        if ref.id not in self._summaries:
            self._summaries[ref.id] = CalibrationRootCauseSummary(
                id=ref.id,
                title=ref.title,
                compared_disagreements=0 if self._compared is not None else None,
            )
        return self._summaries[ref.id]

    def record(self, row: CalibrationRow) -> CalibrationRow:
        """Attach a row's root causes and count it.

        Args:
            row: Calibration row of the set.

        Returns:
            Row carrying the root cause of each run.
        """
        expectation_id = row.expectation.id
        # A root cause explains a disagreement, so a label that now agrees,
        # say after it was scored again, drops the one its run carried. The same
        # holds for the version compared with.
        current = (
            self._assignments.get_root_cause(self._current, expectation_id)
            if row.agreement is ExpectationAgreement.MISMATCH
            else None
        )
        compared = (
            self._assignments.get_root_cause(self._compared, expectation_id)
            if row.compared_agreement is ExpectationAgreement.MISMATCH
            else None
        )
        if compared is not None:
            summary = self._get_summary(compared)
            summary.compared_disagreements = (summary.compared_disagreements or 0) + 1
            if row.change is ExpectationChange.FIXED:
                summary.fixed += 1
        if row.agreement is ExpectationAgreement.MISMATCH:
            if current is None:
                self.unassigned += 1
            else:
                summary = self._get_summary(current)
                summary.disagreements += 1
                if row.change is ExpectationChange.REGRESSED:
                    summary.regressed += 1
        return row.model_copy(
            update={"root_cause": current, "compared_root_cause": compared}
        )

    def summarize(self) -> list[CalibrationRootCauseSummary]:
        """List the root causes counted, largest group first.

        Returns:
            Summaries ordered by disagreements now, then in the compared
            version, then title.
        """
        return sorted(
            self._summaries.values(),
            key=lambda item: (
                -item.disagreements,
                -(item.compared_disagreements or 0),
                item.title,
            ),
        )


class RunRootCauses(DomainModel):
    """Assignments of a calibration run with the root causes they name."""

    run_id: uuid.UUID
    assignments: list[RootCauseAssignment]
    root_causes: list[CalibrationRootCause]


class VersionChanges(DomainModel):
    """Change lines of an evaluator version with the root causes they name."""

    evaluator_id: uuid.UUID
    version: int
    editable: bool
    changes: list[EvaluatorVersionChange]
    root_causes: dict[uuid.UUID, CalibrationRootCause]
