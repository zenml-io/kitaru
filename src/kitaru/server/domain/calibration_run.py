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
"""Calibration run entity, label snapshot, and errors."""

import uuid
from datetime import datetime

from pydantic import Field

from kitaru.api_models.v1.base import FiniteFloat
from kitaru.api_models.v1.evaluator_expectation import (
    CalibrationLabelChangeKind,
    CalibrationRunStatus,
    ExpectationSource,
    ExpectationSplit,
    ExpectationStatus,
)
from kitaru.api_models.v1.job import JobStatus
from kitaru.server.domain.base import DomainModel, NotFoundError
from kitaru.server.domain.evaluator_expectation import EvaluatorExpectation
from kitaru.server.domain.ids import uuid7
from kitaru.server.domain.names import EvaluationName

_UNFINISHED_JOB_STATUSES = frozenset({JobStatus.PENDING, JobStatus.RUNNING})


class CalibrationRunNotFound(NotFoundError):
    """Raised when a calibration run lookup does not resolve."""

    def __init__(self, run_id: uuid.UUID) -> None:
        """Initialize the error.

        Args:
            run_id: Id of the missing calibration run.
        """
        super().__init__(f"Calibration run {run_id} was not found")


class CalibrationRunJob(DomainModel):
    """Progress of one job a calibration run waits on.

    Once the job settles, its outcome is copied onto the run, so the
    progress outlives a deleted job.
    """

    job_id: uuid.UUID
    status: JobStatus
    started_at: datetime | None = None
    ended_at: datetime | None = None


class CalibrationLabelChangeCounts(DomainModel):
    """Counts of expected results that differ between two calibration runs."""

    added: int = 0
    removed: int = 0
    changed: int = 0


class CalibrationRun(DomainModel):
    """Calibration run of an evaluator version on one set.

    Until every job of the run ended, status and timing are derived from the
    jobs. Once they all ended the run settles: status and timing are stored
    and never change again, whatever happens to the jobs afterwards.
    """

    id: uuid.UUID = Field(default_factory=uuid7)
    owner_id: uuid.UUID
    evaluator_id: uuid.UUID
    evaluator_version_id: uuid.UUID
    version: int
    compared_version: int | None = None
    split: ExpectationSplit
    params_hash: str
    labels: int = 0
    previous_run_id: uuid.UUID | None = None
    label_changes: CalibrationLabelChangeCounts | None = None
    jobs: list[CalibrationRunJob] = Field(default_factory=list)
    settled_status: CalibrationRunStatus | None = None
    settled_started_at: datetime | None = None
    settled_finished_at: datetime | None = None
    created: datetime | None = None
    updated: datetime | None = None

    @property
    def settled(self) -> bool:
        """Whether the run stored its final status and timing.

        Returns:
            Whether the run settled.
        """
        return self.settled_status is not None

    @property
    def status(self) -> CalibrationRunStatus:
        """Status of the run.

        Returns:
            Stored status once settled. Otherwise completed without jobs,
            pending while every job is pending and running while any other
            job is unfinished. Once every job ended, failed when one failed,
            else canceled when one was canceled, else completed.
        """
        if self.settled_status is not None:
            return self.settled_status
        statuses = {job.status for job in self.jobs}
        if statuses & _UNFINISHED_JOB_STATUSES:
            if statuses == {JobStatus.PENDING}:
                return CalibrationRunStatus.PENDING
            return CalibrationRunStatus.RUNNING
        if JobStatus.FAILED in statuses:
            return CalibrationRunStatus.FAILED
        if JobStatus.CANCELED in statuses:
            return CalibrationRunStatus.CANCELED
        return CalibrationRunStatus.COMPLETED

    @property
    def finished(self) -> bool:
        """Whether every job of the run ended.

        Returns:
            Whether the status is terminal.
        """
        return self.status not in (
            CalibrationRunStatus.PENDING,
            CalibrationRunStatus.RUNNING,
        )

    @property
    def started_at(self) -> datetime | None:
        """Time the run started scoring.

        Returns:
            Stored start once settled. Otherwise the earliest job start, the
            creation time without jobs, None when no job started yet.
        """
        if self.settled:
            return self.settled_started_at
        if not self.jobs:
            return self.created
        return min(
            (job.started_at for job in self.jobs if job.started_at is not None),
            default=None,
        )

    @property
    def finished_at(self) -> datetime | None:
        """Time the run finished scoring.

        Returns:
            Stored finish once settled. Otherwise the latest job end once
            every job ended, the creation time without jobs, None while a
            job is unfinished.
        """
        if self.settled:
            return self.settled_finished_at
        if not self.jobs:
            return self.created
        if not self.finished:
            return None
        return max(
            (job.ended_at for job in self.jobs if job.ended_at is not None),
            default=None,
        )

    def settle(self) -> bool:
        """Store the final status and timing once every job of the run ended.

        Returns:
            Whether this call settled the run.
        """
        if self.settled or not self.finished:
            return False
        started_at, finished_at = self.started_at, self.finished_at
        self.settled_status = self.status
        self.settled_started_at = started_at
        self.settled_finished_at = finished_at
        return True

    def record_snapshot(
        self,
        labels: int,
        previous_run_id: uuid.UUID | None,
        label_changes: CalibrationLabelChangeCounts | None,
    ) -> None:
        """Record the size of the label snapshot and how it differs from the last.

        Args:
            labels: Expected results copied into the snapshot.
            previous_run_id: Run of the evaluator on the same set just before
                this one, None for the first.
            label_changes: Changes since the previous run, None for the
                first run.
        """
        self.labels = labels
        self.previous_run_id = previous_run_id
        self.label_changes = label_changes


class CalibrationRunLabel(DomainModel):
    """Confirmed expectation as a calibration run copied it at its start."""

    run_id: uuid.UUID
    expectation_id: uuid.UUID
    owner_id: uuid.UUID
    session_id: uuid.UUID
    name: EvaluationName
    score: FiniteFloat | None = None
    value: str | None = None
    passed: bool | None = None
    tolerance: float | None = None
    note: str | None = None
    source: ExpectationSource
    split: ExpectationSplit
    expectation_created: datetime
    expectation_updated: datetime

    def to_expectation(self, evaluator_id: uuid.UUID) -> EvaluatorExpectation:
        """Rebuild the expectation as it stood when the run started.

        Args:
            evaluator_id: Id of the evaluator the run calibrates.

        Returns:
            Confirmed evaluator expectation carrying the copied values.
        """
        return EvaluatorExpectation(
            id=self.expectation_id,
            owner_id=self.owner_id,
            evaluator_id=evaluator_id,
            session_id=self.session_id,
            name=self.name,
            score=self.score,
            value=self.value,
            passed=self.passed,
            tolerance=self.tolerance,
            note=self.note,
            status=ExpectationStatus.CONFIRMED,
            source=self.source,
            split=self.split,
            created=self.expectation_created,
            updated=self.expectation_updated,
        )

    def has_same_expected(self, other: "CalibrationRunLabel") -> bool:
        """Tell whether another copy carries the same expected result.

        Args:
            other: Copy to compare with.

        Returns:
            Whether score, label, verdict, and tolerance are all equal.
        """
        return (
            self.score == other.score
            and self.value == other.value
            and self.passed == other.passed
            and self.tolerance == other.tolerance
        )


class CalibrationLabelChange(DomainModel):
    """Expected result that differs between two calibration runs."""

    expectation_id: uuid.UUID
    session_id: uuid.UUID
    name: str
    split: ExpectationSplit
    kind: CalibrationLabelChangeKind
    before: CalibrationRunLabel | None = None
    after: CalibrationRunLabel | None = None


def diff_run_labels(
    previous: list[CalibrationRunLabel], current: list[CalibrationRunLabel]
) -> list[CalibrationLabelChange]:
    """List the expected results that differ between two snapshots.

    Notes and other fields that do not decide agreement are ignored.

    Args:
        previous: Snapshot of the earlier run.
        current: Snapshot of the later run.

    Returns:
        Added, removed, and edited expected results in expectation id order.
    """
    before = {label.expectation_id: label for label in previous}
    after = {label.expectation_id: label for label in current}
    changes = []
    for expectation_id in sorted(before.keys() | after.keys()):
        old = before.get(expectation_id)
        new = after.get(expectation_id)
        if old is not None and new is not None:
            if old.has_same_expected(new):
                continue
            kind = CalibrationLabelChangeKind.CHANGED
        elif new is not None:
            kind = CalibrationLabelChangeKind.ADDED
        else:
            kind = CalibrationLabelChangeKind.REMOVED
        label = new if new is not None else old
        assert label is not None
        changes.append(
            CalibrationLabelChange(
                expectation_id=expectation_id,
                session_id=label.session_id,
                name=label.name,
                split=label.split,
                kind=kind,
                before=old,
                after=new,
            )
        )
    return changes


def count_label_changes(
    changes: list[CalibrationLabelChange],
) -> CalibrationLabelChangeCounts:
    """Count label changes by kind.

    Args:
        changes: Label changes.

    Returns:
        Counts of added, removed, and changed expected results.
    """
    counts = CalibrationLabelChangeCounts()
    for change in changes:
        if change.kind is CalibrationLabelChangeKind.ADDED:
            counts.added += 1
        elif change.kind is CalibrationLabelChangeKind.REMOVED:
            counts.removed += 1
        else:
            counts.changed += 1
    return counts
