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
"""Evaluator expectation entity, calibration, and errors."""

import uuid
from datetime import datetime
from enum import StrEnum
from typing import Self

from pydantic import Field, model_validator

from kitaru.api_models.v1.base import FiniteFloat
from kitaru.api_models.v1.evaluator_expectation import (
    ExpectationAgreement,
    ExpectationChange,
    ExpectationSource,
    ExpectationSplit,
    ExpectationStatus,
)
from kitaru.server.domain.base import (
    ConflictError,
    DomainModel,
    NotFoundError,
    ValidationError,
)
from kitaru.server.domain.evaluation import Evaluation
from kitaru.server.domain.ids import uuid7
from kitaru.server.domain.names import EvaluationName


class EvaluatorExpectationNotFound(NotFoundError):
    """Raised when an evaluator expectation lookup does not resolve."""

    def __init__(self, expectation_id: uuid.UUID) -> None:
        """Initialize the error.

        Args:
            expectation_id: Id of the missing evaluator expectation.
        """
        super().__init__(f"Evaluator expectation {expectation_id} was not found")


class DuplicateEvaluatorExpectation(ConflictError):
    """Raised when an evaluator already has an expectation for a session and name."""

    def __init__(self, name: str, session_id: uuid.UUID) -> None:
        """Initialize the error.

        Args:
            name: Evaluation name that already has an expectation.
            session_id: Id of the session.
        """
        super().__init__(
            f"Evaluator expectation {name} already exists for session {session_id}"
        )


class InvalidEvaluatorExpectation(ValidationError):
    """Raised when an evaluator expectation's expected result is incomplete."""


class _Channel(StrEnum):
    """Channel an expectation and an evaluation are compared on."""

    VERDICT = "verdict"
    LABEL = "label"
    SCORE = "score"


def _get_verdict(evaluation: Evaluation) -> bool | None:
    """Get the pass or fail verdict an evaluation carries.

    Args:
        evaluation: Evaluation to read.

    Returns:
        The passed flag, else a boolean score, else None.
    """
    if evaluation.passed is not None:
        return evaluation.passed
    if isinstance(evaluation.score, bool):
        return evaluation.score
    return None


class EvaluatorExpectation(DomainModel):
    """Evaluator expectation."""

    id: uuid.UUID = Field(default_factory=uuid7)
    owner_id: uuid.UUID
    evaluator_id: uuid.UUID
    session_id: uuid.UUID
    name: EvaluationName
    score: FiniteFloat | None = None
    value: str | None = None
    passed: bool | None = None
    tolerance: float | None = Field(default=None, ge=0)
    note: str | None = None
    status: ExpectationStatus = ExpectationStatus.CONFIRMED
    source: ExpectationSource = ExpectationSource.HUMAN
    split: ExpectationSplit = ExpectationSplit.VALIDATION
    created: datetime | None = None
    updated: datetime | None = None

    @model_validator(mode="after")
    def _check_expected(self) -> Self:
        """Enforce that an expected result is set, and a score with a tolerance.

        Raises:
            InvalidEvaluatorExpectation: None of score, value, and passed is
                set, or tolerance is set without a score.

        Returns:
            The validated expectation.
        """
        if self.score is None and self.value is None and self.passed is None:
            raise InvalidEvaluatorExpectation(
                "At least one of score, value, or passed must be set"
            )
        if self.tolerance is not None and self.score is None:
            raise InvalidEvaluatorExpectation("tolerance requires a score")
        return self

    def update_expected(
        self,
        score: float | None,
        value: str | None,
        passed: bool | None,
        tolerance: float | None,
    ) -> Self:
        """Build a confirmed copy carrying a new expected result.

        Args:
            score: New expected score.
            value: New expected label.
            passed: New expected verdict.
            tolerance: New allowed distance from the expected score.

        Raises:
            InvalidEvaluatorExpectation: None of score, value, and passed is
                set, or tolerance is set without a score.

        Returns:
            Updated expectation.
        """
        # Validate the four fields together because assigning them one by
        # one would reject a valid combination at an intermediate step.
        return type(self).model_validate(
            self.model_dump()
            | {
                "score": score,
                "value": value,
                "passed": passed,
                "tolerance": tolerance,
                "status": ExpectationStatus.CONFIRMED,
            }
        )

    def update_note(self, note: str | None) -> None:
        """Set a new note.

        Args:
            note: New note.
        """
        self.note = note

    def update_status(self, status: ExpectationStatus) -> None:
        """Set a new status.

        Args:
            status: New status.
        """
        self.status = status

    def update_split(self, split: ExpectationSplit) -> None:
        """Move the expectation to another set.

        Args:
            split: New set.
        """
        self.split = split

    def get_channel(self, evaluation: Evaluation) -> _Channel | None:
        """Find the channel an evaluation is compared with this expectation on.

        Args:
            evaluation: Evaluation to compare.

        Returns:
            First channel both sides fill, in the order verdict, label,
            score, None when they share none.
        """
        if self.passed is not None and _get_verdict(evaluation) is not None:
            return _Channel.VERDICT
        if self.value is not None and evaluation.value is not None:
            return _Channel.LABEL
        if (
            self.score is not None
            and evaluation.score is not None
            and not isinstance(evaluation.score, bool)
        ):
            return _Channel.SCORE
        return None

    def get_agreement(self, evaluation: Evaluation) -> ExpectationAgreement:
        """Compare an evaluation against this expectation.

        The first channel both sides fill decides, in the order verdict,
        label, score.

        Args:
            evaluation: Evaluation to compare.

        Returns:
            Agreement on the first shared channel, incomparable when none
            is shared.
        """
        channel = self.get_channel(evaluation)
        if channel is None:
            return ExpectationAgreement.INCOMPARABLE
        if channel is _Channel.VERDICT:
            agrees = self.passed == _get_verdict(evaluation)
        elif channel is _Channel.LABEL:
            agrees = self.value == evaluation.value
        else:
            assert self.score is not None
            assert evaluation.score is not None
            agrees = abs(self.score - evaluation.score) <= (self.tolerance or 0.0)
        return ExpectationAgreement.MATCH if agrees else ExpectationAgreement.MISMATCH


class CalibrationLabelCount(DomainModel):
    """Count of expectations sharing an expected and a returned label."""

    expected: str
    returned: str
    count: int


class CalibrationSummary(DomainModel):
    """Calibration summary."""

    labeled: int = 0
    proposed: int = 0
    scored: int = 0
    compared: int = 0
    incomparable: int = 0
    matches: int = 0
    agreement: float | None = None
    true_pass: int = 0
    false_pass: int = 0
    true_fail: int = 0
    false_fail: int = 0
    pass_recall: float | None = None
    failure_recall: float | None = None
    score_mean_absolute_difference: float | None = None
    label_counts: list[CalibrationLabelCount] = Field(default_factory=list)


class CalibrationPair(DomainModel):
    """Evaluator expectation paired with an evaluation."""

    expectation: EvaluatorExpectation
    evaluation: Evaluation | None = None

    @property
    def agreement(self) -> ExpectationAgreement | None:
        """Agreement of the evaluation with the expectation.

        Returns:
            Agreement, None without an evaluation.
        """
        if self.evaluation is None:
            return None
        return self.expectation.get_agreement(self.evaluation)


def _ratio(numerator: int, denominator: int) -> float | None:
    """Divide two counts.

    Args:
        numerator: Count on top.
        denominator: Count below.

    Returns:
        Ratio, None when the denominator is zero.
    """
    return numerator / denominator if denominator else None


def summarize_calibration(
    pairs: list[CalibrationPair], proposed: int = 0
) -> CalibrationSummary:
    """Summarize how evaluations agree with their confirmed expectations.

    Args:
        pairs: Confirmed expectations paired with their evaluations.
        proposed: Number of expectations awaiting confirmation.

    Returns:
        Calibration summary.
    """
    summary = CalibrationSummary(labeled=len(pairs), proposed=proposed)
    differences: list[float] = []
    labels: dict[tuple[str, str], int] = {}
    for pair in pairs:
        expectation, evaluation = pair.expectation, pair.evaluation
        if evaluation is None:
            continue
        summary.scored += 1
        channel = expectation.get_channel(evaluation)
        if channel is None:
            summary.incomparable += 1
            continue
        summary.compared += 1
        if expectation.get_agreement(evaluation) is ExpectationAgreement.MATCH:
            summary.matches += 1
        if channel is _Channel.VERDICT:
            verdict = _get_verdict(evaluation)
            if expectation.passed and verdict:
                summary.true_pass += 1
            elif expectation.passed:
                summary.false_fail += 1
            elif verdict:
                summary.false_pass += 1
            else:
                summary.true_fail += 1
        elif channel is _Channel.LABEL:
            assert expectation.value is not None
            assert evaluation.value is not None
            key = (expectation.value, evaluation.value)
            labels[key] = labels.get(key, 0) + 1
        else:
            assert expectation.score is not None
            assert evaluation.score is not None
            differences.append(abs(expectation.score - evaluation.score))
    summary.agreement = _ratio(summary.matches, summary.compared)
    summary.pass_recall = _ratio(
        summary.true_pass, summary.true_pass + summary.false_fail
    )
    summary.failure_recall = _ratio(
        summary.true_fail, summary.true_fail + summary.false_pass
    )
    if differences:
        summary.score_mean_absolute_difference = sum(differences) / len(differences)
    summary.label_counts = [
        CalibrationLabelCount(expected=expected, returned=returned, count=count)
        for (expected, returned), count in sorted(labels.items())
    ]
    return summary


def get_expectation_change(
    agreement: ExpectationAgreement | None,
    compared_agreement: ExpectationAgreement | None,
) -> ExpectationChange | None:
    """Classify how an expectation's agreement changed between two versions.

    Args:
        agreement: Agreement of the calibrated version.
        compared_agreement: Agreement of the version compared against.

    Returns:
        Change, None when the calibrated version has no evaluation or
        either side is incomparable.
    """
    incomparable = ExpectationAgreement.INCOMPARABLE
    if agreement is None or agreement is incomparable:
        return None
    if compared_agreement is None:
        return ExpectationChange.NEWLY_SCORED
    if compared_agreement is incomparable:
        return None
    matches = agreement is ExpectationAgreement.MATCH
    matched = compared_agreement is ExpectationAgreement.MATCH
    if matches and matched:
        return ExpectationChange.STILL_RIGHT
    if matches:
        return ExpectationChange.FIXED
    if matched:
        return ExpectationChange.REGRESSED
    return ExpectationChange.STILL_WRONG


class CalibrationChanges(DomainModel):
    """Counts of expectation changes between two evaluator versions."""

    fixed: int = 0
    regressed: int = 0
    still_wrong: int = 0
    still_right: int = 0
    newly_scored: int = 0

    def record(self, change: ExpectationChange) -> None:
        """Count one expectation change.

        Args:
            change: Change to count.
        """
        if change is ExpectationChange.FIXED:
            self.fixed += 1
        elif change is ExpectationChange.REGRESSED:
            self.regressed += 1
        elif change is ExpectationChange.STILL_WRONG:
            self.still_wrong += 1
        elif change is ExpectationChange.STILL_RIGHT:
            self.still_right += 1
        else:
            self.newly_scored += 1


class CalibrationRow(DomainModel):
    """Evaluator expectation with the evaluations of the calibrated versions."""

    expectation: EvaluatorExpectation
    evaluation: Evaluation | None = None
    agreement: ExpectationAgreement | None = None
    compared_evaluation: Evaluation | None = None
    compared_agreement: ExpectationAgreement | None = None
    change: ExpectationChange | None = None


class CalibrationSplitSummary(DomainModel):
    """Calibration summary of one set."""

    split: ExpectationSplit
    summary: CalibrationSummary
    compared_summary: CalibrationSummary | None = None
    changes: CalibrationChanges | None = None


class CalibrationVersionSplitSummary(DomainModel):
    """Calibration summary of one set of an evaluator version."""

    split: ExpectationSplit
    summary: CalibrationSummary


class CalibrationVersionSummary(DomainModel):
    """Calibration summaries of one evaluator version."""

    version: int
    splits: list[CalibrationVersionSplitSummary]


class EvaluatorCalibration(DomainModel):
    """Evaluator calibration."""

    evaluator_name: str
    version: int
    compared_version: int | None = None
    split: ExpectationSplit | None = None
    names: list[str]
    splits: list[CalibrationSplitSummary]
    versions: list[CalibrationVersionSummary]
    rows: list[CalibrationRow]
    truncated: bool = False
