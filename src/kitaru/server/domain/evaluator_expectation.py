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
from typing import Self

from pydantic import Field, model_validator

from kitaru.api_models.v1.base import FiniteFloat
from kitaru.api_models.v1.evaluator_expectation import ExpectationAgreement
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
        """Build a copy carrying a new expected result.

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
            }
        )

    def update_note(self, note: str | None) -> None:
        """Set a new note.

        Args:
            note: New note.
        """
        self.note = note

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
        verdict = _get_verdict(evaluation)
        if self.passed is not None and verdict is not None:
            agrees = self.passed == verdict
        elif self.value is not None and evaluation.value is not None:
            agrees = self.value == evaluation.value
        elif (
            self.score is not None
            and evaluation.score is not None
            and not isinstance(evaluation.score, bool)
        ):
            agrees = abs(self.score - evaluation.score) <= (self.tolerance or 0.0)
        else:
            return ExpectationAgreement.INCOMPARABLE
        return ExpectationAgreement.MATCH if agrees else ExpectationAgreement.MISMATCH


class CalibrationSummary(DomainModel):
    """Calibration summary."""

    labeled: int = 0
    scored: int = 0
    compared: int = 0
    matches: int = 0
    false_pass: int = 0
    false_fail: int = 0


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


def summarize_calibration(pairs: list[CalibrationPair]) -> CalibrationSummary:
    """Summarize how evaluations agree with their expectations.

    Args:
        pairs: Expectations paired with their evaluations.

    Returns:
        Calibration summary.
    """
    summary = CalibrationSummary(labeled=len(pairs))
    for pair in pairs:
        agreement = pair.agreement
        if pair.evaluation is None or agreement is None:
            continue
        summary.scored += 1
        if agreement is ExpectationAgreement.INCOMPARABLE:
            continue
        summary.compared += 1
        if agreement is ExpectationAgreement.MATCH:
            summary.matches += 1
            continue
        verdict = _get_verdict(pair.evaluation)
        if pair.expectation.passed is False and verdict is True:
            summary.false_pass += 1
        elif pair.expectation.passed is True and verdict is False:
            summary.false_fail += 1
    return summary


class CalibrationRow(DomainModel):
    """Evaluator expectation with the evaluations of the calibrated versions."""

    expectation: EvaluatorExpectation
    evaluation: Evaluation | None = None
    agreement: ExpectationAgreement | None = None
    compared_evaluation: Evaluation | None = None
    compared_agreement: ExpectationAgreement | None = None


class EvaluatorCalibration(DomainModel):
    """Evaluator calibration."""

    evaluator_name: str
    version: int
    compared_version: int | None = None
    names: list[str]
    summary: CalibrationSummary
    compared_summary: CalibrationSummary | None = None
    rows: list[CalibrationRow]
    truncated: bool = False
