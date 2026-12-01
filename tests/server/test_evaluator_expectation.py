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
"""Tests for the evaluator expectation entity and calibration summary."""

import uuid

import pytest

from kitaru.api_models.v1.evaluation import EvaluationResult
from kitaru.api_models.v1.evaluator_expectation import (
    ExpectationAgreement,
    ExpectationChange,
    ExpectationStatus,
)
from kitaru.server.domain.evaluation import Evaluation
from kitaru.server.domain.evaluator_expectation import (
    CalibrationPair,
    EvaluatorExpectation,
    InvalidEvaluatorExpectation,
    get_expectation_change,
    summarize_calibration,
)

OWNER_ID = uuid.uuid4()
SESSION_ID = uuid.uuid4()


def _expectation(
    score: float | None = None,
    value: str | None = None,
    passed: bool | None = None,
    tolerance: float | None = None,
) -> EvaluatorExpectation:
    """Build an unstored expectation."""
    return EvaluatorExpectation(
        owner_id=OWNER_ID,
        evaluator_id=uuid.uuid4(),
        session_id=SESSION_ID,
        name="accuracy",
        score=score,
        value=value,
        passed=passed,
        tolerance=tolerance,
    )


def _evaluation(
    score: float | bool | None = None,
    value: str | None = None,
    passed: bool | None = None,
) -> Evaluation:
    """Build an unstored evaluation, deriving data_type via EvaluationResult."""
    result = EvaluationResult(name="accuracy", score=score, value=value, passed=passed)
    return Evaluation(
        owner_id=OWNER_ID,
        evaluator_version_id=uuid.uuid4(),
        session_id=SESSION_ID,
        name=result.name,
        data_type=result.data_type,
        score=result.score,
        value=result.value,
        passed=result.passed,
    )


def test_expectation_requires_an_expected_result() -> None:
    """Reject an expectation with no score, value, or verdict."""
    with pytest.raises(InvalidEvaluatorExpectation):
        _expectation()


def test_tolerance_requires_a_score() -> None:
    """Reject a tolerance on an expectation without a score."""
    with pytest.raises(InvalidEvaluatorExpectation):
        _expectation(passed=True, tolerance=0.1)


@pytest.mark.parametrize(
    ("expectation", "evaluation", "agreement"),
    [
        (_expectation(passed=True), _evaluation(score=0.9, passed=True), "match"),
        (_expectation(passed=True), _evaluation(score=0.9, passed=False), "mismatch"),
        (_expectation(passed=False), _evaluation(score=False), "match"),
        (_expectation(passed=True), _evaluation(score=False), "mismatch"),
        (_expectation(value="good"), _evaluation(value="good"), "match"),
        (_expectation(value="good"), _evaluation(value="bad"), "mismatch"),
        (_expectation(score=0.8), _evaluation(score=0.8), "match"),
        (_expectation(score=0.8), _evaluation(score=0.85), "mismatch"),
        (_expectation(score=0.8, tolerance=0.1), _evaluation(score=0.85), "match"),
        (_expectation(score=0.8, tolerance=0.01), _evaluation(score=0.85), "mismatch"),
        (_expectation(passed=True), _evaluation(score=0.9), "incomparable"),
        (_expectation(value="good"), _evaluation(score=0.9), "incomparable"),
        (_expectation(score=0.8), _evaluation(value="good"), "incomparable"),
        (_expectation(score=1.0), _evaluation(score=True), "incomparable"),
    ],
)
def test_get_agreement(
    expectation: EvaluatorExpectation, evaluation: Evaluation, agreement: str
) -> None:
    """Compare on the first shared channel in the order verdict, label, score."""
    assert expectation.get_agreement(evaluation) == ExpectationAgreement(agreement)


def test_verdict_decides_before_the_score() -> None:
    """Judge a float carrying a verdict on the verdict."""
    expectation = _expectation(score=0.1, passed=True)
    assert (
        expectation.get_agreement(_evaluation(score=0.9, passed=True))
        is ExpectationAgreement.MATCH
    )


def test_update_expected_validates_the_combination() -> None:
    """Swap the expected channel in one step, rejecting an empty result."""
    expectation = _expectation(score=0.8, tolerance=0.1)
    updated = expectation.update_expected(
        score=None, value=None, passed=True, tolerance=None
    )
    assert updated.passed is True
    assert updated.score is None
    assert updated.id == expectation.id
    with pytest.raises(InvalidEvaluatorExpectation):
        expectation.update_expected(score=None, value=None, passed=None, tolerance=None)


def test_summarize_calibration() -> None:
    """Count scored, compared, matching, and wrongly judged expectations."""
    pairs = [
        CalibrationPair(expectation=_expectation(passed=True)),
        CalibrationPair(
            expectation=_expectation(passed=True),
            evaluation=_evaluation(score=1.0, passed=True),
        ),
        CalibrationPair(
            expectation=_expectation(passed=False),
            evaluation=_evaluation(score=1.0, passed=True),
        ),
        CalibrationPair(
            expectation=_expectation(passed=True),
            evaluation=_evaluation(score=0.0, passed=False),
        ),
        CalibrationPair(
            expectation=_expectation(value="good"), evaluation=_evaluation(value="bad")
        ),
        CalibrationPair(
            expectation=_expectation(passed=True), evaluation=_evaluation(score=0.5)
        ),
    ]
    summary = summarize_calibration(pairs, proposed=2)
    assert summary.labeled == 6
    assert summary.proposed == 2
    assert summary.scored == 5
    assert summary.compared == 4
    assert summary.incomparable == 1
    assert summary.matches == 1
    assert summary.agreement == 0.25
    assert summary.true_pass == 1
    assert summary.false_pass == 1
    assert summary.true_fail == 0
    assert summary.false_fail == 1
    assert summary.pass_recall == 0.5
    assert summary.failure_recall == 0.0
    assert [(c.expected, c.returned, c.count) for c in summary.label_counts] == [
        ("good", "bad", 1)
    ]
    assert summary.score_mean_absolute_difference is None


def test_summarize_calibration_scores() -> None:
    """Average the distance between expected and returned scores."""
    summary = summarize_calibration(
        [
            CalibrationPair(
                expectation=_expectation(score=0.8, tolerance=0.1),
                evaluation=_evaluation(score=0.75),
            ),
            CalibrationPair(
                expectation=_expectation(score=0.5), evaluation=_evaluation(score=0.9)
            ),
        ]
    )
    assert summary.matches == 1
    assert summary.agreement == 0.5
    assert summary.score_mean_absolute_difference == pytest.approx(0.225)
    assert summary.pass_recall is None


@pytest.mark.parametrize(
    ("agreement", "compared", "change"),
    [
        ("match", "mismatch", "fixed"),
        ("mismatch", "match", "regressed"),
        ("mismatch", "mismatch", "still_wrong"),
        ("match", "match", "still_right"),
        ("match", None, "newly_scored"),
        (None, "match", None),
        ("incomparable", "match", None),
        ("match", "incomparable", None),
    ],
)
def test_get_expectation_change(
    agreement: str | None, compared: str | None, change: str | None
) -> None:
    """Classify the change of an agreement between two versions."""
    result = get_expectation_change(
        ExpectationAgreement(agreement) if agreement else None,
        ExpectationAgreement(compared) if compared else None,
    )
    assert result == (ExpectationChange(change) if change else None)


def test_update_expected_confirms() -> None:
    """Confirm a proposed expectation when its expected result changes."""
    proposed = _expectation(passed=True).model_copy(
        update={"status": ExpectationStatus.PROPOSED}
    )
    updated = proposed.update_expected(
        score=None, value=None, passed=False, tolerance=None
    )
    assert updated.status is ExpectationStatus.CONFIRMED
