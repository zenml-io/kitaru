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

import json
import uuid

import pytest

from kitaru.api_models.v1.evaluation import EvaluationResult
from kitaru.api_models.v1.evaluator_expectation import (
    CalibrationDifference,
    ExpectationAgreement,
    ExpectationChange,
    ExpectationSource,
    ExpectationSplit,
    ExpectationStatus,
)
from kitaru.server.domain.calibration_root_cause import (
    CalibrationAssignments,
    RootCauseTally,
)
from kitaru.server.domain.evaluation import Evaluation
from kitaru.server.domain.evaluator_expectation import (
    CalibrationPair,
    CalibrationRootCauseRef,
    CalibrationRow,
    CalibrationSummary,
    EvaluatorExpectation,
    InvalidEvaluatorExpectation,
    compare_agreement,
    get_expectation_change,
    summarize_calibration,
)
from kitaru.server.domain.statistics import get_wilson_interval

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
        (_expectation(value="Blue hat"), _evaluation(value=" blue  HAT\n"), "match"),
        (_expectation(value="Blue hat"), _evaluation(value="bluehat"), "mismatch"),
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


@pytest.mark.parametrize(
    ("split", "status", "hidden"),
    [
        (ExpectationSplit.TEST, ExpectationStatus.PROPOSED, True),
        (ExpectationSplit.TEST, ExpectationStatus.CONFIRMED, False),
        (ExpectationSplit.VALIDATION, ExpectationStatus.PROPOSED, False),
        (ExpectationSplit.TRAIN, ExpectationStatus.PROPOSED, False),
    ],
)
def test_proposal_hidden(
    split: ExpectationSplit, status: ExpectationStatus, hidden: bool
) -> None:
    """Hide only proposals of the test set."""
    expectation = _expectation(passed=True).model_copy(
        update={"split": split, "status": status}
    )
    assert expectation.proposal_hidden is hidden


def test_replace_hidden_proposal_keeps_nothing_of_the_proposal() -> None:
    """Take every expected field and the note from the person, as its source."""
    proposal = _expectation(score=0.2, passed=False, tolerance=0.1).model_copy(
        update={
            "note": "agent reasoning",
            "split": ExpectationSplit.TEST,
            "status": ExpectationStatus.PROPOSED,
            "source": ExpectationSource.AGENT,
        }
    )
    labeled = proposal.replace_hidden_proposal(
        score=None, value=None, passed=True, tolerance=None, note=None
    )
    assert (labeled.score, labeled.passed, labeled.tolerance, labeled.note) == (
        None,
        True,
        None,
        None,
    )
    assert labeled.status is ExpectationStatus.CONFIRMED
    assert labeled.source is ExpectationSource.HUMAN
    assert labeled.id == proposal.id
    assert not labeled.proposal_hidden
    with pytest.raises(InvalidEvaluatorExpectation):
        proposal.replace_hidden_proposal(
            score=None, value=None, passed=None, tolerance=None, note="n"
        )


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
    assert summary.agreement_low == pytest.approx(0.0456, abs=1e-4)
    assert summary.agreement_high == pytest.approx(0.6994, abs=1e-4)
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
    assert summary.pass_precision == 0.5
    assert summary.failure_precision == 0.0
    assert summary.pass_f1 == 0.5
    assert summary.failure_f1 == 0.0
    assert summary.score_compared == 0
    assert summary.score_within_tolerance == 0
    assert summary.score_mean_difference is None
    assert summary.score_correlation is None
    assert [
        (m.label, m.expected, m.returned, m.matches, m.precision, m.recall)
        for m in summary.label_metrics
    ] == [("bad", 0, 1, 0, 0.0, None), ("good", 1, 0, 0, None, 0.0)]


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
    assert summary.score_compared == 2
    assert summary.score_within_tolerance == 1
    assert summary.score_mean_difference == pytest.approx((-0.05 + 0.4) / 2)
    assert summary.score_correlation == pytest.approx(-1.0)
    assert summary.label_metrics == []


def test_summarize_calibration_score_correlation() -> None:
    """Correlate expected and returned scores, hand checked."""
    summary = summarize_calibration(
        [
            CalibrationPair(
                expectation=_expectation(score=expected),
                evaluation=_evaluation(score=returned),
            )
            for expected, returned in [(1.0, 2.0), (2.0, 1.0), (3.0, 4.0)]
        ]
    )
    # Means are 2 and 7/3, covariance 2, variances 2 and 14/3.
    assert summary.score_correlation == pytest.approx(0.6546536707)
    # Ranks are 1 2 3 and 2 1 3, covariance 1, variances 2 and 2.
    assert summary.score_rank_correlation == pytest.approx(0.5)
    assert summary.score_exact == 0
    assert summary.score_root_mean_squared_difference == pytest.approx(1.0)
    assert summary.score_median_absolute_difference == pytest.approx(1.0)
    assert summary.score_max_absolute_difference == pytest.approx(1.0)
    # Squared differences sum to 3 against an expected variance sum of 2.
    assert summary.score_r_squared == pytest.approx(-0.5)
    assert summary.coverage == 1.0


def test_summarize_calibration_score_correlation_undefined() -> None:
    """Leave the correlation empty with one point or no variance."""
    single = summarize_calibration(
        [
            CalibrationPair(
                expectation=_expectation(score=1.0), evaluation=_evaluation(score=2.0)
            )
        ]
    )
    assert single.score_correlation is None
    assert single.score_mean_difference == pytest.approx(1.0)
    flat = summarize_calibration(
        [
            CalibrationPair(
                expectation=_expectation(score=expected),
                evaluation=_evaluation(score=0.5),
            )
            for expected in (0.1, 0.9)
        ]
    )
    assert flat.score_correlation is None


def test_summarize_calibration_verdict_statistics() -> None:
    """Derive precision and F1 per class, F1 zero when a class never matches."""
    cases = [(True, True)] * 3 + [(False, True)] + [(True, False)] * 2
    summary = summarize_calibration(
        [
            CalibrationPair(
                expectation=_expectation(passed=expected),
                evaluation=_evaluation(score=1.0, passed=returned),
            )
            for expected, returned in cases
        ]
    )
    assert summary.pass_precision == pytest.approx(0.75)
    assert summary.pass_recall == pytest.approx(0.6)
    assert summary.pass_f1 == pytest.approx(2 * 0.75 * 0.6 / 1.35)
    assert summary.failure_precision == 0.0
    assert summary.failure_recall == 0.0
    assert summary.failure_f1 == 0.0
    assert summary.verdict_balanced_accuracy == pytest.approx(0.3)
    assert summary.verdict_macro_f1 == pytest.approx(2 * 0.75 * 0.6 / 1.35 / 2)
    # Observed 1/2 against chance 22/36.
    assert summary.verdict_kappa == pytest.approx(-2 / 7)
    assert summary.verdict_mcc == pytest.approx(-2 / 40**0.5)
    empty = summarize_calibration([])
    assert empty.pass_precision is None
    assert empty.pass_f1 is None
    assert empty.verdict_kappa is None
    assert empty.verdict_mcc is None
    assert empty.coverage is None
    assert empty.agreement_low is None
    assert empty.agreement_high is None


def test_summarize_calibration_label_metrics() -> None:
    """Count expected, returned, and matching labels."""
    cases = [("a", "a"), ("a", "b"), ("b", "b"), ("b", "b"), ("c", "a")]
    summary = summarize_calibration(
        [
            CalibrationPair(
                expectation=_expectation(value=expected),
                evaluation=_evaluation(value=returned),
            )
            for expected, returned in cases
        ]
    )
    assert [
        (m.label, m.expected, m.returned, m.matches, m.precision, m.recall)
        for m in summary.label_metrics
    ] == [
        ("a", 2, 2, 1, 0.5, 0.5),
        ("b", 2, 3, 2, 2 / 3, 1.0),
        ("c", 1, 0, 0, None, 0.0),
    ]
    assert [m.f1 for m in summary.label_metrics] == pytest.approx([0.5, 0.8, 0.0])
    assert summary.label_macro_precision == pytest.approx((0.5 + 2 / 3) / 2)
    assert summary.label_macro_recall == pytest.approx(0.5)
    assert summary.label_macro_f1 == pytest.approx(1.3 / 3)
    # Observed 3/5 against chance 10/25.
    assert summary.label_kappa == pytest.approx(1 / 3)


def test_summarize_calibration_counts_label_spellings_together() -> None:
    """Count labels differing only in case or spaces as one label."""
    cases = [("Blue hat", "blue hat"), ("Blue hat", "Blue  hat"), ("Mug", "blue hat")]
    summary = summarize_calibration(
        [
            CalibrationPair(
                expectation=_expectation(value=expected),
                evaluation=_evaluation(value=returned),
            )
            for expected, returned in cases
        ]
    )
    assert summary.matches == 2
    assert [(c.expected, c.returned, c.count) for c in summary.label_counts] == [
        ("Blue hat", "Blue hat", 2),
        ("Mug", "Blue hat", 1),
    ]
    assert [
        (m.label, m.expected, m.returned, m.matches) for m in summary.label_metrics
    ] == [("Blue hat", 2, 3, 2), ("Mug", 1, 0, 0)]


@pytest.mark.parametrize(
    ("expected", "tolerance", "returned", "beyond"),
    [
        (0.8, 0.1, 0.7, 0.69),
        (0.7, 0.1, 0.8, 0.81),
        (0.3, None, 0.1 + 0.2, 0.31),
        (1.0, 0.3, 0.7, 0.69),
    ],
)
def test_score_on_the_tolerance_boundary_matches(
    expected: float, tolerance: float | None, returned: float, beyond: float
) -> None:
    """Match a score exactly one tolerance away despite float rounding."""
    expectation = _expectation(score=expected, tolerance=tolerance)
    assert (
        expectation.get_agreement(_evaluation(score=returned))
        is ExpectationAgreement.MATCH
    )
    assert (
        expectation.get_agreement(_evaluation(score=beyond))
        is ExpectationAgreement.MISMATCH
    )


def test_summarize_calibration_huge_scores() -> None:
    """Summarize scores whose squares overflow a float without raising."""
    summary = summarize_calibration(
        [
            CalibrationPair(
                expectation=_expectation(score=expected),
                evaluation=_evaluation(score=returned),
            )
            for expected, returned in [(1e200, 2e200), (2e200, 1e200), (3e200, 4e200)]
        ]
    )
    assert summary.score_correlation == pytest.approx(0.6546536707)
    assert summary.score_root_mean_squared_difference == pytest.approx(1e200)
    assert summary.score_r_squared == pytest.approx(-0.5)
    assert summary.score_mean_absolute_difference == pytest.approx(1e200)


def test_summarize_calibration_overflowing_differences() -> None:
    """Leave score metrics empty when a difference itself overflows."""
    summary = summarize_calibration(
        [
            CalibrationPair(
                expectation=_expectation(score=expected),
                evaluation=_evaluation(score=returned),
            )
            for expected, returned in [(-1.5e308, 1.5e308), (0.0, 1.0)]
        ]
    )
    assert summary.score_compared == 2
    assert summary.score_mean_difference is None
    assert summary.score_max_absolute_difference is None
    assert summary.score_root_mean_squared_difference is None
    assert summary.score_r_squared is None


def _summarize_scores(pairs: list[tuple[float, float]]) -> CalibrationSummary:
    """Summarize expected and returned score pairs."""
    return summarize_calibration(
        [
            CalibrationPair(
                expectation=_expectation(score=expected),
                evaluation=_evaluation(score=returned),
            )
            for expected, returned in pairs
        ]
    )


def test_summarize_calibration_equal_expected_scores() -> None:
    """Leave R squared empty when every expected score is the same."""
    summary = _summarize_scores([(1.0, 6.0), (1.0, 1.0), (1.0, 1.0)])
    assert summary.score_r_squared is None
    assert summary.score_correlation is None
    assert summary.score_rank_correlation is None
    assert summary.score_mean_difference == pytest.approx(5 / 3)


def test_summarize_calibration_r_squared_beyond_a_float() -> None:
    """Leave R squared empty when it does not fit a float."""
    summary = _summarize_scores([(0.0, 1e155), (1.0, 1e155)])
    assert summary.score_r_squared is None
    json.dumps(summary.model_dump(mode="json"), allow_nan=False)


def test_summarize_calibration_averages_scores_whose_sum_overflows() -> None:
    """Average and take the median of huge distances without overflowing."""
    summary = _summarize_scores([(0.0, 1e308), (0.0, 1e308)])
    assert summary.score_mean_absolute_difference == pytest.approx(1e308)
    assert summary.score_mean_difference == pytest.approx(1e308)
    assert summary.score_median_absolute_difference == pytest.approx(1e308)


def test_summarize_calibration_bounds_a_perfect_correlation() -> None:
    """Keep a perfect correlation within one despite rounding."""
    summary = _summarize_scores([(0.5824816702792255, 1.7474450108376764), (0.3, 0.3)])
    assert summary.score_correlation == 1.0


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


def _agreement(matches: int, compared: int) -> CalibrationSummary:
    """Build a summary with only its agreement counts and interval set."""
    agreement = matches / compared if compared else None
    interval = (
        get_wilson_interval(agreement, compared) if agreement is not None else None
    )
    return CalibrationSummary(
        compared=compared,
        matches=matches,
        agreement=agreement,
        agreement_low=interval[0] if interval else None,
        agreement_high=interval[1] if interval else None,
    )


@pytest.mark.parametrize(
    ("current", "compared", "difference", "labels_needed"),
    [
        ((6, 9), (3, 9), CalibrationDifference.INCONCLUSIVE, 26),
        ((3, 9), (6, 9), CalibrationDifference.INCONCLUSIVE, 26),
        ((30, 40), (20, 40), CalibrationDifference.INCONCLUSIVE, 18),
        ((9, 9), (0, 9), CalibrationDifference.BETTER, None),
        ((60, 100), (80, 100), CalibrationDifference.WORSE, None),
        ((8, 10), (7, 10), CalibrationDifference.NEEDS_TOO_MANY_LABELS, None),
        ((52, 100), (50, 100), CalibrationDifference.NO_DIFFERENCE, None),
        ((6, 9), (6, 9), CalibrationDifference.NO_DIFFERENCE, None),
    ],
)
def test_compare_agreement(
    current: tuple[int, int],
    compared: tuple[int, int],
    difference: CalibrationDifference,
    labels_needed: int | None,
) -> None:
    """Classify the agreement gap by the Wilson intervals of both versions."""
    comparison = compare_agreement(_agreement(*current), _agreement(*compared))
    assert comparison is not None
    assert comparison.difference is difference
    assert comparison.labels_needed == labels_needed


def test_compare_agreement_needs_compared_expectations() -> None:
    """Return no comparison when either version compared nothing."""
    assert compare_agreement(_agreement(0, 0), _agreement(3, 9)) is None
    assert compare_agreement(_agreement(3, 9), _agreement(0, 0)) is None


def test_root_cause_is_dropped_from_a_label_that_now_agrees() -> None:
    """Keep a carried root cause only on a label that still disagrees."""
    cause = CalibrationRootCauseRef(id=uuid.uuid4(), title="Accepts any policy")
    agrees = _expectation(passed=True)
    disagrees = _expectation(passed=False)
    assignments = CalibrationAssignments(
        root_causes={cause.id: cause},
        current={ExpectationSplit.TRAIN: {agrees.id: cause.id, disagrees.id: cause.id}},
    )
    tally = RootCauseTally(assignments, ExpectationSplit.TRAIN)
    kept = tally.record(
        CalibrationRow(expectation=agrees, agreement=ExpectationAgreement.MATCH)
    )
    counted = tally.record(
        CalibrationRow(expectation=disagrees, agreement=ExpectationAgreement.MISMATCH)
    )
    assert kept.root_cause is None
    assert counted.root_cause == cause
    assert [item.disagreements for item in tally.summarize()] == [1]


def test_a_label_the_compared_version_now_matches_drops_its_root_cause() -> None:
    """Count the compared version's root causes only on its disagreements."""
    cause = CalibrationRootCauseRef(id=uuid.uuid4(), title="Accepts any policy")
    agrees, disagrees = _expectation(passed=True), _expectation(passed=True)
    assignments = CalibrationAssignments(
        root_causes={cause.id: cause},
        compared={
            ExpectationSplit.TRAIN: {agrees.id: cause.id, disagrees.id: cause.id}
        },
    )
    tally = RootCauseTally(assignments, ExpectationSplit.TRAIN)
    rows = [
        tally.record(
            CalibrationRow(
                expectation=expectation,
                agreement=ExpectationAgreement.MATCH,
                compared_agreement=compared,
            )
        )
        for expectation, compared in (
            (agrees, ExpectationAgreement.MATCH),
            (disagrees, ExpectationAgreement.MISMATCH),
        )
    ]
    assert [row.compared_root_cause for row in rows] == [None, cause]
    assert [item.compared_disagreements for item in tally.summarize()] == [1]
