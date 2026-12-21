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

import math
import uuid
from datetime import datetime
from enum import StrEnum
from typing import Self

from pydantic import Field, model_validator

from kitaru.api_models.v1.base import FiniteFloat
from kitaru.api_models.v1.evaluator_expectation import (
    CalibrationDifference,
    ExpectationAgreement,
    ExpectationChange,
    ExpectationSource,
    ExpectationSplit,
    ExpectationStatus,
    is_within_tolerance,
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
from kitaru.server.domain.statistics import (
    get_trials_to_separate,
    get_wilson_interval,
    intervals_overlap,
)
from kitaru.server.utils import hash_params

# Calibration compares only evaluations run without params, since params can
# change what an evaluator returns.
DEFAULT_PARAMS_HASH = hash_params({})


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
    """Raised when an evaluator expectation is invalid."""


class HiddenProposalNotConfirmable(ConflictError):
    """Raised when a hidden proposal would be confirmed without a person's label."""

    def __init__(self, expectation_id: uuid.UUID) -> None:
        """Initialize the error.

        Args:
            expectation_id: Id of the hidden proposal.
        """
        super().__init__(
            f"Evaluator expectation {expectation_id} is a proposal on the test "
            f"set, which stays hidden so people label test sessions on their "
            f"own; update it with your own confirmed expected result, or "
            f"delete it"
        )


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

    @property
    def proposal_hidden(self) -> bool:
        """Whether the expected result is a test-set proposal people must not see.

        A person labels a test session without seeing the agent's proposal, so
        the held-out agreement measures the evaluator against independent
        judgment rather than against a proposal people accepted.
        """
        return (
            self.split is ExpectationSplit.TEST
            and self.status is ExpectationStatus.PROPOSED
        )

    def replace_hidden_proposal(
        self,
        score: float | None,
        value: str | None,
        passed: bool | None,
        tolerance: float | None,
        note: str | None,
    ) -> Self:
        """Build a confirmed copy carrying a person's label instead of the proposal.

        Every expected field and the note come from the arguments, so nothing of
        the hidden proposal survives, and the person becomes the source.

        Args:
            score: Expected score.
            value: Expected label.
            passed: Expected verdict.
            tolerance: Allowed distance from the expected score.
            note: Note.

        Raises:
            InvalidEvaluatorExpectation: None of score, value, and passed is
                set, or tolerance is set without a score.

        Returns:
            Updated expectation.
        """
        replacement = self.update_expected(
            score=score, value=value, passed=passed, tolerance=tolerance
        )
        replacement.update_note(note)
        replacement.source = ExpectationSource.HUMAN
        return replacement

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
            agrees = is_within_tolerance(
                self.score, evaluation.score, self.tolerance or 0.0
            )
        return ExpectationAgreement.MATCH if agrees else ExpectationAgreement.MISMATCH


class CalibrationLabelCount(DomainModel):
    """Count of expectations sharing an expected and a returned label."""

    expected: str
    returned: str
    count: int


class CalibrationLabelMetric(DomainModel):
    """Calibration metrics of one label."""

    label: str
    expected: int = 0
    returned: int = 0
    matches: int = 0
    precision: float | None = None
    recall: float | None = None
    f1: float | None = None


class CalibrationSummary(DomainModel):
    """Calibration summary."""

    labeled: int = 0
    proposed: int = 0
    scored: int = 0
    compared: int = 0
    incomparable: int = 0
    matches: int = 0
    agreement: float | None = None
    agreement_low: float | None = None
    agreement_high: float | None = None
    coverage: float | None = None
    true_pass: int = 0
    false_pass: int = 0
    true_fail: int = 0
    false_fail: int = 0
    pass_recall: float | None = None
    failure_recall: float | None = None
    pass_precision: float | None = None
    failure_precision: float | None = None
    pass_f1: float | None = None
    failure_f1: float | None = None
    verdict_balanced_accuracy: float | None = None
    verdict_macro_f1: float | None = None
    verdict_kappa: float | None = None
    verdict_mcc: float | None = None
    score_compared: int = 0
    score_within_tolerance: int = 0
    score_exact: int = 0
    score_mean_absolute_difference: float | None = None
    score_mean_difference: float | None = None
    score_root_mean_squared_difference: float | None = None
    score_median_absolute_difference: float | None = None
    score_max_absolute_difference: float | None = None
    score_correlation: float | None = None
    score_rank_correlation: float | None = None
    score_r_squared: float | None = None
    label_macro_precision: float | None = None
    label_macro_recall: float | None = None
    label_macro_f1: float | None = None
    label_kappa: float | None = None
    label_counts: list[CalibrationLabelCount] = Field(default_factory=list)
    label_metrics: list[CalibrationLabelMetric] = Field(default_factory=list)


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


def _get_f1(matches: int, false_returned: int, false_expected: int) -> float | None:
    """Compute the F1 of one outcome from its counts.

    Args:
        matches: Expectations and evaluations with the outcome.
        false_returned: Evaluations returning the outcome where another was
            expected.
        false_expected: Expectations of the outcome where another was
            returned.

    Returns:
        F1, zero when the outcome was expected or returned but never both,
        None when it was neither.
    """
    return _ratio(2 * matches, 2 * matches + false_returned + false_expected)


def _get_finite(value: float | None) -> float | None:
    """Drop a value that overflowed.

    Args:
        value: Value.

    Returns:
        The value, None when it is None, infinite, or not a number.
    """
    return value if value is not None and math.isfinite(value) else None


def _get_scaled(values: list[float]) -> list[float] | None:
    """Divide values by the largest magnitude among them.

    Squaring the scaled values cannot overflow, unlike huge raw values.

    Args:
        values: Values.

    Returns:
        Values within [-1, 1], unchanged when all are zero, None when one
        is not finite.
    """
    largest = max((abs(value) for value in values), default=0.0)
    if not math.isfinite(largest):
        return None
    if largest == 0:
        return list(values)
    return [value / largest for value in values]


def _get_correlation(expected: list[float], returned: list[float]) -> float | None:
    """Compute the Pearson correlation of two series.

    Args:
        expected: Expected values.
        returned: Returned values, one per expected value.

    Returns:
        Correlation, None with fewer than two points, no variance on a side,
        or a value that is not finite.
    """
    if len(expected) < 2:
        return None
    # Correlation does not change with the scale of either series.
    scaled_expected = _get_scaled(expected)
    scaled_returned = _get_scaled(returned)
    if scaled_expected is None or scaled_returned is None:
        return None
    expected_mean = sum(scaled_expected) / len(scaled_expected)
    returned_mean = sum(scaled_returned) / len(scaled_returned)
    covariance = sum(
        (x - expected_mean) * (y - returned_mean)
        for x, y in zip(scaled_expected, scaled_returned, strict=True)
    )
    expected_variance = sum((x - expected_mean) ** 2 for x in scaled_expected)
    returned_variance = sum((y - returned_mean) ** 2 for y in scaled_returned)
    if expected_variance == 0 or returned_variance == 0:
        return None
    correlation = covariance / (expected_variance * returned_variance) ** 0.5
    # Rounding can push a perfect correlation just past one.
    return max(-1.0, min(1.0, correlation))


def _get_ranks(values: list[float]) -> list[float]:
    """Rank values from one, giving tied values their mean rank.

    Args:
        values: Values.

    Returns:
        Rank of each value.
    """
    order = sorted(range(len(values)), key=lambda index: values[index])
    ranks = [0.0] * len(values)
    start = 0
    while start < len(order):
        end = start
        while end + 1 < len(order) and values[order[end + 1]] == values[order[start]]:
            end += 1
        for position in range(start, end + 1):
            ranks[order[position]] = (start + end) / 2 + 1
        start = end + 1
    return ranks


def _get_mean(values: list[float]) -> float | None:
    """Average values.

    Args:
        values: Values.

    Returns:
        Mean, None without values or with a value that is not finite.
    """
    if not values or not all(math.isfinite(value) for value in values):
        return None
    total = sum(values)
    if math.isfinite(total):
        return total / len(values)
    # Divide before summing when huge values overflow the sum.
    return math.fsum(value / len(values) for value in values)


def _get_midpoint(low: float, high: float) -> float:
    """Average two values.

    Args:
        low: First value.
        high: Second value.

    Returns:
        Midpoint, halving each value first when their sum overflows.
    """
    total = low + high
    return total / 2 if math.isfinite(total) else low / 2 + high / 2


def _get_kappa(counts: dict[tuple[str, str], int]) -> float | None:
    """Compute Cohen's kappa of expected and returned labels.

    Args:
        counts: Count per pair of expected and returned label.

    Returns:
        Kappa, None without counts or when chance agreement is certain.
    """
    total = sum(counts.values())
    if not total:
        return None
    expected_totals: dict[str, int] = {}
    returned_totals: dict[str, int] = {}
    observed = 0
    for (expected, returned), count in counts.items():
        expected_totals[expected] = expected_totals.get(expected, 0) + count
        returned_totals[returned] = returned_totals.get(returned, 0) + count
        if expected == returned:
            observed += count
    chance = (
        sum(
            count * returned_totals.get(label, 0)
            for label, count in expected_totals.items()
        )
        / total**2
    )
    if chance == 1:
        return None
    return (observed / total - chance) / (1 - chance)


def _get_mcc(summary: CalibrationSummary) -> float | None:
    """Compute the Matthews correlation of the verdicts.

    Args:
        summary: Summary with the verdict counts.

    Returns:
        Correlation, None when a row or column of the matrix is empty.
    """
    tp, tn = summary.true_pass, summary.true_fail
    fp, fn = summary.false_pass, summary.false_fail
    denominator = ((tp + fp) * (tp + fn) * (tn + fp) * (tn + fn)) ** 0.5
    if denominator == 0:
        return None
    return (tp * tn - fp * fn) / denominator


def _summarize_verdicts(summary: CalibrationSummary) -> None:
    """Fill the verdict metrics from the verdict counts.

    Args:
        summary: Summary with the verdict counts.
    """
    summary.pass_recall = _ratio(
        summary.true_pass, summary.true_pass + summary.false_fail
    )
    summary.failure_recall = _ratio(
        summary.true_fail, summary.true_fail + summary.false_pass
    )
    summary.pass_precision = _ratio(
        summary.true_pass, summary.true_pass + summary.false_pass
    )
    summary.failure_precision = _ratio(
        summary.true_fail, summary.true_fail + summary.false_fail
    )
    summary.pass_f1 = _get_f1(summary.true_pass, summary.false_pass, summary.false_fail)
    summary.failure_f1 = _get_f1(
        summary.true_fail, summary.false_fail, summary.false_pass
    )
    if summary.pass_recall is not None and summary.failure_recall is not None:
        summary.verdict_balanced_accuracy = (
            summary.pass_recall + summary.failure_recall
        ) / 2
    if summary.pass_f1 is not None and summary.failure_f1 is not None:
        summary.verdict_macro_f1 = (summary.pass_f1 + summary.failure_f1) / 2
    summary.verdict_kappa = _get_kappa(
        {
            ("pass", "pass"): summary.true_pass,
            ("pass", "fail"): summary.false_fail,
            ("fail", "pass"): summary.false_pass,
            ("fail", "fail"): summary.true_fail,
        }
    )
    summary.verdict_mcc = _get_mcc(summary)


def _summarize_scores(
    summary: CalibrationSummary, expected: list[float], returned: list[float]
) -> None:
    """Fill the score metrics from the compared scores.

    Args:
        summary: Summary to fill.
        expected: Expected scores.
        returned: Returned scores, one per expected score.
    """
    summary.score_compared = len(expected)
    if not expected:
        return
    differences = [y - x for x, y in zip(expected, returned, strict=True)]
    distances = sorted(abs(difference) for difference in differences)
    summary.score_exact = distances.count(0)
    summary.score_mean_difference = _get_finite(_get_mean(differences))
    summary.score_mean_absolute_difference = _get_finite(_get_mean(distances))
    scaled_distances = _get_scaled(distances)
    if scaled_distances is not None:
        summary.score_root_mean_squared_difference = (
            distances[-1]
            * (sum(distance**2 for distance in scaled_distances) / len(distances))
            ** 0.5
        )
    middle = len(distances) // 2
    summary.score_median_absolute_difference = _get_finite(
        distances[middle]
        if len(distances) % 2
        else _get_midpoint(distances[middle - 1], distances[middle])
    )
    summary.score_max_absolute_difference = _get_finite(distances[-1])
    summary.score_correlation = _get_correlation(expected, returned)
    summary.score_rank_correlation = _get_correlation(
        _get_ranks(expected), _get_ranks(returned)
    )
    # Equal expected scores leave R squared undefined, and once scaled their
    # mean can round away from them, leaving a tiny total instead of zero.
    if min(expected) == max(expected):
        return
    # R squared is a ratio of two sums of squares, so scaling both sides by
    # one factor keeps it and keeps huge values from overflowing.
    scaled = _get_scaled([*expected, *differences])
    if scaled is None:
        return
    scaled_expected, scaled_differences = (
        scaled[: len(expected)],
        scaled[len(expected) :],
    )
    expected_mean = sum(scaled_expected) / len(scaled_expected)
    total = sum((x - expected_mean) ** 2 for x in scaled_expected)
    if total:
        summary.score_r_squared = _get_finite(
            1 - sum(difference**2 for difference in scaled_differences) / total
        )


def _summarize_labels(
    summary: CalibrationSummary, labels: dict[tuple[str, str], int]
) -> None:
    """Fill the label metrics from the label pair counts.

    Args:
        summary: Summary to fill.
        labels: Count per pair of expected and returned label.
    """
    summary.label_counts = [
        CalibrationLabelCount(expected=expected, returned=returned, count=count)
        for (expected, returned), count in sorted(labels.items())
    ]
    expected_counts: dict[str, int] = {}
    returned_counts: dict[str, int] = {}
    match_counts: dict[str, int] = {}
    for (expected, returned), count in labels.items():
        expected_counts[expected] = expected_counts.get(expected, 0) + count
        returned_counts[returned] = returned_counts.get(returned, 0) + count
        if expected == returned:
            match_counts[expected] = count
    for label in sorted(expected_counts.keys() | returned_counts.keys()):
        matches = match_counts.get(label, 0)
        precision = _ratio(matches, returned_counts.get(label, 0))
        recall = _ratio(matches, expected_counts.get(label, 0))
        summary.label_metrics.append(
            CalibrationLabelMetric(
                label=label,
                expected=expected_counts.get(label, 0),
                returned=returned_counts.get(label, 0),
                matches=matches,
                precision=precision,
                recall=recall,
                f1=_get_f1(
                    matches,
                    returned_counts.get(label, 0) - matches,
                    expected_counts.get(label, 0) - matches,
                ),
            )
        )
    metrics = summary.label_metrics
    summary.label_macro_precision = _get_mean(
        [item.precision for item in metrics if item.precision is not None]
    )
    summary.label_macro_recall = _get_mean(
        [item.recall for item in metrics if item.recall is not None]
    )
    if metrics:
        summary.label_macro_f1 = _get_mean([item.f1 or 0.0 for item in metrics])
    summary.label_kappa = _get_kappa(labels)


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
    expected_scores: list[float] = []
    returned_scores: list[float] = []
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
            expected_scores.append(expectation.score)
            returned_scores.append(evaluation.score)
            if expectation.get_agreement(evaluation) is ExpectationAgreement.MATCH:
                summary.score_within_tolerance += 1
    summary.agreement = _ratio(summary.matches, summary.compared)
    if summary.agreement is not None:
        summary.agreement_low, summary.agreement_high = get_wilson_interval(
            summary.agreement, summary.compared
        ) or (None, None)
    summary.coverage = _ratio(summary.scored, summary.labeled)
    _summarize_verdicts(summary)
    _summarize_scores(summary, expected_scores, returned_scores)
    _summarize_labels(summary, labels)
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


class CalibrationRootCauseRef(DomainModel):
    """Root cause a disagreement is assigned to."""

    id: uuid.UUID
    title: str


class CalibrationRootCauseSummary(DomainModel):
    """Disagreements of one set grouped under one root cause."""

    id: uuid.UUID
    title: str
    disagreements: int = 0
    compared_disagreements: int | None = None
    fixed: int = 0
    regressed: int = 0


class CalibrationRow(DomainModel):
    """Evaluator expectation with the evaluations of the calibrated versions."""

    expectation: EvaluatorExpectation
    evaluation: Evaluation | None = None
    agreement: ExpectationAgreement | None = None
    compared_evaluation: Evaluation | None = None
    compared_agreement: ExpectationAgreement | None = None
    change: ExpectationChange | None = None
    root_cause: CalibrationRootCauseRef | None = None
    compared_root_cause: CalibrationRootCauseRef | None = None


# Agreement gaps up to this size are treated as no difference at all.
NEGLIGIBLE_AGREEMENT_GAP = 0.02
# Beyond this many extra labels a difference is not worth labeling for.
MAX_LABELS_NEEDED = 200


class CalibrationComparison(DomainModel):
    """Agreement of an evaluator version compared with another version."""

    difference: CalibrationDifference
    labels_needed: int | None = None


def compare_agreement(
    summary: CalibrationSummary, compared_summary: CalibrationSummary
) -> CalibrationComparison | None:
    """Compare the agreement of two summaries by their Wilson intervals.

    A gap of at most NEGLIGIBLE_AGREEMENT_GAP is no difference. Otherwise
    intervals that do not overlap make the version better or worse. Overlapping
    intervals are inconclusive with the number of labels that would separate
    them at the current agreement of both, or too small to matter when that
    takes more than MAX_LABELS_NEEDED.

    Args:
        summary: Summary of the calibrated version.
        compared_summary: Summary of the compared version.

    Returns:
        Comparison, None when either version compared no expectation.
    """
    if summary.agreement is None or compared_summary.agreement is None:
        return None
    gap = summary.agreement - compared_summary.agreement
    # Round so a gap of exactly two points survives float error in the rates.
    if round(abs(gap), 9) <= NEGLIGIBLE_AGREEMENT_GAP:
        return CalibrationComparison(difference=CalibrationDifference.NO_DIFFERENCE)
    interval = _get_interval(summary)
    compared_interval = _get_interval(compared_summary)
    if interval is None or compared_interval is None:
        return None
    if not intervals_overlap(interval, compared_interval):
        return CalibrationComparison(
            difference=CalibrationDifference.BETTER
            if gap > 0
            else CalibrationDifference.WORSE
        )
    labels_needed = get_trials_to_separate(
        summary.agreement,
        summary.compared,
        compared_summary.agreement,
        compared_summary.compared,
        MAX_LABELS_NEEDED,
    )
    if labels_needed is None:
        return CalibrationComparison(
            difference=CalibrationDifference.NEEDS_TOO_MANY_LABELS
        )
    return CalibrationComparison(
        difference=CalibrationDifference.INCONCLUSIVE, labels_needed=labels_needed
    )


def _get_interval(summary: CalibrationSummary) -> tuple[float, float] | None:
    """Read the stored Wilson interval of a summary.

    Args:
        summary: Summary to read.

    Returns:
        Lower and upper bound, None when the summary has none.
    """
    if summary.agreement_low is None or summary.agreement_high is None:
        return None
    return summary.agreement_low, summary.agreement_high


class CalibrationSplitSummary(DomainModel):
    """Calibration summary of one set."""

    split: ExpectationSplit
    summary: CalibrationSummary
    compared_summary: CalibrationSummary | None = None
    changes: CalibrationChanges | None = None
    root_causes: list[CalibrationRootCauseSummary] = Field(default_factory=list)
    unassigned_disagreements: int = 0

    def get_comparison(self) -> CalibrationComparison | None:
        """Compare the agreement with the compared version.

        Returns:
            Comparison, None without a compared version or when either
            version compared no expectation.
        """
        if self.compared_summary is None:
            return None
        return compare_agreement(self.summary, self.compared_summary)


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
