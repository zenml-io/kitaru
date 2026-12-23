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
"""Calibration status of an evaluator and its results."""

import uuid
from collections.abc import Iterable
from itertools import chain

from pydantic import Field

from kitaru.api_models.v1.calibration_auto_run import CalibrationAutoRunStatus
from kitaru.api_models.v1.evaluation import EvaluationDataType
from kitaru.api_models.v1.evaluator_expectation import (
    CalibrationGap,
    CalibrationQuality,
    CalibrationState,
    ExpectationSplit,
    ExpectationStatus,
)
from kitaru.api_models.v1.evaluator_spec import (
    EvaluatorResultSpec,
    ResultMethod,
    ResultVerdict,
)
from kitaru.server.domain.base import DomainModel
from kitaru.server.domain.evaluator_expectation import (
    CalibrationPair,
    summarize_calibration,
)
from kitaru.server.domain.statistics import get_wilson_interval

MIN_CALIBRATION_LABELS = 20
GOOD_AGREEMENT = 0.9
USABLE_AGREEMENT = 0.8
MIN_FAILURE_RECALL = 0.8
# Test labels each answer needs before a result can be judged on it.
MIN_VERDICT_LABELS = 5
MIN_CATEGORY_LABELS = 3
# Test labels a result needs before its agreement says much.
MIN_TEST_LABELS = 20
# Past this many labeled sessions no more are asked for.
MAX_LABELED_SESSIONS = 60

# Worst first: an evaluator takes the status of its least calibrated result.
_STATE_ORDER = (
    CalibrationState.NOT_CALIBRATED,
    CalibrationState.NEEDS_LABELS,
    CalibrationState.NOT_RUN,
    CalibrationState.OUT_OF_DATE,
    CalibrationState.CALIBRATED,
)
_QUALITY_ORDER = (
    CalibrationQuality.WEAK,
    CalibrationQuality.USABLE,
    CalibrationQuality.GOOD,
)


class AnswerCoverage(DomainModel):
    """How many test labels expect one answer of a result."""

    answer: str
    labels: int
    minimum: int
    verdict: bool = False


class ResultCalibrationStatus(DomainModel):
    """Calibration status of one evaluator result."""

    name: str
    state: CalibrationState
    gaps: list[CalibrationGap] = Field(default_factory=list)
    labeled: int = 0
    proposed: int = 0
    unscored: int = 0
    held_out_split: ExpectationSplit | None = None
    held_out_compared: int = 0
    test_labels: int = 0
    answers: list[AnswerCoverage] = Field(default_factory=list)
    failures: int = 0
    failures_caught: int = 0
    misses_failures: bool = False
    agreement: float | None = None
    quality: CalibrationQuality | None = None

    def get_rank(self) -> tuple[int, int, float]:
        """Rank the status, the least calibrated lowest.

        Returns:
            Index of the state, then of the quality band, with no band
            ranked below weak, then the agreement.
        """
        quality = _QUALITY_ORDER.index(self.quality) if self.quality is not None else -1
        agreement = self.agreement if self.agreement is not None else 1.0
        return _STATE_ORDER.index(self.state), quality, agreement


class EvaluatorCalibrationStatus(DomainModel):
    """Calibration status of an evaluator's current version."""

    evaluator_id: uuid.UUID
    version: int | None = None
    state: CalibrationState
    quality: CalibrationQuality | None = None
    results: list[ResultCalibrationStatus] = Field(default_factory=list)
    labeled_sessions: int = 0
    test_labels_needed: int = 0
    test_shortfall: int = 0
    labeling_capped: bool = False
    labeling_round_size: int = MIN_CALIBRATION_LABELS
    quality_result: str | None = None
    pending_version: int | None = None
    pending_state: CalibrationState | None = None
    pending_quality: CalibrationQuality | None = None


class CalibrationActivity(DomainModel):
    """What is under way in an evaluator's calibration."""

    scoring: bool = False
    writing_version: int | None = None
    auto_run_id: uuid.UUID | None = None
    auto_run_status: CalibrationAutoRunStatus | None = None
    labeling_round_id: uuid.UUID | None = None


def is_measurement(result: EvaluatorResultSpec) -> bool:
    """Tell whether a result only measures the session rather than judges it.

    Args:
        result: Result spec.

    Returns:
        True for a code result that never sets a verdict and returns only
        numbers or free text, which a person has no judgment to compare
        with. A bool, a category, or a text label from a fixed list is a
        judgment.
    """
    if result.method is not ResultMethod.CODE:
        return False
    if result.verdict is not ResultVerdict.NEVER:
        return False
    if {EvaluationDataType.BOOL, EvaluationDataType.CATEGORICAL} & set(result.types):
        return False
    return not (EvaluationDataType.STR in result.types and result.labels)


def misses_failures(failures: int, failures_caught: int) -> bool:
    """Tell whether an evaluator misses too many of the failures it is shown.

    Args:
        failures: Number of compared expectations that expect a failure.
        failures_caught: Number of those the evaluator also failed.

    Returns:
        True from MIN_VERDICT_LABELS failures on, when it catches fewer than
        MIN_FAILURE_RECALL of them.
    """
    return (
        failures >= MIN_VERDICT_LABELS
        and failures_caught / failures < MIN_FAILURE_RECALL
    )


def get_quality(
    agreement: float, failures: int = 0, failures_caught: int = 0
) -> CalibrationQuality:
    """Band an agreement ratio.

    Args:
        agreement: Share of compared expectations the evaluator matched.
        failures: Number of compared expectations that expect a failure.
        failures_caught: Number of those the evaluator also failed.

    Returns:
        Weak when the evaluator misses too many failures, judged from
        MIN_VERDICT_LABELS of them on. Else good from GOOD_AGREEMENT, usable
        from USABLE_AGREEMENT, weak below.
    """
    # Where most sessions pass, an evaluator that never fails one still
    # agrees with most labels, so agreement alone would call it good.
    if misses_failures(failures, failures_caught):
        return CalibrationQuality.WEAK
    if agreement >= GOOD_AGREEMENT:
        return CalibrationQuality.GOOD
    if agreement >= USABLE_AGREEMENT:
        return CalibrationQuality.USABLE
    return CalibrationQuality.WEAK


def _is_surely_weak(result: ResultCalibrationStatus) -> bool:
    """Tell whether more labels cannot be expected to make a result good.

    Args:
        result: Status of a result measured on the test set.

    Returns:
        True when even the top of the likely range is too low.
    """
    likely = [(result.agreement or 0.0, result.held_out_compared, GOOD_AGREEMENT)]
    if result.failures >= MIN_VERDICT_LABELS:
        recall = result.failures_caught / result.failures
        likely.append((recall, result.failures, MIN_FAILURE_RECALL))
    for rate, total, minimum in likely:
        interval = get_wilson_interval(rate, total)
        if interval is not None and interval[1] < minimum:
            return True
    return False


def get_test_shortfall(results: Iterable[ResultCalibrationStatus]) -> int:
    """Count the sessions the test set lacks before a version can be judged.

    Args:
        results: Status of each result the evaluator applies to.

    Returns:
        Sessions to label, whatever MAX_LABELED_SESSIONS leaves. Zero while
        a result has no quality, or once one is surely weak.
    """
    shortfall = 0
    for result in results:
        if result.quality is None:
            return 0
        if result.held_out_split is ExpectationSplit.TEST and _is_surely_weak(result):
            return 0
        # One session gives a result one verdict and one label, so the missing
        # answers of each kind add up and the larger kind decides.
        shortfall = max(
            shortfall,
            MIN_TEST_LABELS - result.test_labels,
            *(
                sum(
                    max(0, item.minimum - item.labels)
                    for item in result.answers
                    if item.verdict is verdict
                )
                for verdict in (True, False)
            ),
        )
    return shortfall


def get_test_labels_needed(shortfall: int, labeled_sessions: int) -> int:
    """Count the sessions still to label before a version can be judged.

    Args:
        shortfall: Test labels the results lack, from get_test_shortfall.
        labeled_sessions: Sessions with a confirmed expectation.

    Returns:
        The test shortfall, at most what MAX_LABELED_SESSIONS leaves.
    """
    return min(shortfall, max(0, MAX_LABELED_SESSIONS - labeled_sessions))


def get_labeling_round_size(
    results: list[ResultCalibrationStatus], shortfall: int, labeled_sessions: int
) -> int:
    """Count the sessions the next round of labeling asks for.

    Args:
        results: Status of each result the evaluator applies to.
        shortfall: Test labels the results lack, from get_test_shortfall.
        labeled_sessions: Sessions with a confirmed expectation.

    Returns:
        The test labels needed once the evaluator can be calibrated, or the
        whole test shortfall past MAX_LABELED_SESSIONS, where whoever labels
        on chose to. Before that, the labels the least labeled result lacks,
        or MIN_CALIBRATION_LABELS when labels are enough but an answer is
        missing.
    """
    if shortfall:
        if labeled_sessions >= MAX_LABELED_SESSIONS:
            return shortfall
        return get_test_labels_needed(shortfall, labeled_sessions)
    labeled = min(
        (result.labeled for result in results), default=MIN_CALIBRATION_LABELS
    )
    return max(0, MIN_CALIBRATION_LABELS - labeled) or MIN_CALIBRATION_LABELS


def get_answer_coverage(
    pairs: Iterable[CalibrationPair], specs: Iterable[EvaluatorResultSpec]
) -> list[AnswerCoverage]:
    """Count a result's test labels per answer it can give.

    Args:
        pairs: The result's expectations.
        specs: Specs the version declares for the result.

    Returns:
        Pass and Fail for a result judged by verdict, and every declared
        label of a categorical one. Empty for a score or free text, which
        have no fixed answers.
    """
    confirmed = [
        pair.expectation
        for pair in pairs
        if pair.expectation.status is ExpectationStatus.CONFIRMED
    ]
    specs = list(specs)
    test = [item for item in confirmed if item.split is ExpectationSplit.TEST]
    answers: list[AnswerCoverage] = []
    # The labels say how people judge the result. Before the first one, what
    # the version declares does.
    judged_by_verdict = (
        any(item.passed is not None for item in confirmed)
        if confirmed
        else any(
            spec.verdict is not ResultVerdict.NEVER
            or EvaluationDataType.BOOL in spec.types
            for spec in specs
        )
    )
    if judged_by_verdict:
        answers += [
            AnswerCoverage(
                answer="Pass" if passed else "Fail",
                labels=sum(item.passed is passed for item in test),
                minimum=MIN_VERDICT_LABELS,
                verdict=True,
            )
            for passed in (True, False)
        ]
    if not confirmed or any(item.value is not None for item in confirmed):
        answers += [
            AnswerCoverage(
                answer=label,
                labels=sum(item.value == label for item in test),
                minimum=MIN_CATEGORY_LABELS,
            )
            for label in dict.fromkeys(
                label for spec in specs for label in spec.labels or []
            )
        ]
    return answers


def _get_gaps(confirmed: list[CalibrationPair]) -> list[CalibrationGap]:
    """List why confirmed expectations are not yet enough to calibrate on.

    Args:
        confirmed: Confirmed expectations of one result.

    Returns:
        Gaps, empty when the expectations are enough.
    """
    gaps = []
    if len(confirmed) < MIN_CALIBRATION_LABELS:
        gaps.append(CalibrationGap.TOO_FEW)
    if all(pair.expectation.split is ExpectationSplit.TRAIN for pair in confirmed):
        gaps.append(CalibrationGap.NO_HELD_OUT)
    verdicts = {
        pair.expectation.passed
        for pair in confirmed
        if pair.expectation.passed is not None
    }
    if len(verdicts) == 1:
        gaps.append(CalibrationGap.ONE_OUTCOME)
    return gaps


def get_result_calibration_status(
    name: str,
    pairs: Iterable[CalibrationPair],
    measurement: bool = False,
    returned: bool = True,
) -> ResultCalibrationStatus:
    """Work out how far one result's calibration has come.

    Agreement is measured on held-out expectations only, the test set when
    the version scored any of them, else the validation set, because
    revisions are tuned on the train set. A result is calibrated only once
    the version is compared on at least one held-out expectation.

    Args:
        name: Result name.
        pairs: The result's expectations paired with the version's
            evaluations.
        measurement: Whether the result only measures the session, which
            makes it not applicable until someone labels it anyway.
        returned: Whether the version can return the result. A result it
            cannot return is not applicable, whatever its expectations.

    Returns:
        Calibration status of the result.
    """
    confirmed: list[CalibrationPair] = []
    proposed = 0
    for pair in pairs:
        if pair.expectation.status is ExpectationStatus.CONFIRMED:
            confirmed.append(pair)
        else:
            proposed += 1
    status = ResultCalibrationStatus(
        name=name,
        state=CalibrationState.NOT_CALIBRATED,
        labeled=len(confirmed),
        proposed=proposed,
        unscored=sum(pair.evaluation is None for pair in confirmed),
        test_labels=sum(
            pair.expectation.split is ExpectationSplit.TEST for pair in confirmed
        ),
    )
    if not returned:
        status.state = CalibrationState.NOT_APPLICABLE
        return status
    if not confirmed:
        if measurement and not proposed:
            status.state = CalibrationState.NOT_APPLICABLE
        return status
    status.gaps = _get_gaps(confirmed)
    if status.gaps:
        status.state = CalibrationState.NEEDS_LABELS
        return status
    if status.unscored == len(confirmed):
        status.state = CalibrationState.NOT_RUN
        return status
    for split in (ExpectationSplit.TEST, ExpectationSplit.VALIDATION):
        summary = summarize_calibration(
            [pair for pair in confirmed if pair.expectation.split is split]
        )
        if summary.compared and summary.agreement is not None:
            status.held_out_split = split
            status.held_out_compared = summary.compared
            status.agreement = summary.agreement
            status.failures = summary.true_fail + summary.false_pass
            status.failures_caught = summary.true_fail
            status.misses_failures = misses_failures(
                status.failures, status.failures_caught
            )
            status.quality = get_quality(
                summary.agreement, status.failures, status.failures_caught
            )
            break
    if status.unscored:
        status.state = CalibrationState.OUT_OF_DATE
    elif status.held_out_compared:
        status.state = CalibrationState.CALIBRATED
    else:
        # Every held-out expectation is scored but none shares a channel with
        # the evaluation, so scoring again cannot help, only new labels can.
        status.state = CalibrationState.NEEDS_LABELS
        status.gaps = [CalibrationGap.INCOMPARABLE]
    return status


def get_evaluator_calibration_status(
    evaluator_id: uuid.UUID,
    version: int | None,
    declared: Iterable[EvaluatorResultSpec],
    pairs: Iterable[CalibrationPair],
    results_declared: bool = False,
) -> EvaluatorCalibrationStatus:
    """Work out how far an evaluator's calibration has come.

    Args:
        evaluator_id: Id of the evaluator.
        version: Number of the version the pairs were scored by, None when
            the evaluator has no version.
        declared: Results the version declares, beside those expected.
            Unnamed results are skipped.
        pairs: The evaluator's expectations paired with the version's
            evaluations.
        results_declared: Whether the version returns only the declared
            results, which makes an expected result matching none of their
            names or name patterns not applicable.

    Returns:
        Status per result in name order, and the evaluator's status: that
        of its least calibrated result, ignoring results it does not apply
        to, not applicable when it applies to none, or not calibrated when
        no result is known.
    """
    specs = list(declared)
    by_name: dict[str, list[CalibrationPair]] = {}
    measured: set[str] = set()
    for result in specs:
        if result.name is None:
            continue
        by_name[result.name] = []
        if is_measurement(result):
            measured.add(result.name)
    for pair in pairs:
        by_name.setdefault(pair.expectation.name, []).append(pair)
    results = [
        get_result_calibration_status(
            name,
            by_name[name],
            name in measured,
            returned=not results_declared
            or any(result.matches_name(name) for result in specs),
        )
        for name in sorted(by_name)
    ]
    for item in results:
        if item.state is not CalibrationState.NOT_APPLICABLE:
            item.answers = get_answer_coverage(
                by_name[item.name],
                [result for result in specs if result.matches_name(item.name)],
            )
    applicable = [
        item for item in results if item.state is not CalibrationState.NOT_APPLICABLE
    ]
    worst = min(applicable, key=ResultCalibrationStatus.get_rank, default=None)
    if worst is not None:
        state, quality = worst.state, worst.quality
    elif results:
        state, quality = CalibrationState.NOT_APPLICABLE, None
    else:
        state, quality = CalibrationState.NOT_CALIBRATED, None
    labeled_sessions = len(
        {
            pair.expectation.session_id
            for pair in chain.from_iterable(by_name.values())
            if pair.expectation.status is ExpectationStatus.CONFIRMED
        }
    )
    shortfall = get_test_shortfall(applicable)
    return EvaluatorCalibrationStatus(
        evaluator_id=evaluator_id,
        version=version,
        state=state,
        quality=quality,
        results=results,
        labeled_sessions=labeled_sessions,
        test_labels_needed=get_test_labels_needed(shortfall, labeled_sessions),
        test_shortfall=shortfall,
        labeling_capped=labeled_sessions >= MAX_LABELED_SESSIONS,
        labeling_round_size=get_labeling_round_size(
            applicable, shortfall, labeled_sessions
        ),
        quality_result=worst.name if worst is not None and quality else None,
    )
