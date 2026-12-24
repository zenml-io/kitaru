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

MIN_CALIBRATION_LABELS = 20
GOOD_AGREEMENT = 0.9
USABLE_AGREEMENT = 0.8
MIN_FAILURE_RECALL = 0.8
# Test labels each answer needs before a result can be judged on it.
MIN_VERDICT_LABELS = 5
MIN_CATEGORY_LABELS = 3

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


def get_labeling_round_size(results: list[ResultCalibrationStatus]) -> int:
    """Count the sessions the next round of labeling asks for.

    Args:
        results: Status of each result the evaluator applies to.

    Returns:
        What the least labeled result lacks of MIN_CALIBRATION_LABELS, or
        another MIN_CALIBRATION_LABELS once every result has them.
    """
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

    The state follows the train and validation expectations, which a version
    is improved and picked on. The quality comes from the test expectations
    alone, so it is missing until the version is compared on one of them.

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
    test: list[CalibrationPair] = []
    proposed = 0
    for pair in pairs:
        is_confirmed = pair.expectation.status is ExpectationStatus.CONFIRMED
        if pair.expectation.split is ExpectationSplit.TEST:
            if is_confirmed:
                test.append(pair)
        elif is_confirmed:
            confirmed.append(pair)
        else:
            proposed += 1
    status = ResultCalibrationStatus(
        name=name,
        state=CalibrationState.NOT_CALIBRATED,
        labeled=len(confirmed),
        proposed=proposed,
        unscored=sum(pair.evaluation is None for pair in confirmed),
        test_labels=len(test),
    )
    if not returned:
        status.state = CalibrationState.NOT_APPLICABLE
        return status
    _set_quality(status, test)
    if not confirmed:
        if measurement and not proposed and not test:
            status.state = CalibrationState.NOT_APPLICABLE
        return status
    status.gaps = _get_gaps(confirmed)
    if status.gaps:
        status.state = CalibrationState.NEEDS_LABELS
        return status
    if status.unscored == len(confirmed):
        status.state = CalibrationState.NOT_RUN
        return status
    validation = summarize_calibration(
        [
            pair
            for pair in confirmed
            if pair.expectation.split is ExpectationSplit.VALIDATION
        ]
    )
    if status.unscored:
        status.state = CalibrationState.OUT_OF_DATE
    elif validation.compared:
        status.state = CalibrationState.CALIBRATED
    else:
        # Every validation expectation is scored but none shares a channel with
        # the evaluation, so scoring again cannot help, only new labels can.
        status.state = CalibrationState.NEEDS_LABELS
        status.gaps = [CalibrationGap.INCOMPARABLE]
    return status


def _set_quality(status: ResultCalibrationStatus, test: list[CalibrationPair]) -> None:
    """Set a result's agreement and quality from its test expectations.

    Args:
        status: Status to set them on, unchanged when nothing was compared.
        test: The result's confirmed test expectations.
    """
    summary = summarize_calibration(test)
    if not summary.compared or summary.agreement is None:
        return
    status.held_out_split = ExpectationSplit.TEST
    status.held_out_compared = summary.compared
    status.agreement = summary.agreement
    status.failures = summary.true_fail + summary.false_pass
    status.failures_caught = summary.true_fail
    status.misses_failures = misses_failures(status.failures, status.failures_caught)
    status.quality = get_quality(
        summary.agreement, status.failures, status.failures_caught
    )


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
            and pair.expectation.split is not ExpectationSplit.TEST
        }
    )
    return EvaluatorCalibrationStatus(
        evaluator_id=evaluator_id,
        version=version,
        state=state,
        quality=quality,
        results=results,
        labeled_sessions=labeled_sessions,
        labeling_round_size=get_labeling_round_size(applicable),
        quality_result=worst.name if worst is not None and quality else None,
    )
