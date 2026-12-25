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
"""Tests for the calibration status rules."""

import uuid

import pytest

from kitaru.api_models.v1.evaluation import EvaluationResult
from kitaru.api_models.v1.evaluator_expectation import (
    CalibrationGap,
    CalibrationQuality,
    CalibrationState,
    ExpectationSplit,
    ExpectationStatus,
)
from kitaru.api_models.v1.evaluator_spec import EvaluatorResultSpec
from kitaru.server.domain.calibration_status import (
    MIN_CALIBRATION_LABELS,
    ResultCalibrationStatus,
    get_evaluator_calibration_status,
    get_labeling_round_size,
    get_quality,
    get_result_calibration_status,
    is_measurement,
)
from kitaru.server.domain.evaluation import Evaluation
from kitaru.server.domain.evaluator_expectation import (
    CalibrationPair,
    EvaluatorExpectation,
)

OWNER_ID = uuid.uuid4()
EVALUATOR_ID = uuid.uuid4()


def _pair(
    expected: bool,
    returned: bool | None = None,
    split: ExpectationSplit = ExpectationSplit.VALIDATION,
    status: ExpectationStatus = ExpectationStatus.CONFIRMED,
    name: str = "safe",
) -> CalibrationPair:
    """Pair a verdict expectation with a returned verdict, None for unscored."""
    session_id = uuid.uuid4()
    expectation = EvaluatorExpectation(
        owner_id=OWNER_ID,
        evaluator_id=EVALUATOR_ID,
        session_id=session_id,
        name=name,
        passed=expected,
        split=split,
        status=status,
    )
    if returned is None:
        return CalibrationPair(expectation=expectation)
    result = EvaluationResult(name=name, score=returned, passed=returned)
    evaluation = Evaluation(
        owner_id=OWNER_ID,
        evaluator_version_id=uuid.uuid4(),
        session_id=session_id,
        name=name,
        data_type=result.data_type,
        score=result.score,
        passed=returned,
    )
    return CalibrationPair(expectation=expectation, evaluation=evaluation)


def _balanced(
    count: int = MIN_CALIBRATION_LABELS,
    split: ExpectationSplit = ExpectationSplit.VALIDATION,
    scored: bool = True,
    name: str = "safe",
) -> list[CalibrationPair]:
    """Build confirmed expectations alternating pass and fail, all matched."""
    return [
        _pair(index % 2 == 0, (index % 2 == 0) if scored else None, split, name=name)
        for index in range(count)
    ]


def test_no_confirmed_expectation_is_not_calibrated() -> None:
    status = get_result_calibration_status(
        "safe", [_pair(True, status=ExpectationStatus.PROPOSED)]
    )

    assert status.state is CalibrationState.NOT_CALIBRATED
    assert status.labeled == 0
    assert status.proposed == 1
    assert status.gaps == []


@pytest.mark.parametrize(
    ("pairs", "gaps"),
    [
        (_balanced(MIN_CALIBRATION_LABELS - 1), [CalibrationGap.TOO_FEW]),
        (_balanced(split=ExpectationSplit.TRAIN), [CalibrationGap.NO_HELD_OUT]),
        (
            [_pair(True, True) for _ in range(MIN_CALIBRATION_LABELS)],
            [CalibrationGap.ONE_OUTCOME],
        ),
        (
            [_pair(True, True, ExpectationSplit.TRAIN)],
            [
                CalibrationGap.TOO_FEW,
                CalibrationGap.NO_HELD_OUT,
                CalibrationGap.ONE_OUTCOME,
            ],
        ),
    ],
)
def test_too_little_evidence_needs_labels(
    pairs: list[CalibrationPair], gaps: list[CalibrationGap]
) -> None:
    status = get_result_calibration_status("safe", pairs)

    assert status.state is CalibrationState.NEEDS_LABELS
    assert status.gaps == gaps
    assert status.agreement is None
    assert status.quality is None


def test_unscored_labels_are_not_run() -> None:
    status = get_result_calibration_status("safe", _balanced(scored=False))

    assert status.state is CalibrationState.NOT_RUN
    assert status.unscored == MIN_CALIBRATION_LABELS
    assert status.agreement is None


def test_partly_scored_labels_are_out_of_date() -> None:
    pairs = [*_balanced(), _pair(True)]

    status = get_result_calibration_status("safe", pairs)

    assert status.state is CalibrationState.OUT_OF_DATE
    assert status.unscored == 1


def test_agreement_is_measured_on_the_test_set_alone() -> None:
    test = [
        _pair(expected, False, ExpectationSplit.TEST) for expected in [True, False] * 10
    ]

    status = get_result_calibration_status("safe", [*_balanced(), *test])

    assert status.state is CalibrationState.CALIBRATED
    assert status.held_out_split is ExpectationSplit.TEST
    assert status.held_out_compared == 20
    assert status.agreement == 0.5
    assert status.quality is CalibrationQuality.WEAK


def test_no_quality_without_test_labels() -> None:
    """Train and validation agreement calibrates but never sets the quality."""
    train = [_pair(True, False, ExpectationSplit.TRAIN) for _ in range(10)]

    status = get_result_calibration_status("safe", [*train, *_balanced()])

    assert status.state is CalibrationState.CALIBRATED
    assert status.held_out_split is None
    assert status.agreement is None
    assert status.quality is None


def test_test_labels_do_not_change_the_state() -> None:
    """Unscored or proposed test labels leave the version calibrated."""
    unscored = [_pair(True, split=ExpectationSplit.TEST) for _ in range(3)]
    proposed = _pair(
        True, split=ExpectationSplit.TEST, status=ExpectationStatus.PROPOSED
    )

    status = get_result_calibration_status("safe", [*_balanced(), *unscored, proposed])

    assert status.state is CalibrationState.CALIBRATED
    assert (status.labeled, status.unscored, status.proposed) == (20, 0, 0)
    assert status.test_labels == 3
    assert status.quality is None

    alone = get_result_calibration_status(
        "safe", _balanced(split=ExpectationSplit.TEST), measurement=True
    )
    assert alone.state is CalibrationState.NOT_CALIBRATED
    assert alone.quality is CalibrationQuality.GOOD


@pytest.mark.parametrize(
    ("agreement", "quality"),
    [
        (0.9, CalibrationQuality.GOOD),
        (0.89, CalibrationQuality.USABLE),
        (0.8, CalibrationQuality.USABLE),
        (0.79, CalibrationQuality.WEAK),
    ],
)
def test_get_quality(agreement: float, quality: CalibrationQuality) -> None:
    assert get_quality(agreement, compared=20) is quality


@pytest.mark.parametrize(
    ("compared", "failures", "quality"),
    [
        (1, 0, None),
        (19, 9, None),
        (20, 4, CalibrationQuality.USABLE),
        (20, 5, CalibrationQuality.GOOD),
    ],
)
def test_good_takes_enough_test_labels_and_failures(
    compared: int, failures: int, quality: CalibrationQuality | None
) -> None:
    """Full agreement on little evidence is not rated good."""
    pairs = [
        _pair(index >= failures, index >= failures, ExpectationSplit.TEST)
        for index in range(compared)
    ]

    status = get_result_calibration_status("safe", pairs)

    assert status.agreement == 1.0
    assert status.quality is quality


def test_missed_failures_make_high_agreement_weak() -> None:
    passes = [_pair(True, True, ExpectationSplit.TEST) for _ in range(45)]
    failures = [_pair(False, True, ExpectationSplit.TEST) for _ in range(5)]

    status = get_result_calibration_status("safe", [*passes, *failures])

    assert status.agreement == 0.9
    assert (status.failures_caught, status.failures) == (0, 5)
    assert status.quality is CalibrationQuality.WEAK


def test_few_failures_do_not_make_it_weak() -> None:
    passes = [_pair(True, True, ExpectationSplit.TEST) for _ in range(18)]
    failures = [_pair(False, True, ExpectationSplit.TEST) for _ in range(2)]

    status = get_result_calibration_status("safe", [*passes, *failures])

    assert status.quality is CalibrationQuality.USABLE


def test_evaluator_takes_its_least_calibrated_result() -> None:
    behind = _balanced(scored=False, name="tone")

    status = get_evaluator_calibration_status(
        EVALUATOR_ID, 3, _results("safe", "tone"), [*_balanced(), *behind]
    )

    assert status.version == 3
    assert [item.name for item in status.results] == ["safe", "tone"]
    assert status.state is CalibrationState.NOT_RUN

    with_unlabeled = get_evaluator_calibration_status(
        EVALUATOR_ID, 3, _results("safe", "cost"), _balanced()
    )
    assert with_unlabeled.state is CalibrationState.NOT_CALIBRATED
    assert [item.name for item in with_unlabeled.results] == ["cost", "safe"]


def test_evaluator_without_results_is_not_calibrated() -> None:
    status = get_evaluator_calibration_status(EVALUATOR_ID, None, [], [])

    assert status.state is CalibrationState.NOT_CALIBRATED
    assert status.results == []


def _results(*names: str) -> list[EvaluatorResultSpec]:
    """Declare judged boolean results with the given names."""
    return [
        EvaluatorResultSpec.model_validate(
            {"name": name, "types": ["bool"], "verdict": "always"}
        )
        for name in names
    ]


def _measurement(name: str) -> EvaluatorResultSpec:
    """Declare a code result that only measures the session."""
    return EvaluatorResultSpec.model_validate(
        {"name": name, "types": ["float"], "verdict": "never", "method": "code"}
    )


@pytest.mark.parametrize(
    ("spec", "measurement"),
    [
        ({"types": ["float"], "verdict": "never", "method": "code"}, True),
        ({"types": ["str"], "verdict": "never", "method": "code"}, True),
        ({"types": ["float"], "verdict": "sometimes", "method": "code"}, False),
        ({"types": ["float"], "verdict": "never", "method": "model"}, False),
        ({"types": ["float"], "verdict": "never"}, False),
        ({"types": ["categorical"], "verdict": "never", "method": "code"}, False),
        ({"types": ["bool"], "verdict": "never", "method": "code"}, False),
        (
            {"types": ["str"], "verdict": "never", "method": "code", "labels": ["a"]},
            False,
        ),
    ],
)
def test_is_measurement(spec: dict[str, object], measurement: bool) -> None:
    assert (
        is_measurement(EvaluatorResultSpec.model_validate({"name": "x", **spec}))
        is measurement
    )


def test_unlabeled_measurement_is_not_applicable() -> None:
    assert (
        get_result_calibration_status("cost", [], measurement=True).state
        is CalibrationState.NOT_APPLICABLE
    )
    labeled = get_result_calibration_status("cost", _balanced(), measurement=True)
    assert labeled.state is CalibrationState.CALIBRATED
    proposed = get_result_calibration_status(
        "cost", [_pair(True, status=ExpectationStatus.PROPOSED)], measurement=True
    )
    assert proposed.state is CalibrationState.NOT_CALIBRATED


def test_evaluator_ignores_measurements() -> None:
    status = get_evaluator_calibration_status(
        EVALUATOR_ID, 1, [_measurement("cost"), *_results("safe")], _balanced()
    )

    assert status.state is CalibrationState.CALIBRATED
    assert [item.state for item in status.results] == [
        CalibrationState.NOT_APPLICABLE,
        CalibrationState.CALIBRATED,
    ]

    only = get_evaluator_calibration_status(EVALUATOR_ID, 1, [_measurement("cost")], [])
    assert only.state is CalibrationState.NOT_APPLICABLE


def test_held_out_labels_nothing_can_compare_need_labels() -> None:
    """Withhold calibrated when every scored held-out pair is incomparable."""
    pairs = []
    for pair in _balanced():
        result = EvaluationResult(name="safe", score=0.5)
        evaluation = Evaluation(
            owner_id=OWNER_ID,
            evaluator_version_id=uuid.uuid4(),
            session_id=pair.expectation.session_id,
            name="safe",
            data_type=result.data_type,
            score=result.score,
        )
        pairs.append(
            CalibrationPair(expectation=pair.expectation, evaluation=evaluation)
        )

    status = get_result_calibration_status("safe", pairs)

    assert status.state is CalibrationState.NEEDS_LABELS
    assert status.gaps == [CalibrationGap.INCOMPARABLE]
    assert status.unscored == 0
    assert status.held_out_compared == 0
    assert status.quality is None


def test_no_quality_band_ranks_between_weak_and_usable() -> None:
    """Let a weak result outrank an unmeasured one, and that one a usable one."""
    unmeasured = ResultCalibrationStatus(
        name="a", state=CalibrationState.OUT_OF_DATE, quality=None
    )
    poor = ResultCalibrationStatus(
        name="b", state=CalibrationState.OUT_OF_DATE, quality=CalibrationQuality.WEAK
    )

    usable = ResultCalibrationStatus(
        name="c", state=CalibrationState.OUT_OF_DATE, quality=CalibrationQuality.USABLE
    )

    assert poor.get_rank() < unmeasured.get_rank() < usable.get_rank()


def test_results_the_version_does_not_declare_are_not_applicable() -> None:
    """Ignore expectations of results the latest version no longer returns."""
    stale = [_pair(index % 2 == 0, None, name="tone") for index in range(20)]
    patterned = [
        _pair(index % 2 == 0, index % 2 == 0, name="tone_formal")
        for index in range(MIN_CALIBRATION_LABELS)
    ]
    declared = [
        *_results("safe"),
        EvaluatorResultSpec.model_validate(
            {"name_pattern": "tone_{style}", "types": ["bool"], "verdict": "always"}
        ),
    ]

    status = get_evaluator_calibration_status(
        EVALUATOR_ID,
        2,
        declared,
        [*_balanced(), *stale, *patterned],
        results_declared=True,
    )

    states = {item.name: item.state for item in status.results}
    assert states == {
        "safe": CalibrationState.CALIBRATED,
        "tone": CalibrationState.NOT_APPLICABLE,
        "tone_formal": CalibrationState.CALIBRATED,
    }
    assert status.state is CalibrationState.CALIBRATED
    tone = next(item for item in status.results if item.name == "tone")
    assert (tone.labeled, tone.unscored) == (20, 20)

    inferred = get_evaluator_calibration_status(
        EVALUATOR_ID, 2, declared, [*_balanced(), *stale]
    )
    assert inferred.state is CalibrationState.NOT_RUN


def _labeled(name: str, labeled: int) -> ResultCalibrationStatus:
    """Build the status of a result with some labels."""
    return ResultCalibrationStatus(
        name=name, state=CalibrationState.NEEDS_LABELS, labeled=labeled
    )


@pytest.mark.parametrize(
    ("labeled", "size"),
    [([], 20), ([0], 20), ([12], 8), ([30, 15], 5), ([20], 20), ([45], 20)],
)
def test_labeling_round_size(labeled: list[int], size: int) -> None:
    """Ask for what the least labeled result lacks, or for a full round."""
    results = [_labeled(f"r{index}", count) for index, count in enumerate(labeled)]

    assert get_labeling_round_size(results) == size


def test_labeled_sessions_leave_out_the_test_set() -> None:
    pairs = [
        *_balanced(4, ExpectationSplit.TEST),
        *_balanced(3, ExpectationSplit.TRAIN),
        _pair(False, status=ExpectationStatus.PROPOSED),
    ]

    status = get_evaluator_calibration_status(EVALUATOR_ID, 1, _results("safe"), pairs)

    assert status.labeled_sessions == 3
    assert status.results[0].test_labels == 4


def test_quality_names_the_result_it_comes_from() -> None:
    """Name the lowest result, and none before anything is compared on test."""
    weak = [
        _pair(True, index > 5, ExpectationSplit.TEST, name="tone")
        for index in range(20)
    ]
    pairs = [
        *_balanced(),
        *_balanced(split=ExpectationSplit.TEST),
        *_balanced(name="tone"),
        *weak,
    ]
    declared = _results("safe", "tone")

    status = get_evaluator_calibration_status(EVALUATOR_ID, 1, declared, pairs)

    assert status.quality is CalibrationQuality.WEAK
    assert status.quality_result == "tone"
    without_test = get_evaluator_calibration_status(
        EVALUATOR_ID, 1, _results("safe"), _balanced()
    )
    assert (without_test.quality, without_test.quality_result) == (None, None)
