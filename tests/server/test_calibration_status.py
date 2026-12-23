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
    MIN_VERDICT_LABELS,
    AnswerCoverage,
    ResultCalibrationStatus,
    get_evaluator_calibration_status,
    get_labeling_round_size,
    get_quality,
    get_result_calibration_status,
    get_test_labels_needed,
    get_test_shortfall,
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
) -> list[CalibrationPair]:
    """Build confirmed expectations alternating pass and fail, all matched."""
    return [
        _pair(index % 2 == 0, (index % 2 == 0) if scored else None, split)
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
    assert status.quality is CalibrationQuality.GOOD


def test_agreement_is_measured_on_the_test_set_first() -> None:
    validation = _balanced()
    test = [
        _pair(True, False, ExpectationSplit.TEST),
        _pair(False, False, ExpectationSplit.TEST),
    ]

    status = get_result_calibration_status("safe", [*validation, *test])

    assert status.state is CalibrationState.CALIBRATED
    assert status.held_out_split is ExpectationSplit.TEST
    assert status.held_out_compared == 2
    assert status.agreement == 0.5
    assert status.quality is CalibrationQuality.WEAK


def test_train_agreement_does_not_count() -> None:
    train = [_pair(True, False, ExpectationSplit.TRAIN) for _ in range(10)]

    status = get_result_calibration_status("safe", [*train, *_balanced()])

    assert status.held_out_split is ExpectationSplit.VALIDATION
    assert status.agreement == 1.0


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
    assert get_quality(agreement) is quality


def test_missed_failures_make_high_agreement_weak() -> None:
    passes = [_pair(True, True, ExpectationSplit.TEST) for _ in range(45)]
    failures = [_pair(False, True, ExpectationSplit.TEST) for _ in range(5)]

    status = get_result_calibration_status("safe", [*passes, *failures])

    assert status.agreement == 0.9
    assert (status.failures_caught, status.failures) == (0, 5)
    assert status.quality is CalibrationQuality.WEAK


def test_few_failures_do_not_decide_the_quality() -> None:
    passes = [_pair(True, True, ExpectationSplit.TEST) for _ in range(18)]
    failures = [_pair(False, True, ExpectationSplit.TEST) for _ in range(2)]

    status = get_result_calibration_status("safe", [*passes, *failures])

    assert status.quality is CalibrationQuality.GOOD


def _measured(
    agree: int, passes: int, failures: int, caught: int | None = None
) -> ResultCalibrationStatus:
    """Build the status of a result measured on the test set."""
    total = passes + failures
    return ResultCalibrationStatus(
        name="safe",
        state=CalibrationState.CALIBRATED,
        held_out_split=ExpectationSplit.TEST,
        held_out_compared=total,
        test_labels=total,
        agreement=agree / total,
        quality=CalibrationQuality.GOOD,
        answers=[
            AnswerCoverage(answer="Pass", labels=passes, minimum=5, verdict=True),
            AnswerCoverage(answer="Fail", labels=failures, minimum=5, verdict=True),
        ],
        failures=failures,
        failures_caught=failures if caught is None else caught,
    )


def _with_labels(
    result: ResultCalibrationStatus, labels: list[int]
) -> ResultCalibrationStatus:
    """Add categorical answers, three labels each, to a measured result."""
    categories = [
        AnswerCoverage(answer=f"label-{index}", labels=count, minimum=3)
        for index, count in enumerate(labels)
    ]
    return result.model_copy(update={"answers": [*result.answers, *categories]})


@pytest.mark.parametrize(
    ("result", "labeled_sessions", "needed"),
    [
        pytest.param(_measured(13, 8, 5), 40, 7, id="too_few_labels"),
        pytest.param(_measured(19, 18, 2), 40, 3, id="too_few_failures"),
        pytest.param(_measured(19, 15, 5), 40, 0, id="enough"),
        pytest.param(_measured(4, 11, 2), 40, 0, id="surely_low_agreement"),
        pytest.param(_measured(15, 15, 5, 0), 40, 0, id="surely_misses_failures"),
        pytest.param(_measured(18, 18, 2, 0), 40, 3, id="few_missed_failures"),
        pytest.param(
            _with_labels(_measured(19, 18, 2), [1, 1]),
            40,
            4,
            id="verdict_and_label_from_one_session",
        ),
        pytest.param(_measured(19, 18, 2), 58, 2, id="up_to_the_cap"),
        pytest.param(_measured(19, 18, 2), 60, 0, id="at_the_cap"),
        pytest.param(
            _measured(19, 18, 2).model_copy(update={"quality": None}),
            40,
            0,
            id="not_measured",
        ),
    ],
)
def test_get_test_labels_needed(
    result: ResultCalibrationStatus, labeled_sessions: int, needed: int
) -> None:
    shortfall = get_test_shortfall([result])
    assert get_test_labels_needed(shortfall, labeled_sessions) == needed


def test_evaluator_takes_its_least_calibrated_result() -> None:
    weak = [
        _pair(
            index % 2 == 0, index % 2 == 0 if index > 2 else index % 2 != 0, name="tone"
        )
        for index in range(MIN_CALIBRATION_LABELS)
    ]

    status = get_evaluator_calibration_status(
        EVALUATOR_ID, 3, _results("safe", "tone"), [*_balanced(), *weak]
    )

    assert status.version == 3
    assert [item.name for item in status.results] == ["safe", "tone"]
    assert status.state is CalibrationState.CALIBRATED
    assert status.quality is CalibrationQuality.USABLE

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


def test_no_quality_band_ranks_below_poor() -> None:
    """Rank a result without measured agreement as the least calibrated."""
    unmeasured = ResultCalibrationStatus(
        name="a", state=CalibrationState.OUT_OF_DATE, quality=None
    )
    poor = ResultCalibrationStatus(
        name="b", state=CalibrationState.OUT_OF_DATE, quality=CalibrationQuality.WEAK
    )

    assert unmeasured.get_rank() < poor.get_rank()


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


def test_answers_count_the_test_labels() -> None:
    pairs = [
        *_balanced(4, ExpectationSplit.TEST),
        _pair(False, False, ExpectationSplit.TRAIN),
        _pair(False, status=ExpectationStatus.PROPOSED, split=ExpectationSplit.TEST),
    ]

    status = get_evaluator_calibration_status(EVALUATOR_ID, 1, _results("safe"), pairs)

    assert [
        (item.answer, item.labels, item.minimum) for item in status.results[0].answers
    ] == [("Pass", 2, MIN_VERDICT_LABELS), ("Fail", 2, MIN_VERDICT_LABELS)]
    assert status.labeled_sessions == 5


def test_labeling_round_size_and_deciding_result() -> None:
    few_failures = _measured(19, 18, 2).model_copy(update={"name": "few_failures"})
    lower = _measured(18, 15, 5).model_copy(update={"name": "lower"})
    results = [few_failures, lower]

    assert get_test_shortfall(results) == 3
    assert get_labeling_round_size(results, 3, 40) == 3
    assert get_labeling_round_size(results, 3, 59) == 1
    assert get_labeling_round_size(results, 3, 60) == 3
    unmeasured = few_failures.model_copy(update={"quality": None, "labeled": 12})
    assert get_labeling_round_size([unmeasured], 0, 12) == 8
    assert min(results, key=ResultCalibrationStatus.get_rank).name == "lower"
