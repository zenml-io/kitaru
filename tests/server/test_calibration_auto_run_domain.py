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
"""Tests for the calibration auto run stop rules and best version pick."""

import uuid

import pytest

from kitaru.api_models.v1.calibration_auto_run import (
    CalibrationAutoRunAction,
    CalibrationAutoRunCheck,
    CalibrationAutoRunReason,
    CalibrationAutoRunStatus,
    CalibrationAutoRunStopReason,
)
from kitaru.api_models.v1.plugin import PluginVersionState
from kitaru.server.domain.calibration_auto_run import (
    CalibrationAutoRun,
    CalibrationAutoRunRound,
    CalibrationScore,
    InvalidCalibrationAutoRunState,
    InvalidCalibrationAutoRunVersion,
    check_auto_run_start,
)
from kitaru.server.domain.plugin import PackagePluginSource, PluginVersion


def _round(
    version: int, matches: int, disagreements: int = 5
) -> CalibrationAutoRunRound:
    """Build an untimed round of a version scoring 20 validation labels."""
    return CalibrationAutoRunRound(
        round=0,
        version=version,
        evaluator_version_id=uuid.uuid4(),
        validation_matches=matches,
        validation_labels=20,
        train_disagreements=disagreements,
    )


def _auto_run(
    *results: tuple[int, int], max_rounds: int = 5, target: float | None = None
) -> CalibrationAutoRun:
    """Build an auto run whose round versions score these matches and misses."""
    auto_run = CalibrationAutoRun(
        owner_id=uuid.uuid4(),
        evaluator_id=uuid.uuid4(),
        start_version=1,
        max_rounds=max_rounds,
        target_agreement=target,
        best_version=1,
    )
    for offset, (matches, disagreements) in enumerate(results):
        auto_run.record_round(_round(offset + 1, matches, disagreements))
    return auto_run


def test_continue_drafts_from_the_best_version() -> None:
    """Continue from the best version after a round that improved."""
    auto_run = _auto_run((10, 5), (12, 4))
    decision = auto_run.decide()
    assert decision.action is CalibrationAutoRunAction.CONTINUE
    assert (decision.round, decision.base_version) == (2, 2)
    assert auto_run.status is CalibrationAutoRunStatus.RUNNING


def test_target_reached_stops_early() -> None:
    """Stop once the best validation agreement reaches the target."""
    auto_run = _auto_run((10, 5), (18, 4), target=0.9)
    decision = auto_run.decide()
    assert decision.action is CalibrationAutoRunAction.STOP
    assert decision.reason is CalibrationAutoRunReason.TARGET_REACHED
    assert auto_run.status is CalibrationAutoRunStatus.STOPPED
    assert auto_run.stop_reason is CalibrationAutoRunStopReason.TARGET_REACHED


def test_two_rounds_without_progress_stop() -> None:
    """Stop after two rounds without one more validation label right."""
    auto_run = _auto_run((10, 5), (10, 5))
    assert auto_run.decide().action is CalibrationAutoRunAction.CONTINUE
    auto_run.record_round(_round(3, 9))
    decision = auto_run.decide()
    assert decision.reason is CalibrationAutoRunReason.NO_PROGRESS
    assert auto_run.best_version == 1


def test_progress_resets_the_no_progress_count() -> None:
    """Continue when the round after a flat one improves on the best."""
    auto_run = _auto_run((10, 5), (10, 5), (11, 5))
    assert auto_run.decide().action is CalibrationAutoRunAction.CONTINUE
    assert auto_run.best_version == 3


def test_few_train_disagreements_stop_out_of_signal() -> None:
    """Stop when the latest version leaves fewer than 3 train disagreements."""
    auto_run = _auto_run((10, 5), (12, 2))
    decision = auto_run.decide()
    assert decision.reason is CalibrationAutoRunReason.OUT_OF_SIGNAL
    assert auto_run.best_version == 2


def test_budget_stops_after_max_rounds() -> None:
    """Stop once the run tested as many new versions as allowed."""
    auto_run = _auto_run((10, 5), (11, 5), (12, 5), max_rounds=2)
    decision = auto_run.decide()
    assert decision.reason is CalibrationAutoRunReason.BUDGET
    assert decision.round == 2


def test_best_version_tie_keeps_the_earlier_round() -> None:
    """Keep the earlier version when two versions get as many labels right."""
    auto_run = _auto_run((10, 5), (14, 5), (14, 5))
    assert auto_run.best_version == 2
    assert auto_run.get_best_round().round == 1


def test_best_version_ranks_by_agreement_when_label_counts_differ() -> None:
    """Prefer 15 of 20 right over 16 of 30 right after labels were added."""
    auto_run = _auto_run((15, 5))
    auto_run.record_round(
        CalibrationAutoRunRound(
            round=0,
            version=2,
            evaluator_version_id=uuid.uuid4(),
            validation_matches=16,
            validation_labels=30,
            train_disagreements=5,
        )
    )
    assert auto_run.best_version == 1


def test_start_checks_count_the_baseline_run_labels() -> None:
    """Fail the label check when the baseline run scored too few labels."""
    baseline = _round(1, 1)
    baseline.validation_labels = 1
    checks = check_auto_run_start(1, 20, 5, baseline, False)
    failed = [check for check in checks if not check.passed]
    assert [check.check for check in failed] == [
        CalibrationAutoRunCheck.VALIDATION_LABELS
    ]
    assert failed[0].actual == 1


def test_best_version_needs_enough_labels_to_win() -> None:
    """Keep 18 of 20 right over a round whose snapshot holds 1 label."""
    auto_run = _auto_run((18, 5), target=0.95)
    auto_run.record_round(
        CalibrationAutoRunRound(
            round=0,
            version=2,
            evaluator_version_id=uuid.uuid4(),
            validation_matches=1,
            validation_labels=1,
            train_disagreements=5,
        )
    )
    assert auto_run.best_version == 1
    assert auto_run.decide().action is CalibrationAutoRunAction.CONTINUE


def test_paused_run_answers_stop_and_keeps_running_state_on_resume() -> None:
    """Answer stop while paused, then continue after a resume."""
    auto_run = _auto_run((10, 5))
    auto_run.pause()
    decision = auto_run.decide()
    assert decision.action is CalibrationAutoRunAction.STOP
    assert decision.reason is CalibrationAutoRunReason.PAUSED
    assert auto_run.status is CalibrationAutoRunStatus.PAUSED
    with pytest.raises(InvalidCalibrationAutoRunState):
        auto_run.record_round(_round(2, 12))
    auto_run.resume()
    assert auto_run.decide().action is CalibrationAutoRunAction.CONTINUE


def test_stopped_run_cannot_pause_or_resume() -> None:
    """Reject pause and resume once a stop rule fired."""
    auto_run = _auto_run((10, 5), (12, 1))
    auto_run.decide()
    with pytest.raises(InvalidCalibrationAutoRunState):
        auto_run.pause()
    with pytest.raises(InvalidCalibrationAutoRunState):
        auto_run.resume()
    assert auto_run.needs_test_run()


def _version(version: int, calibrated_from: int | None) -> PluginVersion:
    """Build a tested draft of a version."""
    return PluginVersion(
        plugin_id=uuid.uuid4(),
        version=version,
        source=PackagePluginSource(requirement="a==1", entrypoint="a:b"),
        calibrated_from=calibrated_from,
        state=PluginVersionState.TESTED,
    )


def test_round_version_must_descend_from_a_tested_version() -> None:
    """Reject versions not drafted from the run or older than its rounds."""
    auto_run = _auto_run((10, 5), (11, 5))
    auto_run.check_round_version(_version(5, 1))
    with pytest.raises(InvalidCalibrationAutoRunVersion):
        auto_run.check_round_version(_version(5, 4))
    with pytest.raises(InvalidCalibrationAutoRunVersion):
        auto_run.check_round_version(_version(2, 1))


def test_generalizes_against_the_target_for_a_run_that_reached_it() -> None:
    """Flag a target reached on validation that test does not reach."""
    auto_run = _auto_run((10, 5), (18, 4), target=0.85)
    auto_run.decide()
    assert auto_run.check_generalizes(CalibrationScore(labels=9, matches=7)) is False
    assert auto_run.check_generalizes(CalibrationScore(labels=9, matches=8)) is True


def test_generalizes_unless_test_is_clearly_below_validation() -> None:
    """Compare Wilson ranges when the run did not stop on a target."""
    budget = _auto_run((10, 5), (18, 5), max_rounds=1)
    budget.decide()
    assert budget.stop_reason is CalibrationAutoRunStopReason.BUDGET
    # 18/20 on validation is about 0.70-0.97; 2/9 on test is clearly lower.
    assert budget.check_generalizes(CalibrationScore(labels=9, matches=2)) is False
    # 6/9 is lower, but its range overlaps validation's.
    assert budget.check_generalizes(CalibrationScore(labels=9, matches=6)) is True
    assert budget.check_generalizes(CalibrationScore(labels=9, matches=9)) is True
    assert budget.check_generalizes(CalibrationScore()) is None


def test_generalizes_ignores_an_unreached_target() -> None:
    """Use the Wilson comparison when a target was set but another rule fired."""
    budget = _auto_run((10, 5), (16, 5), max_rounds=1, target=0.95)
    budget.decide()
    assert budget.stop_reason is CalibrationAutoRunStopReason.BUDGET
    assert budget.check_generalizes(CalibrationScore(labels=9, matches=7)) is True


def test_finish_stops_a_running_or_paused_run() -> None:
    """Stop by request with the best version so far; finishing again is a no-op."""
    auto_run = _auto_run((10, 5), (14, 5), (12, 5))
    auto_run.finish()
    assert auto_run.status is CalibrationAutoRunStatus.STOPPED
    assert auto_run.stop_reason is CalibrationAutoRunStopReason.FINISHED_BY_USER
    assert auto_run.best_version == 2
    assert auto_run.needs_test_run()
    decision = auto_run.decide()
    assert decision.action is CalibrationAutoRunAction.STOP
    assert decision.reason is CalibrationAutoRunReason.FINISHED_BY_USER
    auto_run.finish()
    assert auto_run.stop_reason is CalibrationAutoRunStopReason.FINISHED_BY_USER

    budget = _auto_run((10, 5), (12, 5), max_rounds=1)
    budget.decide()
    with pytest.raises(InvalidCalibrationAutoRunState):
        budget.finish()

    paused = _auto_run((10, 5))
    paused.pause()
    paused.finish()
    assert paused.stop_reason is CalibrationAutoRunStopReason.FINISHED_BY_USER


def test_start_checks_report_every_failure() -> None:
    """List each failed start check with its counts."""
    checks = check_auto_run_start(1, 19, 0, _round(1, 10, disagreements=2), True)
    failed = {check.check for check in checks if not check.passed}
    assert failed == {
        CalibrationAutoRunCheck.VALIDATION_LABELS,
        CalibrationAutoRunCheck.TRAIN_DISAGREEMENTS,
        CalibrationAutoRunCheck.TEST_LABELS,
        CalibrationAutoRunCheck.NO_ACTIVE_RUN,
    }
    uncalibrated = check_auto_run_start(1, 20, 5, None, False)
    assert [check.check for check in uncalibrated if not check.passed] == [
        CalibrationAutoRunCheck.START_VERSION_CALIBRATED,
        CalibrationAutoRunCheck.TRAIN_DISAGREEMENTS,
    ]
