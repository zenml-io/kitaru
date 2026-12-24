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
"""Tests for the calibration auto run service."""

import uuid

import pytest

from kitaru.api_models.v1.calibration_auto_run import (
    CalibrationAutoRunAction,
    CalibrationAutoRunCheck,
    CalibrationAutoRunReason,
    CalibrationAutoRunStatus,
    CalibrationAutoRunStopReason,
)
from kitaru.api_models.v1.evaluator_expectation import ExpectationSplit
from kitaru.api_models.v1.job import JobKind
from kitaru.api_models.v1.plugin import PluginVersionState
from kitaru.server.application.models.calibration_auto_run import (
    CalibrationAutoRunFilter,
)
from kitaru.server.application.services.calibration_auto_run_service import (
    CalibrationAutoRunService,
)
from kitaru.server.domain.calibration_auto_run import (
    ActiveCalibrationAutoRun,
    CalibrationAutoRunChecksFailed,
    CalibrationAutoRunNotFound,
    InvalidCalibrationAutoRunState,
    InvalidCalibrationAutoRunVersion,
)
from kitaru.server.domain.job import Job
from kitaru.server.domain.plugin import PackagePluginSource
from kitaru_test_support import (
    AUTO_RUN_ACCOUNT,
    AUTO_RUN_ACTOR,
    CalibrationAutoRunHarness,
)

ACCOUNT = AUTO_RUN_ACCOUNT
ACTOR = AUTO_RUN_ACTOR
SOURCE = PackagePluginSource(requirement="kitaru-scorer==1.0.0", entrypoint="pkg:score")
TRAIN = ExpectationSplit.TRAIN
VALIDATION = ExpectationSplit.VALIDATION
Harness = CalibrationAutoRunHarness


@pytest.fixture
async def harness() -> Harness:
    """Provide the service over fresh fakes with labels in every set."""
    harness = Harness()
    await harness.setup()
    return harness


async def test_preflight_passes_and_estimates_scorings(harness: Harness) -> None:
    """Pass every check and count train, validation, and test scorings."""
    await harness.tested_version(None, train_wrong=4, validation_right=10)
    preflight = await harness.service.preflight(harness.evaluator_id, None, 3, ACTOR)
    assert preflight.version == 1
    assert not preflight.failed_checks
    estimate = preflight.estimate
    assert (estimate.scorings_per_round, estimate.test_scorings) == (30, 5)
    assert estimate.total_scorings == 95


async def test_start_refuses_with_failed_checks() -> None:
    """Refuse to start without enough labels or train disagreements."""
    harness = Harness()
    await harness.setup(validation=19, test=0)
    await harness.tested_version(None, train_wrong=2, validation_right=10)
    preflight = await harness.service.preflight(harness.evaluator_id, None, 5, ACTOR)
    assert {check.check for check in preflight.failed_checks} == {
        CalibrationAutoRunCheck.VALIDATION_LABELS,
        CalibrationAutoRunCheck.TRAIN_DISAGREEMENTS,
        CalibrationAutoRunCheck.TEST_LABELS,
    }
    with pytest.raises(CalibrationAutoRunChecksFailed, match="validation labels"):
        await harness.start()


async def test_start_needs_finished_runs_of_the_start_version(
    harness: Harness,
) -> None:
    """Refuse a start version without train and validation runs."""
    await harness.tested_version(
        None, train_wrong=4, validation_right=10, calibrate=False
    )
    with pytest.raises(CalibrationAutoRunChecksFailed, match="calibration runs"):
        await harness.start()


async def test_second_start_conflicts_while_one_is_active(harness: Harness) -> None:
    """Allow one running or paused auto run per evaluator."""
    await harness.tested_version(None, train_wrong=4, validation_right=10)
    auto_run_id = await harness.start()
    with pytest.raises(ActiveCalibrationAutoRun):
        await harness.start()
    await harness.service.pause(harness.evaluator_id, auto_run_id, ACTOR)
    with pytest.raises(ActiveCalibrationAutoRun):
        await harness.start()


async def test_loop_stops_without_progress_and_scores_test_on_best(
    harness: Harness,
) -> None:
    """Run rounds until two fail to improve, then test the best version once."""
    await harness.tested_version(None, train_wrong=6, validation_right=10)
    auto_run_id = await harness.start(max_rounds=5)
    first = await harness.next(auto_run_id)
    assert first.action is CalibrationAutoRunAction.CONTINUE
    assert (first.round, first.base_version) == (1, 1)

    await harness.tested_version(1, train_wrong=5, validation_right=14, test_right=4)
    step = await harness.next(auto_run_id, 2)
    assert (step.action, step.round, step.base_version) == (
        CalibrationAutoRunAction.CONTINUE,
        2,
        2,
    )
    await harness.tested_version(2, train_wrong=5, validation_right=14)
    step = await harness.next(auto_run_id, 3)
    assert step.base_version == 2
    await harness.tested_version(2, train_wrong=4, validation_right=13)
    step = await harness.next(auto_run_id, 4)
    assert step.action is CalibrationAutoRunAction.STOP
    assert step.reason is CalibrationAutoRunReason.NO_PROGRESS
    assert step.base_version == 2

    report = await harness.service.get_report(harness.evaluator_id, auto_run_id, ACTOR)
    assert report.status is CalibrationAutoRunStatus.STOPPED
    assert report.test is None
    await harness.finish_test(auto_run_id)
    report = await harness.service.get_report(harness.evaluator_id, auto_run_id, ACTOR)
    assert report.status is CalibrationAutoRunStatus.COMPLETED
    assert report.test is not None
    assert report.test.version == 2
    assert report.test.score is not None
    assert (report.test.score.matches, report.test.score.labels) == (4, 5)
    # 4/5 on test is not clearly below 14/20 on validation.
    assert report.generalizes is True
    auto_run = report.auto_run
    assert auto_run.rounds_done == 3
    assert [item.validation_matches for item in auto_run.rounds] == [10, 14, 14, 13]
    assert report.versions[2].description == "change from 1"
    states = {
        number: (await harness.plugins.get_version(harness.evaluator_id, number)).state
        for number in (1, 2, 3, 4)
    }
    # The start version and the best one wait for a person; the losers are
    # rejected so they do not wait for a decision.
    assert states[2] is PluginVersionState.TESTED
    assert states[3] is PluginVersionState.REJECTED
    assert states[4] is PluginVersionState.REJECTED
    assert states[1] is not PluginVersionState.REJECTED


async def test_target_reached_flags_a_result_that_does_not_generalize(
    harness: Harness,
) -> None:
    """Stop on the target and flag a test agreement below it."""
    await harness.tested_version(None, train_wrong=6, validation_right=10)
    auto_run_id = await harness.start(target_agreement=0.9)
    await harness.tested_version(1, train_wrong=4, validation_right=19, test_right=3)
    step = await harness.next(auto_run_id, 2)
    assert step.reason is CalibrationAutoRunReason.TARGET_REACHED
    await harness.finish_test(auto_run_id)
    report = await harness.service.get_report(harness.evaluator_id, auto_run_id, ACTOR)
    assert report.auto_run.stop_reason is CalibrationAutoRunStopReason.TARGET_REACHED
    assert report.generalizes is False


async def test_out_of_signal_stops_and_frees_the_evaluator(harness: Harness) -> None:
    """Stop when train disagreements run out; a new run may then start."""
    await harness.tested_version(None, train_wrong=6, validation_right=10)
    auto_run_id = await harness.start()
    await harness.tested_version(1, train_wrong=2, validation_right=12)
    step = await harness.next(auto_run_id, 2)
    assert step.reason is CalibrationAutoRunReason.OUT_OF_SIGNAL
    assert step.base_version == 2
    await harness.finish_test(auto_run_id)
    with pytest.raises(CalibrationAutoRunChecksFailed, match="train disagreements"):
        await harness.start(version=2)
    assert await harness.start(version=1) != auto_run_id


async def test_budget_stops_after_max_rounds(harness: Harness) -> None:
    """Stop once max rounds new versions were tested."""
    await harness.tested_version(None, train_wrong=6, validation_right=10)
    auto_run_id = await harness.start(max_rounds=1)
    await harness.tested_version(1, train_wrong=5, validation_right=11)
    step = await harness.next(auto_run_id, 2)
    assert step.reason is CalibrationAutoRunReason.BUDGET


async def test_finish_closes_the_round_in_progress(harness: Harness) -> None:
    """Discard the unrun draft of the round a person finished in the middle of."""
    await harness.tested_version(None, train_wrong=6, validation_right=10)
    auto_run_id = await harness.start()
    await harness.tested_version(1, train_wrong=5, validation_right=14)
    await harness.next(auto_run_id, 2)
    draft = await harness.plugins.create_version(
        harness.evaluator_id,
        SOURCE,
        None,
        calibrated_from=2,
        state=PluginVersionState.WRITING,
    )

    await harness.service.finish(harness.evaluator_id, auto_run_id, ACTOR)

    closed = await harness.plugins.get_version(harness.evaluator_id, draft.version)
    assert closed.state is PluginVersionState.DISCARDED
    best = await harness.plugins.get_version(harness.evaluator_id, 2)
    assert best.state is PluginVersionState.TESTED


async def test_unfinished_calibration_waits(harness: Harness) -> None:
    """Wait until the reported version's train and validation runs completed."""
    await harness.tested_version(None, train_wrong=6, validation_right=10)
    auto_run_id = await harness.start()
    await harness.tested_version(1, train_wrong=5, validation_right=11, calibrate=False)
    step = await harness.next(auto_run_id, 2)
    assert step.action is CalibrationAutoRunAction.WAIT
    assert step.reason is CalibrationAutoRunReason.CALIBRATION_MISSING

    await harness.calibrate(2, TRAIN)
    job = await harness.jobs.create(Job(owner_id=ACCOUNT.id, kind=JobKind.EVALUATION))
    await harness.run_service.start_run(
        harness.evaluator_id, 2, VALIDATION, [job.id], [], ACTOR
    )
    step = await harness.next(auto_run_id, 2)
    assert step.reason is CalibrationAutoRunReason.CALIBRATION_RUNNING
    report = await harness.service.get_report(harness.evaluator_id, auto_run_id, ACTOR)
    assert report.current is not None
    assert report.current.version.version == 2
    # The fake evaluations already exist, so every label counts as scored.
    assert (report.current.labels, report.current.scored) == (30, 30)
    assert report.auto_run.rounds_done == 0


async def test_foreign_version_is_rejected(harness: Harness) -> None:
    """Reject a version not drafted from a version the run tested."""
    await harness.tested_version(None, train_wrong=6, validation_right=10)
    await harness.tested_version(None, train_wrong=6, validation_right=10)
    auto_run_id = await harness.start(version=1)
    await harness.tested_version(2, train_wrong=5, validation_right=11)
    with pytest.raises(InvalidCalibrationAutoRunVersion):
        await harness.next(auto_run_id, 3)


async def test_pause_then_resume_from_a_new_session(harness: Harness) -> None:
    """Answer stop while paused and hand the open draft to a new session."""
    await harness.tested_version(None, train_wrong=6, validation_right=10)
    auto_run_id = await harness.start()
    await harness.tested_version(1, train_wrong=5, validation_right=12)
    await harness.next(auto_run_id, 2)
    await harness.service.pause(harness.evaluator_id, auto_run_id, ACTOR)
    step = await harness.next(auto_run_id, 2)
    assert step.reason is CalibrationAutoRunReason.PAUSED
    draft = await harness.plugins.create_version(
        harness.evaluator_id,
        SOURCE,
        None,
        description="half written",
        calibrated_from=2,
        state=PluginVersionState.WRITING,
    )
    paused = await harness.service.get_report(harness.evaluator_id, auto_run_id, ACTOR)
    assert paused.status is CalibrationAutoRunStatus.PAUSED

    fresh = CalibrationAutoRunService(
        repository=harness.auto_runs,
        calibration_run_repository=harness.runs,
        calibration_run_service=harness.run_service,
        plugin_repository=harness.plugins,
    )
    await fresh.resume(harness.evaluator_id, auto_run_id, ACTOR)
    _, decision = await fresh.advance(harness.evaluator_id, auto_run_id, None, ACTOR)
    assert decision.action is CalibrationAutoRunAction.CONTINUE
    assert (decision.round, decision.base_version) == (2, 2)
    report = await fresh.get_report(harness.evaluator_id, auto_run_id, ACTOR)
    assert report.current is not None
    assert report.current.version.version == draft.version
    assert report.current.version.description == "half written"


async def test_stopped_run_rejects_pause_and_unknown_ids(harness: Harness) -> None:
    """Reject pausing a stopped run and reading another evaluator's run."""
    await harness.tested_version(None, train_wrong=6, validation_right=10)
    auto_run_id = await harness.start(max_rounds=1)
    await harness.tested_version(1, train_wrong=5, validation_right=11)
    await harness.next(auto_run_id, 2)
    with pytest.raises(InvalidCalibrationAutoRunState):
        await harness.service.pause(harness.evaluator_id, auto_run_id, ACTOR)
    with pytest.raises(CalibrationAutoRunNotFound):
        await harness.service.get_report(uuid.uuid4(), auto_run_id, ACTOR)
    reports, _ = await harness.service.list_reports(
        CalibrationAutoRunFilter(evaluator_id=harness.evaluator_id), ACTOR
    )
    assert [report.auto_run.id for report in reports] == [auto_run_id]
