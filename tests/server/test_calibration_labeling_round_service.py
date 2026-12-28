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
"""Tests for the calibration labeling round entity and service."""

import uuid

import pytest

from kitaru.api_models.v1.calibration_labeling_round import (
    CalibrationLabelingRoundStatus,
    CalibrationLabelingRoundStopReason,
)
from kitaru.api_models.v1.evaluator_expectation import (
    ExpectationSplit,
    ExpectationStatus,
)
from kitaru.server.application.models.calibration_labeling_round import (
    CalibrationLabelingRoundCreate,
    CalibrationLabelingRoundFilter,
)
from kitaru.server.domain.calibration_labeling_round import (
    ActiveCalibrationLabelingRound,
    CalibrationLabelingRound,
    CalibrationLabelingRoundNotFound,
    TooFewCalibrationSessions,
)
from kitaru.server.domain.plugin import PluginNotFound
from kitaru_test_support import AUTO_RUN_ACTOR, LabelingRoundHarness

STOPPED = CalibrationLabelingRoundStatus.STOPPED
DONE = CalibrationLabelingRoundStatus.DONE


def _round() -> CalibrationLabelingRound:
    return CalibrationLabelingRound(
        owner_id=uuid.uuid4(), evaluator_id=uuid.uuid4(), target=5
    )


def test_stop_ends_a_running_round_once() -> None:
    """Stop a running round and keep the first outcome afterwards."""
    labeling_round = _round()
    assert labeling_round.should_stop is False

    labeling_round.stop()
    finished_at = labeling_round.finished_at
    assert labeling_round.status is STOPPED
    assert (
        labeling_round.stop_reason is CalibrationLabelingRoundStopReason.STOPPED_BY_USER
    )
    assert finished_at is not None
    assert labeling_round.should_stop is True

    labeling_round.stop()
    labeling_round.complete()
    assert labeling_round.status is STOPPED
    assert labeling_round.finished_at == finished_at


def test_done_keeps_a_later_stop_from_changing_the_round() -> None:
    """Mark a round done and ignore a person's stop that lands after it."""
    labeling_round = _round()
    labeling_round.complete()
    labeling_round.stop()
    assert labeling_round.status is DONE
    assert labeling_round.stop_reason is CalibrationLabelingRoundStopReason.DONE
    assert labeling_round.should_stop is True


@pytest.fixture
async def harness() -> LabelingRoundHarness:
    """Provide an evaluator with a few confirmed labels from before any round."""
    harness = LabelingRoundHarness()
    await harness.setup(train=2, validation=2, test=1)
    return harness


async def test_progress_counts_expectations_created_while_the_round_runs(
    harness: LabelingRoundHarness,
) -> None:
    """Count proposals after the start, hidden test ones too, until it ends."""
    service = harness.round_service
    started = await service.start(
        harness.evaluator_id, CalibrationLabelingRoundCreate(target=4), AUTO_RUN_ACTOR
    )
    round_id = started.labeling_round.id
    assert (started.progress.proposed, started.progress.confirmed) == (0, 0)

    await harness.propose(2)
    await harness.propose(1, split=ExpectationSplit.TEST)
    await harness.propose(1, status=ExpectationStatus.CONFIRMED)
    report = await service.get(harness.evaluator_id, round_id, AUTO_RUN_ACTOR)
    assert (report.progress.proposed, report.progress.confirmed) == (4, 1)
    assert report.labeling_round.should_stop is False

    done = await service.complete(harness.evaluator_id, round_id, AUTO_RUN_ACTOR)
    assert done.labeling_round.status is DONE
    await harness.propose(1)
    report = await service.get(harness.evaluator_id, round_id, AUTO_RUN_ACTOR)
    assert report.progress.proposed == 4


async def test_one_running_round_per_evaluator(harness: LabelingRoundHarness) -> None:
    """Refuse a second running round and allow one after the first stopped."""
    service = harness.round_service
    command = CalibrationLabelingRoundCreate(target=3)
    first = await service.start(harness.evaluator_id, command, AUTO_RUN_ACTOR)
    with pytest.raises(ActiveCalibrationLabelingRound):
        await service.start(harness.evaluator_id, command, AUTO_RUN_ACTOR)

    stopped = await service.stop(
        harness.evaluator_id, first.labeling_round.id, AUTO_RUN_ACTOR
    )
    assert stopped.labeling_round.status is STOPPED
    second = await service.start(harness.evaluator_id, command, AUTO_RUN_ACTOR)

    rounds, _ = await service.list_rounds(
        CalibrationLabelingRoundFilter(evaluator_id=harness.evaluator_id),
        AUTO_RUN_ACTOR,
    )
    assert [item.labeling_round.id for item in rounds] == [
        second.labeling_round.id,
        first.labeling_round.id,
    ]


async def test_a_round_needs_enough_sessions(harness: LabelingRoundHarness) -> None:
    """Refuse a round at 19 sessions of the evaluator's agent, start one at 20."""
    command = CalibrationLabelingRoundCreate(target=20)
    evaluator = harness.plugins._plugins[harness.evaluator_id]
    harness.plugins._plugins[evaluator.id] = evaluator.model_copy(
        update={"agent_id": uuid.uuid4()}
    )
    harness.calibration_sessions.total = 19
    with pytest.raises(TooFewCalibrationSessions, match=r"at least 20 .* has 19"):
        await harness.round_service.start(harness.evaluator_id, command, AUTO_RUN_ACTOR)

    harness.calibration_sessions.total = 20
    report = await harness.round_service.start(
        harness.evaluator_id, command, AUTO_RUN_ACTOR
    )
    assert report.labeling_round.should_stop is False


async def test_rounds_belong_to_their_evaluator(harness: LabelingRoundHarness) -> None:
    """Hide a round behind another evaluator's id and refuse a missing evaluator."""
    service = harness.round_service
    started = await service.start(
        harness.evaluator_id, CalibrationLabelingRoundCreate(target=1), AUTO_RUN_ACTOR
    )
    with pytest.raises(CalibrationLabelingRoundNotFound):
        await service.stop(uuid.uuid4(), started.labeling_round.id, AUTO_RUN_ACTOR)
    with pytest.raises(PluginNotFound):
        await service.start(
            uuid.uuid4(), CalibrationLabelingRoundCreate(target=1), AUTO_RUN_ACTOR
        )
