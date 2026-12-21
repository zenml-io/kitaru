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
"""Tests for the calibration auto run SDK methods."""

import uuid

import pytest

from conftest import asgi_api_client
from kitaru.api_models.v1.calibration_auto_run import (
    CalibrationAutoRunAction,
    CalibrationAutoRunCreateRequest,
    CalibrationAutoRunListParams,
    CalibrationAutoRunNextRequest,
    CalibrationAutoRunReason,
    CalibrationAutoRunStatus,
    CalibrationAutoRunStopReason,
)
from kitaru.client.exceptions import APIError, NotFoundError
from kitaru_test_support import (
    CalibrationAutoRunHarness,
)


async def test_calibration_auto_run_round_trip() -> None:
    """Preflight, start, step, pause, resume, read, and finish an auto run."""
    harness = CalibrationAutoRunHarness()
    await harness.setup()
    await harness.tested_version(None, train_wrong=4, validation_right=10)
    await harness.tested_version(1, train_wrong=3, validation_right=12)

    app = harness.build_app()
    evaluator_id = harness.evaluator_id
    async with asgi_api_client(app) as client:
        resource = client.calibration_auto_runs
        preflight = await resource.preflight(evaluator_id, version=1)
        assert preflight.ok
        auto_run = await resource.start(
            evaluator_id,
            CalibrationAutoRunCreateRequest(version=1, max_rounds=3),
        )
        assert auto_run.status is CalibrationAutoRunStatus.RUNNING
        with pytest.raises(APIError) as conflict:
            await resource.start(evaluator_id)
        assert conflict.value.status_code == 409

        step = await resource.next(
            evaluator_id, auto_run.id, CalibrationAutoRunNextRequest(version=2)
        )
        assert step.action is CalibrationAutoRunAction.CONTINUE
        assert (step.round, step.base_version) == (2, 2)
        assert step.auto_run.rounds_done == 1

        paused = await resource.pause(evaluator_id, auto_run.id)
        assert paused.status is CalibrationAutoRunStatus.PAUSED
        stopped = await resource.next(evaluator_id, auto_run.id)
        assert stopped.reason is CalibrationAutoRunReason.PAUSED
        resumed = await resource.resume(evaluator_id, auto_run.id)
        assert resumed.action is CalibrationAutoRunAction.CONTINUE

        loaded = await resource.get(evaluator_id, auto_run.id)
        assert loaded.best_version == 2
        assert [
            item.id
            async for item in resource.iter(
                evaluator_id, CalibrationAutoRunListParams(size=1)
            )
        ] == [auto_run.id]
        with pytest.raises(NotFoundError):
            await resource.get(evaluator_id, uuid.uuid4())

        finished = await resource.finish(evaluator_id, auto_run.id)
        assert finished.stop_reason is CalibrationAutoRunStopReason.FINISHED_BY_USER
        assert finished.test is not None
        assert finished.test.version == 2
        with pytest.raises(APIError) as stopped_conflict:
            await resource.finish(evaluator_id, auto_run.id)
        assert stopped_conflict.value.status_code == 409
