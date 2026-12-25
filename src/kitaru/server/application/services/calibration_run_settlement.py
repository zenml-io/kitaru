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
"""Calibration run settlement, driven off the settlement of its jobs."""

from kitaru.server.application.events import JobsSettled
from kitaru.server.application.interfaces.calibration_run_repository import (
    CalibrationRunRepository,
)


async def settle_calibration_runs(
    event: JobsSettled, calibration_run_repository: CalibrationRunRepository
) -> None:
    """Record settled jobs on their calibration runs and settle the drained runs.

    Each job's outcome is copied onto the runs waiting on it, so a run keeps
    its progress after the job is deleted. A run whose jobs all ended stores
    its final status and timing, which no later change to a job alters.

    Args:
        event: JobsSettled event.
        calibration_run_repository: Calibration run repository.
    """
    for run in await calibration_run_repository.record_job_outcomes(event.jobs):
        if run.settle():
            await calibration_run_repository.update(run)
