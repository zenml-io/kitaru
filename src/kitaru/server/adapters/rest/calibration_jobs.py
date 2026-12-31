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
"""Calibration of an evaluator version on one set, across services."""

import uuid

from kitaru.api_models.v1.evaluator_expectation import (
    EvaluatorCalibrationCreateRequest,
    ExpectationSplit,
)
from kitaru.server.adapters.rest.mapping.evaluator_expectations import (
    evaluator_calibration_create_to_command,
)
from kitaru.server.application.models.auth import AuthContext
from kitaru.server.application.services.calibration_run_service import (
    CalibrationRunService,
)
from kitaru.server.application.services.evaluator_expectation_service import (
    EvaluatorExpectationService,
)
from kitaru.server.application.services.job_service import JobService
from kitaru.server.domain.calibration_run import CalibrationRun
from kitaru.server.domain.job import Job


async def calibrate_version(
    evaluator_id: uuid.UUID,
    version: int,
    body: EvaluatorCalibrationCreateRequest | None,
    service: EvaluatorExpectationService,
    job_service: JobService,
    run_service: CalibrationRunService,
    actor: AuthContext,
) -> tuple[list[Job], list[Job], CalibrationRun]:
    """Score the expected sessions of a set an evaluator version has not scored.

    Args:
        evaluator_id: Id of the evaluator.
        version: Version number.
        body: Evaluator calibration create request, None scores the train
            set on the provider's default connection.
        service: Evaluator expectation service.
        job_service: Job service.
        run_service: Calibration run service.
        actor: Caller context.

    Returns:
        Created jobs, per agent and batch, the earlier jobs still scoring
        sessions of the set, and the calibration run.
    """
    split = body.split if body is not None else ExpectationSplit.TRAIN
    backlog = await service.get_calibration_backlog(
        evaluator_id, version, split, actor=actor
    )
    limit = job_service.evaluation_pair_limit
    jobs: list[Job] = []

    async def queue_sessions(
        session_ids_by_agent: dict[uuid.UUID, list[uuid.UUID]],
    ) -> list[uuid.UUID]:
        created = [
            await job_service.create_evaluations(
                evaluator_calibration_create_to_command(
                    backlog.evaluator_name,
                    version,
                    session_ids[start : start + limit],
                    body,
                ),
                actor=actor,
            )
            for session_ids in session_ids_by_agent.values()
            for start in range(0, len(session_ids), limit)
        ]
        jobs.extend(created)
        return [job.id for job in created]

    created_job_ids = await queue_sessions(backlog.unscored_session_ids)
    in_flight = await job_service.get_jobs(backlog.scoring_job_ids, actor=actor)
    # Created while the calibration lock is held, so a concurrent call sees
    # this run as the newest one. The run queues the sessions of labels
    # confirmed after the backlog read, so its snapshot is fully scored.
    run = await run_service.start_run(
        evaluator_id,
        version,
        split,
        created_job_ids,
        backlog.scoring_job_ids,
        actor=actor,
        queue_sessions=queue_sessions,
    )
    return jobs, in_flight, run
