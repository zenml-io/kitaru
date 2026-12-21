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
"""Calibration auto run routes."""

import uuid
from typing import Annotated

from fastapi import APIRouter, Depends, Query, status
from sqlalchemy.ext.asyncio import AsyncSession

from kitaru.api_models.v1.base import Page
from kitaru.api_models.v1.calibration_auto_run import (
    DEFAULT_MAX_ROUNDS,
    INT32_MAX,
    MAX_ROUNDS_LIMIT,
    CalibrationAutoRunCreateRequest,
    CalibrationAutoRunListParams,
    CalibrationAutoRunNextRequest,
    CalibrationAutoRunPreflightResponse,
    CalibrationAutoRunResponse,
    CalibrationAutoRunStepResponse,
)
from kitaru.api_models.v1.evaluator_expectation import (
    EvaluatorCalibrationCreateRequest,
    ExpectationSplit,
)
from kitaru.server.adapters.rest.calibration_jobs import calibrate_version
from kitaru.server.adapters.rest.dependencies import (
    authorize,
    get_calibration_auto_run_service,
    get_calibration_run_service,
    get_evaluator_expectation_service,
    get_job_service,
    get_session,
)
from kitaru.server.adapters.rest.mapping.calibration_auto_runs import (
    calibration_auto_run_create_to_command,
    calibration_auto_run_list_params_to_filter,
    calibration_auto_run_preflight_to_response,
    calibration_auto_run_step_to_response,
    calibration_auto_run_to_response,
)
from kitaru.server.adapters.rest.responses import error_responses
from kitaru.server.adapters.rest.route import KitaruAPIRoute, idempotent, read_only
from kitaru.server.application.models.auth import AuthContext
from kitaru.server.application.services.calibration_auto_run_service import (
    CalibrationAutoRunService,
)
from kitaru.server.application.services.calibration_run_service import (
    CalibrationRunService,
)
from kitaru.server.application.services.evaluator_expectation_service import (
    EvaluatorExpectationService,
)
from kitaru.server.application.services.job_service import JobService
from kitaru.server.domain.base import DomainError
from kitaru.server.domain.calibration_auto_run import CalibrationAutoRun

router = APIRouter(route_class=KitaruAPIRoute)

AutoRunService = Annotated[
    CalibrationAutoRunService, Depends(get_calibration_auto_run_service)
]
ExpectationService = Annotated[
    EvaluatorExpectationService, Depends(get_evaluator_expectation_service)
]
JobServiceDependency = Annotated[JobService, Depends(get_job_service)]
RunService = Annotated[CalibrationRunService, Depends(get_calibration_run_service)]
Actor = Annotated[AuthContext, Depends(authorize)]
DatabaseSession = Annotated[AsyncSession, Depends(get_session)]


async def _start_test_run(
    auto_run: CalibrationAutoRun,
    session: AsyncSession,
    service: CalibrationAutoRunService,
    expectation_service: EvaluatorExpectationService,
    job_service: JobService,
    run_service: CalibrationRunService,
    actor: AuthContext,
) -> None:
    """Score a stopped auto run's best version on the test set once.

    Args:
        auto_run: Auto run after the step that may have stopped it.
        session: Request-scoped database session.
        service: Calibration auto run service.
        expectation_service: Evaluator expectation service.
        job_service: Job service.
        run_service: Calibration run service.
        actor: Caller context.
    """
    if not auto_run.needs_test_run():
        return
    # Commit the stop on its own, so a test calibration that can never start,
    # for example on a deleted connection, does not roll it back and leave
    # the run active forever.
    await session.commit()
    # The server scores the test set itself, so agents never start a test
    # calibration. The lock makes a concurrent step wait and then find the
    # test run linked or the error recorded.
    locked = await service.lock_for_test_run(
        auto_run.evaluator_id, auto_run.id, actor=actor
    )
    if locked is None:
        return
    try:
        _, _, test_run = await calibrate_version(
            locked.evaluator_id,
            locked.best_version,
            EvaluatorCalibrationCreateRequest(
                split=ExpectationSplit.TEST, connection_id=locked.connection_id
            ),
            expectation_service,
            job_service,
            run_service,
            actor,
        )
        await service.update_test_run_id(
            locked.evaluator_id, locked.id, test_run.id, actor=actor
        )
    except DomainError as error:
        await session.rollback()
        await service.record_test_error(
            locked.evaluator_id, locked.id, str(error), actor=actor
        )


async def _advance(
    evaluator_id: uuid.UUID,
    auto_run_id: uuid.UUID,
    version: int | None,
    session: AsyncSession,
    service: CalibrationAutoRunService,
    expectation_service: EvaluatorExpectationService,
    job_service: JobService,
    run_service: CalibrationRunService,
    actor: AuthContext,
) -> CalibrationAutoRunStepResponse:
    """Take one step of an auto run and start its test scoring once it stops.

    Args:
        evaluator_id: Id of the evaluator.
        auto_run_id: Id of the auto run.
        version: Version written this round, None asks for the current
            instruction.
        session: Request-scoped database session.
        service: Calibration auto run service.
        expectation_service: Evaluator expectation service.
        job_service: Job service.
        run_service: Calibration run service.
        actor: Caller context.

    Returns:
        Instruction and the auto run after the step.
    """
    auto_run, decision = await service.advance(
        evaluator_id, auto_run_id, version, actor=actor
    )
    await _start_test_run(
        auto_run,
        session,
        service,
        expectation_service,
        job_service,
        run_service,
        actor,
    )
    report = await service.get_report(evaluator_id, auto_run_id, actor=actor)
    return calibration_auto_run_step_to_response(decision, report)


@router.get(
    "/{evaluator_id}/calibration-auto-runs/preflight", responses=error_responses(404)
)
@read_only
async def preflight_calibration_auto_run(
    evaluator_id: uuid.UUID,
    service: AutoRunService,
    actor: Actor,
    version: Annotated[
        int | None,
        Query(
            ge=1,
            le=INT32_MAX,
            description="Version to start from, an omitted value starts from "
            "the current version.",
        ),
    ] = None,
    max_rounds: Annotated[
        int,
        Query(ge=1, le=MAX_ROUNDS_LIMIT, description="Most rounds to estimate."),
    ] = DEFAULT_MAX_ROUNDS,
) -> CalibrationAutoRunPreflightResponse:
    """Check whether an auto run may start and estimate its scorings.

    The checks need finished train and validation runs of the start
    version, at least 20 confirmed validation labels, at least 3 train
    disagreements on the start version, confirmed test labels, and no
    running or paused auto run of the evaluator. The estimate counts session
    scorings: every round scores the train and validation labels, and the
    best version scores the test labels once. Clients observe HTTP 200
    on success, failed checks included, and 404 when the evaluator or the
    version does not exist.

    Args:
        evaluator_id: Id of the evaluator.
        service: Calibration auto run service.
        actor: Caller context.
        version: Start version number, None starts from the current one.
        max_rounds: Most rounds the run may take.

    Returns:
        Start checks and cost estimate.
    """
    preflight = await service.preflight(evaluator_id, version, max_rounds, actor=actor)
    return calibration_auto_run_preflight_to_response(evaluator_id, preflight)


@router.post(
    "/{evaluator_id}/calibration-auto-runs",
    status_code=status.HTTP_201_CREATED,
    responses=error_responses(404, 409),
)
@idempotent
async def start_calibration_auto_run(
    evaluator_id: uuid.UUID,
    body: CalibrationAutoRunCreateRequest,
    service: AutoRunService,
    actor: Actor,
) -> CalibrationAutoRunResponse:
    """Start an auto run that writes and tests new versions hands-free.

    The start version becomes round 0, the baseline new versions are judged
    against on validation. The run never accepts a version on its own:
    once it ends, a person accepts the best version or keeps the current
    one, and an agent does so only when asked.
    Clients observe HTTP 201 on success, 404 when the evaluator, the
    version, or the connection does not exist, and 409 when a start check
    fails or the evaluator already has a running or paused auto run.

    Args:
        evaluator_id: Id of the evaluator.
        body: Auto run create request.
        service: Calibration auto run service.
        actor: Caller context.

    Returns:
        Started auto run.
    """
    auto_run = await service.start(
        evaluator_id, calibration_auto_run_create_to_command(body), actor=actor
    )
    report = await service.get_report(evaluator_id, auto_run.id, actor=actor)
    return calibration_auto_run_to_response(report)


@router.get("/{evaluator_id}/calibration-auto-runs", responses=error_responses(404))
@read_only
async def list_calibration_auto_runs(
    evaluator_id: uuid.UUID,
    params: Annotated[CalibrationAutoRunListParams, Query()],
    service: AutoRunService,
    actor: Actor,
) -> Page[CalibrationAutoRunResponse]:
    """List the auto runs of an evaluator, newest first by default.

    Clients observe HTTP 200 on success and 404 when the evaluator does not
    exist.

    Args:
        evaluator_id: Id of the evaluator.
        params: Auto run list params.
        service: Calibration auto run service.
        actor: Caller context.

    Returns:
        Page of auto runs.
    """
    reports, next_cursor = await service.list_reports(
        calibration_auto_run_list_params_to_filter(evaluator_id, params), actor=actor
    )
    return Page(
        items=[calibration_auto_run_to_response(report) for report in reports],
        next_cursor=next_cursor,
    )


@router.get(
    "/{evaluator_id}/calibration-auto-runs/{auto_run_id}",
    responses=error_responses(404),
)
@read_only
async def get_calibration_auto_run(
    evaluator_id: uuid.UUID,
    auto_run_id: uuid.UUID,
    service: AutoRunService,
    actor: Actor,
) -> CalibrationAutoRunResponse:
    """Get an auto run with its rounds, round in progress, and test result.

    Clients observe HTTP 200 on success and 404 when the evaluator has no
    auto run with this id.

    Args:
        evaluator_id: Id of the evaluator.
        auto_run_id: Id of the auto run.
        service: Calibration auto run service.
        actor: Caller context.

    Returns:
        Auto run.
    """
    report = await service.get_report(evaluator_id, auto_run_id, actor=actor)
    return calibration_auto_run_to_response(report)


@router.post(
    "/{evaluator_id}/calibration-auto-runs/{auto_run_id}/next",
    responses=error_responses(404),
)
async def next_calibration_auto_run_step(
    evaluator_id: uuid.UUID,
    auto_run_id: uuid.UUID,
    service: AutoRunService,
    expectation_service: ExpectationService,
    job_service: JobServiceDependency,
    run_service: RunService,
    session: DatabaseSession,
    actor: Actor,
    body: CalibrationAutoRunNextRequest | None = None,
) -> CalibrationAutoRunStepResponse:
    """Report a round's version and get the next instruction.

    The agent calls this after the version it wrote this round completed
    its train and validation calibration runs. The version must be drafted
    from a version the run tested and be newer than all of them. Until both
    runs completed, the action is wait, naming whether they are missing,
    running, or failed. Then the stop rules run: target reached on
    validation, two rounds without a surely higher validation agreement
    than the best, fewer than 3 train disagreements left, or the round budget spent.
    A paused run answers stop. Otherwise the action is continue, with the
    round to write and the best version to draft it from. When a stop rule
    fires, the server starts scoring the best version on the test set
    itself. Repeating a call, or calling without a version, returns the
    same instruction. Clients observe HTTP 200 on success, 404 when the
    evaluator has no auto run with this id or the version does not exist,
    and 422 when the version does not belong to the run.

    Args:
        evaluator_id: Id of the evaluator.
        auto_run_id: Id of the auto run.
        service: Calibration auto run service.
        expectation_service: Evaluator expectation service.
        job_service: Job service.
        run_service: Calibration run service.
        session: Request-scoped database session.
        actor: Caller context.
        body: Auto run next request, None asks for the current instruction.

    Returns:
        Instruction and the auto run after the step.
    """
    return await _advance(
        evaluator_id,
        auto_run_id,
        body.version if body is not None else None,
        session,
        service,
        expectation_service,
        job_service,
        run_service,
        actor,
    )


@router.post(
    "/{evaluator_id}/calibration-auto-runs/{auto_run_id}/pause",
    responses=error_responses(404, 409),
)
async def pause_calibration_auto_run(
    evaluator_id: uuid.UUID,
    auto_run_id: uuid.UUID,
    service: AutoRunService,
    actor: Actor,
) -> CalibrationAutoRunResponse:
    """Pause an auto run; the agent's next step answers stop.

    Clients observe HTTP 200 on success, also for a paused run, 404 when
    the evaluator has no auto run with this id, and 409 when it stopped.

    Args:
        evaluator_id: Id of the evaluator.
        auto_run_id: Id of the auto run.
        service: Calibration auto run service.
        actor: Caller context.

    Returns:
        Paused auto run.
    """
    await service.pause(evaluator_id, auto_run_id, actor=actor)
    report = await service.get_report(evaluator_id, auto_run_id, actor=actor)
    return calibration_auto_run_to_response(report)


@router.post(
    "/{evaluator_id}/calibration-auto-runs/{auto_run_id}/resume",
    responses=error_responses(404, 409),
)
async def resume_calibration_auto_run(
    evaluator_id: uuid.UUID,
    auto_run_id: uuid.UUID,
    service: AutoRunService,
    expectation_service: ExpectationService,
    job_service: JobServiceDependency,
    run_service: RunService,
    session: DatabaseSession,
    actor: Actor,
) -> CalibrationAutoRunStepResponse:
    """Resume a paused auto run and return the instruction to continue it.

    Any agent session can continue from the response: it names the round
    to write, the version to draft from, and a version already drafted for
    the round to finish instead. Clients observe HTTP 200 on success, also
    for a running run, 404 when the evaluator has no auto run with this id,
    and 409 when it stopped.

    Args:
        evaluator_id: Id of the evaluator.
        auto_run_id: Id of the auto run.
        service: Calibration auto run service.
        expectation_service: Evaluator expectation service.
        job_service: Job service.
        run_service: Calibration run service.
        session: Request-scoped database session.
        actor: Caller context.

    Returns:
        Instruction and the resumed auto run.
    """
    await service.resume(evaluator_id, auto_run_id, actor=actor)
    return await _advance(
        evaluator_id,
        auto_run_id,
        None,
        session,
        service,
        expectation_service,
        job_service,
        run_service,
        actor,
    )


@router.post(
    "/{evaluator_id}/calibration-auto-runs/{auto_run_id}/finish",
    responses=error_responses(404, 409),
)
async def finish_calibration_auto_run(
    evaluator_id: uuid.UUID,
    auto_run_id: uuid.UUID,
    service: AutoRunService,
    expectation_service: ExpectationService,
    job_service: JobServiceDependency,
    run_service: RunService,
    session: DatabaseSession,
    actor: Actor,
) -> CalibrationAutoRunResponse:
    """Finish a running or paused auto run with its best version so far.

    The run stops with stop reason finished_by_user, the round in progress
    is dropped, and the server starts scoring the best version on the test
    set, as when a stop rule fires. The run never accepts a version on its
    own.
    Finishing a run a person already finished returns it unchanged.
    Clients observe HTTP 200 on success, 404 when the evaluator has no auto
    run with this id, and 409 when a stop rule stopped it.

    Args:
        evaluator_id: Id of the evaluator.
        auto_run_id: Id of the auto run.
        service: Calibration auto run service.
        expectation_service: Evaluator expectation service.
        job_service: Job service.
        run_service: Calibration run service.
        session: Request-scoped database session.
        actor: Caller context.

    Returns:
        Finished auto run.
    """
    auto_run = await service.finish(evaluator_id, auto_run_id, actor=actor)
    await _start_test_run(
        auto_run,
        session,
        service,
        expectation_service,
        job_service,
        run_service,
        actor,
    )
    report = await service.get_report(evaluator_id, auto_run_id, actor=actor)
    return calibration_auto_run_to_response(report)
