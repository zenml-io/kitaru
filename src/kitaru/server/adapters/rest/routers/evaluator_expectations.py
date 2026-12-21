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
"""Evaluator expectation routes."""

import uuid
from typing import Annotated

from fastapi import APIRouter, Depends, Path, Query, status

from kitaru.api_models.v1.base import Page
from kitaru.api_models.v1.evaluation import EvaluationName
from kitaru.api_models.v1.evaluator_expectation import (
    EvaluatorCalibrationCreateRequest,
    EvaluatorCalibrationResponse,
    EvaluatorCalibrationRunResponse,
    EvaluatorExpectationConfirmRequest,
    EvaluatorExpectationCreateRequest,
    EvaluatorExpectationListParams,
    EvaluatorExpectationResponse,
    EvaluatorExpectationUpdateRequest,
    ExpectationSplit,
)
from kitaru.server.adapters.rest.dependencies import (
    authorize,
    get_calibration_run_service,
    get_evaluator_expectation_service,
    get_job_service,
)
from kitaru.server.adapters.rest.mapping.calibration_runs import (
    calibration_run_to_response,
)
from kitaru.server.adapters.rest.mapping.evaluator_expectations import (
    evaluator_calibration_create_to_command,
    evaluator_calibration_to_response,
    evaluator_expectation_create_to_command,
    evaluator_expectation_list_params_to_filter,
    evaluator_expectation_to_response,
    evaluator_expectation_update_to_command,
)
from kitaru.server.adapters.rest.mapping.jobs import job_to_response
from kitaru.server.adapters.rest.responses import error_responses
from kitaru.server.adapters.rest.route import KitaruAPIRoute, idempotent, read_only
from kitaru.server.adapters.rest.routers import plugins
from kitaru.server.application.models.auth import AuthContext
from kitaru.server.application.services.calibration_run_service import (
    CalibrationRunService,
)
from kitaru.server.application.services.evaluator_expectation_service import (
    EvaluatorExpectationService,
)
from kitaru.server.application.services.job_service import JobService

router = APIRouter(route_class=KitaruAPIRoute)


@router.post(
    "/{evaluator_id}/expectations",
    status_code=status.HTTP_201_CREATED,
    responses=error_responses(400, 404, 409),
)
@idempotent
async def create_evaluator_expectation(
    evaluator_id: uuid.UUID,
    body: EvaluatorExpectationCreateRequest,
    service: Annotated[
        EvaluatorExpectationService, Depends(get_evaluator_expectation_service)
    ],
    actor: Annotated[AuthContext, Depends(authorize)],
) -> EvaluatorExpectationResponse:
    """Create an expectation of an evaluator for a session.

    Clients observe HTTP 201 on success, 404 when the evaluator or the
    session does not exist, 409 when the session is in progress or the
    evaluator already has an expectation for the session and name, and 422
    when the evaluator is scoped to a different agent than the session's or
    the body names a set other than the one the session's expectations of
    the evaluator belong to.

    Args:
        evaluator_id: Id of the evaluator.
        body: Evaluator expectation create request.
        service: Evaluator expectation service.
        actor: Caller context.

    Returns:
        Created evaluator expectation.
    """
    command = evaluator_expectation_create_to_command(body)
    expectation = await service.create_expectation(evaluator_id, command, actor=actor)
    return evaluator_expectation_to_response(expectation)


@router.get("/{evaluator_id}/expectations", responses=error_responses(404))
async def list_evaluator_expectations(
    evaluator_id: uuid.UUID,
    service: Annotated[
        EvaluatorExpectationService, Depends(get_evaluator_expectation_service)
    ],
    actor: Annotated[AuthContext, Depends(authorize)],
    params: Annotated[EvaluatorExpectationListParams, Query()],
) -> Page[EvaluatorExpectationResponse]:
    """List the expectations of an evaluator.

    Clients observe HTTP 200 on success, 404 when no evaluator has this id,
    and 422 on invalid pagination parameters.

    Args:
        evaluator_id: Id of the evaluator.
        service: Evaluator expectation service.
        actor: Caller context.
        params: Evaluator expectation list params.

    Returns:
        Page of evaluator expectations.
    """
    expectation_filter = evaluator_expectation_list_params_to_filter(
        evaluator_id, params
    )
    items, next_cursor = await service.list_expectations(
        expectation_filter, actor=actor
    )
    return Page[EvaluatorExpectationResponse](
        items=[evaluator_expectation_to_response(item) for item in items],
        next_cursor=next_cursor,
    )


@router.post(
    "/{evaluator_id}/expectations/confirm", responses=error_responses(404, 409)
)
@idempotent
async def confirm_evaluator_expectations(
    evaluator_id: uuid.UUID,
    body: EvaluatorExpectationConfirmRequest,
    service: Annotated[
        EvaluatorExpectationService, Depends(get_evaluator_expectation_service)
    ],
    actor: Annotated[AuthContext, Depends(authorize)],
) -> list[EvaluatorExpectationResponse]:
    """Confirm expectations of an evaluator.

    Clients observe HTTP 200 on success, 404 when the evaluator has no
    expectation with one of the ids, and 409 when one of them is a hidden
    proposal on the test set; none is confirmed on an error.

    Args:
        evaluator_id: Id of the evaluator.
        body: Evaluator expectation confirm request.
        service: Evaluator expectation service.
        actor: Caller context.

    Returns:
        Confirmed evaluator expectations in request order.
    """
    expectations = await service.confirm_expectations(
        evaluator_id, body.expectation_ids, actor=actor
    )
    return [evaluator_expectation_to_response(item) for item in expectations]


@router.patch(
    "/{evaluator_id}/expectations/{expectation_id}",
    responses=error_responses(404, 409),
)
async def update_evaluator_expectation(
    evaluator_id: uuid.UUID,
    expectation_id: uuid.UUID,
    body: EvaluatorExpectationUpdateRequest,
    service: Annotated[
        EvaluatorExpectationService, Depends(get_evaluator_expectation_service)
    ],
    actor: Annotated[AuthContext, Depends(authorize)],
) -> EvaluatorExpectationResponse:
    """Update an expectation of an evaluator.

    Clients observe HTTP 200 on success, 404 when the evaluator has no
    expectation with this id, 409 when it is a hidden proposal on the test
    set and the body carries none of score, value, and passed, and 422 when
    the resulting expected result is incomplete. A body carrying an expected
    result replaces a hidden proposal's expected result and note as a whole,
    confirms it, and sets its source to human.

    Args:
        evaluator_id: Id of the evaluator.
        expectation_id: Id of the evaluator expectation.
        body: Evaluator expectation update request.
        service: Evaluator expectation service.
        actor: Caller context.

    Returns:
        Updated evaluator expectation.
    """
    command = evaluator_expectation_update_to_command(body)
    expectation = await service.update_expectation(
        evaluator_id, expectation_id, command, actor=actor
    )
    return evaluator_expectation_to_response(expectation)


@router.delete(
    "/{evaluator_id}/expectations/{expectation_id}",
    status_code=status.HTTP_204_NO_CONTENT,
    responses=error_responses(404),
)
async def delete_evaluator_expectation(
    evaluator_id: uuid.UUID,
    expectation_id: uuid.UUID,
    service: Annotated[
        EvaluatorExpectationService, Depends(get_evaluator_expectation_service)
    ],
    actor: Annotated[AuthContext, Depends(authorize)],
) -> None:
    """Delete an expectation of an evaluator.

    Clients observe HTTP 204 on success and 404 when the evaluator has no
    expectation with this id.

    Args:
        evaluator_id: Id of the evaluator.
        expectation_id: Id of the evaluator expectation.
        service: Evaluator expectation service.
        actor: Caller context.
    """
    await service.delete_expectation(evaluator_id, expectation_id, actor=actor)


@router.post(
    "/{evaluator_id}/versions/{version}/calibrate",
    status_code=status.HTTP_201_CREATED,
    responses=error_responses(400, 404, 409),
)
@idempotent
async def calibrate_evaluator_version(
    evaluator_id: uuid.UUID,
    version: Annotated[int, Path(ge=1, le=plugins.INT32_MAX)],
    service: Annotated[
        EvaluatorExpectationService, Depends(get_evaluator_expectation_service)
    ],
    job_service: Annotated[JobService, Depends(get_job_service)],
    run_service: Annotated[CalibrationRunService, Depends(get_calibration_run_service)],
    actor: Annotated[AuthContext, Depends(authorize)],
    body: EvaluatorCalibrationCreateRequest | None = None,
) -> EvaluatorCalibrationRunResponse:
    """Score the expected sessions an evaluator version has not scored.

    Sessions holding a confirmed expectation of the evaluator in the
    request's set, no evaluation of the version, and no scoring of the
    version still queued or running are scored, as one job per agent and
    per batch of at most the evaluation pair cap. Only evaluations and
    scoring without params count. The response also lists the earlier jobs
    still scoring sessions of the set, which this run skips, and the
    calibration run, which copies the set's confirmed expectations so its
    results can be read later against the labels it scored. A call that
    creates no jobs, waits on no job outside the newest run of the version
    on the set, and would copy the same labels as that run returns that run
    instead of recording an identical one. A draft version
    becomes tested, which locks its code. Clients observe HTTP 201
    on success, with no created jobs when every expected session is scored
    or being scored, 404 when the evaluator, the version, or the connection
    does not exist, 409 when the version is still being written, and 422
    when the body carries params.

    Args:
        evaluator_id: Id of the evaluator.
        version: Version number.
        service: Evaluator expectation service.
        job_service: Job service.
        run_service: Calibration run service.
        actor: Caller context.
        body: Evaluator calibration create request, None scores the
            train set on the provider's default connection.

    Returns:
        Created jobs, per agent and batch, the jobs still in flight, and
        the calibration run.
    """
    split = body.split if body is not None else ExpectationSplit.TRAIN
    backlog = await service.get_calibration_backlog(
        evaluator_id, version, split, actor=actor
    )
    limit = job_service.evaluation_pair_limit
    jobs = [
        await job_service.create_evaluations(
            evaluator_calibration_create_to_command(
                backlog.evaluator_name,
                version,
                session_ids[start : start + limit],
                body,
            ),
            actor=actor,
        )
        for session_ids in backlog.unscored_session_ids.values()
        for start in range(0, len(session_ids), limit)
    ]
    in_flight = await job_service.get_jobs(backlog.scoring_job_ids, actor=actor)
    # Created while the calibration lock is held, so a concurrent call sees
    # this run as the newest one and the snapshot matches the backlog read.
    run = await run_service.start_run(
        evaluator_id,
        version,
        split,
        [job.id for job in jobs],
        backlog.scoring_job_ids,
        actor=actor,
    )
    return EvaluatorCalibrationRunResponse(
        jobs=[job_to_response(job) for job in jobs],
        in_flight_jobs=[job_to_response(job) for job in in_flight],
        run=calibration_run_to_response(run),
    )


@router.get(
    "/{evaluator_id}/versions/{version}/calibration",
    responses=error_responses(404),
)
@read_only
async def get_evaluator_version_calibration(
    evaluator_id: uuid.UUID,
    version: Annotated[int, Path(ge=1, le=plugins.INT32_MAX)],
    service: Annotated[
        EvaluatorExpectationService, Depends(get_evaluator_expectation_service)
    ],
    actor: Annotated[AuthContext, Depends(authorize)],
    name: Annotated[
        EvaluationName | None,
        Query(description="Evaluation name, an omitted value covers every name."),
    ] = None,
    split: Annotated[
        ExpectationSplit | None,
        Query(description="Set to cover, an omitted value covers every set."),
    ] = None,
    compare_to: Annotated[
        int | None,
        Query(
            ge=1,
            le=plugins.INT32_MAX,
            description=(
                "Second version number to compare alongside, an omitted value "
                "resolves to the newest earlier version that scored an "
                "expectation."
            ),
        ),
    ] = None,
) -> EvaluatorCalibrationResponse:
    """Compare an evaluator version's evaluations with its expectations.

    Every confirmed expectation of the evaluator is paired with the
    version's newest evaluation of the same session and name. Rows cover the
    requested set or every set, ordered regressions first, then other
    mismatches, incomparable, unscored, and matching ones, and capped at
    1000. Summaries cover every confirmed expectation of the requested set,
    or of each set when none is requested, for the version and for every
    version of the evaluator. Clients observe
    HTTP 200 on success and 404 when the evaluator or one of the versions
    does not exist.

    Args:
        evaluator_id: Id of the evaluator.
        version: Version number.
        service: Evaluator expectation service.
        actor: Caller context.
        name: Evaluation name, None covers every name.
        split: Set to list rows of, None covers every set.
        compare_to: Second version number to compare alongside, None
            resolves to the newest earlier version that scored an
            expectation in any set.

    Returns:
        Evaluator calibration.
    """
    calibration = await service.get_calibration(
        evaluator_id, version, name, split, compare_to, actor=actor
    )
    return evaluator_calibration_to_response(calibration, only_requested_split=True)
