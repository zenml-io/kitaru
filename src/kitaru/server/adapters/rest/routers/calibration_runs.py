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
"""Calibration run routes."""

import uuid
from typing import Annotated

from fastapi import APIRouter, Depends, Query

from kitaru.api_models.v1.base import Page
from kitaru.api_models.v1.evaluation import EvaluationName
from kitaru.api_models.v1.evaluator_expectation import (
    CalibrationLabelChangesResponse,
    CalibrationRunListParams,
    CalibrationRunResponse,
    EvaluatorCalibrationResponse,
)
from kitaru.server.adapters.rest.dependencies import (
    authorize,
    get_calibration_run_service,
)
from kitaru.server.adapters.rest.mapping.calibration_runs import (
    calibration_label_changes_to_response,
    calibration_run_list_params_to_filter,
    calibration_run_to_response,
)
from kitaru.server.adapters.rest.mapping.evaluator_expectations import (
    evaluator_calibration_to_response,
)
from kitaru.server.adapters.rest.responses import error_responses
from kitaru.server.adapters.rest.route import KitaruAPIRoute, read_only
from kitaru.server.application.models.auth import AuthContext
from kitaru.server.application.services.calibration_run_service import (
    CalibrationRunService,
)

router = APIRouter(route_class=KitaruAPIRoute)


@router.get("/{evaluator_id}/calibration-runs", responses=error_responses(404))
@read_only
async def list_calibration_runs(
    evaluator_id: uuid.UUID,
    params: Annotated[CalibrationRunListParams, Query()],
    service: Annotated[CalibrationRunService, Depends(get_calibration_run_service)],
    actor: Annotated[AuthContext, Depends(authorize)],
) -> Page[CalibrationRunResponse]:
    """List the calibration runs of an evaluator, newest first by default.

    Clients observe HTTP 200 on success and 404 when the evaluator does not
    exist.

    Args:
        evaluator_id: Id of the evaluator.
        params: Calibration run list params.
        service: Calibration run service.
        actor: Caller context.

    Returns:
        Page of calibration runs.
    """
    runs, next_cursor = await service.list_runs(
        calibration_run_list_params_to_filter(evaluator_id, params), actor=actor
    )
    return Page(
        items=[
            calibration_run_to_response(
                run, labels_current=await service.has_current_labels(run)
            )
            for run in runs
        ],
        next_cursor=next_cursor,
    )


@router.get("/{evaluator_id}/calibration-runs/{run_id}", responses=error_responses(404))
@read_only
async def get_calibration_run(
    evaluator_id: uuid.UUID,
    run_id: uuid.UUID,
    service: Annotated[CalibrationRunService, Depends(get_calibration_run_service)],
    actor: Annotated[AuthContext, Depends(authorize)],
) -> CalibrationRunResponse:
    """Get a calibration run of an evaluator.

    Clients observe HTTP 200 on success and 404 when the evaluator has no
    calibration run with this id.

    Args:
        evaluator_id: Id of the evaluator.
        run_id: Id of the calibration run.
        service: Calibration run service.
        actor: Caller context.

    Returns:
        Calibration run.
    """
    run = await service.get_run(evaluator_id, run_id, actor=actor)
    return calibration_run_to_response(run)


@router.get(
    "/{evaluator_id}/calibration-runs/{run_id}/calibration",
    responses=error_responses(404),
)
@read_only
async def get_calibration_run_calibration(
    evaluator_id: uuid.UUID,
    run_id: uuid.UUID,
    service: Annotated[CalibrationRunService, Depends(get_calibration_run_service)],
    actor: Annotated[AuthContext, Depends(authorize)],
    name: Annotated[
        EvaluationName | None,
        Query(description="Evaluation name, an omitted value covers every name."),
    ] = None,
) -> EvaluatorCalibrationResponse:
    """Compare a run's version with the expected results the run copied.

    Every expectation the run copied at its start is paired with the
    version's newest evaluation of the same session and name, and with the
    compared version's, so labels edited after the run started leave the
    result unchanged. The version's evaluations count up to the time the
    run finished and the compared version's up to the time it started.
    Once every job of the run ended, its status and finish time are stored,
    so later scoring and deleting its jobs leave the result unchanged.
    Deleting a session removes its rows and evaluations from the result.
    Rows cover the run's set, ordered regressions first, then other
    mismatches, incomparable, unscored, and matching ones, and capped at
    1000. Versions list the run's version and its compared version only.
    Clients observe HTTP 200 on success and 404 when the evaluator has no
    calibration run with this id.

    Args:
        evaluator_id: Id of the evaluator.
        run_id: Id of the calibration run.
        service: Calibration run service.
        actor: Caller context.
        name: Evaluation name, None covers every name.

    Returns:
        Evaluator calibration against the run's snapshot.
    """
    calibration = await service.get_run_calibration(
        evaluator_id, run_id, name, actor=actor
    )
    return evaluator_calibration_to_response(calibration, only_requested_split=True)


@router.get(
    "/{evaluator_id}/calibration-runs/{run_id}/label-changes",
    responses=error_responses(404),
)
@read_only
async def list_calibration_run_label_changes(
    evaluator_id: uuid.UUID,
    run_id: uuid.UUID,
    service: Annotated[CalibrationRunService, Depends(get_calibration_run_service)],
    actor: Annotated[AuthContext, Depends(authorize)],
) -> CalibrationLabelChangesResponse:
    """List how a run's expected results differ from the previous run's.

    The previous run is the evaluator's run on the same set just before
    this one, of any version. Expected results only one run copied are
    added or removed, and ones whose score, label, verdict, or tolerance
    differ are changed. Clients observe HTTP 200 on success, with no
    changes for the first run, and 404 when the evaluator has no
    calibration run with this id.

    Args:
        evaluator_id: Id of the evaluator.
        run_id: Id of the calibration run.
        service: Calibration run service.
        actor: Caller context.

    Returns:
        Label changes in expectation id order.
    """
    run, changes = await service.list_label_changes(evaluator_id, run_id, actor=actor)
    return calibration_label_changes_to_response(run, changes)
