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
"""Calibration root cause and evaluator version change routes."""

import uuid
from typing import Annotated

from fastapi import APIRouter, Depends, Path, Query, status

from kitaru.api_models.v1.base import Page
from kitaru.api_models.v1.calibration_root_cause import (
    CalibrationRootCauseAssignmentsResponse,
    CalibrationRootCauseAssignRequest,
    CalibrationRootCauseCreateRequest,
    CalibrationRootCauseListParams,
    CalibrationRootCauseResponse,
    CalibrationRootCauseUpdateRequest,
    EvaluatorVersionChangesResponse,
    EvaluatorVersionChangesUpdateRequest,
)
from kitaru.server.adapters.rest.dependencies import (
    authorize,
    get_calibration_root_cause_service,
)
from kitaru.server.adapters.rest.mapping.root_causes import (
    root_cause_assign_to_command,
    root_cause_list_params_to_filter,
    root_cause_to_response,
    root_cause_update_to_command,
    run_root_causes_to_response,
    version_changes_to_response,
    version_changes_update_to_commands,
)
from kitaru.server.adapters.rest.responses import error_responses
from kitaru.server.adapters.rest.route import KitaruAPIRoute, idempotent, read_only
from kitaru.server.adapters.rest.routers import plugins
from kitaru.server.application.models.auth import AuthContext
from kitaru.server.application.services.calibration_root_cause_service import (
    CalibrationRootCauseService,
)

router = APIRouter(route_class=KitaruAPIRoute)

Service = Annotated[
    CalibrationRootCauseService, Depends(get_calibration_root_cause_service)
]
Actor = Annotated[AuthContext, Depends(authorize)]
VersionNumber = Annotated[int, Path(ge=1, le=plugins.INT32_MAX)]


@router.post(
    "/{evaluator_id}/root-causes",
    status_code=status.HTTP_201_CREATED,
    responses=error_responses(404, 409),
)
@idempotent
async def create_root_cause(
    evaluator_id: uuid.UUID,
    body: CalibrationRootCauseCreateRequest,
    service: Service,
    actor: Actor,
) -> CalibrationRootCauseResponse:
    """Create a root cause of an evaluator's disagreements.

    Clients observe HTTP 201 on success, 404 when the evaluator does not
    exist, and 409 when the evaluator already has a root cause with the
    title.

    Args:
        evaluator_id: Id of the evaluator.
        body: Root cause create request.
        service: Calibration root cause service.
        actor: Caller context.

    Returns:
        Created root cause.
    """
    root_cause = await service.create_root_cause(
        evaluator_id, body.title, body.description, body.source, actor=actor
    )
    return root_cause_to_response(root_cause)


@router.get("/{evaluator_id}/root-causes", responses=error_responses(404))
@read_only
async def list_root_causes(
    evaluator_id: uuid.UUID,
    params: Annotated[CalibrationRootCauseListParams, Query()],
    service: Service,
    actor: Actor,
) -> Page[CalibrationRootCauseResponse]:
    """List the root causes of an evaluator, oldest first by default.

    Clients observe HTTP 200 on success and 404 when the evaluator does not
    exist.

    Args:
        evaluator_id: Id of the evaluator.
        params: Root cause list params.
        service: Calibration root cause service.
        actor: Caller context.

    Returns:
        Page of root causes.
    """
    items, next_cursor = await service.list_root_causes(
        root_cause_list_params_to_filter(evaluator_id, params), actor=actor
    )
    return Page(
        items=[root_cause_to_response(item) for item in items],
        next_cursor=next_cursor,
    )


@router.get(
    "/{evaluator_id}/root-causes/{root_cause_id}", responses=error_responses(404)
)
@read_only
async def get_root_cause(
    evaluator_id: uuid.UUID,
    root_cause_id: uuid.UUID,
    service: Service,
    actor: Actor,
) -> CalibrationRootCauseResponse:
    """Get a root cause of an evaluator.

    Clients observe HTTP 200 on success and 404 when the evaluator has no
    root cause with this id.

    Args:
        evaluator_id: Id of the evaluator.
        root_cause_id: Id of the root cause.
        service: Calibration root cause service.
        actor: Caller context.

    Returns:
        Root cause.
    """
    root_cause = await service.get_root_cause(evaluator_id, root_cause_id, actor=actor)
    return root_cause_to_response(root_cause)


@router.patch(
    "/{evaluator_id}/root-causes/{root_cause_id}",
    responses=error_responses(404, 409),
)
async def update_root_cause(
    evaluator_id: uuid.UUID,
    root_cause_id: uuid.UUID,
    body: CalibrationRootCauseUpdateRequest,
    service: Service,
    actor: Actor,
) -> CalibrationRootCauseResponse:
    """Rename a root cause or change its description.

    Clients observe HTTP 200 on success, 404 when the evaluator has no root
    cause with this id, and 409 when another root cause of the evaluator
    has the new title.

    Args:
        evaluator_id: Id of the evaluator.
        root_cause_id: Id of the root cause.
        body: Root cause update request.
        service: Calibration root cause service.
        actor: Caller context.

    Returns:
        Updated root cause.
    """
    root_cause = await service.update_root_cause(
        evaluator_id,
        root_cause_id,
        root_cause_update_to_command(body),
        actor=actor,
    )
    return root_cause_to_response(root_cause)


@router.delete(
    "/{evaluator_id}/root-causes/{root_cause_id}",
    status_code=status.HTTP_204_NO_CONTENT,
    responses=error_responses(404, 409),
)
async def delete_root_cause(
    evaluator_id: uuid.UUID,
    root_cause_id: uuid.UUID,
    service: Service,
    actor: Actor,
) -> None:
    """Delete a root cause with its assignments and draft change lines.

    Clients observe HTTP 204 on success, 404 when the evaluator has no root
    cause with this id, and 409 when a version that has already run names
    it in a change line.

    Args:
        evaluator_id: Id of the evaluator.
        root_cause_id: Id of the root cause.
        service: Calibration root cause service.
        actor: Caller context.
    """
    await service.delete_root_cause(evaluator_id, root_cause_id, actor=actor)


@router.get(
    "/{evaluator_id}/calibration-runs/{run_id}/root-causes",
    responses=error_responses(404),
)
@read_only
async def list_calibration_run_root_causes(
    evaluator_id: uuid.UUID,
    run_id: uuid.UUID,
    service: Service,
    actor: Actor,
) -> CalibrationRootCauseAssignmentsResponse:
    """List the root causes a calibration run's disagreements are assigned to.

    Clients observe HTTP 200 on success and 404 when the evaluator has no
    calibration run with this id.

    Args:
        evaluator_id: Id of the evaluator.
        run_id: Id of the calibration run.
        service: Calibration root cause service.
        actor: Caller context.

    Returns:
        Assignments of the run with the root causes they name.
    """
    result = await service.list_run_root_causes(evaluator_id, run_id, actor=actor)
    return run_root_causes_to_response(result)


@router.post(
    "/{evaluator_id}/calibration-runs/{run_id}/root-causes",
    responses=error_responses(404, 409),
)
async def assign_calibration_run_root_causes(
    evaluator_id: uuid.UUID,
    run_id: uuid.UUID,
    body: CalibrationRootCauseAssignRequest,
    service: Service,
    actor: Actor,
) -> CalibrationRootCauseAssignmentsResponse:
    """Assign disagreements of a calibration run to root causes in one batch.

    Each group names an existing root cause by id, or by title, which
    reuses the evaluator's root cause with that title or creates one. An
    expectation already assigned in the run moves to its new root cause.
    Every assigned expectation must be in the run's snapshot and disagree
    with the run's version there. The whole batch applies or none of it.
    Clients observe HTTP 200 on success, 404 when the evaluator has no
    calibration run or root cause with an id, 409 when an expectation is
    not a disagreement of the run, and 422 when the run scored the test
    set, an expectation is not in its snapshot, or appears twice.

    Args:
        evaluator_id: Id of the evaluator.
        run_id: Id of the calibration run.
        body: Root cause assign request.
        service: Calibration root cause service.
        actor: Caller context.

    Returns:
        Assignments of the run after the change.
    """
    result = await service.assign_root_causes(
        evaluator_id, run_id, root_cause_assign_to_command(body), actor=actor
    )
    return run_root_causes_to_response(result)


@router.get(
    "/{evaluator_id}/versions/{version}/changes", responses=error_responses(404)
)
@read_only
async def list_evaluator_version_changes(
    evaluator_id: uuid.UUID,
    version: VersionNumber,
    service: Service,
    actor: Actor,
) -> EvaluatorVersionChangesResponse:
    """List the one-line change a version made for each root cause.

    Clients observe HTTP 200 on success and 404 when the evaluator or the
    version does not exist.

    Args:
        evaluator_id: Id of the evaluator.
        version: Version number.
        service: Calibration root cause service.
        actor: Caller context.

    Returns:
        Change lines of the version.
    """
    result = await service.list_version_changes(evaluator_id, version, actor=actor)
    return version_changes_to_response(result)


@router.post(
    "/{evaluator_id}/versions/{version}/changes",
    responses=error_responses(404, 409),
)
async def update_evaluator_version_changes(
    evaluator_id: uuid.UUID,
    version: VersionNumber,
    body: EvaluatorVersionChangesUpdateRequest,
    service: Service,
    actor: Actor,
) -> EvaluatorVersionChangesResponse:
    """Set or clear a version's change line per root cause in one batch.

    Change lines can change only while the version is being written or is
    an unrun draft, and lock with its code once it runs. Clients observe
    HTTP 200 on success, 404 when the evaluator, the version, or a named
    root cause does not exist, and 409 when the version has already run or
    was decided on.

    Args:
        evaluator_id: Id of the evaluator.
        version: Version number.
        body: Version changes update request.
        service: Calibration root cause service.
        actor: Caller context.

    Returns:
        Change lines of the version after the change.
    """
    result = await service.update_version_changes(
        evaluator_id,
        version,
        version_changes_update_to_commands(body),
        actor=actor,
    )
    return version_changes_to_response(result)
