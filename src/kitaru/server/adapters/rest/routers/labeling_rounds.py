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
"""Calibration labeling round routes."""

import uuid
from typing import Annotated

from fastapi import APIRouter, Depends, Query, status

from kitaru.api_models.v1.base import Page
from kitaru.api_models.v1.calibration_labeling_round import (
    CalibrationLabelingRoundCreateRequest,
    CalibrationLabelingRoundListParams,
    CalibrationLabelingRoundResponse,
)
from kitaru.server.adapters.rest.dependencies import (
    authorize,
    get_calibration_labeling_round_service,
)
from kitaru.server.adapters.rest.mapping.labeling_rounds import (
    labeling_round_list_params_to_filter,
    labeling_round_to_response,
)
from kitaru.server.adapters.rest.responses import error_responses
from kitaru.server.adapters.rest.route import KitaruAPIRoute, idempotent, read_only
from kitaru.server.application.models.auth import AuthContext
from kitaru.server.application.models.calibration_labeling_round import (
    CalibrationLabelingRoundCreate,
)
from kitaru.server.application.services.calibration_labeling_round_service import (
    CalibrationLabelingRoundService,
)

router = APIRouter(route_class=KitaruAPIRoute)

RoundService = Annotated[
    CalibrationLabelingRoundService, Depends(get_calibration_labeling_round_service)
]
Actor = Annotated[AuthContext, Depends(authorize)]


@router.post(
    "/{evaluator_id}/labeling-rounds",
    status_code=status.HTTP_201_CREATED,
    responses=error_responses(404, 409),
)
@idempotent
async def start_labeling_round(
    evaluator_id: uuid.UUID,
    body: CalibrationLabelingRoundCreateRequest,
    service: RoundService,
    actor: Actor,
) -> CalibrationLabelingRoundResponse:
    """Start a round in which an agent proposes expected results.

    The agent names how many sessions it plans to propose labels for, reads
    the round between proposals, and stops once should_stop is true.
    Progress counts the evaluator's expectations created while the round
    runs. Clients observe HTTP 201 on success, 404 when the evaluator does
    not exist, and 409 when the evaluator already has a running round or its
    agent has fewer than 20 finished sessions.

    Args:
        evaluator_id: Id of the evaluator.
        body: Labeling round create request.
        service: Calibration labeling round service.
        actor: Caller context.

    Returns:
        Started labeling round.
    """
    report = await service.start(
        evaluator_id, CalibrationLabelingRoundCreate(target=body.target), actor=actor
    )
    return labeling_round_to_response(report)


@router.get("/{evaluator_id}/labeling-rounds", responses=error_responses(404))
@read_only
async def list_labeling_rounds(
    evaluator_id: uuid.UUID,
    params: Annotated[CalibrationLabelingRoundListParams, Query()],
    service: RoundService,
    actor: Actor,
) -> Page[CalibrationLabelingRoundResponse]:
    """List the labeling rounds of an evaluator, newest first by default.

    The first item of a page of size 1 is the newest round; it is the
    active one when its status is running. Clients observe HTTP 200 on
    success and 404 when the evaluator does not exist.

    Args:
        evaluator_id: Id of the evaluator.
        params: Labeling round list params.
        service: Calibration labeling round service.
        actor: Caller context.

    Returns:
        Page of labeling rounds.
    """
    reports, next_cursor = await service.list_rounds(
        labeling_round_list_params_to_filter(evaluator_id, params), actor=actor
    )
    return Page(
        items=[labeling_round_to_response(report) for report in reports],
        next_cursor=next_cursor,
    )


@router.get(
    "/{evaluator_id}/labeling-rounds/{round_id}", responses=error_responses(404)
)
@read_only
async def get_labeling_round(
    evaluator_id: uuid.UUID,
    round_id: uuid.UUID,
    service: RoundService,
    actor: Actor,
) -> CalibrationLabelingRoundResponse:
    """Get a labeling round with its progress.

    Clients observe HTTP 200 on success and 404 when the evaluator has no
    labeling round with this id.

    Args:
        evaluator_id: Id of the evaluator.
        round_id: Id of the labeling round.
        service: Calibration labeling round service.
        actor: Caller context.

    Returns:
        Labeling round.
    """
    report = await service.get(evaluator_id, round_id, actor=actor)
    return labeling_round_to_response(report)


@router.post(
    "/{evaluator_id}/labeling-rounds/{round_id}/stop", responses=error_responses(404)
)
async def stop_labeling_round(
    evaluator_id: uuid.UUID,
    round_id: uuid.UUID,
    service: RoundService,
    actor: Actor,
) -> CalibrationLabelingRoundResponse:
    """Stop a running labeling round; the agent stops proposing on its next read.

    The round ends with stop reason stopped_by_user. Proposals already made
    stay. Stopping a round that already ended returns it unchanged.
    Clients observe HTTP 200 on success and 404 when the evaluator has no
    labeling round with this id.

    Args:
        evaluator_id: Id of the evaluator.
        round_id: Id of the labeling round.
        service: Calibration labeling round service.
        actor: Caller context.

    Returns:
        Stopped labeling round.
    """
    report = await service.stop(evaluator_id, round_id, actor=actor)
    return labeling_round_to_response(report)


@router.post(
    "/{evaluator_id}/labeling-rounds/{round_id}/done", responses=error_responses(404)
)
async def complete_labeling_round(
    evaluator_id: uuid.UUID,
    round_id: uuid.UUID,
    service: RoundService,
    actor: Actor,
) -> CalibrationLabelingRoundResponse:
    """Mark a running labeling round done once the agent proposed all it planned.

    Marking a round that already ended returns it unchanged, so a person's
    stop is kept. Clients observe HTTP 200 on success and 404 when the
    evaluator has no labeling round with this id.

    Args:
        evaluator_id: Id of the evaluator.
        round_id: Id of the labeling round.
        service: Calibration labeling round service.
        actor: Caller context.

    Returns:
        Done labeling round.
    """
    report = await service.complete(evaluator_id, round_id, actor=actor)
    return labeling_round_to_response(report)
