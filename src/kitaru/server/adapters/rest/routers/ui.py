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
"""UI routes."""

import uuid
from typing import Annotated

from fastapi import APIRouter, Depends, Path, Query, status
from sqlalchemy.ext.asyncio import AsyncSession

from kitaru.analytics.source import analytics_event_context
from kitaru.api_models.v1.base import Page
from kitaru.api_models.v1.evaluation import EvaluationName
from kitaru.api_models.v1.evaluator_expectation import (
    EvaluatorCalibrationResponse,
    ExpectationSplit,
)
from kitaru.api_models.v1.experiment_run import EvaluationAggregateResponse
from kitaru.api_models.v1.session import SessionListParams
from kitaru.api_models.v1.ui import (
    CalibrationSessionListParams,
    CalibrationSessionPageResponse,
    EvaluatorCalibrationStatusResponse,
    SampleDataCreateRequest,
    SampleDataResponse,
    SessionDetailWithEvaluationsResponse,
    SessionWithEvaluationsResponse,
)
from kitaru.server.adapters.rest.dependencies import (
    authorize,
    get_calibration_activity_service,
    get_calibration_session_service,
    get_evaluation_service,
    get_evaluator_expectation_service,
    get_experiment_run_evaluation_service,
    get_sample_data_seeder,
    get_session,
    get_session_service,
)
from kitaru.server.adapters.rest.mapping.calibration_sessions import (
    calibration_session_list_params_to_filter,
    calibration_session_page_to_response,
)
from kitaru.server.adapters.rest.mapping.evaluations import evaluation_to_response
from kitaru.server.adapters.rest.mapping.evaluator_expectations import (
    evaluator_calibration_status_to_response,
    evaluator_calibration_to_response,
)
from kitaru.server.adapters.rest.mapping.experiment_runs import (
    evaluation_aggregate_to_response,
)
from kitaru.server.adapters.rest.mapping.sessions import (
    session_list_params_to_filter,
    session_to_detail_response,
    session_to_response,
)
from kitaru.server.adapters.rest.responses import error_responses
from kitaru.server.adapters.rest.route import KitaruAPIRoute, read_only
from kitaru.server.adapters.rest.routers import plugins
from kitaru.server.application.interfaces.evaluation_repository import (
    EvaluationWithEvaluator,
)
from kitaru.server.application.models.auth import AuthContext
from kitaru.server.application.services.calibration_activity_service import (
    CalibrationActivityService,
)
from kitaru.server.application.services.calibration_session_service import (
    CalibrationSessionService,
)
from kitaru.server.application.services.evaluation_service import EvaluationService
from kitaru.server.application.services.evaluator_expectation_service import (
    EvaluatorExpectationService,
)
from kitaru.server.application.services.experiment_run_evaluation_service import (
    ExperimentRunEvaluationService,
)
from kitaru.server.application.services.sample_data_seeding import SampleDataSeeder
from kitaru.server.application.services.session_service import SessionService

router = APIRouter(route_class=KitaruAPIRoute)


async def _load_session_evaluations(
    service: EvaluationService,
    session_ids: list[uuid.UUID],
    actor: AuthContext,
) -> dict[uuid.UUID, list[EvaluationWithEvaluator]]:
    """Load the evaluations of the given sessions, grouped by session id.

    Args:
        service: Evaluation service.
        session_ids: Ids of the sessions to load evaluations for.
        actor: Caller context.

    Returns:
        Evaluations of each session, newest first.
    """
    grouped: dict[uuid.UUID, list[EvaluationWithEvaluator]] = {
        session_id: [] for session_id in session_ids
    }
    if not session_ids:
        return grouped
    items = await service.list_session_evaluations(session_ids, actor=actor)
    for item in items:
        grouped[item.evaluation.session_id].append(item)
    return grouped


@router.get("/sessions")
@read_only
async def list_sessions_with_evaluations(
    session_service: Annotated[SessionService, Depends(get_session_service)],
    evaluation_service: Annotated[EvaluationService, Depends(get_evaluation_service)],
    actor: Annotated[AuthContext, Depends(authorize)],
    params: Annotated[SessionListParams, Query()],
) -> Page[SessionWithEvaluationsResponse]:
    """List sessions, each with every evaluation of the session.

    Clients observe HTTP 200 on success and 422 on invalid pagination
    parameters.

    Args:
        session_service: Session service.
        evaluation_service: Evaluation service.
        actor: Caller context.
        params: Session list params.

    Returns:
        Page of sessions with their evaluations.
    """
    session_filter = session_list_params_to_filter(params)
    sessions, next_cursor = await session_service.list_sessions(
        session_filter, include_payloads=False, actor=actor
    )
    evaluations = await _load_session_evaluations(
        evaluation_service, [session.id for session in sessions], actor
    )
    return Page[SessionWithEvaluationsResponse](
        items=[
            SessionWithEvaluationsResponse(
                session=session_to_response(session),
                evaluations=[
                    evaluation_to_response(item) for item in evaluations[session.id]
                ],
            )
            for session in sessions
        ],
        next_cursor=next_cursor,
    )


@router.get("/sessions/{session_id}", responses=error_responses(404))
@read_only
async def get_session_with_evaluations(
    session_id: uuid.UUID,
    session_service: Annotated[SessionService, Depends(get_session_service)],
    evaluation_service: Annotated[EvaluationService, Depends(get_evaluation_service)],
    actor: Annotated[AuthContext, Depends(authorize)],
) -> SessionDetailWithEvaluationsResponse:
    """Get a session by id, with every evaluation of the session.

    Clients observe HTTP 200 on success and 404 when no session has this
    id.

    Args:
        session_id: Id of the session.
        session_service: Session service.
        evaluation_service: Evaluation service.
        actor: Caller context.

    Returns:
        Stored session with its evaluations.
    """
    session = await session_service.get_session(session_id, actor=actor)
    evaluations = await _load_session_evaluations(
        evaluation_service, [session.id], actor
    )
    return SessionDetailWithEvaluationsResponse(
        session=session_to_detail_response(session),
        evaluations=[evaluation_to_response(item) for item in evaluations[session.id]],
    )


@router.get(
    "/experiment-runs/{experiment_run_id}/evaluation-aggregates",
    responses=error_responses(404),
)
@read_only
async def list_experiment_run_evaluation_aggregates(
    experiment_run_id: uuid.UUID,
    service: Annotated[
        ExperimentRunEvaluationService, Depends(get_experiment_run_evaluation_service)
    ],
    actor: Annotated[AuthContext, Depends(authorize)],
) -> list[EvaluationAggregateResponse]:
    """Aggregate the evaluations linked to an experiment run's replays.

    The input set is the evaluations linked to the run's replays, grouped by
    name, evaluator version, and data type. Baseline and result sessions are
    aggregated separately, and each aggregate carries the per-replay
    evaluation values of the 50 most recent replays. Clients observe HTTP
    200 on success and 404 when no experiment run has this id.

    Args:
        experiment_run_id: Id of the experiment run.
        service: Experiment run evaluation service.
        actor: Caller context.

    Returns:
        One aggregate per evaluation name, evaluator version, and data
        type, sorted by name.
    """
    aggregates = await service.list_evaluation_aggregates(
        experiment_run_id, actor=actor
    )
    return [evaluation_aggregate_to_response(aggregate) for aggregate in aggregates]


MAX_CALIBRATION_STATUS_EVALUATORS = 100


@router.get("/evaluators/calibration-status", responses=error_responses(404))
@read_only
async def list_evaluator_calibration_statuses(
    evaluator_id: Annotated[
        list[uuid.UUID],
        Query(
            min_length=1,
            max_length=MAX_CALIBRATION_STATUS_EVALUATORS,
            description="Evaluator ids, repeated, at most 100.",
        ),
    ],
    service: Annotated[
        EvaluatorExpectationService, Depends(get_evaluator_expectation_service)
    ],
    activity_service: Annotated[
        CalibrationActivityService, Depends(get_calibration_activity_service)
    ],
    actor: Annotated[AuthContext, Depends(authorize)],
) -> list[EvaluatorCalibrationStatusResponse]:
    """Work out how far each evaluator's current version is calibrated.

    A result needs at least 20 confirmed expectations, one outside the train
    set, and, for a verdict, both outcomes. Agreement is measured on the
    test set when the current version compared any of it, else on the
    validation set. A code result that never sets a verdict and returns
    only numbers or free text is not applicable until someone labels it. An
    evaluator takes the status of its least calibrated applicable result.
    Each status also names the newest tested version waiting for a person's
    decision (pending_version) and what is under way (activity): a run still
    scoring, a draft being written, or an active auto-calibrate run.
    Clients observe HTTP 200 on success, 404 when no evaluator has one of
    the ids, and 422 for no id or more than 100.

    Args:
        evaluator_id: Ids of the evaluators.
        service: Evaluator expectation service.
        activity_service: Calibration activity service.
        actor: Caller context.

    Returns:
        One status per id, in the order given.
    """
    statuses = await service.list_calibration_statuses(evaluator_id, actor=actor)
    activities = await activity_service.list_activities(evaluator_id, actor=actor)
    return [
        evaluator_calibration_status_to_response(item, activity)
        for item, activity in zip(statuses, activities, strict=True)
    ]


@router.get(
    "/evaluators/{evaluator_id}/versions/{version}/calibration-status",
    responses=error_responses(404),
)
@read_only
async def get_evaluator_version_calibration_status(
    evaluator_id: uuid.UUID,
    version: Annotated[int, Path(ge=1, le=plugins.INT32_MAX)],
    service: Annotated[
        EvaluatorExpectationService, Depends(get_evaluator_expectation_service)
    ],
    activity_service: Annotated[
        CalibrationActivityService, Depends(get_calibration_activity_service)
    ],
    actor: Annotated[AuthContext, Depends(authorize)],
) -> EvaluatorCalibrationStatusResponse:
    """Work out how far one version of an evaluator is calibrated.

    Uses the same rules as the evaluator status list, for any version rather
    than the current one, so older versions and drafts can show their band.
    The pending fields stay null. Clients observe HTTP 200 on success and 404
    when the evaluator or version does not exist.

    Args:
        evaluator_id: Id of the evaluator.
        version: Version number.
        service: Evaluator expectation service.
        activity_service: Calibration activity service.
        actor: Caller context.

    Returns:
        Calibration status of the version.
    """
    status_ = await service.get_version_calibration_status(
        evaluator_id, version, actor=actor
    )
    (activity,) = await activity_service.list_activities([evaluator_id], actor=actor)
    return evaluator_calibration_status_to_response(status_, activity)


@router.get("/evaluators/{evaluator_id}/calibration", responses=error_responses(404))
@read_only
async def get_evaluator_calibration(
    evaluator_id: uuid.UUID,
    version: Annotated[
        int, Query(ge=1, le=plugins.INT32_MAX, description="Version number.")
    ],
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
        Query(description="Set to list rows of, an omitted value covers every set."),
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
    requested set or every set and are ordered regressions first, then other
    mismatches, incomparable, unscored, and matching ones, and capped at
    1000. The summaries cover every confirmed expectation of each set,
    including rows beyond the cap, and are returned per set for the version
    and for every version of the evaluator. Clients observe HTTP
    200 on success and 404 when the evaluator or one of the versions does
    not exist.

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
    return evaluator_calibration_to_response(calibration)


@router.get(
    "/evaluators/{evaluator_id}/calibration-sessions", responses=error_responses(404)
)
@read_only
async def list_calibration_sessions(
    evaluator_id: uuid.UUID,
    service: Annotated[
        CalibrationSessionService, Depends(get_calibration_session_service)
    ],
    actor: Annotated[AuthContext, Depends(authorize)],
    params: Annotated[CalibrationSessionListParams, Query()],
) -> CalibrationSessionPageResponse:
    """List the finished sessions a person can label for an evaluator.

    The pool is the finished sessions of the evaluator's agent, or of the
    agent_id parameter for an evaluator scoped to no agent, newest first.
    Each session carries its set and label status for the evaluator and the
    current version's verdict; a hidden test proposal shows only as a
    proposed status. The counts cover every session matching the filters,
    not only the page. Clients observe HTTP 200 on success, 404 when no
    evaluator has this id, and 422 for invalid parameters, a missing
    agent_id on an evaluator scoped to no agent, or an agent_id other than
    the evaluator's agent.

    Args:
        evaluator_id: Id of the evaluator.
        service: Calibration session service.
        actor: Caller context.
        params: Calibration session list params.

    Returns:
        Page of sessions with counts over every page.
    """
    page = await service.list_sessions(
        evaluator_id, calibration_session_list_params_to_filter(params), actor=actor
    )
    return calibration_session_page_to_response(page)


@router.post(
    "/sample-data",
    status_code=status.HTTP_201_CREATED,
    responses=error_responses(409),
)
async def create_sample_data(
    seeder: Annotated[SampleDataSeeder, Depends(get_sample_data_seeder)],
    session: Annotated[AsyncSession, Depends(get_session)],
    actor: Annotated[AuthContext, Depends(authorize)],
    body: SampleDataCreateRequest | None = None,
) -> SampleDataResponse:
    """Seed the sample agent and everything recorded under it.

    Clients observe HTTP 201 on success and 409 when the agent name is
    already registered.

    Args:
        seeder: Sample data seeder.
        session: Request-scoped database session.
        actor: Caller context.
        body: Sample data create request, None uses the sample data's agent name.

    Returns:
        Agent the sample data was seeded under.
    """
    with analytics_event_context(sample_data=True):
        agent = await seeder.create_sample_agent(
            body.agent_name if body is not None else None, actor
        )
        # Commit the agent ahead of the seed because session numbers are
        # allocated on the agent row from a connection of their own, which
        # cannot see an uncommitted agent.
        await session.commit()
        await seeder.seed(agent, actor)
    return SampleDataResponse(agent_id=agent.id)
