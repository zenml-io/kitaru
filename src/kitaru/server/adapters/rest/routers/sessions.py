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
"""Session routes."""

import uuid
from typing import Annotated

from fastapi import APIRouter, Depends, Query, Request, status

from kitaru.api_models.v1.base import Page
from kitaru.api_models.v1.evaluation import EvaluationResponse
from kitaru.api_models.v1.session import (
    SessionCreateRequest,
    SessionDetailResponse,
    SessionEvaluationsRequest,
    SessionListParams,
    SessionResponse,
    SessionUpdateRequest,
)
from kitaru.api_models.v1.session_node import (
    SessionIngestBatchRequest,
    SessionIngestBatchResponse,
    SessionIngestRequest,
    SessionNodeBatchRequest,
    SessionNodeListParams,
    SessionNodeResponse,
    SessionWithNodesResponse,
)
from kitaru.server.adapters.rest.dependencies import (
    authorize,
    authorize_task_only,
    authorize_with_task,
    get_evaluation_service,
    get_session_bulk_ingest_service,
    get_session_ingestion_service,
    get_session_node_service,
    get_session_service,
)
from kitaru.server.adapters.rest.mapping.evaluations import (
    created_evaluation_to_response,
    session_evaluations_request_to_creates,
)
from kitaru.server.adapters.rest.mapping.session_nodes import (
    session_ingest_bulk_line_to_command,
    session_ingest_result_to_response,
    session_ingest_to_command,
    session_node_batch_to_upserts,
    session_node_create_to_upsert,
    session_node_list_params_to_filter,
    session_node_to_response,
)
from kitaru.server.adapters.rest.mapping.sessions import (
    session_create_to_command,
    session_list_params_to_filter,
    session_to_detail_response,
    session_to_response,
    session_update_to_command,
)
from kitaru.server.adapters.rest.responses import error_responses
from kitaru.server.adapters.rest.route import KitaruAPIRoute, idempotent
from kitaru.server.application.models.auth import AuthContext, TaskAuthContext
from kitaru.server.application.services.evaluation_service import EvaluationService
from kitaru.server.application.services.session_bulk_ingest_service import (
    SessionBulkIngestService,
)
from kitaru.server.application.services.session_ingestion_service import (
    SessionIngestionService,
)
from kitaru.server.application.services.session_node_service import (
    SessionNodeService,
)
from kitaru.server.application.services.session_service import SessionService
from kitaru.server.application.session_bulk_lines import (
    GZIP_MEDIA_TYPE,
    NDJSON_MEDIA_TYPE,
)
from kitaru.server.domain.session import InvalidBulkIngestPayload

router = APIRouter(route_class=KitaruAPIRoute)


@router.post(
    "", status_code=status.HTTP_201_CREATED, responses=error_responses(400, 404, 409)
)
@idempotent
async def create_session(
    body: SessionCreateRequest,
    service: Annotated[SessionService, Depends(get_session_service)],
    actor: Annotated[AuthContext, Depends(authorize_with_task)],
) -> SessionResponse:
    """Create a session.

    A task principal's session is always linked to its own task, regardless
    of the request's task_id. Clients observe HTTP 201 on success, 409 when
    the imported_from and external id pair is already registered, and 422 on
    invalid input.

    Args:
        body: Session create request.
        service: Session service.
        actor: Caller context.

    Returns:
        Created session.
    """
    command = session_create_to_command(body)
    session = await service.create_session(command, actor=actor)
    return session_to_response(session)


@router.post(
    "/ingest",
    status_code=status.HTTP_201_CREATED,
    responses=error_responses(400, 404, 409),
)
@idempotent
async def ingest_session(
    body: SessionIngestRequest,
    service: Annotated[SessionIngestionService, Depends(get_session_ingestion_service)],
    actor: Annotated[AuthContext, Depends(authorize_with_task)],
) -> SessionResponse:
    """Create a session and all its initial nodes atomically.

    Clients observe HTTP 201 on success, 409 for an existing source identity,
    and 422 on invalid input. A node failure rolls back the session and all
    initial nodes.

    Args:
        body: Session and complete initial nodes.
        service: Session ingestion service.
        actor: Caller context.

    Returns:
        Created session with its node rollups.
    """
    session = await service.ingest_session(
        session_create_to_command(body.session),
        [session_node_create_to_upsert(node) for node in body.nodes],
        actor=actor,
    )
    return session_to_response(session)


@router.post(
    "/ingest/batch",
    status_code=status.HTTP_201_CREATED,
    responses=error_responses(400, 404),
)
@idempotent
async def ingest_sessions(
    body: SessionIngestBatchRequest,
    service: Annotated[SessionIngestionService, Depends(get_session_ingestion_service)],
    actor: Annotated[AuthContext, Depends(authorize_with_task)],
) -> SessionIngestBatchResponse:
    """Create several sessions with all their initial nodes.

    Each session is created atomically with its nodes, and a failing session
    does not affect the others. Clients observe HTTP 201 with a result per
    session, in request order, and 422 on invalid input.

    Args:
        body: Sessions and complete initial nodes.
        service: Session ingestion service.
        actor: Caller context.

    Returns:
        Result per session.
    """
    results = await service.ingest_sessions(
        [session_ingest_to_command(item) for item in body.sessions], actor=actor
    )
    return SessionIngestBatchResponse(
        results=[session_ingest_result_to_response(result) for result in results]
    )


def _is_bulk_payload_gzipped(request: Request) -> bool:
    """Resolve whether a bulk session ingest request body is gzip compressed."""
    media_type = (
        (request.headers.get("content-type") or "").split(";", 1)[0].strip().lower()
    )
    encoding = (request.headers.get("content-encoding") or "").strip().lower()
    if media_type == GZIP_MEDIA_TYPE:
        if encoding not in ("", "identity", "gzip"):
            raise InvalidBulkIngestPayload(f"unsupported content-encoding {encoding!r}")
        return True
    if media_type in ("", NDJSON_MEDIA_TYPE, "application/ndjson"):
        if encoding == "gzip":
            return True
        if encoding in ("", "identity"):
            return False
        raise InvalidBulkIngestPayload(f"unsupported content-encoding {encoding!r}")
    raise InvalidBulkIngestPayload(f"unsupported content-type {media_type!r}")


@router.post(
    "/ingest/bulk",
    status_code=status.HTTP_201_CREATED,
    responses=error_responses(400, 403, 409, 413),
    openapi_extra={
        "requestBody": {
            "required": True,
            "content": {
                GZIP_MEDIA_TYPE: {
                    "schema": {"type": "string", "format": "binary"},
                },
                NDJSON_MEDIA_TYPE: {
                    "schema": {"type": "string"},
                },
            },
        }
    },
)
@idempotent
async def ingest_session_bulk(
    request: Request,
    service: Annotated[
        SessionBulkIngestService, Depends(get_session_bulk_ingest_service)
    ],
    actor: Annotated[TaskAuthContext, Depends(authorize_task_only)],
) -> SessionIngestBatchResponse:
    """Create sessions from a normalized NDJSON payload in one transaction.

    Each session is created atomically with its nodes, and a failing session
    does not affect the others. Clients observe HTTP 201 with a result per
    line, in line order, 403 when the caller is not an import task, 409 when
    the import task is not running or its attempt is fenced, 413 when the
    payload exceeds compressed, decompressed, or line-count caps, and 422
    when the payload cannot be decoded.

    Args:
        request: Incoming request carrying raw or gzipped NDJSON lines.
        service: Bulk session ingest service sharing the request transaction.
        actor: Caller context.

    Returns:
        Result per session.
    """
    gzipped = _is_bulk_payload_gzipped(request)
    body = await request.body()
    results = await service.ingest_payload(
        body,
        gzipped=gzipped,
        decode=session_ingest_bulk_line_to_command,
        actor=actor,
    )
    return SessionIngestBatchResponse(
        results=[session_ingest_result_to_response(result) for result in results]
    )


@router.get("")
async def list_sessions(
    service: Annotated[SessionService, Depends(get_session_service)],
    actor: Annotated[AuthContext, Depends(authorize_with_task)],
    params: Annotated[SessionListParams, Query()],
) -> Page[SessionDetailResponse] | Page[SessionResponse]:
    """List sessions.

    Clients observe HTTP 200 on success, 403 when a task token is not granted
    a listing, and 422 on invalid pagination parameters.

    Args:
        service: Session service.
        actor: Caller context.
        params: Session list params.

    Returns:
        Page of sessions, with payloads when include_payloads is set.
    """
    session_filter = session_list_params_to_filter(params)
    sessions, next_cursor = await service.list_sessions(
        session_filter, include_payloads=params.include_payloads, actor=actor
    )
    if params.include_payloads:
        return Page[SessionDetailResponse](
            items=[session_to_detail_response(session) for session in sessions],
            next_cursor=next_cursor,
        )
    return Page[SessionResponse](
        items=[session_to_response(session) for session in sessions],
        next_cursor=next_cursor,
    )


@router.get("/{session_id}", responses=error_responses(404))
async def get_session(
    session_id: uuid.UUID,
    service: Annotated[SessionService, Depends(get_session_service)],
    actor: Annotated[AuthContext, Depends(authorize_with_task)],
) -> SessionDetailResponse:
    """Get a session by id.

    Clients observe HTTP 200 on success and 404 when no session has this
    id.

    Args:
        session_id: Id of the session.
        service: Session service.
        actor: Caller context.

    Returns:
        Stored session.
    """
    session = await service.get_session(session_id, actor=actor)
    return session_to_detail_response(session)


@router.patch("/{session_id}", responses=error_responses(404, 409))
async def update_session(
    session_id: uuid.UUID,
    body: SessionUpdateRequest,
    service: Annotated[SessionService, Depends(get_session_service)],
    actor: Annotated[AuthContext, Depends(authorize_with_task)],
) -> SessionResponse:
    """Update a session.

    Clients observe HTTP 200 on success, 404 when no session has this id,
    409 when the session is no longer in progress, and 422 on invalid
    input, including an attempt to clear the status.

    Args:
        session_id: Id of the session.
        body: Session update request.
        service: Session service.
        actor: Caller context.

    Returns:
        Updated session.
    """
    command = session_update_to_command(body)
    session = await service.update_session(session_id, command, actor=actor)
    return session_to_response(session)


@router.delete(
    "/{session_id}",
    status_code=status.HTTP_204_NO_CONTENT,
    responses=error_responses(404, 409),
)
async def delete_session(
    session_id: uuid.UUID,
    service: Annotated[SessionService, Depends(get_session_service)],
    actor: Annotated[AuthContext, Depends(authorize)],
) -> None:
    """Delete a session.

    Deleting a session cascades its nodes. Clients observe HTTP 204 on
    success, 404 when no session has this id, and 409 when the session is
    referenced by a cohort version, investigation, or replay.

    Args:
        session_id: Id of the session.
        service: Session service.
        actor: Caller context.
    """
    await service.delete_session(session_id, actor=actor)


@router.post("/{session_id}/nodes", responses=error_responses(404, 409))
async def ingest_session_nodes(
    session_id: uuid.UUID,
    body: SessionNodeBatchRequest,
    service: Annotated[SessionNodeService, Depends(get_session_node_service)],
    actor: Annotated[AuthContext, Depends(authorize_with_task)],
) -> list[SessionNodeResponse]:
    """Ingest a batch of session nodes.

    An external id already stored is replaced whole, matching the upsert
    semantics of ``POST /api/v1/workers``. Clients observe HTTP 200 on success,
    404 when no session has this id, and 409 when the session does not
    currently accept node ingestion.

    Args:
        session_id: Id of the session to ingest into.
        body: Session node batch request.
        service: Session node service.
        actor: Caller context.

    Returns:
        Stored nodes in batch order, with inputs, outputs, and attributes null.
    """
    batch = session_node_batch_to_upserts(body)
    nodes = await service.ingest_nodes(session_id, batch, actor=actor)
    return [session_node_to_response(node, include_payloads=False) for node in nodes]


@router.get("/{session_id}/nodes", responses=error_responses(404))
async def list_session_nodes(
    session_id: uuid.UUID,
    service: Annotated[SessionNodeService, Depends(get_session_node_service)],
    actor: Annotated[AuthContext, Depends(authorize_with_task)],
    params: Annotated[SessionNodeListParams, Query()],
) -> Page[SessionNodeResponse]:
    """List the nodes of a session, ordered by position ascending.

    Clients observe HTTP 200 on success, 403 when a task token neither owns
    nor reads this session, and 422 on invalid filters or pagination parameters.

    Args:
        session_id: Id of the session.
        service: Session node service.
        actor: Caller context.
        params: Session node list params.

    Returns:
        Page of session nodes, ordered by position.
    """
    session_node_filter = session_node_list_params_to_filter(session_id, params)
    nodes, next_cursor = await service.list_nodes(session_node_filter, actor=actor)
    return Page[SessionNodeResponse](
        items=[
            session_node_to_response(
                node, include_payloads=session_node_filter.include_payloads
            )
            for node in nodes
        ],
        next_cursor=next_cursor,
    )


@router.get("/{session_id}/full", responses=error_responses(404))
async def get_session_with_nodes(
    session_id: uuid.UUID,
    service: Annotated[SessionService, Depends(get_session_service)],
    node_service: Annotated[SessionNodeService, Depends(get_session_node_service)],
    actor: Annotated[AuthContext, Depends(authorize_with_task)],
) -> SessionWithNodesResponse:
    """Get a session together with every one of its nodes.

    The node list is not paginated, so one call carries a whole session.

    Clients observe HTTP 200 on success, 403 when a task token neither owns
    nor reads this session, and 404 when no session has this id.

    Args:
        session_id: Id of the session.
        service: Session service.
        node_service: Session node service.
        actor: Caller context.

    Returns:
        Session with every node, ordered by position.
    """
    session = await service.get_session(session_id, actor=actor)
    nodes = await node_service.list_all_nodes(
        session_id, include_payloads=True, actor=actor
    )
    return SessionWithNodesResponse(
        session=session_to_detail_response(session),
        nodes=[session_node_to_response(node, include_payloads=True) for node in nodes],
    )


@router.post("/{session_id}/evaluations", responses=error_responses(404, 409))
async def create_session_evaluations(
    session_id: uuid.UUID,
    body: SessionEvaluationsRequest,
    service: Annotated[EvaluationService, Depends(get_evaluation_service)],
    actor: Annotated[AuthContext, Depends(authorize_with_task)],
) -> list[EvaluationResponse]:
    """Create manual evaluations on a session.

    Clients observe HTTP 200 on success, 404 when no session has this id,
    409 when the session is not finished or an evaluation name already
    exists for the session, and 422 when the request names the same
    evaluation twice.

    Args:
        session_id: Id of the session to create evaluations on.
        body: Session evaluations request.
        service: Evaluation service.
        actor: Caller context.

    Returns:
        Stored evaluations in request order.
    """
    commands = session_evaluations_request_to_creates(body)
    evaluations = await service.create_evaluations(session_id, commands, actor=actor)
    return [created_evaluation_to_response(evaluation) for evaluation in evaluations]
