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
"""Evaluator routes.

The resource handlers are one-liners into the shared, kind-parametrized
orchestration functions in ``routers/plugins.py``, since evaluators and
importers are both plugin resources. The version lifecycle handlers (drafts,
ready, accept, reject) exist only for evaluators and call the service
directly.
"""

import uuid
from typing import Annotated

from fastapi import APIRouter, Depends, Path, Query, status

from kitaru.api_models.v1.base import ListParams, Page
from kitaru.api_models.v1.evaluator import (
    EvaluatorChangeRequest,
    EvaluatorCreateRequest,
    EvaluatorDraftCreateRequest,
    EvaluatorListParams,
    EvaluatorResponse,
    EvaluatorUpdateRequest,
    EvaluatorVersionAcceptRequest,
    EvaluatorVersionCreateRequest,
    EvaluatorVersionDecisionRequest,
    EvaluatorVersionResponse,
    EvaluatorVersionUpdateRequest,
)
from kitaru.server.adapters.rest.dependencies import authorize, get_evaluator_service
from kitaru.server.adapters.rest.mapping.plugins import (
    evaluator_draft_create_to_command,
    plugin_version_to_response,
)
from kitaru.server.adapters.rest.responses import error_responses
from kitaru.server.adapters.rest.route import KitaruAPIRoute, idempotent
from kitaru.server.adapters.rest.routers import plugins
from kitaru.server.application.models.auth import AuthContext
from kitaru.server.application.services.plugin_service import PluginService

router = APIRouter(route_class=KitaruAPIRoute)


@router.post(
    "", status_code=status.HTTP_201_CREATED, responses=error_responses(400, 404, 409)
)
@idempotent
async def create_evaluator(
    body: EvaluatorCreateRequest,
    service: Annotated[PluginService, Depends(get_evaluator_service)],
    actor: Annotated[AuthContext, Depends(authorize)],
) -> EvaluatorResponse:
    """Create an evaluator.

    Clients observe HTTP 201 on success, 409 when the name is already
    registered, and 422 on invalid input.

    Args:
        body: Evaluator create request.
        service: Evaluator service.
        actor: Caller context.

    Returns:
        Created evaluator.
    """
    return await plugins.create_plugin(service, body, EvaluatorResponse, actor=actor)


@router.get("")
async def list_evaluators(
    service: Annotated[PluginService, Depends(get_evaluator_service)],
    actor: Annotated[AuthContext, Depends(authorize)],
    params: Annotated[EvaluatorListParams, Query()],
) -> Page[EvaluatorResponse]:
    """List evaluators.

    Clients observe HTTP 200 on success and 422 on invalid pagination
    parameters.

    Args:
        service: Evaluator service.
        actor: Caller context.
        params: Evaluator list params.

    Returns:
        Page of evaluators.
    """
    return await plugins.list_plugins(
        service, params, EvaluatorResponse, actor=actor, filter_=params.filter
    )


@router.get("/{evaluator_id}", responses=error_responses(404))
async def get_evaluator(
    evaluator_id: uuid.UUID,
    service: Annotated[PluginService, Depends(get_evaluator_service)],
    actor: Annotated[AuthContext, Depends(authorize)],
) -> EvaluatorResponse:
    """Get an evaluator by id.

    Clients observe HTTP 200 on success and 404 when no evaluator has this
    id.

    Args:
        evaluator_id: Id of the evaluator.
        service: Evaluator service.
        actor: Caller context.

    Returns:
        Stored evaluator.
    """
    return await plugins.get_plugin(
        service, evaluator_id, EvaluatorResponse, actor=actor
    )


@router.patch("/{evaluator_id}", responses=error_responses(403, 404))
async def update_evaluator(
    evaluator_id: uuid.UUID,
    body: EvaluatorUpdateRequest,
    service: Annotated[PluginService, Depends(get_evaluator_service)],
    actor: Annotated[AuthContext, Depends(authorize)],
) -> EvaluatorResponse:
    """Update an evaluator.

    Clients observe HTTP 200 on success, 403 when the evaluator is
    server-managed, 404 when no evaluator has this id, and 422 on invalid input.

    Args:
        evaluator_id: Id of the evaluator.
        body: Evaluator update request.
        service: Evaluator service.
        actor: Caller context.

    Returns:
        Updated evaluator.
    """
    return await plugins.update_plugin(
        service, evaluator_id, body, EvaluatorResponse, actor=actor
    )


@router.delete(
    "/{evaluator_id}",
    status_code=status.HTTP_204_NO_CONTENT,
    responses=error_responses(403, 404),
)
async def delete_evaluator(
    evaluator_id: uuid.UUID,
    service: Annotated[PluginService, Depends(get_evaluator_service)],
    actor: Annotated[AuthContext, Depends(authorize)],
) -> None:
    """Delete an evaluator, cascading its versions.

    Clients observe HTTP 204 on success, 403 when the evaluator is
    server-managed, and 404 when no evaluator has this id.

    Args:
        evaluator_id: Id of the evaluator.
        service: Evaluator service.
        actor: Caller context.
    """
    await plugins.delete_plugin(service, evaluator_id, actor=actor)


@router.post(
    "/{evaluator_id}/versions",
    status_code=status.HTTP_201_CREATED,
    responses=error_responses(400, 403, 404, 409),
)
@idempotent
async def create_evaluator_version(
    evaluator_id: uuid.UUID,
    body: EvaluatorVersionCreateRequest,
    service: Annotated[PluginService, Depends(get_evaluator_service)],
    actor: Annotated[AuthContext, Depends(authorize)],
) -> EvaluatorVersionResponse:
    """Create an evaluator version.

    Clients observe HTTP 201 on success, 403 when the evaluator is
    server-managed, 404 when no evaluator has this id or a script source names
    an unknown blob, and 422 on invalid input, including a missing or
    incomplete spec and a calibrated_from that is not an existing version of
    this evaluator.

    Args:
        evaluator_id: Id of the evaluator.
        body: Evaluator version create request.
        service: Evaluator service.
        actor: Caller context.

    Returns:
        Created evaluator version.
    """
    return await plugins.create_version(
        service,
        evaluator_id,
        body.source,
        body.display_version,
        EvaluatorVersionResponse,
        actor=actor,
        spec=body.spec,
        description=body.description,
        calibrated_from=body.calibrated_from,
    )


@router.get("/{evaluator_id}/versions")
async def list_evaluator_versions(
    evaluator_id: uuid.UUID,
    service: Annotated[PluginService, Depends(get_evaluator_service)],
    actor: Annotated[AuthContext, Depends(authorize)],
    params: Annotated[ListParams, Query()],
) -> Page[EvaluatorVersionResponse]:
    """List an evaluator's versions.

    Clients observe HTTP 200 on success and 422 on invalid pagination
    parameters.

    Args:
        evaluator_id: Id of the evaluator.
        service: Evaluator service.
        actor: Caller context.
        params: List params.

    Returns:
        Page of evaluator versions.
    """
    return await plugins.list_versions(
        service, evaluator_id, params, EvaluatorVersionResponse, actor=actor
    )


@router.get("/{evaluator_id}/versions/{version}", responses=error_responses(404))
async def get_evaluator_version(
    evaluator_id: uuid.UUID,
    version: Annotated[int, Path(ge=1, le=plugins.INT32_MAX)],
    service: Annotated[PluginService, Depends(get_evaluator_service)],
    actor: Annotated[AuthContext, Depends(authorize)],
) -> EvaluatorVersionResponse:
    """Get an evaluator version by version number.

    Clients observe HTTP 200 on success and 404 when no version with this
    number exists for this evaluator.

    Args:
        evaluator_id: Id of the evaluator.
        version: Version number.
        service: Evaluator service.
        actor: Caller context.

    Returns:
        Stored evaluator version.
    """
    return await plugins.get_version(
        service, evaluator_id, version, EvaluatorVersionResponse, actor=actor
    )


@router.patch(
    "/{evaluator_id}/versions/{version}", responses=error_responses(403, 404, 409)
)
async def update_evaluator_version(
    evaluator_id: uuid.UUID,
    version: Annotated[int, Path(ge=1, le=plugins.INT32_MAX)],
    body: EvaluatorVersionUpdateRequest,
    service: Annotated[PluginService, Depends(get_evaluator_service)],
    actor: Annotated[AuthContext, Depends(authorize)],
) -> EvaluatorVersionResponse:
    """Update an evaluator version.

    The display version and description change on any version. The source
    and spec change only while the version is writing or draft. Clients
    observe HTTP 200 on success, 403 when the evaluator is server-managed,
    404 when no version with this number exists for this evaluator or a
    script source names an unknown blob, 409 when the body changes the code
    or spec of a version that has run, and 422 on invalid input.

    Args:
        evaluator_id: Id of the evaluator.
        version: Version number.
        body: Evaluator version update request.
        service: Evaluator service.
        actor: Caller context.

    Returns:
        Updated evaluator version.
    """
    return await plugins.update_version(
        service,
        evaluator_id,
        version,
        body,
        EvaluatorVersionResponse,
        actor=actor,
    )


@router.post(
    "/{evaluator_id}/drafts",
    status_code=status.HTTP_201_CREATED,
    responses=error_responses(400, 403, 404, 409),
)
@idempotent
async def create_evaluator_draft(
    evaluator_id: uuid.UUID,
    body: EvaluatorDraftCreateRequest,
    service: Annotated[PluginService, Depends(get_evaluator_service)],
    actor: Annotated[AuthContext, Depends(authorize)],
) -> EvaluatorVersionResponse:
    """Start a draft of the next evaluator version from an existing version.

    The draft takes the next version number at once, in the writing state,
    with calibrated_from set to the base version. Its source and spec default
    to the base version's. Clients observe HTTP 201 on success, 403 when the
    evaluator is server-managed, 404 when the evaluator or the base version
    does not exist or a script source names an unknown blob, 409 when the
    base version is itself still being written, and 422 on invalid input.

    Args:
        evaluator_id: Id of the evaluator.
        body: Evaluator draft create request.
        service: Evaluator service.
        actor: Caller context.

    Returns:
        Created draft.
    """
    draft = await service.create_draft(
        evaluator_id, evaluator_draft_create_to_command(body), actor=actor
    )
    return plugin_version_to_response(draft, EvaluatorVersionResponse)


@router.post(
    "/{evaluator_id}/versions/{version}/ready",
    responses=error_responses(403, 404, 409),
)
async def mark_evaluator_version_ready(
    evaluator_id: uuid.UUID,
    version: Annotated[int, Path(ge=1, le=plugins.INT32_MAX)],
    service: Annotated[PluginService, Depends(get_evaluator_service)],
    actor: Annotated[AuthContext, Depends(authorize)],
) -> EvaluatorVersionResponse:
    """Mark a draft being written as ready to run.

    Moves writing to draft; a draft stays a draft. Clients observe HTTP 200
    on success, 403 when the evaluator is server-managed, 404 when the
    version does not exist, and 409 when the version has run or was decided
    on.

    Args:
        evaluator_id: Id of the evaluator.
        version: Version number.
        service: Evaluator service.
        actor: Caller context.

    Returns:
        Draft ready to run.
    """
    plugin_version = await service.mark_version_ready(
        evaluator_id, version, actor=actor
    )
    return plugin_version_to_response(plugin_version, EvaluatorVersionResponse)


@router.post(
    "/{evaluator_id}/versions/{version}/request-changes",
    responses=error_responses(403, 404, 409),
)
async def request_evaluator_version_changes(
    evaluator_id: uuid.UUID,
    version: Annotated[int, Path(ge=1, le=plugins.INT32_MAX)],
    body: EvaluatorChangeRequest,
    service: Annotated[PluginService, Depends(get_evaluator_service)],
    actor: Annotated[AuthContext, Depends(authorize)],
) -> EvaluatorVersionResponse:
    """Send a draft back to writing with the changes a person asked for.

    Moves a draft to writing, which cannot run, and stores the request as
    `change_request` until the draft is marked ready again. Clients observe
    HTTP 200 on success, 403 when the evaluator is server-managed, 404 when
    the version does not exist, and 409 when the version has run or was
    decided on.

    Args:
        evaluator_id: Id of the evaluator.
        version: Version number.
        body: Evaluator draft change request.
        service: Evaluator service.
        actor: Caller context.

    Returns:
        Draft being written again.
    """
    plugin_version = await service.request_version_changes(
        evaluator_id, version, body.request, actor=actor
    )
    return plugin_version_to_response(plugin_version, EvaluatorVersionResponse)


@router.post(
    "/{evaluator_id}/versions/{version}/accept",
    responses=error_responses(403, 404, 409),
)
async def accept_evaluator_version(
    evaluator_id: uuid.UUID,
    version: Annotated[int, Path(ge=1, le=plugins.INT32_MAX)],
    service: Annotated[PluginService, Depends(get_evaluator_service)],
    actor: Annotated[AuthContext, Depends(authorize)],
    body: EvaluatorVersionAcceptRequest | None = None,
) -> EvaluatorVersionResponse:
    """Accept an evaluator version and make it the evaluator's current version.

    Accepts a tested, accepted, or rejected version. A version drafted from
    the current version, or the current version itself, is accepted as is.
    Any other version replaces the current one without building on it, so
    the body must set rollback to true. Clients observe HTTP 200 on success,
    403 when the evaluator is server-managed, 404 when the version does not
    exist, and 409 when the version has not run, was discarded, would
    replace the current version without rollback, or the current version is
    no longer `expected_current_version`.

    Args:
        evaluator_id: Id of the evaluator.
        version: Version number.
        service: Evaluator service.
        actor: Caller context.
        body: Evaluator version accept request, omitted means no rollback.

    Returns:
        Accepted version.
    """
    plugin_version = await service.accept_version(
        evaluator_id,
        version,
        actor=actor,
        rollback=body is not None and body.rollback,
        expected_current_version=body.expected_current_version if body else None,
    )
    return plugin_version_to_response(plugin_version, EvaluatorVersionResponse)


@router.post(
    "/{evaluator_id}/versions/{version}/reject",
    responses=error_responses(403, 404, 409),
)
async def reject_evaluator_version(
    evaluator_id: uuid.UUID,
    version: Annotated[int, Path(ge=1, le=plugins.INT32_MAX)],
    service: Annotated[PluginService, Depends(get_evaluator_service)],
    actor: Annotated[AuthContext, Depends(authorize)],
    body: EvaluatorVersionDecisionRequest | None = None,
) -> EvaluatorVersionResponse:
    """Reject an evaluator version that has run.

    Rejects a tested version or an accepted version that is not current. The
    version keeps its number and stays in the history. Clients observe HTTP
    200 on success, 403 when the evaluator is server-managed, 404 when the
    version does not exist, and 409 when it is the evaluator's current
    version, has not run yet (discard it instead), or was discarded.

    Args:
        evaluator_id: Id of the evaluator.
        version: Version number.
        service: Evaluator service.
        actor: Caller context.
        body: Evaluator version decision request, omitted means no note.

    Returns:
        Rejected version.
    """
    plugin_version = await service.reject_version(
        evaluator_id, version, actor=actor, note=body.note if body else None
    )
    return plugin_version_to_response(plugin_version, EvaluatorVersionResponse)


@router.post(
    "/{evaluator_id}/versions/{version}/discard",
    responses=error_responses(403, 404, 409),
)
async def discard_evaluator_version(
    evaluator_id: uuid.UUID,
    version: Annotated[int, Path(ge=1, le=plugins.INT32_MAX)],
    service: Annotated[PluginService, Depends(get_evaluator_service)],
    actor: Annotated[AuthContext, Depends(authorize)],
    body: EvaluatorVersionDecisionRequest | None = None,
) -> EvaluatorVersionResponse:
    """Discard an evaluator draft that never ran.

    Moves a writing or draft version to discarded, which never runs and can
    never be accepted or edited; it keeps its number and stays in the
    history. Discarding a discarded version again succeeds. Clients observe
    HTTP 200 on success, 403 when the evaluator is server-managed, 404 when
    the version does not exist, and 409 when the version has run (reject it
    instead).

    Args:
        evaluator_id: Id of the evaluator.
        version: Version number.
        service: Evaluator service.
        actor: Caller context.
        body: Evaluator version decision request, omitted means no note.

    Returns:
        Discarded version.
    """
    plugin_version = await service.discard_version(
        evaluator_id, version, actor=actor, note=body.note if body else None
    )
    return plugin_version_to_response(plugin_version, EvaluatorVersionResponse)
