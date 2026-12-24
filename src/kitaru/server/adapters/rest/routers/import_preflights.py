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
"""Import preflight routes."""

import uuid
from typing import Annotated

from fastapi import APIRouter, Depends, status

from kitaru.api_models.v1.import_preflight import (
    ImportPreflightCreateRequest,
    ImportPreflightResponse,
)
from kitaru.server.adapters.rest.dependencies import (
    authorize,
    get_ephemeral_worker_starter,
    get_import_preflight_service,
)
from kitaru.server.adapters.rest.ephemeral_workers import EphemeralWorkerStarter
from kitaru.server.adapters.rest.mapping.import_preflights import (
    import_preflight_create_to_command,
    import_preflight_to_response,
)
from kitaru.server.adapters.rest.responses import error_responses
from kitaru.server.adapters.rest.route import KitaruAPIRoute, idempotent
from kitaru.server.application.models.auth import AuthContext
from kitaru.server.application.services.import_preflight_service import (
    ImportPreflightService,
)

router = APIRouter(route_class=KitaruAPIRoute)


@router.post(
    "", status_code=status.HTTP_201_CREATED, responses=error_responses(400, 404, 409)
)
@idempotent
async def create_import_preflight(
    body: ImportPreflightCreateRequest,
    service: Annotated[ImportPreflightService, Depends(get_import_preflight_service)],
    starter: Annotated[EphemeralWorkerStarter, Depends(get_ephemeral_worker_starter)],
    actor: Annotated[AuthContext, Depends(authorize)],
) -> ImportPreflightResponse:
    """Check provider access and estimate an API import without creating sessions.

    Clients observe HTTP 201 when queued, 404 for an unknown importer,
    version, connection, or agent, and 422 for an invalid selection or budget.

    Args:
        body: Preflight create request.
        service: Preflight service.
        starter: Ephemeral worker starter.
        actor: Caller context.

    Returns:
        Queued preflight.
    """
    task = await service.create_preflight(
        import_preflight_create_to_command(body), actor=actor
    )
    await starter.start(task.job_id, trusted=True, actor=actor)
    return import_preflight_to_response(task)


@router.get("/{preflight_id}", responses=error_responses(404))
async def get_import_preflight(
    preflight_id: uuid.UUID,
    service: Annotated[ImportPreflightService, Depends(get_import_preflight_service)],
    actor: Annotated[AuthContext, Depends(authorize)],
) -> ImportPreflightResponse:
    """Get a provider check and volume estimate.

    Clients observe HTTP 200 on success and 404 for an unknown preflight.

    Args:
        preflight_id: Id of the preflight.
        service: Preflight service.
        actor: Caller context.

    Returns:
        Current preflight.
    """
    return import_preflight_to_response(
        await service.get_preflight(preflight_id, actor=actor)
    )
