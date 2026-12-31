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
"""Import preflight DTO conversions."""

from kitaru.api_models.v1.import_preflight import (
    ImportPreflightCreateRequest,
    ImportPreflightFailureReason,
    ImportPreflightResponse,
    ImportPreflightResult,
    ImportPreflightStatus,
)
from kitaru.api_models.v1.imports import ApiImportSource, ImportQuery
from kitaru.api_models.v1.task import TaskStatus
from kitaru.server.application.models.import_preflight import ImportPreflightCreate
from kitaru.server.domain.task import ImportPreflightTask

_STATUSES = {
    TaskStatus.PENDING: ImportPreflightStatus.PENDING,
    TaskStatus.CLAIMED: ImportPreflightStatus.RUNNING,
    TaskStatus.RUNNING: ImportPreflightStatus.RUNNING,
    TaskStatus.COMPLETED: ImportPreflightStatus.COMPLETED,
    TaskStatus.CANCELED: ImportPreflightStatus.CANCELED,
    TaskStatus.SKIPPED: ImportPreflightStatus.FAILED,
    TaskStatus.TIMED_OUT: ImportPreflightStatus.FAILED,
    TaskStatus.ABANDONED: ImportPreflightStatus.FAILED,
    TaskStatus.FAILED: ImportPreflightStatus.FAILED,
}


def import_preflight_create_to_command(
    body: ImportPreflightCreateRequest,
) -> ImportPreflightCreate:
    """Convert an API selection and sampling budget to a command.

    Args:
        body: Import preflight request.

    Returns:
        Preflight creation command.
    """
    return ImportPreflightCreate(
        importer=body.importer,
        version=body.version,
        agent_id=body.agent_id,
        connection_id=body.source.connection_id,
        query=body.source.query.model_dump(mode="json", exclude_unset=True),
        params=body.params,
        budget=body.budget,
        windows=body.windows,
    )


def import_preflight_to_response(task: ImportPreflightTask) -> ImportPreflightResponse:
    """Expose the preflight task status and completed result.

    Args:
        task: Stored preflight task.

    Returns:
        Preflight response.
    """
    assert task.created is not None
    assert task.updated is not None
    return ImportPreflightResponse(
        id=task.id,
        job_id=task.job_id,
        created=task.created,
        updated=task.updated,
        status=_STATUSES[task.status],
        importer_version_id=task.plugin_version_id,
        agent_id=task.agent_id,
        connection_id=task.connection_id,
        source=ApiImportSource(
            query=ImportQuery.model_validate(task.query),
            connection_id=task.connection_id,
        ),
        params=task.params,
        budget=task.budget,
        windows=task.windows,
        result=ImportPreflightResult.model_validate(task.result)
        if task.status is TaskStatus.COMPLETED
        else None,
        error=task.error,
        failure_reason=ImportPreflightFailureReason.NO_WORKER
        if task.expired_unclaimed
        else None,
    )
