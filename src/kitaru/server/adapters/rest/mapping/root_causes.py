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
"""Calibration root cause and evaluator version change DTO conversions."""

import uuid

from kitaru.api_models.v1.calibration_root_cause import (
    CalibrationRootCauseAssignment,
    CalibrationRootCauseAssignmentsResponse,
    CalibrationRootCauseAssignRequest,
    CalibrationRootCauseListParams,
    CalibrationRootCauseResponse,
    CalibrationRootCauseUpdateRequest,
    EvaluatorVersionChangeResponse,
    EvaluatorVersionChangesResponse,
    EvaluatorVersionChangesUpdateRequest,
)
from kitaru.server.application.models.calibration_root_cause import (
    CalibrationRootCauseAssign,
    CalibrationRootCauseFilter,
    CalibrationRootCauseGroup,
    CalibrationRootCauseUpdate,
    EvaluatorVersionChangeSet,
)
from kitaru.server.domain.calibration_root_cause import (
    CalibrationRootCause,
    RunRootCauses,
    VersionChanges,
)


def root_cause_list_params_to_filter(
    evaluator_id: uuid.UUID, params: CalibrationRootCauseListParams
) -> CalibrationRootCauseFilter:
    """Convert root cause list params to the application filter.

    Args:
        evaluator_id: Id of the evaluator.
        params: Root cause list params.

    Returns:
        Root cause filter.
    """
    return CalibrationRootCauseFilter(
        evaluator_id=evaluator_id,
        cursor=params.cursor,
        size=params.size,
        sort=params.sort,
    )


def root_cause_update_to_command(
    body: CalibrationRootCauseUpdateRequest,
) -> CalibrationRootCauseUpdate:
    """Convert a root cause update request to its command.

    Args:
        body: Root cause update request.

    Returns:
        Update command carrying only the fields the request set.
    """
    return CalibrationRootCauseUpdate.model_validate(
        {field: getattr(body, field) for field in body.model_fields_set}
    )


def root_cause_assign_to_command(
    body: CalibrationRootCauseAssignRequest,
) -> CalibrationRootCauseAssign:
    """Convert a root cause assign request to its command.

    Args:
        body: Root cause assign request.

    Returns:
        Assign command.
    """
    return CalibrationRootCauseAssign(
        groups=[
            CalibrationRootCauseGroup(
                root_cause_id=group.root_cause_id,
                title=group.title,
                description=group.description,
                expectation_ids=group.expectation_ids,
            )
            for group in body.root_causes
        ],
        unassign_expectation_ids=body.unassign_expectation_ids,
        replace=body.replace,
        source=body.source,
    )


def version_changes_update_to_commands(
    body: EvaluatorVersionChangesUpdateRequest,
) -> list[EvaluatorVersionChangeSet]:
    """Convert a version changes update request to its commands.

    Args:
        body: Version changes update request.

    Returns:
        One change line command per item, in request order.
    """
    return [
        EvaluatorVersionChangeSet(
            root_cause_id=item.root_cause_id, title=item.title, change=item.change
        )
        for item in body.changes
    ]


def root_cause_to_response(
    root_cause: CalibrationRootCause,
) -> CalibrationRootCauseResponse:
    """Convert a root cause entity to its response DTO.

    Args:
        root_cause: Stored root cause.

    Returns:
        Root cause response.
    """
    assert root_cause.created is not None
    assert root_cause.updated is not None
    return CalibrationRootCauseResponse(
        id=root_cause.id,
        owner_id=root_cause.owner_id,
        evaluator_id=root_cause.evaluator_id,
        title=root_cause.title,
        description=root_cause.description,
        source=root_cause.source,
        created=root_cause.created,
        updated=root_cause.updated,
    )


def run_root_causes_to_response(
    run_root_causes: RunRootCauses,
) -> CalibrationRootCauseAssignmentsResponse:
    """Convert a run's assignments to their response DTO.

    Args:
        run_root_causes: Assignments of a calibration run.

    Returns:
        Root cause assignments response.
    """
    return CalibrationRootCauseAssignmentsResponse(
        run_id=run_root_causes.run_id,
        assignments=[
            CalibrationRootCauseAssignment(
                expectation_id=item.expectation_id, root_cause_id=item.root_cause_id
            )
            for item in run_root_causes.assignments
        ],
        root_causes=[
            root_cause_to_response(item) for item in run_root_causes.root_causes
        ],
    )


def version_changes_to_response(
    version_changes: VersionChanges,
) -> EvaluatorVersionChangesResponse:
    """Convert a version's change lines to their response DTO.

    Args:
        version_changes: Change lines of an evaluator version.

    Returns:
        Evaluator version changes response.
    """
    return EvaluatorVersionChangesResponse(
        evaluator_id=version_changes.evaluator_id,
        version=version_changes.version,
        editable=version_changes.editable,
        changes=[
            EvaluatorVersionChangeResponse(
                root_cause_id=change.root_cause_id,
                root_cause_title=version_changes.root_causes[
                    change.root_cause_id
                ].title,
                change=change.change,
            )
            for change in version_changes.changes
        ],
    )
