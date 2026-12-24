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
"""Calibration run DTO and filter conversions."""

import uuid

from kitaru.api_models.v1.evaluator_expectation import (
    CalibrationExpectedResult,
    CalibrationLabelChangeCounts,
    CalibrationLabelChangeResponse,
    CalibrationLabelChangesResponse,
    CalibrationRunListParams,
    CalibrationRunResponse,
)
from kitaru.server.application.models.calibration_run import CalibrationRunFilter
from kitaru.server.domain.calibration_run import (
    CalibrationLabelChange,
    CalibrationRun,
    CalibrationRunLabel,
)


def calibration_run_list_params_to_filter(
    evaluator_id: uuid.UUID, params: CalibrationRunListParams
) -> CalibrationRunFilter:
    """Convert calibration run list params to the application filter.

    Args:
        evaluator_id: Id of the evaluator.
        params: Calibration run list params.

    Returns:
        Calibration run filter.
    """
    return CalibrationRunFilter(
        evaluator_id=evaluator_id,
        version=params.version,
        split=params.split,
        cursor=params.cursor,
        size=params.size,
        sort=params.sort,
    )


def calibration_run_to_response(
    run: CalibrationRun, labels_current: bool | None = None
) -> CalibrationRunResponse:
    """Convert a calibration run entity to its response DTO.

    Args:
        run: Stored calibration run.
        labels_current: Whether the run's snapshot matches the set's expected
            results now, when known.

    Returns:
        Calibration run response.
    """
    assert run.created is not None
    assert run.updated is not None
    changes = run.label_changes
    return CalibrationRunResponse(
        id=run.id,
        owner_id=run.owner_id,
        evaluator_id=run.evaluator_id,
        version=run.version,
        compared_version=run.compared_version,
        split=run.split,
        params_hash=run.params_hash,
        status=run.status,
        started_at=run.started_at,
        finished_at=run.finished_at,
        job_ids=[job.job_id for job in run.jobs],
        labels=run.labels,
        previous_run_id=run.previous_run_id,
        label_changes=CalibrationLabelChangeCounts(
            added=changes.added, removed=changes.removed, changed=changes.changed
        )
        if changes is not None
        else None,
        labels_current=labels_current,
        created=run.created,
        updated=run.updated,
    )


def _expected_result_to_response(
    label: CalibrationRunLabel | None,
) -> CalibrationExpectedResult | None:
    """Convert a copied expectation to its expected result DTO.

    Args:
        label: Copied expectation, None when the run has none.

    Returns:
        Expected result, None without a copied expectation.
    """
    if label is None:
        return None
    return CalibrationExpectedResult(
        score=label.score,
        value=label.value,
        passed=label.passed,
        tolerance=label.tolerance,
    )


def calibration_label_changes_to_response(
    run: CalibrationRun, changes: list[CalibrationLabelChange]
) -> CalibrationLabelChangesResponse:
    """Convert a run's label changes to their response DTO.

    Args:
        run: Stored calibration run.
        changes: Changed expected results.

    Returns:
        Calibration label changes response.
    """
    return CalibrationLabelChangesResponse(
        run_id=run.id,
        previous_run_id=run.previous_run_id,
        changes=[
            CalibrationLabelChangeResponse(
                expectation_id=change.expectation_id,
                session_id=change.session_id,
                name=change.name,
                split=change.split,
                kind=change.kind,
                before=_expected_result_to_response(change.before),
                after=_expected_result_to_response(change.after),
            )
            for change in changes
        ],
    )
