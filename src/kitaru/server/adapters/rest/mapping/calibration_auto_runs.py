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
"""Calibration auto run DTO and filter conversions."""

import uuid

from kitaru.api_models.v1.calibration_auto_run import (
    CalibrationAutoRunCheckResult,
    CalibrationAutoRunCreateRequest,
    CalibrationAutoRunCurrentResponse,
    CalibrationAutoRunEstimate,
    CalibrationAutoRunListParams,
    CalibrationAutoRunPreflightResponse,
    CalibrationAutoRunResponse,
    CalibrationAutoRunRoundResponse,
    CalibrationAutoRunStepResponse,
    CalibrationAutoRunTestResponse,
)
from kitaru.server.application.models.calibration_auto_run import (
    CalibrationAutoRunCreate,
    CalibrationAutoRunFilter,
)
from kitaru.server.domain.calibration_auto_run import (
    CalibrationAutoRunDecision,
    CalibrationAutoRunPreflight,
    CalibrationAutoRunReport,
    CalibrationAutoRunRound,
)


def calibration_auto_run_list_params_to_filter(
    evaluator_id: uuid.UUID, params: CalibrationAutoRunListParams
) -> CalibrationAutoRunFilter:
    """Convert auto run list params to the application filter.

    Args:
        evaluator_id: Id of the evaluator.
        params: Auto run list params.

    Returns:
        Auto run filter.
    """
    return CalibrationAutoRunFilter(
        evaluator_id=evaluator_id,
        cursor=params.cursor,
        size=params.size,
        sort=params.sort,
    )


def calibration_auto_run_create_to_command(
    body: CalibrationAutoRunCreateRequest,
) -> CalibrationAutoRunCreate:
    """Convert an auto run create request to its command.

    Args:
        body: Auto run create request.

    Returns:
        Auto run create command.
    """
    return CalibrationAutoRunCreate(
        version=body.version,
        max_rounds=body.max_rounds,
        target_agreement=body.target_agreement,
        connection_id=body.connection_id,
    )


def calibration_auto_run_preflight_to_response(
    evaluator_id: uuid.UUID, preflight: CalibrationAutoRunPreflight
) -> CalibrationAutoRunPreflightResponse:
    """Convert a preflight result to its response DTO.

    Args:
        evaluator_id: Id of the evaluator.
        preflight: Start checks and cost estimate.

    Returns:
        Preflight response.
    """
    estimate = preflight.estimate
    return CalibrationAutoRunPreflightResponse(
        evaluator_id=evaluator_id,
        version=preflight.version,
        ok=not preflight.failed_checks,
        checks=[
            CalibrationAutoRunCheckResult(
                check=check.check,
                passed=check.passed,
                required=check.required,
                actual=check.actual,
                message=check.message,
            )
            for check in preflight.checks
        ],
        estimate=CalibrationAutoRunEstimate(
            max_rounds=estimate.max_rounds,
            scorings_per_round=estimate.scorings_per_round,
            test_scorings=estimate.test_scorings,
            total_scorings=estimate.total_scorings,
        ),
    )


def _round_to_response(
    report: CalibrationAutoRunReport, item: CalibrationAutoRunRound, best: int
) -> CalibrationAutoRunRoundResponse:
    """Convert a round to its response DTO.

    Args:
        report: Auto run report holding the evaluator's versions.
        item: Round.
        best: Round number of the best round.

    Returns:
        Round response.
    """
    plugin_version = report.versions.get(item.version)
    return CalibrationAutoRunRoundResponse(
        round=item.round,
        version=item.version,
        description=plugin_version.description if plugin_version is not None else None,
        calibrated_from=plugin_version.calibrated_from
        if plugin_version is not None
        else None,
        train_run_id=item.train_run_id,
        validation_run_id=item.validation_run_id,
        validation_matches=item.validation_matches,
        validation_labels=item.validation_labels,
        validation_agreement=item.validation_agreement,
        train_disagreements=item.train_disagreements,
        best=item.round == best,
    )


def calibration_auto_run_to_response(
    report: CalibrationAutoRunReport,
) -> CalibrationAutoRunResponse:
    """Convert an auto run report to its response DTO.

    Args:
        report: Auto run report.

    Returns:
        Auto run response.
    """
    auto_run = report.auto_run
    assert auto_run.created is not None
    assert auto_run.updated is not None
    best = auto_run.get_best_round().round
    current = report.current
    test = report.test
    score = test.score if test is not None else None
    return CalibrationAutoRunResponse(
        id=auto_run.id,
        owner_id=auto_run.owner_id,
        evaluator_id=auto_run.evaluator_id,
        start_version=auto_run.start_version,
        status=report.status,
        max_rounds=auto_run.max_rounds,
        target_agreement=auto_run.target_agreement,
        connection_id=auto_run.connection_id,
        rounds_done=auto_run.rounds_done,
        best_version=auto_run.best_version,
        stop_reason=auto_run.stop_reason,
        rounds=[_round_to_response(report, item, best) for item in auto_run.rounds],
        current=CalibrationAutoRunCurrentResponse(
            version=current.version.version,
            description=current.version.description,
            state=current.version.state,
            labels=current.labels,
            scored=current.scored,
        )
        if current is not None
        else None,
        test=CalibrationAutoRunTestResponse(
            run_id=test.run_id,
            version=test.version,
            status=test.status,
            matches=score.matches if score is not None else None,
            labels=score.labels if score is not None else None,
            agreement=score.matches / score.labels
            if score is not None and score.labels
            else None,
        )
        if test is not None
        else None,
        generalizes=report.generalizes,
        created=auto_run.created,
        updated=auto_run.updated,
    )


def calibration_auto_run_step_to_response(
    decision: CalibrationAutoRunDecision, report: CalibrationAutoRunReport
) -> CalibrationAutoRunStepResponse:
    """Convert an instruction and the auto run after it to the step DTO.

    Args:
        decision: Instruction for the agent.
        report: Auto run report after the step.

    Returns:
        Step response.
    """
    return CalibrationAutoRunStepResponse(
        action=decision.action,
        reason=decision.reason,
        round=decision.round,
        base_version=decision.base_version,
        pending_version=report.current.version.version
        if report.current is not None
        else None,
        auto_run=calibration_auto_run_to_response(report),
    )
