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
"""Evaluator expectation DTO and filter conversions."""

import uuid

from kitaru.api_models.v1.evaluator_expectation import (
    EvaluatorCalibrationChanges,
    EvaluatorCalibrationCreateRequest,
    EvaluatorCalibrationLabelCount,
    EvaluatorCalibrationLabelMetric,
    EvaluatorCalibrationResponse,
    EvaluatorCalibrationRootCauseRef,
    EvaluatorCalibrationRootCauseSummary,
    EvaluatorCalibrationRow,
    EvaluatorCalibrationSplitSummary,
    EvaluatorCalibrationSummary,
    EvaluatorCalibrationVersionSplitSummary,
    EvaluatorCalibrationVersionSummary,
    EvaluatorExpectationCreateRequest,
    EvaluatorExpectationListParams,
    EvaluatorExpectationResponse,
    EvaluatorExpectationUpdateRequest,
    ExpectationSplit,
)
from kitaru.api_models.v1.ui import (
    AnswerCoverageResponse,
    CalibrationActivityResponse,
    EvaluatorCalibrationStatusResponse,
    ResultCalibrationStatusResponse,
)
from kitaru.server.adapters.rest.mapping.evaluations import evaluation_to_response
from kitaru.server.adapters.rest.mapping.filtering import filter_to_expression
from kitaru.server.application.interfaces.evaluation_repository import (
    EvaluationWithEvaluator,
)
from kitaru.server.application.models.evaluator_expectation import (
    EvaluatorExpectationCreate,
    EvaluatorExpectationFilter,
    EvaluatorExpectationUpdate,
)
from kitaru.server.application.models.job import EvaluationBatchCreate
from kitaru.server.application.models.plugin import EvaluatorConfigInput
from kitaru.server.domain.calibration_status import (
    CalibrationActivity,
    EvaluatorCalibrationStatus,
)
from kitaru.server.domain.evaluator_expectation import (
    CalibrationSplitSummary,
    CalibrationSummary,
    EvaluatorCalibration,
    EvaluatorExpectation,
)


def evaluator_expectation_create_to_command(
    body: EvaluatorExpectationCreateRequest,
) -> EvaluatorExpectationCreate:
    """Convert an evaluator expectation create request to its command.

    Args:
        body: Evaluator expectation create request.

    Returns:
        Create command.
    """
    return EvaluatorExpectationCreate(
        session_id=body.session_id,
        name=body.name,
        score=body.score,
        value=body.value,
        passed=body.passed,
        tolerance=body.tolerance,
        note=body.note,
        status=body.status,
        source=body.source,
        split=body.split,
    )


def evaluator_expectation_update_to_command(
    body: EvaluatorExpectationUpdateRequest,
) -> EvaluatorExpectationUpdate:
    """Convert an evaluator expectation update request to its command.

    Args:
        body: Evaluator expectation update request.

    Returns:
        Update command carrying only the fields the request set.
    """
    return EvaluatorExpectationUpdate.model_validate(
        {field: getattr(body, field) for field in body.model_fields_set}
    )


def evaluator_expectation_list_params_to_filter(
    evaluator_id: uuid.UUID, params: EvaluatorExpectationListParams
) -> EvaluatorExpectationFilter:
    """Convert evaluator expectation list params to the application filter.

    Args:
        evaluator_id: Id of the evaluator.
        params: Evaluator expectation list params.

    Returns:
        Evaluator expectation filter.
    """
    return EvaluatorExpectationFilter(
        evaluator_id=evaluator_id,
        expression=filter_to_expression(params.filter)
        if params.filter is not None
        else None,
        cursor=params.cursor,
        size=params.size,
        sort=params.sort,
    )


def evaluator_expectation_to_response(
    expectation: EvaluatorExpectation,
) -> EvaluatorExpectationResponse:
    """Convert an evaluator expectation entity to its response DTO.

    A hidden proposal keeps its stored result but the response withholds its
    expected fields and note, since each of them reveals what the agent
    proposed.

    Args:
        expectation: Stored evaluator expectation.

    Returns:
        Evaluator expectation response.
    """
    assert expectation.created is not None
    assert expectation.updated is not None
    hidden = expectation.proposal_hidden
    return EvaluatorExpectationResponse(
        id=expectation.id,
        owner_id=expectation.owner_id,
        evaluator_id=expectation.evaluator_id,
        session_id=expectation.session_id,
        name=expectation.name,
        score=None if hidden else expectation.score,
        value=None if hidden else expectation.value,
        passed=None if hidden else expectation.passed,
        tolerance=None if hidden else expectation.tolerance,
        note=None if hidden else expectation.note,
        status=expectation.status,
        source=expectation.source,
        split=expectation.split,
        proposal_hidden=hidden,
        created=expectation.created,
        updated=expectation.updated,
    )


def evaluator_calibration_create_to_command(
    evaluator_name: str,
    version: int,
    session_ids: list[uuid.UUID],
    body: EvaluatorCalibrationCreateRequest | None,
) -> EvaluationBatchCreate:
    """Convert an evaluator calibration create request to its batch command.

    Args:
        evaluator_name: Name of the evaluator.
        version: Version number.
        session_ids: Ids of the sessions to score.
        body: Evaluator calibration create request, None runs without params
            on the provider's default connection.

    Returns:
        Evaluation batch create command.
    """
    return EvaluationBatchCreate(
        input_session_ids=session_ids,
        evaluators=[
            EvaluatorConfigInput(
                evaluator=evaluator_name,
                version=version,
                params=body.params if body is not None else {},
                connection_id=body.connection_id if body is not None else None,
            )
        ],
    )


def _calibration_summary_to_response(
    summary: CalibrationSummary,
) -> EvaluatorCalibrationSummary:
    """Convert a calibration summary to its response DTO.

    Args:
        summary: Calibration summary.

    Returns:
        Evaluator calibration summary.
    """
    return EvaluatorCalibrationSummary(
        labeled=summary.labeled,
        proposed=summary.proposed,
        scored=summary.scored,
        compared=summary.compared,
        incomparable=summary.incomparable,
        matches=summary.matches,
        agreement=summary.agreement,
        agreement_low=summary.agreement_low,
        agreement_high=summary.agreement_high,
        coverage=summary.coverage,
        true_pass=summary.true_pass,
        false_pass=summary.false_pass,
        true_fail=summary.true_fail,
        false_fail=summary.false_fail,
        pass_recall=summary.pass_recall,
        failure_recall=summary.failure_recall,
        pass_precision=summary.pass_precision,
        failure_precision=summary.failure_precision,
        pass_f1=summary.pass_f1,
        failure_f1=summary.failure_f1,
        verdict_balanced_accuracy=summary.verdict_balanced_accuracy,
        verdict_macro_f1=summary.verdict_macro_f1,
        verdict_kappa=summary.verdict_kappa,
        verdict_mcc=summary.verdict_mcc,
        score_compared=summary.score_compared,
        score_within_tolerance=summary.score_within_tolerance,
        score_exact=summary.score_exact,
        score_mean_absolute_difference=summary.score_mean_absolute_difference,
        score_mean_difference=summary.score_mean_difference,
        score_root_mean_squared_difference=summary.score_root_mean_squared_difference,
        score_median_absolute_difference=summary.score_median_absolute_difference,
        score_max_absolute_difference=summary.score_max_absolute_difference,
        score_correlation=summary.score_correlation,
        score_rank_correlation=summary.score_rank_correlation,
        score_r_squared=summary.score_r_squared,
        label_macro_precision=summary.label_macro_precision,
        label_macro_recall=summary.label_macro_recall,
        label_macro_f1=summary.label_macro_f1,
        label_kappa=summary.label_kappa,
        label_counts=[
            EvaluatorCalibrationLabelCount(
                expected=item.expected, returned=item.returned, count=item.count
            )
            for item in summary.label_counts
        ],
        label_metrics=[
            EvaluatorCalibrationLabelMetric(
                label=item.label,
                expected=item.expected,
                returned=item.returned,
                matches=item.matches,
                precision=item.precision,
                recall=item.recall,
                f1=item.f1,
            )
            for item in summary.label_metrics
        ],
    )


def _calibration_split_summary_to_response(
    item: CalibrationSplitSummary,
) -> EvaluatorCalibrationSplitSummary:
    """Convert a calibration split summary to its response DTO.

    Args:
        item: Calibration summary of one set.

    Returns:
        Evaluator calibration split summary.
    """
    comparison = item.get_comparison()
    return EvaluatorCalibrationSplitSummary(
        split=item.split,
        summary=_calibration_summary_to_response(item.summary),
        compared_summary=_calibration_summary_to_response(item.compared_summary)
        if item.compared_summary is not None
        else None,
        changes=EvaluatorCalibrationChanges(
            fixed=item.changes.fixed,
            regressed=item.changes.regressed,
            still_wrong=item.changes.still_wrong,
            still_right=item.changes.still_right,
            newly_scored=item.changes.newly_scored,
        )
        if item.changes is not None
        else None,
        difference=comparison.difference if comparison is not None else None,
        labels_needed=comparison.labels_needed if comparison is not None else None,
        root_causes=[
            EvaluatorCalibrationRootCauseSummary(
                id=entry.id,
                title=entry.title,
                disagreements=entry.disagreements,
                compared_disagreements=entry.compared_disagreements,
                fixed=entry.fixed,
                regressed=entry.regressed,
            )
            for entry in item.root_causes
        ],
        unassigned_disagreements=item.unassigned_disagreements,
    )


def evaluator_calibration_to_response(
    calibration: EvaluatorCalibration,
    *,
    only_requested_split: bool = False,
) -> EvaluatorCalibrationResponse:
    """Convert an evaluator calibration to its response DTO.

    Args:
        calibration: Evaluator calibration.
        only_requested_split: Leave out the summaries of every set but the
            calibration's requested one, when it requested one.

    Returns:
        Evaluator calibration response.
    """

    def keep(split: ExpectationSplit) -> bool:
        return not (
            only_requested_split
            and calibration.split is not None
            and split != calibration.split
        )

    return EvaluatorCalibrationResponse(
        version=calibration.version,
        compared_version=calibration.compared_version,
        split=calibration.split,
        names=calibration.names,
        splits=[
            _calibration_split_summary_to_response(item)
            for item in calibration.splits
            if keep(item.split)
        ],
        versions=[
            EvaluatorCalibrationVersionSummary(
                version=item.version,
                splits=[
                    EvaluatorCalibrationVersionSplitSummary(
                        split=entry.split,
                        summary=_calibration_summary_to_response(entry.summary),
                    )
                    for entry in item.splits
                    if keep(entry.split)
                ],
            )
            for item in calibration.versions
        ],
        rows=[
            EvaluatorCalibrationRow(
                expectation=evaluator_expectation_to_response(row.expectation),
                evaluation=evaluation_to_response(
                    EvaluationWithEvaluator(
                        row.evaluation, calibration.evaluator_name, calibration.version
                    )
                )
                if row.evaluation is not None
                else None,
                agreement=row.agreement,
                compared_evaluation=evaluation_to_response(
                    EvaluationWithEvaluator(
                        row.compared_evaluation,
                        calibration.evaluator_name,
                        calibration.compared_version,
                    )
                )
                if row.compared_evaluation is not None
                else None,
                compared_agreement=row.compared_agreement,
                change=row.change,
                root_cause=EvaluatorCalibrationRootCauseRef(
                    id=row.root_cause.id, title=row.root_cause.title
                )
                if row.root_cause is not None
                else None,
                compared_root_cause=EvaluatorCalibrationRootCauseRef(
                    id=row.compared_root_cause.id, title=row.compared_root_cause.title
                )
                if row.compared_root_cause is not None
                else None,
            )
            for row in calibration.rows
        ],
        truncated=calibration.truncated,
    )


def evaluator_calibration_status_to_response(
    status: EvaluatorCalibrationStatus, activity: CalibrationActivity
) -> EvaluatorCalibrationStatusResponse:
    """Convert an evaluator calibration status to its response DTO.

    Args:
        status: Evaluator calibration status.
        activity: What is under way in the evaluator's calibration.

    Returns:
        Evaluator calibration status response.
    """
    return EvaluatorCalibrationStatusResponse(
        evaluator_id=status.evaluator_id,
        version=status.version,
        state=status.state,
        quality=status.quality,
        labeled_sessions=status.labeled_sessions,
        test_labels_needed=status.test_labels_needed,
        test_shortfall=status.test_shortfall,
        labeling_capped=status.labeling_capped,
        labeling_round_size=status.labeling_round_size,
        quality_result=status.quality_result,
        pending_version=status.pending_version,
        pending_state=status.pending_state,
        pending_quality=status.pending_quality,
        activity=CalibrationActivityResponse(
            scoring=activity.scoring,
            writing_version=activity.writing_version,
            auto_run_id=activity.auto_run_id,
            auto_run_status=activity.auto_run_status,
            labeling_round_id=activity.labeling_round_id,
        ),
        results=[
            ResultCalibrationStatusResponse(
                name=result.name,
                state=result.state,
                gaps=result.gaps,
                labeled=result.labeled,
                proposed=result.proposed,
                unscored=result.unscored,
                held_out_split=result.held_out_split,
                held_out_compared=result.held_out_compared,
                test_labels=result.test_labels,
                answers=[
                    AnswerCoverageResponse(
                        answer=item.answer,
                        labels=item.labels,
                        minimum=item.minimum,
                        verdict=item.verdict,
                    )
                    for item in result.answers
                ],
                failures=result.failures,
                failures_caught=result.failures_caught,
                misses_failures=result.misses_failures,
                agreement=result.agreement,
                quality=result.quality,
            )
            for result in status.results
        ],
    )
