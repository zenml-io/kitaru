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
"""UI API models."""

import uuid

from pydantic import Field

from kitaru.api_models.v1.base import RequestModel, ResponseModel
from kitaru.api_models.v1.evaluation import EvaluationResponse
from kitaru.api_models.v1.evaluator_expectation import (
    EvaluatorExpectationResponse,
    ExpectationAgreement,
    ExpectationChange,
    ExpectationSplit,
)
from kitaru.api_models.v1.experiment_run import (
    EvaluationAggregateResponse as EvaluationAggregateResponse,
)
from kitaru.api_models.v1.experiment_run import (
    EvaluationStats as EvaluationStats,
)
from kitaru.api_models.v1.experiment_run import (
    EvaluationValue as EvaluationValue,
)
from kitaru.api_models.v1.experiment_run import (
    ReplayEvaluationValues as ReplayEvaluationValues,
)
from kitaru.api_models.v1.session import SessionDetailResponse, SessionResponse


class SessionWithEvaluationsResponse(ResponseModel):
    """Session with evaluations response."""

    session: SessionResponse = Field(description="Session.")
    evaluations: list[EvaluationResponse] = Field(
        description="Every evaluation of the session, newest first."
    )


class SessionDetailWithEvaluationsResponse(ResponseModel):
    """Session detail with evaluations response."""

    session: SessionDetailResponse = Field(description="Session.")
    evaluations: list[EvaluationResponse] = Field(
        description="Every evaluation of the session, newest first."
    )


class SampleDataCreateRequest(RequestModel):
    """Sample data create request."""

    agent_name: str | None = Field(
        default=None, description="Agent name, None uses the sample data's agent name."
    )


class SampleDataResponse(ResponseModel):
    """Sample data response."""

    agent_id: uuid.UUID = Field(description="Agent the sample data was seeded under.")


class EvaluatorCalibrationLabelCount(ResponseModel):
    """Evaluator calibration label count."""

    expected: str = Field(description="Expected label.")
    returned: str = Field(description="Label the evaluation returned.")
    count: int = Field(description="Expectations with this pair of labels.")


class EvaluatorCalibrationSummary(ResponseModel):
    """Evaluator calibration summary."""

    labeled: int = Field(description="Confirmed expectations.")
    proposed: int = Field(description="Expectations awaiting confirmation.")
    scored: int = Field(
        description="Confirmed expectations the version has an evaluation for."
    )
    compared: int = Field(
        description="Scored expectations sharing a channel with their evaluation."
    )
    incomparable: int = Field(
        description="Scored expectations sharing no channel with their evaluation."
    )
    matches: int = Field(
        description="Compared expectations the evaluation agrees with."
    )
    agreement: float | None = Field(
        default=None, description="Share of compared expectations that match."
    )
    true_pass: int = Field(description="Expectations of a pass the evaluation passed.")
    false_pass: int = Field(description="Expectations of a fail the evaluation passed.")
    true_fail: int = Field(description="Expectations of a fail the evaluation failed.")
    false_fail: int = Field(description="Expectations of a pass the evaluation failed.")
    pass_recall: float | None = Field(
        default=None, description="Share of expected passes the evaluation passed."
    )
    failure_recall: float | None = Field(
        default=None, description="Share of expected fails the evaluation failed."
    )
    score_mean_absolute_difference: float | None = Field(
        default=None,
        description="Mean distance between expected and returned scores.",
    )
    label_counts: list[EvaluatorCalibrationLabelCount] = Field(
        description="Expectations compared on a label, by expected and returned label."
    )


class EvaluatorCalibrationChanges(ResponseModel):
    """Evaluator calibration changes."""

    fixed: int = Field(description="Mismatches of the compared version that match.")
    regressed: int = Field(description="Matches of the compared version that mismatch.")
    still_wrong: int = Field(description="Mismatches of both versions.")
    still_right: int = Field(description="Matches of both versions.")
    newly_scored: int = Field(
        description="Expectations only the calibrated version has an evaluation for."
    )


class EvaluatorCalibrationSplitSummary(ResponseModel):
    """Evaluator calibration split summary."""

    split: ExpectationSplit = Field(description="Set.")
    summary: EvaluatorCalibrationSummary = Field(
        description="Summary over every confirmed expectation of the set."
    )
    compared_summary: EvaluatorCalibrationSummary | None = Field(
        default=None,
        description="Summary of the compared version over the same expectations.",
    )
    changes: EvaluatorCalibrationChanges | None = Field(
        default=None, description="Agreement changes since the compared version."
    )


class EvaluatorCalibrationVersionSplitSummary(ResponseModel):
    """Evaluator calibration version split summary."""

    split: ExpectationSplit = Field(description="Set.")
    summary: EvaluatorCalibrationSummary = Field(
        description="Summary over every confirmed expectation of the set."
    )


class EvaluatorCalibrationVersionSummary(ResponseModel):
    """Evaluator calibration version summary."""

    version: int = Field(description="Version number.")
    splits: list[EvaluatorCalibrationVersionSplitSummary] = Field(
        description="Summary of each set in the order train, validation, test."
    )


class EvaluatorCalibrationRow(ResponseModel):
    """Evaluator calibration row."""

    expectation: EvaluatorExpectationResponse = Field(description="Expectation.")
    evaluation: EvaluationResponse | None = Field(
        default=None,
        description="Newest evaluation of the version for the session and name.",
    )
    agreement: ExpectationAgreement | None = Field(
        default=None, description="Agreement of the evaluation with the expectation."
    )
    compared_evaluation: EvaluationResponse | None = Field(
        default=None,
        description=(
            "Newest evaluation of the compared version for the session and name."
        ),
    )
    compared_agreement: ExpectationAgreement | None = Field(
        default=None,
        description="Agreement of the compared evaluation with the expectation.",
    )
    change: ExpectationChange | None = Field(
        default=None, description="Change of the agreement since the compared version."
    )


class EvaluatorCalibrationResponse(ResponseModel):
    """Evaluator calibration response."""

    version: int = Field(description="Calibrated version number.")
    compared_version: int | None = Field(
        default=None, description="Version number compared against."
    )
    split: ExpectationSplit | None = Field(
        default=None, description="Set the rows are limited to."
    )
    names: list[str] = Field(
        description="Every evaluation name the evaluator has an expectation for."
    )
    splits: list[EvaluatorCalibrationSplitSummary] = Field(
        description="Summary of each set in the order train, validation, test."
    )
    versions: list[EvaluatorCalibrationVersionSummary] = Field(
        description="Summary of every version of the evaluator, oldest first."
    )
    rows: list[EvaluatorCalibrationRow] = Field(
        description="Confirmed expectations, regressions and mismatches first."
    )
    truncated: bool = Field(description="Whether rows were left out.")
