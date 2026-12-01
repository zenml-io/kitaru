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


class EvaluatorCalibrationSummary(ResponseModel):
    """Evaluator calibration summary."""

    labeled: int = Field(description="Expectations.")
    scored: int = Field(description="Expectations the version has an evaluation for.")
    compared: int = Field(
        description="Scored expectations sharing a channel with their evaluation."
    )
    matches: int = Field(
        description="Compared expectations the evaluation agrees with."
    )
    false_pass: int = Field(description="Expectations of a fail the evaluation passed.")
    false_fail: int = Field(description="Expectations of a pass the evaluation failed.")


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


class EvaluatorCalibrationResponse(ResponseModel):
    """Evaluator calibration response."""

    names: list[str] = Field(
        description="Every evaluation name the evaluator has an expectation for."
    )
    summary: EvaluatorCalibrationSummary = Field(
        description="Summary over every expectation of the version."
    )
    compared_summary: EvaluatorCalibrationSummary | None = Field(
        default=None,
        description="Summary over every expectation of the compared version.",
    )
    rows: list[EvaluatorCalibrationRow] = Field(
        description="Expectations, mismatches first."
    )
    truncated: bool = Field(description="Whether rows were left out.")
