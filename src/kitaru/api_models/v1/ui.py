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
from kitaru.api_models.v1.calibration_auto_run import CalibrationAutoRunStatus
from kitaru.api_models.v1.evaluation import EvaluationResponse
from kitaru.api_models.v1.evaluator_expectation import (
    CalibrationGap,
    CalibrationQuality,
    CalibrationState,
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


class ResultCalibrationStatusResponse(ResponseModel):
    """Calibration status of one evaluator result."""

    name: str = Field(description="Result name.")
    state: CalibrationState = Field(description="How far calibration has come.")
    gaps: list[CalibrationGap] = Field(
        description="Why the confirmed expectations are not yet enough, empty "
        "unless the state is needs_labels."
    )
    labeled: int = Field(description="Number of confirmed expectations.")
    proposed: int = Field(description="Number of expectations awaiting review.")
    unscored: int = Field(
        description="Number of confirmed expectations the version has not scored."
    )
    held_out_split: ExpectationSplit | None = Field(
        description="Set the agreement is measured on, the test set when the "
        "version compared any of it, else the validation set."
    )
    held_out_compared: int = Field(
        description="Number of held-out expectations the agreement covers."
    )
    agreement: float | None = Field(
        description="Share of held-out expectations matched, null before the "
        "result has enough expectations or any is compared."
    )
    quality: CalibrationQuality | None = Field(
        description="Band of the agreement: good from 0.9, weak from 0.75, poor below."
    )


class CalibrationActivityResponse(ResponseModel):
    """What is under way in an evaluator's calibration."""

    scoring: bool = Field(description="A calibration run is still scoring.")
    writing_version: int | None = Field(
        description="Newest draft still being written or not yet run."
    )
    auto_run_id: uuid.UUID | None = Field(
        description="Running or paused auto-calibrate run."
    )
    auto_run_status: CalibrationAutoRunStatus | None = Field(
        description="Status of that auto-calibrate run."
    )
    labeling_round_id: uuid.UUID | None = Field(
        description="Running labeling round, whose progress the labeling "
        "rounds endpoint reports."
    )


class EvaluatorCalibrationStatusResponse(ResponseModel):
    """Calibration status of an evaluator's current version."""

    evaluator_id: uuid.UUID = Field(description="Id of the evaluator.")
    version: int | None = Field(
        description="Latest version number, null when the evaluator has none."
    )
    state: CalibrationState = Field(
        description="State of the least calibrated result it applies to, "
        "not_applicable when it applies to none, not_calibrated when no "
        "result is known."
    )
    quality: CalibrationQuality | None = Field(
        description="Quality band of the least calibrated result."
    )
    results: list[ResultCalibrationStatusResponse] = Field(
        description="Status of each result the version declares or has "
        "expectations for, by name."
    )
    pending_version: int | None = Field(
        default=None,
        description="Newest tested version waiting for a person to use or "
        "keep it, null when none waits.",
    )
    pending_state: CalibrationState | None = Field(
        default=None, description="Calibration state of the pending version."
    )
    pending_quality: CalibrationQuality | None = Field(
        default=None, description="Quality band of the pending version."
    )
    activity: CalibrationActivityResponse = Field(
        description="What is under way in the evaluator's calibration."
    )


class SampleDataCreateRequest(RequestModel):
    """Sample data create request."""

    agent_name: str | None = Field(
        default=None, description="Agent name, None uses the sample data's agent name."
    )


class SampleDataResponse(ResponseModel):
    """Sample data response."""

    agent_id: uuid.UUID = Field(description="Agent the sample data was seeded under.")
