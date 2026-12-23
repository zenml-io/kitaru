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
from datetime import datetime

from pydantic import ConfigDict, Field

from kitaru.api_models.v1.base import CursorParams, RequestModel, ResponseModel
from kitaru.api_models.v1.calibration_auto_run import CalibrationAutoRunStatus
from kitaru.api_models.v1.evaluation import EvaluationResponse
from kitaru.api_models.v1.evaluator_expectation import (
    CalibrationGap,
    CalibrationQuality,
    CalibrationState,
    ExpectationSplit,
    SessionLabelStatus,
    SessionVerdict,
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


class AnswerCoverageResponse(ResponseModel):
    """How many test labels expect one answer of a result."""

    answer: str = Field(description="Pass, Fail, or a label of the result.")
    labels: int = Field(description="Confirmed test expectations with this answer.")
    minimum: int = Field(description="How many it takes to judge the result on it.")
    verdict: bool = Field(
        default=False, description="Whether the answer is Pass or Fail."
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
    test_labels: int = Field(
        default=0, description="Number of confirmed expectations in the test set."
    )
    answers: list[AnswerCoverageResponse] = Field(
        description="Test labels per answer, empty for a score or free text."
    )
    failures: int = Field(
        description="Number of those expectations that expect a failure."
    )
    failures_caught: int = Field(
        description="Number of expected failures the version also failed."
    )
    misses_failures: bool = Field(
        default=False,
        description="Whether the version catches too few expected failures, "
        "which makes the result weak whatever its agreement.",
    )
    agreement: float | None = Field(
        description="Share of held-out expectations matched, null before the "
        "result has enough expectations or any is compared."
    )
    quality: CalibrationQuality | None = Field(
        description="Band of the agreement: good from 0.9, usable from 0.8, weak "
        "below or when under 0.8 of at least 5 expected failures are caught."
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
    labeled_sessions: int = Field(
        description="Number of sessions with a confirmed expectation."
    )
    test_labels_needed: int = Field(
        description="Sessions still to label before the test set can tell how "
        "good the version is, 0 once it can or while nothing is measured."
    )
    test_shortfall: int = Field(
        default=0,
        description="Sessions the test set lacks, without the most sessions "
        "asked for that holds test_labels_needed.",
    )
    labeling_capped: bool = Field(
        default=False,
        description="Whether the evaluator has as many labeled sessions as are "
        "asked for.",
    )
    labeling_round_size: int = Field(
        default=0, description="Sessions the next round of labeling asks for."
    )
    quality_result: str | None = Field(
        default=None,
        description="Name of the result whose quality is the evaluator's, "
        "null without a quality.",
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


class CalibrationSessionListParams(CursorParams):
    """Calibration session list params."""

    size: int = Field(default=50, ge=1, le=200, description="Items per page.")
    agent_id: uuid.UUID | None = Field(
        default=None,
        description="Agent whose sessions to list, required for an evaluator "
        "scoped to no agent and, for one scoped to an agent, that agent.",
    )
    verdict: SessionVerdict | None = Field(
        default=None,
        description="Keep the sessions the current version gave this verdict.",
    )
    tag: str | None = Field(
        default=None, description="Keep the sessions carrying this tag."
    )
    labeled: bool | None = Field(
        default=None,
        description="Keep the sessions whose label status is confirmed (true) "
        "or not (false).",
    )


class CalibrationSessionResponse(ResponseModel):
    """Session a person can label for an evaluator."""

    session_id: uuid.UUID = Field(description="Session id.")
    title: str | None = Field(description="Session name, null when unnamed.")
    number: int = Field(description="Session number within the agent.")
    created: datetime = Field(description="When the session was stored.")
    split: ExpectationSplit | None = Field(
        description="Set of the session's expectations, null when it has none."
    )
    label_status: SessionLabelStatus = Field(
        description="none without expectations, proposed while one awaits a "
        "person's review, confirmed when every one is confirmed."
    )
    verdict: SessionVerdict | None = Field(
        description="Verdict of the evaluator's current version: fail when "
        "the newest evaluation of any result failed, pass when every one "
        "carrying a verdict passed, null when none carries a verdict."
    )


class CalibrationSessionCountsResponse(ResponseModel):
    """Counts over every session matching the filters."""

    # Name the verdict counts by alias because pass is a Python keyword.
    model_config = ConfigDict(protected_namespaces=(), populate_by_name=True)

    total: int = Field(description="Number of matching sessions.")
    labeled: int = Field(description="Number of those whose labels are confirmed.")
    unlabeled: int = Field(
        default=0, description="Number of those with neither a label nor a proposal."
    )
    passed: int = Field(
        alias="pass",
        description="Number of those the current version passed.",
    )
    failed: int = Field(
        alias="fail",
        description="Number of those the current version failed.",
    )


class CalibrationSessionPageResponse(ResponseModel):
    """Page of calibration sessions with counts over every page."""

    items: list[CalibrationSessionResponse] = Field(
        description="Sessions on this page, newest first."
    )
    next_cursor: str | None = Field(
        description="Cursor for the next page, null on the last page."
    )
    counts: CalibrationSessionCountsResponse = Field(
        description="Counts over every session matching the filters."
    )


class SampleDataCreateRequest(RequestModel):
    """Sample data create request."""

    agent_name: str | None = Field(
        default=None, description="Agent name, None uses the sample data's agent name."
    )


class SampleDataResponse(ResponseModel):
    """Sample data response."""

    agent_id: uuid.UUID = Field(description="Agent the sample data was seeded under.")
