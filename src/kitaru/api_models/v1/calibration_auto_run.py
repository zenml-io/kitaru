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
"""Calibration auto run API models."""

import uuid
from enum import StrEnum

from pydantic import Field

from kitaru.api_models.v1.base import (
    ListParams,
    OwnedResponseModel,
    RequestModel,
    ResponseModel,
)
from kitaru.api_models.v1.evaluator_expectation import CalibrationRunStatus
from kitaru.api_models.v1.plugin import PluginVersionState

INT32_MAX = 2**31 - 1
DEFAULT_MAX_ROUNDS = 5
MAX_ROUNDS_LIMIT = 20


class CalibrationAutoRunStatus(StrEnum):
    """Status of a calibration auto run.

    ``stopped`` while the best version is scored on the test set after a
    stop rule fired or a person finished the run, then ``completed`` once
    that scoring ended, or ``failed`` when it failed, was canceled, or could
    not start.
    """

    RUNNING = "running"
    PAUSED = "paused"
    STOPPED = "stopped"
    COMPLETED = "completed"
    FAILED = "failed"


class CalibrationAutoRunStopReason(StrEnum):
    """Stop rule that ended a calibration auto run, or a person finishing it."""

    TARGET_REACHED = "target_reached"
    NO_PROGRESS = "no_progress"
    OUT_OF_SIGNAL = "out_of_signal"
    BUDGET = "budget"
    FINISHED_BY_USER = "finished_by_user"


class CalibrationAutoRunAction(StrEnum):
    """What the agent driving a calibration auto run does next."""

    CONTINUE = "continue"
    WAIT = "wait"
    STOP = "stop"


class CalibrationAutoRunReason(StrEnum):
    """Why a calibration auto run step waits or stops.

    Stop reasons name the stop rule, ``finished_by_user``, or ``paused``.
    Wait reasons describe the reported version's train and validation
    calibration runs: missing ones must be started, running ones awaited,
    and failed ones started again.
    """

    TARGET_REACHED = "target_reached"
    NO_PROGRESS = "no_progress"
    OUT_OF_SIGNAL = "out_of_signal"
    BUDGET = "budget"
    FINISHED_BY_USER = "finished_by_user"
    PAUSED = "paused"
    CALIBRATION_MISSING = "calibration_missing"
    CALIBRATION_RUNNING = "calibration_running"
    CALIBRATION_FAILED = "calibration_failed"


class CalibrationAutoRunCheck(StrEnum):
    """Condition a calibration auto run needs before it starts."""

    START_VERSION_CALIBRATED = "start_version_calibrated"
    VALIDATION_LABELS = "validation_labels"
    TRAIN_DISAGREEMENTS = "train_disagreements"
    TEST_LABELS = "test_labels"
    NO_ACTIVE_RUN = "no_active_run"


class CalibrationAutoRunCreateRequest(RequestModel):
    """Calibration auto run create request."""

    version: int | None = Field(
        default=None,
        ge=1,
        le=INT32_MAX,
        description="Version to start from, an omitted value starts from the "
        "current version.",
    )
    max_rounds: int = Field(
        default=DEFAULT_MAX_ROUNDS,
        ge=1,
        le=MAX_ROUNDS_LIMIT,
        description="Most new versions to write and test.",
    )
    target_agreement: float | None = Field(
        default=None,
        gt=0,
        le=1,
        description="Validation agreement that stops the run early, as a "
        "fraction of all validation labels, unscored ones counting as misses; "
        "omitted runs until another stop rule fires.",
    )
    connection_id: uuid.UUID | None = Field(
        default=None,
        description="Credential connection for the final test scoring, an "
        "omitted value resolves to the provider's default.",
    )


class CalibrationAutoRunNextRequest(RequestModel):
    """Calibration auto run next request."""

    version: int | None = Field(
        default=None,
        ge=1,
        le=INT32_MAX,
        description="Version written this round, calibrated on train and "
        "validation; omitted asks for the current instruction only.",
    )


class CalibrationAutoRunListParams(ListParams):
    """Calibration auto run list params."""


class CalibrationAutoRunCheckResult(ResponseModel):
    """Result of one start check."""

    check: CalibrationAutoRunCheck = Field(description="Checked condition.")
    passed: bool = Field(description="Whether the condition holds.")
    required: int = Field(description="Least count the condition needs.")
    actual: int = Field(description="Count found.")
    message: str = Field(description="Explanation for people.")


class CalibrationAutoRunEstimate(ResponseModel):
    """Estimated scoring cost of a calibration auto run."""

    max_rounds: int = Field(description="Most rounds the run may take.")
    scorings_per_round: int = Field(
        description="Session scorings of one round, train plus validation labels."
    )
    test_scorings: int = Field(description="Session scorings of the final test.")
    total_scorings: int = Field(
        description="Session scorings if every round runs, plus the final test."
    )


class CalibrationAutoRunPreflightResponse(ResponseModel):
    """Calibration auto run preflight response."""

    evaluator_id: uuid.UUID = Field(description="Evaluator to calibrate.")
    version: int = Field(description="Version the run would start from.")
    ok: bool = Field(description="Whether every check passed.")
    checks: list[CalibrationAutoRunCheckResult] = Field(description="Start checks.")
    estimate: CalibrationAutoRunEstimate = Field(description="Cost estimate.")


class CalibrationAutoRunRoundResponse(ResponseModel):
    """One tested version of a calibration auto run."""

    round: int = Field(description="Round number, 0 for the start version.")
    version: int = Field(description="Version number.")
    description: str | None = Field(
        default=None, description="Change the version makes."
    )
    calibrated_from: int | None = Field(
        default=None, description="Version the version was drafted from."
    )
    train_run_id: uuid.UUID | None = Field(
        default=None, description="Train calibration run."
    )
    validation_run_id: uuid.UUID | None = Field(
        default=None, description="Validation calibration run."
    )
    validation_matches: int = Field(
        description="Validation labels the version got right."
    )
    validation_labels: int = Field(description="Validation labels scored against.")
    validation_agreement: float | None = Field(
        default=None,
        description="Validation matches over all labels, unscored ones counting "
        "as misses.",
    )
    train_disagreements: int = Field(description="Train labels the version got wrong.")
    best: bool = Field(description="Whether this is the best version so far.")


class CalibrationAutoRunCurrentResponse(ResponseModel):
    """Version being written or tested in the round in progress."""

    version: int = Field(description="Version number.")
    description: str | None = Field(
        default=None, description="Change the version makes."
    )
    state: PluginVersionState = Field(description="Lifecycle state.")
    labels: int = Field(description="Train and validation labels its runs score.")
    scored: int = Field(description="Labels scored so far.")


class CalibrationAutoRunTestResponse(ResponseModel):
    """Final test scoring of the best version."""

    run_id: uuid.UUID = Field(description="Test calibration run.")
    version: int = Field(description="Version scored.")
    status: CalibrationRunStatus = Field(description="Status of the scoring.")
    matches: int | None = Field(
        default=None, description="Test labels the version got right once scored."
    )
    labels: int | None = Field(default=None, description="Test labels scored against.")
    agreement: float | None = Field(
        default=None, description="Test matches over labels."
    )


class CalibrationAutoRunResponse(OwnedResponseModel):
    """Calibration auto run response."""

    id: uuid.UUID = Field(description="Calibration auto run id.")
    evaluator_id: uuid.UUID = Field(description="Evaluator calibrated.")
    start_version: int = Field(description="Version the run started from.")
    status: CalibrationAutoRunStatus = Field(description="Status.")
    max_rounds: int = Field(description="Most new versions to write and test.")
    target_agreement: float | None = Field(
        default=None,
        description="Validation agreement over all labels that stops the run early.",
    )
    connection_id: uuid.UUID | None = Field(
        default=None, description="Credential connection for the final test."
    )
    rounds_done: int = Field(description="New versions tested so far.")
    best_version: int = Field(description="Version with the best validation result.")
    stop_reason: CalibrationAutoRunStopReason | None = Field(
        default=None, description="Stop rule that ended the run."
    )
    rounds: list[CalibrationAutoRunRoundResponse] = Field(
        description="Tested versions, start version first."
    )
    current: CalibrationAutoRunCurrentResponse | None = Field(
        default=None, description="Version of the round in progress."
    )
    test: CalibrationAutoRunTestResponse | None = Field(
        default=None, description="Final test scoring once the run stopped."
    )
    test_error: str | None = Field(
        default=None,
        description="Why the test scoring of the best version could not start, "
        "set instead of test when the run failed that way.",
    )
    generalizes: bool | None = Field(
        default=None,
        description="Whether the best version holds up on the test set, set "
        "once its test scoring completed. For a run that stopped on its "
        "target: whether the test agreement also reaches the target. "
        "Otherwise false only when the test agreement is clearly lower than "
        "the validation agreement, that is when their 95% Wilson ranges do "
        "not overlap and test is below.",
    )


class CalibrationAutoRunStepResponse(ResponseModel):
    """Instruction for the agent driving a calibration auto run."""

    action: CalibrationAutoRunAction = Field(description="What to do next.")
    reason: CalibrationAutoRunReason | None = Field(
        default=None, description="Why the run waits or stops."
    )
    round: int = Field(description="Round to write next, or the last round done.")
    base_version: int = Field(description="Version to draft the next version from.")
    pending_version: int | None = Field(
        default=None,
        description="Version drafted for this round but not reported yet, to "
        "finish instead of drafting another.",
    )
    auto_run: CalibrationAutoRunResponse = Field(description="Calibration auto run.")
