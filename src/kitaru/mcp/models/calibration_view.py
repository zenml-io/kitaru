#  Copyright (c) ZenML GmbH 2026. All Rights Reserved.
#
#  Licensed under the Apache License, Version 2.0 (the "License");
"""Calibration workbench tool inputs and structured payload models."""

import uuid
from typing import Annotated, Literal

from pydantic import Field, model_validator

from kitaru.api_models.v1.base import FiniteFloat, JsonValue
from kitaru.api_models.v1.calibration_auto_run import MAX_ROUNDS_LIMIT
from kitaru.api_models.v1.evaluator_expectation import (
    ExpectationSplit,
    SessionVerdict,
)
from kitaru.mcp.models.common import (
    IDEMPOTENCY_KEY_DESCRIPTION,
    MCPModel,
    ToolResult,
)

CalibrationTab = Literal["overview", "review", "disagreements", "draft", "results"]


class CalibrationCapabilityContext(MCPModel):
    """Shared capability envelope describing the connected Kitaru deployment."""

    is_pro: bool = False
    server_version: str | None = None
    features: dict[str, bool] = Field(default_factory=dict)
    access_level: Literal["read-only", "standard", "destructive"] = "read-only"
    can_write: bool = False
    hosted: bool = False
    multi_workspace: bool = False
    dashboard_url: str | None = None
    brand_url: str | None = None


class CalibrationViewRequest(MCPModel):
    """Open the interactive calibration workbench for an evaluator.

    With no arguments the newest evaluator opens on its current or newest
    version. Held-out test-set agreement and labels stay inside the interactive
    workbench so the model never tunes against the test set.
    """

    evaluator_id: str | None = Field(
        default=None,
        min_length=1,
        max_length=255,
        description="Evaluator id or exact name. Opens the newest evaluator "
        "when omitted.",
    )
    version: int | None = Field(
        default=None,
        ge=1,
        description="Evaluator version number to inspect. Opens the current "
        "or newest version when omitted.",
    )
    tab: CalibrationTab | None = Field(
        default=None,
        description="Workbench section to open on: overview, review, "
        "disagreements, draft, or results.",
    )


class CalibrationEvaluatorsListRead(MCPModel):
    """List evaluators with their calibration status for the picker."""

    operation: Literal["list_evaluators"]
    size: int = Field(default=30, ge=1, le=100)


class CalibrationWorkbenchRead(MCPModel):
    """Read the full calibration workbench state for one evaluator version."""

    operation: Literal["workbench"]
    evaluator_id: uuid.UUID
    version: int | None = Field(default=None, ge=1)
    compare_to: int | None = Field(default=None, ge=1)
    split: ExpectationSplit | None = None
    name: str | None = Field(default=None, min_length=1, max_length=255)


class CalibrationSessionsRead(MCPModel):
    """List finished sessions that can be labeled or reviewed for an evaluator."""

    operation: Literal["calibration_sessions"]
    evaluator_id: uuid.UUID
    agent_id: uuid.UUID | None = None
    verdict: SessionVerdict | None = None
    labeled: bool | None = None
    cursor: str | None = None
    size: int = Field(default=50, ge=1, le=200)


class CalibrationSessionDetailRead(MCPModel):
    """Read one session's transcript, non-text outputs, failure, and labels."""

    operation: Literal["session_detail"]
    evaluator_id: uuid.UUID
    session_id: uuid.UUID
    version: int | None = Field(default=None, ge=1)


class CalibrationVersionDiffRead(MCPModel):
    """Read a unified code or requirement diff for an evaluator version."""

    operation: Literal["version_diff"]
    evaluator_id: uuid.UUID
    version: int = Field(ge=1)
    base_version: int | None = Field(default=None, ge=1)


CalibrationDataRequest = Annotated[
    CalibrationEvaluatorsListRead
    | CalibrationWorkbenchRead
    | CalibrationSessionsRead
    | CalibrationSessionDetailRead
    | CalibrationVersionDiffRead,
    Field(discriminator="operation"),
]


class CalibrationConfirmExpectations(MCPModel):
    """Confirm one or more visible agent-proposed expectations."""

    operation: Literal["confirm_expectations"]
    evaluator_id: uuid.UUID
    expectation_ids: list[uuid.UUID] = Field(min_length=1, max_length=200)
    idempotency_key: str | None = Field(
        default=None,
        description=IDEMPOTENCY_KEY_DESCRIPTION,
    )


class CalibrationSaveExpectation(MCPModel):
    """Create or update a human-confirmed expected result for a session."""

    operation: Literal["save_expectation"]
    evaluator_id: uuid.UUID
    session_id: uuid.UUID
    name: str = Field(min_length=1, max_length=255)
    expectation_id: uuid.UUID | None = None
    passed: bool | None = None
    value: str | None = None
    score: FiniteFloat | None = None
    tolerance: FiniteFloat | None = Field(default=None, ge=0)
    note: str | None = None
    idempotency_key: str | None = Field(
        default=None,
        description=IDEMPOTENCY_KEY_DESCRIPTION,
    )

    @model_validator(mode="after")
    def _check_expected_value(self) -> "CalibrationSaveExpectation":
        if self.passed is None and self.value is None and self.score is None:
            raise ValueError("At least one of passed, value, or score must be set")
        if self.tolerance is not None and self.score is None:
            raise ValueError("tolerance requires a score")
        return self


class CalibrationDeleteExpectation(MCPModel):
    """Reject a visible proposal or delete a saved human label."""

    operation: Literal["delete_expectation"]
    evaluator_id: uuid.UUID
    expectation_id: uuid.UUID


class CalibrationAcceptVersion(MCPModel):
    """Accept a tested evaluator version and make it current."""

    operation: Literal["accept_version"]
    evaluator_id: uuid.UUID
    version: int = Field(ge=1)
    rollback: bool = False
    expected_current_version: int | None = Field(default=None, ge=0)


class CalibrationRejectVersion(MCPModel):
    """Reject a tested evaluator version while keeping it in history."""

    operation: Literal["reject_version"]
    evaluator_id: uuid.UUID
    version: int = Field(ge=1)


class CalibrationDiscardVersion(MCPModel):
    """Discard a draft evaluator version that has not run."""

    operation: Literal["discard_version"]
    evaluator_id: uuid.UUID
    version: int = Field(ge=1)


class CalibrationStartRun(MCPModel):
    """Run an evaluator version on one calibration set."""

    operation: Literal["start_calibration_run"]
    evaluator_id: uuid.UUID
    version: int = Field(ge=1)
    split: ExpectationSplit
    idempotency_key: str | None = Field(
        default=None,
        description=IDEMPOTENCY_KEY_DESCRIPTION,
    )


class CalibrationAutoRunControl(MCPModel):
    """Start, pause, resume, or finish an auto-calibration run."""

    operation: Literal["auto_run_action"]
    evaluator_id: uuid.UUID
    action: Literal["start", "pause", "resume", "finish"]
    version: int | None = Field(default=None, ge=1)
    auto_run_id: uuid.UUID | None = None
    max_rounds: int | None = Field(default=None, ge=1, le=MAX_ROUNDS_LIMIT)
    target_agreement: float | None = Field(default=None, gt=0, le=1)
    idempotency_key: str | None = Field(
        default=None,
        description=IDEMPOTENCY_KEY_DESCRIPTION,
    )

    @model_validator(mode="after")
    def _check_action_fields(self) -> "CalibrationAutoRunControl":
        if self.action == "start":
            if self.auto_run_id is not None:
                raise ValueError("start does not take auto_run_id")
        else:
            if self.auto_run_id is None:
                raise ValueError(f"{self.action} requires auto_run_id")
            if (
                self.version is not None
                or self.max_rounds is not None
                or self.target_agreement is not None
                or self.idempotency_key is not None
            ):
                raise ValueError(
                    f"{self.action} only accepts evaluator_id and auto_run_id"
                )
        return self


CalibrationWriteRequest = Annotated[
    CalibrationConfirmExpectations
    | CalibrationSaveExpectation
    | CalibrationDeleteExpectation
    | CalibrationAcceptVersion
    | CalibrationRejectVersion
    | CalibrationDiscardVersion
    | CalibrationStartRun
    | CalibrationAutoRunControl,
    Field(discriminator="operation"),
]


class CalibrationResultNeeds(MCPModel):
    """What one evaluator result still needs before it is calibrated."""

    name: str
    state: str
    labeled: int
    proposed: int
    unscored: int
    gaps: list[str] = Field(default_factory=list)
    needs: str


class CalibrationViewOpened(MCPModel):
    """Compact model-safe payload returned when opening the calibration view.

    Held-out test-set agreement and expectations are never included here; the
    interactive workbench reads them directly through the app-only data tool.
    """

    supported: bool = True
    unsupported_reason: str | None = None
    context: CalibrationCapabilityContext
    evaluator_id: uuid.UUID | None = None
    evaluator_name: str | None = None
    evaluator_description: str | None = None
    agent_id: uuid.UUID | None = None
    current_version: int = 0
    latest_version: int = 0
    selected_version: int | None = None
    tab: CalibrationTab | None = None
    state: str | None = None
    proposed_count: int = 0
    results: list[CalibrationResultNeeds] = Field(default_factory=list)
    activity: dict[str, JsonValue] | None = None


class CalibrationViewResult(ToolResult):
    """Calibration workbench opening envelope."""

    data: dict[str, JsonValue] | None = Field(
        default=None,
        description="Capability context, selected evaluator and version, "
        "calibration needs per result, and active calibration work.",
    )


class CalibrationDataResult(ToolResult):
    """Calibration workbench app-only read envelope."""

    data: dict[str, JsonValue] | None = None


class CalibrationWriteResult(ToolResult):
    """Calibration workbench app-only write envelope."""

    data: dict[str, JsonValue] | None = None
