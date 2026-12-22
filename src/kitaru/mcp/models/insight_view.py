#  Copyright (c) ZenML GmbH 2026. All Rights Reserved.
#
#  Licensed under the Apache License, Version 2.0 (the "License");
"""Insight report view tool inputs and structured payloads."""

import uuid
from datetime import datetime
from typing import Annotated, Literal

from pydantic import Field

from kitaru.api_models.v1.base import JsonValue
from kitaru.api_models.v1.evaluation import EvaluationDataType
from kitaru.api_models.v1.insight import (
    ChangeStatus,
    FindingKind,
    InsightCoverage,
    InsightHighlight,
    InsightStatus,
    Severity,
)
from kitaru.mcp.capabilities import MCPContext
from kitaru.mcp.models.common import MCPModel, ToolResult


class InsightViewRequest(MCPModel):
    """Open an insight report as an interactive view.

    With no arguments, opens the newest insight report.
    """

    insight_id: uuid.UUID | None = Field(
        default=None,
        description="Insight report id to open.",
    )
    agent_id: str | None = Field(
        default=None,
        min_length=1,
        max_length=255,
        description="Agent id or exact name; opens its newest insight report.",
    )
    status: InsightStatus | None = Field(
        default=None,
        description="Filter by report status when choosing the newest report.",
    )


class InsightListRead(MCPModel):
    """List recent insight reports, optionally filtered by agent or status."""

    operation: Literal["list_insights"]
    agent_id: uuid.UUID | None = None
    status: InsightStatus | None = None
    size: int = Field(default=30, ge=1, le=50)


class InsightDetailRead(MCPModel):
    """Read one full insight report and its switcher list."""

    operation: Literal["insight_detail"]
    insight_id: uuid.UUID
    agent_id: uuid.UUID | None = None
    status: InsightStatus | None = None


class InsightSessionDetailRead(MCPModel):
    """Read one cited session's summary, transcript snippet, and evaluations."""

    operation: Literal["session_detail"]
    insight_id: uuid.UUID
    session_id: uuid.UUID
    node_id: uuid.UUID | None = None


InsightDataRequest = Annotated[
    InsightListRead | InsightDetailRead | InsightSessionDetailRead,
    Field(discriminator="operation"),
]


class InsightAgentInfo(MCPModel):
    """Agent owning the opened insight report."""

    id: uuid.UUID
    name: str
    description: str | None = None


class InsightReportSummary(MCPModel):
    """One insight report as listed in the report switcher."""

    id: uuid.UUID
    agent_id: uuid.UUID
    agent_name: str | None = None
    name: str
    title: str
    summary: str | None = None
    status: InsightStatus
    source_provider: str | None = None
    experiment_run_id: uuid.UUID | None = None
    finding_count: int
    sessions_analyzed: int | None = None
    created: datetime
    updated: datetime
    dashboard_url: str | None = None


class InsightFindingView(MCPModel):
    """One finding inside an insight report, trimmed for safe MCP App display."""

    id: str
    title: str
    summary: str | None = None
    body: str | None = None
    tier: Literal["primary", "secondary"] = "primary"
    kind: FindingKind = "finding"
    severity: Severity | None = None
    change_status: ChangeStatus | None = None
    artifacts: list[dict[str, JsonValue]] = Field(default_factory=list)
    contributing_session_ids: list[uuid.UUID] = Field(default_factory=list)
    contributing_session_count: int = 0
    check_first: str | None = None
    action_label: str | None = None
    action_summary: str | None = None
    suggested_question_labels: list[str] = Field(default_factory=list)


class InsightReportDetail(MCPModel):
    """One opened insight report with its findings and typed artifacts."""

    id: uuid.UUID
    agent_id: uuid.UUID
    agent_name: str
    name: str
    title: str
    summary: str | None = None
    status: InsightStatus
    source_provider: str | None = None
    analyzer_label: str | None = None
    analyzer_version_id: uuid.UUID | None = None
    import_id: uuid.UUID | None = None
    experiment_run_id: uuid.UUID | None = None
    created: datetime
    updated: datetime
    dashboard_url: str | None = None
    coverage: InsightCoverage | None = None
    highlight: InsightHighlight | None = None
    next_step_label: str | None = None
    next_step_summary: str | None = None
    findings: list[InsightFindingView] = Field(default_factory=list)
    suggested_question_labels: list[str] = Field(default_factory=list)


class InsightViewData(MCPModel):
    """Full payload rendered by the insight report viewer."""

    context: MCPContext
    agent: InsightAgentInfo | None = None
    scope_agent_id: uuid.UUID | None = None
    reports: list[InsightReportSummary] = Field(default_factory=list)
    reports_truncated: bool = False
    status_filter: InsightStatus | None = None
    insight: InsightReportDetail | None = None


class InsightListData(MCPModel):
    """Bounded list of insight reports for the report switcher."""

    context: MCPContext
    reports: list[InsightReportSummary] = Field(default_factory=list)
    truncated: bool = False


class InsightSessionStep(MCPModel):
    """One compact transcript step shown in the session drill-down."""

    index: int
    node_id: uuid.UUID
    node_type: str
    name: str
    status: str
    model: str | None = None
    duration_seconds: float | None = None
    input: str | None = None
    output: str | None = None
    error: str | None = None
    highlighted: bool = False


class InsightSessionEvaluation(MCPModel):
    """One evaluation score attached to a cited session."""

    name: str
    data_type: EvaluationDataType
    evaluator_name: str | None = None
    evaluator_version: int | None = None
    score: float | bool | None = None
    value: str | None = None
    passed: bool | None = None
    explanation: str | None = None


class InsightSessionDetailData(MCPModel):
    """Cited session summary, compact transcript snippet, and evaluations."""

    session_id: uuid.UUID
    agent_id: uuid.UUID
    number: int
    name: str | None = None
    status: str
    origin: str
    imported_from: str | None = None
    framework: str | None = None
    cost: str | None = None
    input_tokens: int | None = None
    output_tokens: int | None = None
    llm_call_count: int = 0
    tool_call_count: int = 0
    node_count: int = 0
    started_at: datetime | None = None
    ended_at: datetime | None = None
    duration_seconds: float | None = None
    error: str | None = None
    request: str | None = None
    response: str | None = None
    dashboard_url: str | None = None
    steps: list[InsightSessionStep] = Field(default_factory=list)
    steps_truncated: bool = False
    transcript_unavailable: bool = False
    cited_node_missing: bool = False
    evaluations: list[InsightSessionEvaluation] = Field(default_factory=list)
    evaluations_truncated: bool = False
    evaluations_unavailable: bool = False


# Keep the full typed InsightArtifact union out of MCP tool discovery schemas
# so model discovery stays within budget; handlers validate and dump the models
# above into `data`.
class InsightViewResult(ToolResult):
    """Insight view envelope."""

    data: dict[str, JsonValue] | None = Field(
        default=None,
        description="context, agent, reports, and insight.",
    )


class InsightDataResult(ToolResult):
    """Insight view drill-down envelope."""

    data: dict[str, JsonValue] | None = None
