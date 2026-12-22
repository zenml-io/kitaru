#  Copyright (c) ZenML GmbH 2026. All Rights Reserved.
#
#  Licensed under the Apache License, Version 2.0 (the "License");
"""Insight report view handlers: capability-gated reports and session drill-down."""

import asyncio
import uuid
from collections.abc import Mapping
from datetime import datetime
from typing import Any, Literal, Protocol, cast, runtime_checkable

from pydantic import BaseModel, ConfigDict, Field, ValidationError

from kitaru.api_models.v1.agent import AgentListParams, AgentResponse
from kitaru.api_models.v1.base import JsonValue
from kitaru.api_models.v1.evaluation import EvaluationListParams, EvaluationResponse
from kitaru.api_models.v1.filter import AndFilter, Filter, FilterCondition, FilterOp
from kitaru.api_models.v1.insight import (
    ChangeStatus,
    FindingKind,
    InsightAction,
    InsightCoverage,
    InsightFinding,
    InsightHighlight,
    InsightListParams,
    InsightResponse,
    InsightStatus,
    Severity,
    SuggestedQuestion,
)
from kitaru.client.api_client import KitaruAPIClient
from kitaru.client.dashboard_urls import get_insight_url, get_session_url
from kitaru.client.exceptions import APIError
from kitaru.mcp.capabilities import (
    MCPContext,
    require_insight_reports_support,
    resolve_mcp_context,
)
from kitaru.mcp.errors import MCPToolError
from kitaru.mcp.lifecycle import MCPServerState
from kitaru.mcp.models.common import MCPModel, ToolSuccessPayload
from kitaru.mcp.models.insight_view import (
    InsightAgentInfo,
    InsightDataRequest,
    InsightDetailRead,
    InsightFindingView,
    InsightListData,
    InsightListRead,
    InsightReportDetail,
    InsightReportSummary,
    InsightSessionDetailData,
    InsightSessionEvaluation,
    InsightSessionStep,
    InsightViewData,
    InsightViewRequest,
)
from kitaru.mcp.references import ParentKind, resolve_parent
from kitaru.mcp.tools.insight_view_text import describe_insight_view
from kitaru.mcp.tools.paging import read_up_to
from kitaru.session_transcript import SessionTranscript, read_transcripts

REPORTS_LISTED = 30
MAX_CONTRIBUTING_SESSION_IDS_SHOWN = 50
MAX_MARKDOWN_CHARS = 16_000
SESSION_STEPS_SHOWN = 20
SESSION_STEP_MAX_CHARS = 260
EVALUATIONS_PER_SESSION = 100


class _LenientFinding(BaseModel):
    """Forward-compatible finding model allowing unknown artifact types."""

    model_config = ConfigDict(extra="ignore")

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
    check_first: str | None = None
    action: InsightAction | None = None
    suggested_questions: list[SuggestedQuestion] = Field(default_factory=list)


class _LenientInsight(BaseModel):
    """Forward-compatible insight model used when newer servers send unknown blocks."""

    model_config = ConfigDict(extra="ignore")

    id: uuid.UUID
    agent_id: uuid.UUID
    import_id: uuid.UUID | None = None
    experiment_run_id: uuid.UUID | None = None
    task_id: uuid.UUID | None = None
    analyzer_version_id: uuid.UUID | None = None
    source_provider: str | None = None
    name: str
    title: str
    summary: str | None = None
    status: InsightStatus = "new"
    coverage: InsightCoverage | None = None
    highlight: InsightHighlight | None = None
    next_step: InsightAction | None = None
    findings: list[_LenientFinding] = Field(default_factory=list)
    suggested_questions: list[SuggestedQuestion] = Field(default_factory=list)
    metadata: dict[str, JsonValue] = Field(default_factory=dict)
    created: datetime
    updated: datetime


_AnyInsight = InsightResponse | _LenientInsight


@runtime_checkable
class _RawRequester(Protocol):
    async def request(
        self, method: str, path: str, *, params: dict[str, Any] | None = None
    ) -> Any: ...


async def handle_insight_view(
    state: MCPServerState, request: InsightViewRequest
) -> ToolSuccessPayload:
    """Open one insight report with its switcher list and capability context."""
    context, warnings = await resolve_mcp_context(state)
    require_insight_reports_support(context)
    data = await _build_view(state.client, context, request)
    return ToolSuccessPayload(
        data=_dump(data),
        text=describe_insight_view(data),
        warnings=warnings,
    )


async def handle_insight_data(
    state: MCPServerState, request: InsightDataRequest
) -> dict[str, JsonValue]:
    """Read what the insight report viewer asks for after its first render.

    Every call reads Kitaru again, so any copy of a stateless server can answer.
    """
    context, _ = await resolve_mcp_context(state)
    require_insight_reports_support(context)
    client = state.client
    if isinstance(request, InsightListRead):
        return _dump(
            await _list_insights(
                client,
                context,
                agent_id=request.agent_id,
                status=request.status,
                size=request.size,
            )
        )
    if isinstance(request, InsightDetailRead):
        view_request = InsightViewRequest(
            insight_id=request.insight_id,
            agent_id=str(request.agent_id) if request.agent_id is not None else None,
            status=request.status,
        )
        return _dump(
            await _build_view(
                client,
                context,
                view_request,
                preserve_filter_on_detail=True,
            )
        )
    return _dump(
        await _read_session_detail(
            client,
            context,
            insight_id=request.insight_id,
            session_id=request.session_id,
            node_id=request.node_id,
        )
    )


def _dump(model: MCPModel) -> dict[str, JsonValue]:
    return model.model_dump(mode="json", exclude_none=True)


def _equals(field: str, value: uuid.UUID | str) -> FilterCondition:
    return FilterCondition(field=field, op=FilterOp.EQ, value=str(value))


def _combine_filters(
    *, agent_id: uuid.UUID | None = None, status: InsightStatus | None = None
) -> Filter | None:
    conditions: list[Filter] = []
    if agent_id is not None:
        conditions.append(_equals("agent_id", agent_id))
    if status is not None:
        conditions.append(_equals("status", status))
    if not conditions:
        return None
    if len(conditions) == 1:
        return conditions[0]
    return AndFilter.model_validate({"and": conditions})


async def _get_insight_lenient(
    client: KitaruAPIClient, insight_id: uuid.UUID
) -> _AnyInsight:
    try:
        return await client.insights.get(insight_id)
    except ValidationError:
        if not isinstance(client, _RawRequester):
            raise
        response = await client.request("GET", f"/api/v1/insights/{insight_id}")
        return _LenientInsight.model_validate(response.json())


async def _list_insights_lenient(
    client: KitaruAPIClient, params: InsightListParams
) -> tuple[list[_AnyInsight], str | None]:
    try:
        page = await client.insights.list(params)
        return list(page.items), page.next_cursor
    except ValidationError:
        if not isinstance(client, _RawRequester):
            raise
        response = await client.request(
            "GET",
            "/api/v1/insights",
            params=params.model_dump(mode="json", exclude_unset=True),
        )
        raw = response.json()
        items: list[_AnyInsight] = [
            _LenientInsight.model_validate(item) for item in raw.get("items", [])
        ]
        cursor = raw.get("next_cursor")
        return items, cursor if isinstance(cursor, str) else None


async def _build_view(
    client: KitaruAPIClient,
    context: MCPContext,
    request: InsightViewRequest,
    *,
    preserve_filter_on_detail: bool = False,
) -> InsightViewData:
    scope_agent: AgentResponse | None = None
    if request.agent_id is not None:
        scope_agent = cast(
            AgentResponse,
            await resolve_parent(client, ParentKind.AGENT, request.agent_id),
        )
    insight: _AnyInsight | None = None
    if request.insight_id is not None:
        insight = await _get_insight_lenient(client, request.insight_id)
        if scope_agent is not None and insight.agent_id != scope_agent.id:
            raise MCPToolError(
                "invalid_arguments",
                "insight_id belongs to another agent.",
                recovery=(
                    "Pass insight_id alone, or agent_id alone to open that "
                    "agent's newest insight report."
                ),
            )
    # Preserve the caller's list scope: workspace-wide opens stay workspace-wide
    # instead of silently collapsing to the first opened report's agent.
    list_agent_id = (
        scope_agent.id
        if scope_agent is not None
        else (
            insight.agent_id
            if insight is not None and not preserve_filter_on_detail
            else None
        )
    )
    list_status = (
        request.status if (insight is None or preserve_filter_on_detail) else None
    )
    raw_items, next_cursor = await _list_insights_lenient(
        client,
        InsightListParams(
            filter=_combine_filters(agent_id=list_agent_id, status=list_status),
            size=REPORTS_LISTED + 1,
            sort="created:desc",
        ),
    )
    listed = raw_items[:REPORTS_LISTED]
    truncated = len(raw_items) > REPORTS_LISTED or next_cursor is not None
    if insight is None:
        if listed:
            insight = listed[0]
        elif scope_agent is None:
            status_note = f" with status '{request.status}'" if request.status else ""
            raise MCPToolError(
                "not_found",
                f"No insight reports found{status_note}.",
                recovery=(
                    "Start an analysis with kitaru_workflow_start (operation "
                    "analysis) or create reports with kitaru_review_manage."
                ),
            )
    agent_ids = {item.agent_id for item in listed}
    if insight is not None:
        agent_ids.add(insight.agent_id)
    agents_by_id = await _resolve_agents(client, agent_ids, known=scope_agent)
    display_agent = (
        scope_agent
        if scope_agent is not None
        else (agents_by_id.get(insight.agent_id) if insight is not None else None)
    )
    report_summaries = [
        _build_report_summary(
            item, agents_by_id.get(item.agent_id), context.dashboard_url
        )
        for item in listed
    ]
    if (
        insight is not None
        and all(item.id != insight.id for item in listed)
        and (list_status is None or insight.status == list_status)
    ):
        report_summaries.insert(
            0,
            _build_report_summary(
                insight,
                agents_by_id.get(insight.agent_id),
                context.dashboard_url,
            ),
        )
    return InsightViewData(
        context=context,
        agent=_build_agent_info(display_agent) if display_agent is not None else None,
        scope_agent_id=scope_agent.id if scope_agent is not None else None,
        reports=report_summaries,
        reports_truncated=truncated,
        status_filter=list_status,
        insight=(
            _build_report_detail(
                insight,
                agents_by_id.get(insight.agent_id),
                context.dashboard_url,
            )
            if insight is not None
            else None
        ),
    )


async def _list_insights(
    client: KitaruAPIClient,
    context: MCPContext,
    *,
    agent_id: uuid.UUID | None,
    status: InsightStatus | None,
    size: int,
) -> InsightListData:
    raw_items, next_cursor = await _list_insights_lenient(
        client,
        InsightListParams(
            filter=_combine_filters(agent_id=agent_id, status=status),
            size=size + 1,
            sort="created:desc",
        ),
    )
    items = raw_items[:size]
    truncated = len(raw_items) > size or next_cursor is not None
    agents_by_id = await _resolve_agents(client, {item.agent_id for item in items})
    return InsightListData(
        context=context,
        reports=[
            _build_report_summary(
                item, agents_by_id.get(item.agent_id), context.dashboard_url
            )
            for item in items
        ],
        truncated=truncated,
    )


async def _resolve_agents(
    client: KitaruAPIClient,
    agent_ids: set[uuid.UUID],
    *,
    known: AgentResponse | None = None,
) -> dict[uuid.UUID, AgentResponse]:
    resolved: dict[uuid.UUID, AgentResponse] = {}
    if known is not None:
        resolved[known.id] = known
    missing = sorted(
        str(agent_id) for agent_id in agent_ids if agent_id not in resolved
    )
    if not missing:
        return resolved
    try:
        page = await client.agents.list(
            AgentListParams(
                filter=FilterCondition(field="id", op=FilterOp.IN, value=missing),
                size=len(missing),
            )
        )
    except APIError:
        return resolved
    for agent in page.items:
        resolved[agent.id] = agent
    return resolved


def _build_agent_info(agent: AgentResponse) -> InsightAgentInfo:
    return InsightAgentInfo(
        id=agent.id,
        name=agent.name,
        description=agent.description,
    )


def _get_agent_display_name(agent: AgentResponse | None, agent_id: uuid.UUID) -> str:
    return agent.name if agent is not None else f"agent {str(agent_id)[:8]}"


def _get_analyzer_label(insight: _AnyInsight) -> str | None:
    metadata = insight.metadata or {}
    for key in ("analyzer_name", "analyzer"):
        value = metadata.get(key)
        if isinstance(value, str) and value.strip():
            return value.strip()[:80]
    if insight.analyzer_version_id is not None:
        return f"analyzer {str(insight.analyzer_version_id)[:8]}"
    return None


def _build_report_summary(
    insight: _AnyInsight,
    agent: AgentResponse | None,
    dashboard_base: str | None,
) -> InsightReportSummary:
    return InsightReportSummary(
        id=insight.id,
        agent_id=insight.agent_id,
        agent_name=agent.name if agent is not None else None,
        name=insight.name,
        title=insight.title,
        summary=insight.summary,
        status=insight.status,
        source_provider=insight.source_provider,
        experiment_run_id=insight.experiment_run_id,
        finding_count=len(insight.findings),
        sessions_analyzed=(
            insight.coverage.sessions_analyzed if insight.coverage is not None else None
        ),
        created=insight.created,
        updated=insight.updated,
        dashboard_url=(
            get_insight_url(
                dashboard_base, agent_id=insight.agent_id, insight_id=insight.id
            )
            if dashboard_base
            else None
        ),
    )


def _bound_markdown(text: str | None) -> str | None:
    if text is None or len(text) <= MAX_MARKDOWN_CHARS:
        return text
    return text[:MAX_MARKDOWN_CHARS].rstrip() + "\n\n… [truncated]"


def _sanitize_artifact(value: JsonValue) -> JsonValue:
    """Remove analyzer-authored prompt strings and bound long prose blocks."""
    if isinstance(value, dict):
        cleaned: dict[str, JsonValue] = {}
        is_text_artifact = value.get("type") == "text"
        for key, item in value.items():
            if key == "chat_prompt":
                continue
            if is_text_artifact and key == "content" and isinstance(item, str):
                cleaned[key] = _bound_markdown(item)
            else:
                cleaned[key] = _sanitize_artifact(item)
        return cleaned
    if isinstance(value, list):
        return [_sanitize_artifact(item) for item in value]
    return value


def _build_finding_view(
    finding: InsightFinding | _LenientFinding,
) -> InsightFindingView:
    artifacts: list[dict[str, JsonValue]] = []
    for artifact in finding.artifacts:
        raw = (
            artifact
            if isinstance(artifact, dict)
            else artifact.model_dump(mode="json", exclude_none=True)
        )
        artifacts.append(cast(dict[str, JsonValue], _sanitize_artifact(raw)))
    return InsightFindingView(
        id=finding.id,
        title=finding.title,
        summary=finding.summary,
        body=_bound_markdown(finding.body),
        tier=finding.tier,
        kind=finding.kind,
        severity=finding.severity,
        change_status=finding.change_status,
        artifacts=artifacts,
        contributing_session_ids=finding.contributing_session_ids[
            :MAX_CONTRIBUTING_SESSION_IDS_SHOWN
        ],
        contributing_session_count=len(finding.contributing_session_ids),
        check_first=finding.check_first,
        action_label=finding.action.label if finding.action else None,
        action_summary=finding.action.summary if finding.action else None,
        suggested_question_labels=[
            question.label for question in finding.suggested_questions
        ],
    )


def _build_report_detail(
    insight: _AnyInsight,
    agent: AgentResponse | None,
    dashboard_base: str | None,
) -> InsightReportDetail:
    return InsightReportDetail(
        id=insight.id,
        agent_id=insight.agent_id,
        agent_name=_get_agent_display_name(agent, insight.agent_id),
        name=insight.name,
        title=insight.title,
        summary=insight.summary,
        status=insight.status,
        source_provider=insight.source_provider,
        analyzer_label=_get_analyzer_label(insight),
        analyzer_version_id=insight.analyzer_version_id,
        import_id=insight.import_id,
        experiment_run_id=insight.experiment_run_id,
        created=insight.created,
        updated=insight.updated,
        dashboard_url=(
            get_insight_url(
                dashboard_base, agent_id=insight.agent_id, insight_id=insight.id
            )
            if dashboard_base
            else None
        ),
        coverage=insight.coverage,
        highlight=insight.highlight,
        next_step_label=insight.next_step.label if insight.next_step else None,
        next_step_summary=insight.next_step.summary if insight.next_step else None,
        findings=[_build_finding_view(finding) for finding in insight.findings],
        suggested_question_labels=[
            question.label for question in insight.suggested_questions
        ],
    )


def _parse_uuid(value: object) -> uuid.UUID | None:
    if isinstance(value, uuid.UUID):
        return value
    if not isinstance(value, str):
        return None
    try:
        return uuid.UUID(value)
    except ValueError:
        return None


def _collect_cited_sessions(insight: _AnyInsight) -> set[uuid.UUID]:
    """Collect every session UUID cited anywhere in an insight report."""
    cited: set[uuid.UUID] = set()
    for finding in insight.findings:
        cited.update(finding.contributing_session_ids)
        for artifact in finding.artifacts:
            raw: Mapping[str, Any] = (
                artifact
                if isinstance(artifact, dict)
                else artifact.model_dump(mode="json", exclude_none=True)
            )
            _collect_artifact_session_ids(raw, cited)
    return cited


def _collect_artifact_session_ids(
    raw: Mapping[str, Any], cited: set[uuid.UUID]
) -> None:
    for direct in ("session_id",):
        if (parsed := _parse_uuid(raw.get(direct))) is not None:
            cited.add(parsed)
    for side in ("left", "right"):
        side_obj = raw.get(side)
        if (
            isinstance(side_obj, Mapping)
            and (parsed := _parse_uuid(side_obj.get("session_id"))) is not None
        ):
            cited.add(parsed)
    for list_key in ("rows", "points"):
        items = raw.get(list_key)
        if isinstance(items, list):
            for item in items:
                if not isinstance(item, Mapping):
                    continue
                if (parsed := _parse_uuid(item.get("session_id"))) is not None:
                    cited.add(parsed)
                session_ids = item.get("session_ids")
                if isinstance(session_ids, list):
                    for candidate in session_ids:
                        if (parsed := _parse_uuid(candidate)) is not None:
                            cited.add(parsed)
    cells = raw.get("cells")
    if isinstance(cells, list):
        for cell in cells:
            if isinstance(cell, Mapping) and isinstance(cell.get("sessions"), list):
                for ref in cell["sessions"]:
                    if (
                        isinstance(ref, Mapping)
                        and (parsed := _parse_uuid(ref.get("session_id"))) is not None
                    ):
                        cited.add(parsed)
    if raw.get("type") == "table":
        cols = raw.get("columns")
        rows = raw.get("rows")
        if isinstance(cols, list) and isinstance(rows, list):
            link_keys = [
                col.get("key")
                for col in cols
                if isinstance(col, Mapping)
                and col.get("format") == "session_link"
                and isinstance(col.get("key"), str)
            ]
            for row in rows:
                if isinstance(row, Mapping):
                    for key in link_keys:
                        if (parsed := _parse_uuid(row.get(key))) is not None:
                            cited.add(parsed)


async def _read_session_detail(
    client: KitaruAPIClient,
    context: MCPContext,
    *,
    insight_id: uuid.UUID,
    session_id: uuid.UUID,
    node_id: uuid.UUID | None,
) -> InsightSessionDetailData:
    insight = await _get_insight_lenient(client, insight_id)
    if session_id not in _collect_cited_sessions(insight):
        raise MCPToolError(
            "permission_denied",
            "Requested session is not cited by this insight report.",
            recovery=(
                "Open a session that is cited in the report's findings or evidence."
            ),
        )
    (
        session,
        (transcript, transcript_unavailable),
        (evaluations, evaluations_truncated, evaluations_unavailable),
    ) = await asyncio.gather(
        client.sessions.get(session_id),
        _read_transcript_safely(client, session_id),
        _read_session_evaluations(client, session_id),
    )
    steps, steps_truncated, cited_node_missing = _select_steps(transcript, node_id)
    tokens = session.tokens
    duration_seconds = (
        transcript.duration_seconds
        if transcript is not None
        else (
            max(0.0, (session.ended_at - session.started_at).total_seconds())
            if session.started_at is not None and session.ended_at is not None
            else None
        )
    )
    return InsightSessionDetailData(
        session_id=session.id,
        agent_id=session.agent_id,
        number=session.number,
        name=session.name,
        status=session.status.value,
        origin=session.origin.value,
        imported_from=session.imported_from,
        framework=session.framework,
        cost=None if session.cost is None else str(session.cost),
        input_tokens=tokens.input_tokens if tokens else None,
        output_tokens=tokens.output_tokens if tokens else None,
        llm_call_count=session.llm_call_count,
        tool_call_count=session.tool_call_count,
        node_count=transcript.node_count if transcript is not None else 0,
        started_at=session.started_at,
        ended_at=session.ended_at,
        duration_seconds=duration_seconds,
        error=session.error,
        request=transcript.request if transcript is not None else None,
        response=transcript.final_output if transcript is not None else None,
        dashboard_url=(
            get_session_url(context.dashboard_url, session.id)
            if context.dashboard_url
            else None
        ),
        steps=steps,
        steps_truncated=steps_truncated,
        transcript_unavailable=transcript_unavailable,
        cited_node_missing=cited_node_missing,
        evaluations=[_build_session_evaluation(item) for item in evaluations],
        evaluations_truncated=evaluations_truncated,
        evaluations_unavailable=evaluations_unavailable,
    )


async def _read_transcript_safely(
    client: KitaruAPIClient, session_id: uuid.UUID
) -> tuple[SessionTranscript | None, bool]:
    try:
        transcripts = await read_transcripts(
            client.sessions,
            [session_id],
            max_chars=SESSION_STEP_MAX_CHARS,
            include_reasoning=False,
            concurrency=1,
        )
    except (APIError, ValueError):
        return None, True
    return (transcripts[0] if transcripts else None), False


async def _read_session_evaluations(
    client: KitaruAPIClient, session_id: uuid.UUID
) -> tuple[list[EvaluationResponse], bool, bool]:
    try:
        items, capped = await read_up_to(
            client.evaluations.iter(
                EvaluationListParams(
                    filter=_equals("session_id", session_id),
                    size=EVALUATIONS_PER_SESSION,
                )
            ),
            EVALUATIONS_PER_SESSION,
        )
        return items, capped, False
    except APIError:
        return [], False, True


def _select_steps(
    transcript: SessionTranscript | None, node_id: uuid.UUID | None
) -> tuple[list[InsightSessionStep], bool, bool]:
    if transcript is None or not transcript.steps:
        return [], False, False
    all_steps = list(transcript.steps)
    focus_index = (
        next((i for i, step in enumerate(all_steps) if step.node_id == node_id), None)
        if node_id is not None
        else None
    )
    cited_node_missing = node_id is not None and focus_index is None
    truncated = len(all_steps) > SESSION_STEPS_SHOWN
    chosen = all_steps
    if truncated:
        if focus_index is not None:
            half = SESSION_STEPS_SHOWN // 2
            start = max(
                0,
                min(focus_index - half, len(all_steps) - SESSION_STEPS_SHOWN),
            )
            chosen = all_steps[start : start + SESSION_STEPS_SHOWN]
        else:
            chosen = all_steps[:SESSION_STEPS_SHOWN]
    return (
        [
            InsightSessionStep(
                index=step.index,
                node_id=step.node_id,
                node_type=step.node_type.value,
                name=step.name,
                status=step.status.value,
                model=step.model,
                duration_seconds=step.duration_seconds,
                input=step.input,
                output=step.output,
                error=step.error,
                highlighted=node_id is not None and step.node_id == node_id,
            )
            for step in chosen
        ],
        truncated,
        cited_node_missing,
    )


def _build_session_evaluation(
    evaluation: EvaluationResponse,
) -> InsightSessionEvaluation:
    return InsightSessionEvaluation(
        name=evaluation.name,
        data_type=evaluation.data_type,
        evaluator_name=evaluation.evaluator_name,
        evaluator_version=evaluation.evaluator_version,
        score=evaluation.score,
        value=evaluation.value,
        passed=evaluation.passed,
        explanation=evaluation.explanation,
    )
