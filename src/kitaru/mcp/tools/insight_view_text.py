#  Copyright (c) ZenML GmbH 2026. All Rights Reserved.
#
#  Licensed under the Apache License, Version 2.0 (the "License");
"""The insight report view in plain text, for the model and hosts without UI."""

from collections.abc import Mapping

from kitaru.api_models.v1.base import JsonValue
from kitaru.mcp.models.insight_view import (
    InsightFindingView,
    InsightReportDetail,
    InsightViewData,
)

OTHER_REPORTS_IN_TEXT = 6
CITED_SESSIONS_IN_TEXT = 5


def describe_insight_view(data: InsightViewData) -> str:
    """Summarize the insight view in plain language for non-Apps hosts."""
    if data.insight is None:
        return _describe_empty(data)
    report = data.insight
    lines = [f"Insight report: {report.title} ({report.id})."]
    meta = [
        f"Agent: {report.agent_name} ({report.agent_id})",
        f"Status: {report.status}",
    ]
    if report.source_provider:
        meta.append(f"Source: {report.source_provider}")
    if report.analyzer_label:
        meta.append(f"Analyzer: {report.analyzer_label}")
    meta.append(f"Created: {report.created.strftime('%Y-%m-%d %H:%M UTC')}")
    lines.append(" · ".join(meta) + ".")
    if report.summary:
        lines.append(report.summary)
    coverage_line = _describe_coverage(report)
    if coverage_line:
        lines.append(f"Coverage: {coverage_line}.")
    if report.next_step_label:
        detail = f" — {report.next_step_summary}" if report.next_step_summary else ""
        lines.append(f"Recommended next step: {report.next_step_label}{detail}")
    primary, secondary = _order_findings(report)
    if primary:
        lines.append("")
        lines.append("Findings:")
        for index, finding in enumerate(primary, start=1):
            lines.extend(_describe_finding(index, finding))
    if secondary:
        lines.append("")
        lines.append("Additional findings:")
        for index, finding in enumerate(secondary, start=len(primary) + 1):
            lines.extend(_describe_finding(index, finding))
    if report.dashboard_url:
        lines.extend(["", f"Dashboard: {report.dashboard_url}"])
    others = [item for item in data.reports if item.id != report.id]
    if others:
        shown = [
            f"{item.title} [{item.status}] ({item.id})"
            for item in others[:OTHER_REPORTS_IN_TEXT]
        ]
        more = len(others) - OTHER_REPORTS_IN_TEXT
        suffix = f", and {more} more" if more > 0 else ""
        lines.extend(
            [
                "",
                "Other insight reports: "
                + "; ".join(shown)
                + suffix
                + ". Pass insight_id to open one.",
            ]
        )
    return "\n".join(lines)


def _describe_empty(data: InsightViewData) -> str:
    scope = (
        f"agent {data.agent.name} ({data.agent.id})"
        if data.agent is not None
        else "this workspace"
    )
    status = f" with status '{data.status_filter}'" if data.status_filter else ""
    return (
        f"No insight reports found for {scope}{status}. "
        "Start an analysis with kitaru_workflow_start (operation analysis) "
        "or record reports with kitaru_review_manage."
    )


def _describe_coverage(report: InsightReportDetail) -> str:
    coverage = report.coverage
    if coverage is None:
        return ""
    parts: list[str] = []
    if coverage.sessions_available is not None and (
        coverage.sessions_analyzed > 0 or coverage.sessions_available > 0
    ):
        parts.append(
            f"{coverage.sessions_analyzed:,} of {coverage.sessions_available:,} "
            "sessions analyzed"
        )
    elif coverage.sessions_analyzed > 0:
        parts.append(f"{coverage.sessions_analyzed:,} sessions analyzed")
    if coverage.skipped > 0:
        parts.append(f"{coverage.skipped:,} skipped")
    if coverage.failed > 0:
        parts.append(f"{coverage.failed:,} failed")
    parts.extend(coverage.caveats)
    return " · ".join(parts)


def _order_findings(
    report: InsightReportDetail,
) -> tuple[list[InsightFindingView], list[InsightFindingView]]:
    highlight_id = report.highlight.finding_id if report.highlight else None
    primary = [item for item in report.findings if item.tier != "secondary"]
    secondary = [item for item in report.findings if item.tier == "secondary"]
    return (
        _highlight_first(primary, highlight_id),
        _highlight_first(secondary, highlight_id),
    )


def _highlight_first(
    items: list[InsightFindingView], highlight_id: str | None
) -> list[InsightFindingView]:
    if not highlight_id:
        return items
    for index, item in enumerate(items):
        if item.id == highlight_id:
            return [item, *items[:index], *items[index + 1 :]]
    return items


def _describe_finding(number: int, finding: InsightFindingView) -> list[str]:
    tags: list[str] = []
    if finding.severity:
        tags.append(f"severity={finding.severity}")
    if finding.change_status:
        tags.append(finding.change_status)
    if finding.kind != "finding":
        tags.append(finding.kind.replace("_", " "))
    badge = f" [{' · '.join(tags)}]" if tags else ""
    lines = [f"{number}. {finding.title}{badge}"]
    if finding.summary:
        lines.append(f"   {finding.summary}")
    highlights = [
        summary
        for artifact in finding.artifacts
        if (summary := _summarize_artifact(artifact))
    ]
    if highlights:
        lines.append("   Key data: " + "; ".join(highlights[:4]))
    if finding.check_first:
        lines.append(f"   Check first: {finding.check_first}")
    if finding.contributing_session_ids:
        shown = ", ".join(
            str(session_id)
            for session_id in finding.contributing_session_ids[:CITED_SESSIONS_IN_TEXT]
        )
        extra = finding.contributing_session_count - min(
            len(finding.contributing_session_ids), CITED_SESSIONS_IN_TEXT
        )
        more = f" (+{extra} more)" if extra > 0 else ""
        lines.append(f"   Cited sessions: {shown}{more}")
    return lines


def _summarize_artifact(artifact: Mapping[str, JsonValue]) -> str:
    kind = artifact.get("type")
    if kind == "rate":
        rate = artifact.get("rate")
        num = artifact.get("numerator")
        den = artifact.get("denominator")
        label = artifact.get("label") or artifact.get("title") or "rate"
        if isinstance(num, int) and isinstance(den, int) and den > 0:
            pct = (num / den) * 100
            return f"{label}: {num}/{den} ({pct:.1f}%)"
        if isinstance(rate, (int, float)):
            return f"{label}: {rate * 100:.1f}%"
    if kind == "stat_grid":
        items = artifact.get("items")
        if isinstance(items, list):
            parts = []
            for item in items[:3]:
                if isinstance(item, dict):
                    label = item.get("label")
                    value = item.get("value")
                    unit = item.get("unit")
                    if label is not None and value is not None:
                        suffix = f" {unit}" if isinstance(unit, str) and unit else ""
                        parts.append(f"{label}={value}{suffix}")
            return ", ".join(parts)
    if kind == "evidence":
        rows = artifact.get("rows")
        total = artifact.get("total_sessions")
        if isinstance(rows, list):
            count = total if isinstance(total, int) else len(rows)
            return f"{count} evidence sessions"
    if kind == "tool_cycle":
        steps = artifact.get("steps")
        repeat = artifact.get("repeat_count")
        sessions = artifact.get("session_count")
        if isinstance(steps, list) and isinstance(repeat, int):
            names = [
                str(step.get("name"))
                for step in steps
                if isinstance(step, dict) and step.get("name")
            ]
            if names:
                loop = " -> ".join(names)
                return f"tool loop {loop} (x{repeat} in {sessions} sessions)"
    if kind == "failure_matrix":
        total_failed = artifact.get("total_failed")
        if isinstance(total_failed, int):
            return f"failure matrix ({total_failed} failed)"
    return ""
