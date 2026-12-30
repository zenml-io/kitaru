#  Copyright (c) ZenML GmbH 2026. All Rights Reserved.
#
#  Licensed under the Apache License, Version 2.0 (the "License");
#  you may not use this file except in compliance with the License.
#  You may obtain a copy of the License at
#
#       https://www.apache.org/licenses/LICENSE-2.0
#
#  Unless required by applicable law or agreed to in writing, software
#  distributed under the License is distributed on an "AS IS" BASIS,
#  WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express
#  or implied. See the License for the specific language governing
#  permissions and limitations under the License.
"""Render the insights of an import or analysis task as one HTML file.

Every insight is drawn from its stored data, so no model is called. An
analyzer can supply its own rendered section by storing
`{"html": ..., "covers": [...]}` under `REPORT_SECTION_KEY` in an insight's
metadata. The section is embedded only when an analyzer task created the
insight, and the insights it names in `covers` from the same analyzer version
are not drawn again as cards.
"""

import html
import json
import re
import uuid
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from kitaru.api_models.v1.filter import FilterCondition, FilterOp
from kitaru.api_models.v1.insight import (
    BinnedArtifact,
    CategoricalArtifact,
    InsightArtifact,
    InsightFinding,
    InsightListParams,
    InsightResponse,
    TableArtifact,
    TextArtifact,
)
from kitaru.cli.output import CLIError, CommandResult

REPORT_SECTION_KEY = "kitaru.report_section/v1"
_TIMESTAMP_FORMAT = "%Y-%m-%d %H:%M UTC"


async def write_insight_report(
    client: Any,
    *,
    import_id: uuid.UUID | None = None,
    task_id: uuid.UUID | None = None,
    out: Path,
) -> CommandResult:
    """Render the insights of one import or one analysis task to an HTML file.

    Raises:
        CLIError: Neither or both of the ids are given, nothing matches, or
            the file cannot be written.
    """
    if (import_id is None) == (task_id is None):
        raise CLIError(
            "invalid_arguments", "Pass exactly one of --import-id or --task-id."
        )
    # An analysis over sessions picked with `kitaru session analyze` has no
    # import, so its insights are only reachable through their task.
    field, value, source = (
        ("task_id", task_id, f"Analysis task {task_id}")
        if import_id is None
        else ("import_id", import_id, f"Import {import_id}")
    )
    insights = [
        insight
        async for insight in client.insights.iter(
            InsightListParams(
                filter=FilterCondition(field=field, op=FilterOp.EQ, value=str(value))
            )
        )
    ]
    if not insights:
        hint = (
            "Check the task id in the output of `kitaru session analyze`."
            if import_id is None
            else "Run an analyzer with "
            f"`kitaru import analyze {import_id} --analyzer ...` first."
        )
        raise CLIError("not_found", f"{source} has no insights. {hint}")
    try:
        out.write_text(render_insight_report(insights, source=source), encoding="utf-8")
    except OSError as error:
        raise CLIError("invalid_arguments", f"Cannot write {out}: {error}") from error
    return CommandResult(
        item={
            "path": str(out),
            field: str(value),
            "insights": len(insights),
            "sections": [
                insight.name for insight, _ in _get_sections(_get_latest_runs(insights))
            ],
        },
        next_actions=[f"Open {out} in a browser."],
    )


def render_insight_report(
    insights: list[InsightResponse],
    *,
    source: str,
    generated_at: datetime | None = None,
) -> str:
    """Build the HTML document for a set of insights.

    Args:
        insights: Insights to render.
        source: What the insights belong to, shown under the title.
        generated_at: Time shown as the generation time; now when omitted.

    Returns:
        The HTML document.
    """
    generated = (generated_at or datetime.now(UTC)).strftime(_TIMESTAMP_FORMAT)
    latest = _get_latest_runs(insights)
    sections = _get_sections(latest)
    # A section may hide cards that analyzers wrote, never hand-made ones.
    hidden = {name for _, section in sections for name in section["covers"]}
    owners = {owner.id for owner, _ in sections}
    labels = _get_run_labels(latest)
    body = [
        _run_label(labels.get(owner.id)) + _strip_unsafe_tags(section["html"])
        for owner, section in sections
    ]
    cards = [
        _insight_card(i, labels.get(i.id))
        for i in latest
        if i.id not in owners and not (i.analyzer_version_id and i.name in hidden)
    ]
    if cards:
        heading = "<h2>Other insights</h2>" if body else ""
        body.append(f"<section>{heading}{''.join(cards)}</section>")
    return _PAGE.format(
        style=_STYLE,
        title="Insight report",
        subtitle=html.escape(f"{source} · generated {generated}"),
        body="".join(body),
    )


def _get_latest_runs(insights: list[InsightResponse]) -> list[InsightResponse]:
    """Return the newest analyzer insight per name and params, plus hand-made ones.

    Rerunning an analyzer with the same params, including after a new version
    of it is registered, stores new insights under the same names, so only
    the latest of each is rendered. Runs with different params, such as the
    batches of a screen split to fit a candidate cap, are all kept. Insights
    created by hand may reuse a name and are all kept. The result is ordered
    by creation time.
    """
    latest: dict[tuple[str, str] | uuid.UUID, InsightResponse] = {}
    for insight in sorted(insights, key=lambda item: item.created):
        key = (
            (insight.name, _get_params_key(insight))
            if insight.analyzer_version_id
            else insight.id
        )
        latest.pop(key, None)
        latest[key] = insight
    return list(latest.values())


def _get_params_key(insight: InsightResponse) -> str:
    """Return the analyzer params of an insight as canonical JSON."""
    return json.dumps(insight.analyzer_params, sort_keys=True)


def _get_run_labels(insights: list[InsightResponse]) -> dict[uuid.UUID, str]:
    """Label each analyzer run of a name that more than one kept run shares.

    Runs are numbered in the order of `insights`.
    """
    runs: dict[str, list[InsightResponse]] = {}
    for insight in insights:
        if insight.analyzer_version_id:
            runs.setdefault(insight.name, []).append(insight)
    labels: dict[uuid.UUID, str] = {}
    for same_name in runs.values():
        if len(same_name) < 2:
            continue
        for number, insight in enumerate(same_name, start=1):
            created = insight.created.strftime(_TIMESTAMP_FORMAT)
            labels[insight.id] = (
                f"Run {number} of {len(same_name)} · {created} · "
                f"params {_get_params_key(insight)}"
            )
    return labels


def _run_label(label: str | None) -> str:
    return f'<p class="muted">{_e(label)}</p>' if label else ""


def _get_sections(
    insights: list[InsightResponse],
) -> list[tuple[InsightResponse, dict[str, Any]]]:
    """Return the well-formed sections of insights an analyzer task created.

    Anyone with insight access can store metadata, so a section from an
    insight without an analyzer version is ignored and the insight is drawn
    as a card instead.
    """
    sections: list[tuple[InsightResponse, dict[str, Any]]] = []
    for insight in insights:
        section = insight.metadata.get(REPORT_SECTION_KEY)
        if insight.analyzer_version_id is None:
            continue
        if not isinstance(section, dict) or not isinstance(section.get("html"), str):
            continue
        covers = section.get("covers", [])
        sections.append(
            (
                insight,
                {
                    "html": section["html"],
                    "covers": [n for n in covers if isinstance(n, str)]
                    if isinstance(covers, list)
                    else [],
                },
            )
        )
    return sections


_UNSAFE_TAG = re.compile(r"<\s*/?\s*(?:meta|base|link)\b[^>]*(?:>|$)", re.IGNORECASE)


def _strip_unsafe_tags(markup: str) -> str:
    """Remove `meta`, `base` and `link` tags from section markup.

    The page CSP cannot stop a `<meta http-equiv="refresh">` navigation, so
    such tags never reach the page. Stripping repeats until nothing matches so
    that removing one tag cannot splice a new one together.
    """
    while True:
        stripped = _UNSAFE_TAG.sub("", markup)
        if stripped == markup:
            return stripped
        markup = stripped


def _insight_card(insight: InsightResponse, label: str | None) -> str:
    """Render an insight report and its findings."""
    summary = f'<p class="muted">{_e(insight.summary)}</p>' if insight.summary else ""
    findings = "".join(_render_finding(finding) for finding in insight.findings)
    return (
        f'<div class="card"><h3>{_e(insight.title)}</h3>{_run_label(label)}'
        f"{summary}{findings}</div>"
    )


def _render_finding(finding: InsightFinding) -> str:
    """Render a finding's narrative and ordered artifacts."""
    summary = f"<p>{_e(finding.summary)}</p>" if finding.summary else ""
    body = f"<pre>{_e(finding.body)}</pre>" if finding.body else ""
    artifacts = "".join(_render_artifact(artifact) for artifact in finding.artifacts)
    return f"<h4>{_e(finding.title)}</h4>{summary}{body}{artifacts}"


def _render_artifact(data: InsightArtifact) -> str:
    """Render text, charts, and tables or show the structured artifact data."""
    if isinstance(data, TextArtifact):
        return f'<pre class="md">{_e(data.content)}</pre>'
    if isinstance(data, CategoricalArtifact):
        unit = f" {_e(data.unit)}" if data.unit else ""
        peak = max(value.value for value in data.values) or 1
        return "".join(
            f'<div class="bar"><span>{_e(value.label)}</span>'
            f'<i style="width:{value.value / peak * 100:.1f}%"></i>'
            f"<b>{value.value:g}{unit}</b></div>"
            for value in data.values
        )
    if isinstance(data, BinnedArtifact):
        rows = "".join(
            f"<tr><td>{_e(b.lower_bound)}</td><td>{_e(b.upper_bound)}</td>"
            f"<td>{b.count}</td></tr>"
            for b in data.bins
        )
        return f"<table><tr><th>From</th><th>To</th><th>Count</th></tr>{rows}</table>"
    if isinstance(data, TableArtifact):
        header = "".join(f"<th>{_e(column.label)}</th>" for column in data.columns)
        rows = "".join(
            "<tr>"
            + "".join(f"<td>{_e(row.get(column.key))}</td>" for column in data.columns)
            + "</tr>"
            for row in data.rows
        )
        return f"<table><tr>{header}</tr>{rows}</table>"
    return f"<pre>{_e(data.model_dump_json(exclude_none=True, indent=2))}</pre>"


def _e(value: Any) -> str:
    return html.escape("-" if value is None else str(value))


_STYLE = """
:root { --bg: #fff; --fg: #1d1d1f; --muted: #666; --line: #e3e3e3;
  --accent: #e8590c; --soft: #fff4ec; }
@media (prefers-color-scheme: dark) {
  :root { --bg: #16161a; --fg: #ececf1; --muted: #9a9aa5; --line: #2e2e36;
    --accent: #ff8a3d; --soft: #2a1d14; }
}
body { background: var(--bg); color: var(--fg); margin: 0 auto;
  font: 15px/1.5 system-ui, sans-serif; max-width: 1100px; padding: 24px 16px; }
h1 { margin: 0; }
h2 { margin-top: 32px; border-bottom: 1px solid var(--line); padding-bottom: 4px; }
.muted, .sub { color: var(--muted); }
.scroll { overflow-x: auto; }
table { border-collapse: collapse; width: 100%;
  font-variant-numeric: tabular-nums; }
th, td { border-bottom: 1px solid var(--line); padding: 6px 8px;
  text-align: left; vertical-align: top; }
th { font-weight: 600; font-size: 13px; color: var(--muted); }
.badge { background: var(--soft); border-left: 3px solid var(--accent);
  padding: 8px 12px; }
.card { border: 1px solid var(--line); border-radius: 8px;
  padding: 12px 16px; margin: 12px 0; }
.bar { display: grid; grid-template-columns: minmax(120px, 40%) 1fr auto;
  gap: 8px; align-items: center; margin: 4px 0; }
.bar i { display: block; height: 10px; background: var(--accent);
  border-radius: 5px; min-width: 2px; }
.cols { display: grid; grid-template-columns: 1fr 1fr; gap: 12px; }
@media (max-width: 700px) { .cols { grid-template-columns: 1fr; } }
pre { white-space: pre-wrap; word-break: break-word; background: var(--soft);
  padding: 8px; border-radius: 6px; margin: 0; font-size: 13px; }
a { color: var(--accent); }
"""

# Sections come from analyzer plugins, so the page forbids scripts, remote
# loads and form submission even when a section carries such markup.
_CSP = (
    "default-src 'none'; style-src 'unsafe-inline'; img-src data:; "
    "form-action 'none'; base-uri 'none'"
)

_PAGE = (
    '<!doctype html>\n<html lang="en"><head><meta charset="utf-8">\n'
    '<meta http-equiv="Content-Security-Policy" content="' + _CSP + '">\n'
    '<meta name="viewport" content="width=device-width, initial-scale=1">\n'
    "<title>{title}</title>\n<style>{style}</style></head>\n"
    '<body><h1>{title}</h1><p class="sub">{subtitle}</p>{body}</body></html>\n'
)
