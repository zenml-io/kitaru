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
"""Rework insight rows into structured insight reports.

Revision ID: 029_structured_insight_reports
Revises: 028_session_sort_indexes
Create Date: 2026-11-25

"""

import json
from collections import defaultdict
from typing import Any

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects import postgresql

# revision identifiers, used by Alembic.
revision = "029_structured_insight_reports"
down_revision = "028_session_sort_indexes"
branch_labels = None
depends_on = None


def _normalize_category_values(
    raw_values: list[dict[str, Any]],
) -> list[dict[str, Any]]:
    """Normalize legacy category labels to non-empty unique strings and cap at 8."""
    normalized: list[dict[str, Any]] = []
    seen: set[str] = set()
    for item in raw_values:
        raw_label = str(item.get("label", "")).strip()
        base = raw_label if raw_label else "Uncategorized"
        label = base
        suffix = 2
        while label in seen:
            label = f"{base} ({suffix})"
            suffix += 1
        seen.add(label)
        normalized.append({"label": label, "value": item.get("value", 0)})

    if len(normalized) <= 8:
        return normalized

    # Fold overflow into a single trailing "Other" bucket, merging any existing "Other".
    non_other = [entry for entry in normalized if entry["label"] != "Other"]
    existing_other = sum(
        float(entry["value"]) for entry in normalized if entry["label"] == "Other"
    )
    kept = non_other[:7]
    overflow = sum(float(entry["value"]) for entry in non_other[7:]) + existing_other
    return [*kept, {"label": "Other", "value": overflow}]


def _coalesce_legacy_bins(
    bins: list[dict[str, Any]], max_bins: int = 12
) -> list[dict[str, Any]]:
    """Merge adjacent legacy histogram bins into at most max_bins contiguous bins."""
    if len(bins) <= max_bins:
        return [
            {
                "lower_bound": b.get("lower_bound"),
                "upper_bound": b.get("upper_bound"),
                "count": b.get("count", 0),
            }
            for b in bins
        ]
    n = len(bins)
    merged: list[dict[str, Any]] = []
    for idx in range(max_bins):
        start = (idx * n) // max_bins
        end = ((idx + 1) * n) // max_bins
        group = bins[start:end]
        if not group:
            continue
        merged.append(
            {
                "lower_bound": group[0].get("lower_bound"),
                "upper_bound": group[-1].get("upper_bound"),
                "count": sum(int(b.get("count", 0)) for b in group),
            }
        )
    return merged


def _convert_legacy_artifact(title: str, data: dict[str, Any]) -> dict[str, Any]:
    """Convert one legacy InsightData payload into a valid InsightArtifact dict."""
    kind = data.get("type")
    if kind == "text":
        content = str(data.get("content") or title or "Insight").strip() or "Insight"
        return {"type": "text", "style": "body", "content": content}
    if kind == "categorical":
        values = list(data.get("values") or [])
        unit = data.get("unit")
        if len(values) == 1:
            only = values[0]
            label = str(only.get("label") or title or "Insight").strip() or "Insight"
            return {
                "type": "stat_grid",
                "items": [
                    {
                        "label": label[:60],
                        "value": only.get("value", 0),
                        "unit": unit,
                        "tone": "neutral",
                    }
                ],
            }
        if not values:
            return {"type": "text", "style": "body", "content": title or "Insight"}
        return {
            "type": "categorical",
            "presentation": "ranked_bars",
            "unit": unit,
            "values": _normalize_category_values(values),
        }
    if kind == "binned":
        bins = list(data.get("bins") or [])
        unit = data.get("unit")
        if len(bins) < 2:
            count = bins[0].get("count", 0) if bins else 0
            return {
                "type": "stat_grid",
                "items": [
                    {
                        "label": (title or "Insight")[:60],
                        "value": count,
                        "unit": unit,
                        "tone": "neutral",
                    }
                ],
            }
        return {
            "type": "binned",
            "presentation": "columns",
            "unit": unit,
            "bins": _coalesce_legacy_bins(bins, max_bins=12),
        }
    return {"type": "text", "style": "body", "content": title or "Insight"}


def _row_to_finding(
    row: dict[str, Any], index: int
) -> tuple[dict[str, Any], dict[str, Any] | None, str | None]:
    """Convert one legacy insight row into a finding, coverage, and provider."""
    metadata = row["metadata"] if isinstance(row["metadata"], dict) else {}
    v1 = metadata.get("kitaru.insights/v1")
    v1 = v1 if isinstance(v1, dict) else {}
    sf = metadata.get("kitaru.session-findings/v1")
    sf = sf if isinstance(sf, dict) else {}

    title = str(row["title"])
    description = row["description"]
    summary = (
        str(description)[:320] if isinstance(description, str) and description else None
    )
    artifact = _convert_legacy_artifact(
        title, row["data"] if isinstance(row["data"], dict) else {}
    )
    artifacts: list[dict[str, Any]] = [artifact]

    contributing = (
        v1.get("contributing_session_ids") or sf.get("contributing_session_ids") or []
    )
    evidence = v1.get("evidence")
    if isinstance(evidence, list) and evidence:
        ev_rows = [
            {
                "session_id": str(item["session_id"]),
                "node_id": (
                    str(item["node_id"]) if item.get("node_id") is not None else None
                ),
                "signal": str(item["signal"])[:120] if item.get("signal") else None,
            }
            for item in evidence[:25]
            if isinstance(item, dict) and item.get("session_id")
        ]
        if ev_rows:
            artifacts.append(
                {
                    "type": "evidence",
                    "presentation": "table",
                    "total_sessions": max(len(contributing), len(ev_rows), 1),
                    "rows": ev_rows,
                }
            )

    action: dict[str, Any] | None = None
    prompt = v1.get("investigation_prompt")
    if isinstance(prompt, str) and prompt.strip():
        cta = v1.get("cta_label")
        label = (
            str(cta)[:60]
            if isinstance(cta, str) and cta.strip()
            else "Investigate this insight"
        )
        action = {"label": label, "prompt": prompt[:16_000]}

    harm = sf.get("harm")
    severity = harm if harm in ("high", "medium", "low") else None
    finding_id = str(row["name"] or f"finding-{index + 1}")[:120]
    finding = {
        "id": finding_id,
        "title": title[:255],
        "summary": summary,
        "body": description if isinstance(description, str) and description else None,
        "tier": "primary",
        "kind": "finding",
        "severity": severity,
        "change_status": None,
        "artifacts": artifacts,
        "contributing_session_ids": [str(sid) for sid in contributing[:1000]],
        "check_first": (
            str(v1["check_first"])[:1000]
            if isinstance(v1.get("check_first"), str) and v1["check_first"]
            else None
        ),
        "action": action,
        "suggested_questions": [],
    }

    coverage: dict[str, Any] | None = None
    raw_cov = v1.get("coverage")
    if isinstance(raw_cov, dict) and isinstance(raw_cov.get("sessions_analyzed"), int):
        avail = raw_cov.get("sessions_available")
        analyzed = raw_cov["sessions_analyzed"]
        coverage = {
            "sessions_analyzed": analyzed,
            "sessions_available": (
                avail if isinstance(avail, int) and avail >= analyzed else None
            ),
            "skipped": 0,
            "failed": 0,
            "caveats": [
                str(c)
                for c in (raw_cov.get("caveats") or [])[:10]
                if isinstance(c, str)
            ],
        }

    provider: str | None = None
    raw_ctx = v1.get("context")
    if isinstance(raw_ctx, dict):
        src = raw_ctx.get("source_import")
        if isinstance(src, dict) and isinstance(src.get("provider"), str):
            provider = src["provider"][:80]

    return finding, coverage, provider


def upgrade() -> None:
    """Upgrade database schema and backfill existing insight rows into reports."""
    with op.batch_alter_table("insight", schema=None) as batch_op:
        batch_op.add_column(
            sa.Column("source_provider", sa.String(length=80), nullable=True)
        )
        batch_op.add_column(sa.Column("summary", sa.Text(), nullable=True))
        batch_op.add_column(sa.Column("status", sa.String(length=32), nullable=True))
        batch_op.add_column(
            sa.Column(
                "coverage", postgresql.JSONB(astext_type=sa.Text()), nullable=True
            )
        )
        batch_op.add_column(
            sa.Column(
                "highlight", postgresql.JSONB(astext_type=sa.Text()), nullable=True
            )
        )
        batch_op.add_column(
            sa.Column(
                "next_step", postgresql.JSONB(astext_type=sa.Text()), nullable=True
            )
        )
        batch_op.add_column(
            sa.Column(
                "findings", postgresql.JSONB(astext_type=sa.Text()), nullable=True
            )
        )
        batch_op.add_column(
            sa.Column(
                "suggested_questions",
                postgresql.JSONB(astext_type=sa.Text()),
                nullable=True,
            )
        )

    connection = op.get_bind()
    rows = (
        connection.execute(
            sa.text(
                "SELECT id, invocation_id, name, title, description, type, data, "
                "metadata, created FROM insight ORDER BY created ASC, id ASC"
            )
        )
        .mappings()
        .all()
    )

    grouped: dict[Any, list[dict[str, Any]]] = defaultdict(list)
    standalone: list[dict[str, Any]] = []
    for raw in rows:
        item = dict(raw)
        if item["invocation_id"] is not None:
            grouped[item["invocation_id"]].append(item)
        else:
            standalone.append(item)

    def _sort_key(item: dict[str, Any]) -> tuple[int, Any]:
        meta = item["metadata"] if isinstance(item["metadata"], dict) else {}
        v1 = meta.get("kitaru.insights/v1")
        pos = v1.get("position") if isinstance(v1, dict) else None
        return (pos if isinstance(pos, int) else 9999, item["created"])

    batches = [sorted(group, key=_sort_key) for group in grouped.values()]
    batches.extend([item] for item in standalone)

    update_stmt = sa.text(
        "UPDATE insight SET source_provider = :source_provider, summary = :summary, "
        "status = :status, coverage = CAST(:coverage AS jsonb), "
        "highlight = CAST(:highlight AS jsonb), next_step = CAST(:next_step AS jsonb), "
        "findings = CAST(:findings AS jsonb), "
        "suggested_questions = CAST(:suggested_questions AS jsonb) "
        "WHERE id = :id"
    )
    delete_stmt = sa.text("DELETE FROM insight WHERE id = :id")

    for batch in batches:
        for chunk_start in range(0, len(batch), 30):
            chunk = batch[chunk_start : chunk_start + 30]
            primary = chunk[0]
            findings: list[dict[str, Any]] = []
            seen_ids: set[str] = set()
            coverage: dict[str, Any] | None = None
            provider: str | None = None
            for idx, item in enumerate(chunk):
                finding, item_cov, item_provider = _row_to_finding(
                    item, chunk_start + idx
                )
                base_id = finding["id"]
                candidate_id = base_id
                suffix = 2
                while candidate_id in seen_ids:
                    candidate_id = f"{base_id[:110]}-{suffix}"
                    suffix += 1
                finding["id"] = candidate_id
                seen_ids.add(candidate_id)
                findings.append(finding)
                if coverage is None and item_cov is not None:
                    coverage = item_cov
                if provider is None and item_provider is not None:
                    provider = item_provider

            highlight = {"finding_id": findings[0]["id"], "artifact_index": 0}
            connection.execute(
                update_stmt,
                {
                    "id": primary["id"],
                    "source_provider": provider,
                    "summary": findings[0]["summary"],
                    "status": "new",
                    "coverage": json.dumps(coverage) if coverage is not None else None,
                    "highlight": json.dumps(highlight),
                    "next_step": None,
                    "findings": json.dumps(findings),
                    "suggested_questions": json.dumps([]),
                },
            )
            for sibling in chunk[1:]:
                connection.execute(delete_stmt, {"id": sibling["id"]})

    with op.batch_alter_table("insight", schema=None) as batch_op:
        batch_op.alter_column("status", nullable=False)
        batch_op.alter_column("findings", nullable=False)
        batch_op.alter_column("suggested_questions", nullable=False)
        batch_op.drop_column("description")
        batch_op.drop_column("type")
        batch_op.drop_column("data")


def _to_legacy_insight_data(
    first_art: dict[str, Any] | None, fallback_text: str
) -> tuple[str, dict[str, Any]]:
    """Strip v2-only fields so legacy strict InsightData models validate on rollback."""
    art_type = first_art.get("type") if isinstance(first_art, dict) else None
    if art_type == "text" and first_art is not None:
        content = str(first_art.get("content") or fallback_text or "Insight")
        return "text", {"type": "text", "content": content}
    if art_type == "categorical" and first_art is not None:
        raw_vals = first_art.get("values")
        if isinstance(raw_vals, list) and raw_vals:
            values = [
                {"label": str(v.get("label", "")), "value": v.get("value", 0)}
                for v in raw_vals
                if isinstance(v, dict)
            ]
            if values:
                payload: dict[str, Any] = {"type": "categorical", "values": values}
                if first_art.get("unit") is not None:
                    payload["unit"] = first_art["unit"]
                return "categorical", payload
    if art_type == "binned" and first_art is not None:
        raw_bins = first_art.get("bins")
        if isinstance(raw_bins, list) and raw_bins:
            bins = [
                {
                    "lower_bound": b.get("lower_bound"),
                    "upper_bound": b.get("upper_bound"),
                    "count": b.get("count", 0),
                }
                for b in raw_bins
                if isinstance(b, dict)
            ]
            if bins:
                payload = {"type": "binned", "bins": bins}
                if first_art.get("unit") is not None:
                    payload["unit"] = first_art["unit"]
                return "binned", payload
    return "text", {"type": "text", "content": fallback_text or "Insight"}


def downgrade() -> None:
    """Downgrade structured insight reports back to legacy single-card columns."""
    with op.batch_alter_table("insight", schema=None) as batch_op:
        batch_op.add_column(sa.Column("description", sa.Text(), nullable=True))
        batch_op.add_column(sa.Column("type", sa.String(length=32), nullable=True))
        batch_op.add_column(
            sa.Column("data", postgresql.JSONB(astext_type=sa.Text()), nullable=True)
        )

    connection = op.get_bind()
    rows = (
        connection.execute(sa.text("SELECT id, title, summary, findings FROM insight"))
        .mappings()
        .all()
    )
    update_stmt = sa.text(
        "UPDATE insight SET description = :description, type = :type, "
        "data = CAST(:data AS jsonb) WHERE id = :id"
    )
    for row in rows:
        findings = row["findings"] if isinstance(row["findings"], list) else []
        first = findings[0] if findings and isinstance(findings[0], dict) else {}
        artifacts = (
            first.get("artifacts") if isinstance(first.get("artifacts"), list) else []
        )
        first_art = (
            artifacts[0] if artifacts and isinstance(artifacts[0], dict) else None
        )
        legacy_type, legacy_data = _to_legacy_insight_data(
            first_art, str(row["summary"] or row["title"] or "Insight")
        )
        connection.execute(
            update_stmt,
            {
                "id": row["id"],
                "description": row["summary"],
                "type": legacy_type,
                "data": json.dumps(legacy_data),
            },
        )

    with op.batch_alter_table("insight", schema=None) as batch_op:
        batch_op.alter_column("type", nullable=False)
        batch_op.alter_column("data", nullable=False)
        batch_op.drop_column("suggested_questions")
        batch_op.drop_column("findings")
        batch_op.drop_column("next_step")
        batch_op.drop_column("highlight")
        batch_op.drop_column("coverage")
        batch_op.drop_column("status")
        batch_op.drop_column("summary")
        batch_op.drop_column("source_provider")
