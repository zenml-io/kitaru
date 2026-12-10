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
"""Add evaluator specs to plugin versions, inferring them for existing evaluators.

Revision ID: 030_evaluator_spec
Revises: 029_structured_insight_reports
Create Date: 2026-12-07

"""

import json
from typing import Any

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects import postgresql

# revision identifiers, used by Alembic.
revision = "030_evaluator_spec"
down_revision = "029_structured_insight_reports"
branch_labels = None
depends_on = None

_SPEC_CHECK = "ck_plugin_version_spec_spec_origin"
# Above this many distinct values a categorical result reads as free text,
# so its inferred spec allows any label instead of listing them.
_MAX_INFERRED_LABELS = 50
_MAX_INFERRED_RESULTS = 500


def _get_verdict(any_set: bool, any_unset: bool) -> str:
    """Classify how a result has used the passed field so far.

    Args:
        any_set: Some stored row set passed.
        any_unset: Some stored row left passed unset.

    Returns:
        always, never, or sometimes.
    """
    if any_set and not any_unset:
        return "always"
    if not any_set:
        return "never"
    return "sometimes"


def _build_inferred_specs(connection: sa.Connection) -> dict[Any, dict[str, Any]]:
    """Build one inferred spec per evaluator version from its stored evaluations.

    Args:
        connection: Migration connection.

    Returns:
        Spec documents keyed by evaluator version id, every evaluator version
        included, with no results for a version that never stored one.
    """
    version_ids = connection.execute(
        sa.text(
            "SELECT plugin_version.id FROM plugin_version "
            "JOIN plugin ON plugin.id = plugin_version.plugin_id "
            "WHERE plugin.kind = 'evaluator'"
        )
    ).scalars()
    results: dict[Any, dict[str, dict[str, Any]]] = {
        version_id: {} for version_id in version_ids
    }
    rows = connection.execute(
        sa.text(
            "SELECT evaluator_version_id, name, data_type, "
            "bool_or(passed IS NOT NULL) AS any_set, "
            "bool_or(passed IS NULL) AS any_unset, "
            "count(DISTINCT string_value) AS label_count, "
            "array_agg(DISTINCT string_value) AS labels "
            "FROM evaluation WHERE evaluator_version_id IS NOT NULL "
            "GROUP BY evaluator_version_id, name, data_type"
        )
    ).mappings()
    for row in rows:
        by_name = results.get(row["evaluator_version_id"])
        if by_name is None:
            continue
        entry = by_name.setdefault(
            row["name"],
            {"types": set(), "any_set": False, "any_unset": False, "labels": None},
        )
        entry["types"].add(row["data_type"])
        entry["any_set"] = entry["any_set"] or row["any_set"]
        entry["any_unset"] = entry["any_unset"] or row["any_unset"]
        if (
            row["data_type"] == "categorical"
            and row["label_count"] <= _MAX_INFERRED_LABELS
        ):
            entry["labels"] = sorted(
                label for label in row["labels"] if label is not None
            )
    specs: dict[Any, dict[str, Any]] = {}
    for version_id, by_name in results.items():
        # A spec holds at most this many results, so a version that returned
        # more names keeps no spec rather than one that fails to load.
        if len(by_name) > _MAX_INFERRED_RESULTS:
            continue
        specs[version_id] = {
            "spec_version": 1,
            "params_schema": None,
            "results": [
                {
                    "name": name,
                    "name_pattern": None,
                    "types": sorted(entry["types"]),
                    # Labels describe categorical results only, so a name that
                    # also carried another type keeps an open label set.
                    "labels": entry["labels"]
                    if entry["types"] == {"categorical"}
                    else None,
                    "min_score": None,
                    "max_score": None,
                    "target_score": None,
                    "verdict": _get_verdict(entry["any_set"], entry["any_unset"]),
                    "method": None,
                    "provider": None,
                    "model": None,
                    "required": False,
                    "description": None,
                }
                for name, entry in sorted(by_name.items())
            ],
        }
    return specs


def upgrade() -> None:
    """Upgrade database schema and/or data, creating a new revision."""
    with op.batch_alter_table("plugin_version", schema=None) as batch_op:
        batch_op.add_column(
            sa.Column("spec", postgresql.JSONB(astext_type=sa.Text()), nullable=True)
        )
        batch_op.add_column(
            sa.Column("spec_origin", sa.String(length=16), nullable=True)
        )
    connection = op.get_bind()
    for version_id, spec in _build_inferred_specs(connection).items():
        connection.execute(
            sa.text(
                "UPDATE plugin_version SET spec = CAST(:spec AS jsonb), "
                "spec_origin = 'inferred' WHERE id = :id"
            ),
            {"spec": json.dumps(spec), "id": version_id},
        )
    with op.batch_alter_table("plugin_version", schema=None) as batch_op:
        batch_op.create_check_constraint(
            _SPEC_CHECK, "(spec IS NULL) = (spec_origin IS NULL)"
        )


def downgrade() -> None:
    """Downgrade database schema and/or data back to the previous revision."""
    with op.batch_alter_table("plugin_version", schema=None) as batch_op:
        batch_op.drop_constraint(_SPEC_CHECK, type_="check")
        batch_op.drop_column("spec_origin")
        batch_op.drop_column("spec")
