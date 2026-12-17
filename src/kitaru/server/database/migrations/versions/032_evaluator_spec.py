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

Revision ID: 032_evaluator_spec
Revises: 031_server_workspace_identity
Create Date: 2026-12-07

"""

import json
import re
from typing import Any

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects import postgresql

# revision identifiers, used by Alembic.
revision = "032_evaluator_spec"
down_revision = "031_server_workspace_identity"
branch_labels = None
depends_on = None

_SPEC_CHECK = "ck_plugin_version_spec_spec_origin"
# Above this many distinct values a categorical result reads as free text,
# so its inferred spec allows any label instead of listing them.
_MAX_INFERRED_LABELS = 50
_MAX_INFERRED_RESULTS = 500
# A version that returned more names than a spec holds gets one result
# covering every name instead.
_CATCH_ALL_PATTERN = "{name}"
# The PlainStr rule labels must pass, copied so later model changes cannot
# alter what this migration wrote.
_CONTROL_CHAR_PATTERN = re.compile(r"[\x00-\x08\x0B\x0C\x0E-\x1F]")
_EMPTY_SPEC: dict[str, Any] = {
    "spec_version": 1,
    "params_schema": None,
    "results": [],
}
_EMPTY_SPEC_JSON = json.dumps(_EMPTY_SPEC)
_DEFAULT_SPEC_FUNCTION = "plugin_version_default_evaluator_spec"
_DEFAULT_SPEC_TRIGGER = "plugin_version_default_evaluator_spec"
_EVALUATOR_VERSIONS = (
    "SELECT plugin_version.id FROM plugin_version "
    "JOIN plugin ON plugin.id = plugin_version.plugin_id "
    "WHERE plugin.kind = 'evaluator'"
)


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


def _build_result(
    types: set[str],
    *,
    any_set: bool,
    any_unset: bool,
    name: str | None = None,
    name_pattern: str | None = None,
    labels: list[str] | None = None,
) -> dict[str, Any]:
    """Build one inferred result spec document.

    Args:
        types: Data types the result was stored with.
        any_set: Some stored row set passed.
        any_unset: Some stored row left passed unset.
        name: Exact result name.
        name_pattern: Name pattern, instead of name.
        labels: Allowed categorical labels, None for any.

    Returns:
        Result spec document.
    """
    return {
        "name": name,
        "name_pattern": name_pattern,
        "types": sorted(types),
        "labels": labels,
        "min_score": None,
        "max_score": None,
        "target_score": None,
        "verdict": _get_verdict(any_set, any_unset),
        "method": None,
        "provider": None,
        "model": None,
        "required": False,
        "description": None,
    }


def _read_categorical_labels(
    connection: sa.Connection,
) -> dict[tuple[Any, str], list[str] | None]:
    """Read the distinct labels of each categorical result of an evaluator version.

    Args:
        connection: Migration connection.

    Returns:
        Sorted labels keyed by evaluator version id and result name, None when
        the result has more labels than an inferred spec lists or a label is
        not a valid plain string.
    """
    # The lateral LIMIT stops reading a result's labels one past the cap, so
    # free-text categorical results cost no more than listable ones.
    rows = connection.execute(
        sa.text(
            "SELECT result.evaluator_version_id, result.name, label.string_value "
            "FROM (SELECT DISTINCT evaluator_version_id, name FROM evaluation "
            f"WHERE data_type = 'categorical' AND evaluator_version_id IN "
            f"({_EVALUATOR_VERSIONS})) AS result "
            "CROSS JOIN LATERAL (SELECT DISTINCT string_value FROM evaluation "
            "WHERE evaluation.evaluator_version_id = result.evaluator_version_id "
            "AND evaluation.name = result.name "
            "AND evaluation.data_type = 'categorical' "
            "AND evaluation.string_value IS NOT NULL "
            f"LIMIT {_MAX_INFERRED_LABELS + 1}) AS label"
        )
    )
    found: dict[tuple[Any, str], list[str]] = {}
    for version_id, name, label in rows:
        found.setdefault((version_id, name), []).append(label)
    return {
        key: sorted(labels)
        if len(labels) <= _MAX_INFERRED_LABELS
        and not any(_CONTROL_CHAR_PATTERN.search(label) for label in labels)
        else None
        for key, labels in found.items()
    }


def _build_inferred_specs(connection: sa.Connection) -> dict[Any, dict[str, Any]]:
    """Build one inferred spec per evaluator version from its stored evaluations.

    Args:
        connection: Migration connection.

    Returns:
        Spec documents keyed by evaluator version id, every evaluator version
        included, with no results for a version that never stored one and a
        single catch-all pattern result for one that stored more names than a
        spec holds.
    """
    version_ids = connection.execute(sa.text(_EVALUATOR_VERSIONS)).scalars()
    results: dict[Any, dict[str, dict[str, Any]]] = {
        version_id: {} for version_id in version_ids
    }
    rows = connection.execute(
        sa.text(
            "SELECT evaluator_version_id, name, data_type, "
            "bool_or(passed IS NOT NULL) AS any_set, "
            "bool_or(passed IS NULL) AS any_unset "
            "FROM evaluation "
            f"WHERE evaluator_version_id IN ({_EVALUATOR_VERSIONS}) "
            "GROUP BY evaluator_version_id, name, data_type"
        )
    ).mappings()
    for row in rows:
        # A version registered after the version scan has no entry and is
        # left to the backfill that runs under the table lock.
        by_name = results.get(row["evaluator_version_id"])
        if by_name is None:
            continue
        entry = by_name.setdefault(
            row["name"], {"types": set(), "any_set": False, "any_unset": False}
        )
        entry["types"].add(row["data_type"])
        entry["any_set"] = entry["any_set"] or row["any_set"]
        entry["any_unset"] = entry["any_unset"] or row["any_unset"]
    labels = _read_categorical_labels(connection)
    specs: dict[Any, dict[str, Any]] = {}
    for version_id, by_name in results.items():
        if len(by_name) > _MAX_INFERRED_RESULTS:
            entries = by_name.values()
            spec_results = [
                _build_result(
                    set().union(*(entry["types"] for entry in entries)),
                    any_set=any(entry["any_set"] for entry in entries),
                    any_unset=any(entry["any_unset"] for entry in entries),
                    name_pattern=_CATCH_ALL_PATTERN,
                )
            ]
        else:
            spec_results = [
                _build_result(
                    entry["types"],
                    any_set=entry["any_set"],
                    any_unset=entry["any_unset"],
                    name=name,
                    # Labels describe categorical results only, so a name that
                    # also carried another type keeps an open label set.
                    labels=labels.get((version_id, name))
                    if entry["types"] == {"categorical"}
                    else None,
                )
                for name, entry in sorted(by_name.items())
            ]
        specs[version_id] = {
            "spec_version": 1,
            "params_schema": None,
            "results": spec_results,
        }
    return specs


def upgrade() -> None:
    """Upgrade database schema and/or data, creating a new revision."""
    # Read before altering plugin_version so its exclusive lock is not held
    # while the evaluation table is scanned.
    connection = op.get_bind()
    specs = _build_inferred_specs(connection)
    with op.batch_alter_table("plugin_version", schema=None) as batch_op:
        batch_op.add_column(
            sa.Column("spec", postgresql.JSONB(astext_type=sa.Text()), nullable=True)
        )
        batch_op.add_column(
            sa.Column("spec_origin", sa.String(length=16), nullable=True)
        )
    # Servers still running pre-032 code during a rolling upgrade keep
    # inserting evaluator versions without a spec after this commits, so the
    # database fills in the empty inferred spec for them. Created while the
    # column change holds its lock so no insert lands between the backfill
    # below and the trigger. A later migration can drop the trigger and
    # function once no pre-032 server can run against the database.
    connection.execute(
        sa.text(
            f"CREATE FUNCTION {_DEFAULT_SPEC_FUNCTION}() RETURNS trigger "
            "LANGUAGE plpgsql AS $$\n"
            "BEGIN\n"
            "  IF EXISTS (SELECT 1 FROM plugin WHERE plugin.id = NEW.plugin_id "
            "AND plugin.kind = 'evaluator') THEN\n"
            f"    NEW.spec := '{_EMPTY_SPEC_JSON}'::jsonb;\n"
            "    NEW.spec_origin := 'inferred';\n"
            "  END IF;\n"
            "  RETURN NEW;\n"
            "END\n"
            "$$"
        )
    )
    connection.execute(
        sa.text(
            f"CREATE TRIGGER {_DEFAULT_SPEC_TRIGGER} BEFORE INSERT ON plugin_version "
            "FOR EACH ROW WHEN (NEW.spec IS NULL) "
            f"EXECUTE FUNCTION {_DEFAULT_SPEC_FUNCTION}()"
        )
    )
    for version_id, spec in specs.items():
        connection.execute(
            sa.text(
                "UPDATE plugin_version SET spec = CAST(:spec AS jsonb), "
                "spec_origin = 'inferred' WHERE id = :id"
            ),
            {"spec": json.dumps(spec), "id": version_id},
        )
    # Versions registered by running servers during the scan still lack a spec,
    # and the lock taken by the column change keeps new ones out until commit.
    connection.execute(
        sa.text(
            "UPDATE plugin_version SET spec = CAST(:spec AS jsonb), "
            "spec_origin = 'inferred' "
            f"WHERE spec IS NULL AND id IN ({_EVALUATOR_VERSIONS})"
        ),
        {"spec": _EMPTY_SPEC_JSON},
    )
    with op.batch_alter_table("plugin_version", schema=None) as batch_op:
        batch_op.create_check_constraint(
            _SPEC_CHECK, "(spec IS NULL) = (spec_origin IS NULL)"
        )


def downgrade() -> None:
    """Downgrade database schema and/or data back to the previous revision."""
    op.execute(f"DROP TRIGGER IF EXISTS {_DEFAULT_SPEC_TRIGGER} ON plugin_version")
    op.execute(f"DROP FUNCTION IF EXISTS {_DEFAULT_SPEC_FUNCTION}()")
    with op.batch_alter_table("plugin_version", schema=None) as batch_op:
        batch_op.drop_constraint(_SPEC_CHECK, type_="check")
        batch_op.drop_column("spec_origin")
        batch_op.drop_column("spec")
