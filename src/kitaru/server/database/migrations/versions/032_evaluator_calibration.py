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
"""Evaluator calibration: result specs, expectations, version states, and runs.

Revision ID: 032_evaluator_calibration
Revises: 031_server_workspace_identity
Create Date: 2026-12-29

"""

import json
import re
from typing import Any

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects import postgresql

# revision identifiers, used by Alembic.
revision = "032_evaluator_calibration"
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
_CURRENT_VERSION_FUNCTION = "plugin_version_advance_current_version"
_CURRENT_VERSION_TRIGGER = "plugin_version_advance_current_version"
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
    # Altered before plugin_version, the order registration writes them in, so a
    # running server registering a version cannot deadlock with this.
    with op.batch_alter_table("plugin", schema=None) as batch_op:
        batch_op.add_column(
            sa.Column(
                "current_version",
                sa.Integer(),
                server_default=sa.text("0"),
                nullable=False,
            )
        )
    with op.batch_alter_table("plugin_version", schema=None) as batch_op:
        batch_op.add_column(
            sa.Column("spec", postgresql.JSONB(astext_type=sa.Text()), nullable=True)
        )
        batch_op.add_column(
            sa.Column("spec_origin", sa.String(length=16), nullable=True)
        )
    # Servers from before this revision keep inserting evaluator versions
    # without a spec during a rolling upgrade, so the database fills in the
    # empty inferred spec for them. Created while the column change holds its
    # lock so no insert lands between the backfill below and the trigger. A
    # later migration can drop the trigger and function once no server from
    # before this revision can run against the database.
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
    op.create_table(
        "evaluator_expectation",
        sa.Column("id", sa.Uuid(), nullable=False),
        sa.Column("created", sa.DateTime(timezone=True), nullable=False),
        sa.Column("updated", sa.DateTime(timezone=True), nullable=False),
        sa.Column("owner_id", sa.Uuid(), nullable=False),
        sa.Column("evaluator_id", sa.Uuid(), nullable=False),
        sa.Column("session_id", sa.Uuid(), nullable=False),
        sa.Column("name", sa.String(length=255), nullable=False),
        sa.Column("score", sa.Double(), nullable=True),
        sa.Column("value", sa.Text(), nullable=True),
        sa.Column("passed", sa.Boolean(), nullable=True),
        sa.Column("tolerance", sa.Double(), nullable=True),
        sa.Column("note", sa.Text(), nullable=True),
        sa.Column("status", sa.String(length=16), nullable=False),
        sa.Column("source", sa.String(length=16), nullable=False),
        sa.Column("split", sa.String(length=16), nullable=False),
        sa.ForeignKeyConstraint(
            ["owner_id"], ["account.id"], name="fk_evaluator_expectation_owner_id"
        ),
        sa.ForeignKeyConstraint(
            ["evaluator_id"],
            ["plugin.id"],
            name="fk_evaluator_expectation_evaluator_id",
            ondelete="CASCADE",
        ),
        sa.ForeignKeyConstraint(
            ["session_id"],
            ["session.id"],
            name="fk_evaluator_expectation_session_id",
            ondelete="CASCADE",
        ),
        sa.CheckConstraint(
            "score IS NOT NULL OR value IS NOT NULL OR passed IS NOT NULL",
            name="ck_evaluator_expectation_score_value_passed",
        ),
        sa.CheckConstraint(
            "tolerance IS NULL OR score IS NOT NULL",
            name="ck_evaluator_expectation_tolerance_score",
        ),
        sa.PrimaryKeyConstraint("id"),
        sa.UniqueConstraint(
            "evaluator_id",
            "session_id",
            "name",
            name="uq_evaluator_expectation_evaluator_id_session_id_name",
        ),
    )
    with op.batch_alter_table("evaluator_expectation", schema=None) as batch_op:
        batch_op.create_index(
            "ix_evaluator_expectation_owner_id", ["owner_id"], unique=False
        )
        batch_op.create_index(
            "ix_evaluator_expectation_session_id", ["session_id"], unique=False
        )
    with op.batch_alter_table("plugin_version", schema=None) as batch_op:
        batch_op.add_column(sa.Column("description", sa.Text(), nullable=True))
        batch_op.add_column(sa.Column("calibrated_from", sa.Integer(), nullable=True))
    # The server defaults backfill every existing row: each registered version
    # is accepted. They stay so servers from before this revision can still
    # insert rows during a rolling upgrade.
    with op.batch_alter_table("plugin_version", schema=None) as batch_op:
        batch_op.add_column(
            sa.Column(
                "state",
                sa.String(length=16),
                server_default=sa.text("'accepted'"),
                nullable=False,
            )
        )
        batch_op.add_column(sa.Column("change_request", sa.Text(), nullable=True))
        batch_op.add_column(sa.Column("decision_note", sa.Text(), nullable=True))
        batch_op.create_check_constraint(
            "ck_plugin_version_state",
            "state IN ('writing', 'draft', 'tested', 'accepted', 'rejected', "
            "'discarded')",
        )
    # Servers from before this revision keep registering versions during a
    # rolling upgrade without moving the pointer, which would leave a new
    # evaluator with no current version for good. Registration makes a
    # version current, so the database does it for them. Current servers
    # move the pointer before inserting, which makes this a no-op for them.
    # Created while the column change holds its lock, so no insert lands
    # between the backfill below and the trigger. A later migration can drop
    # the trigger and function once no server from before this revision can run.
    op.execute(
        f"CREATE FUNCTION {_CURRENT_VERSION_FUNCTION}() RETURNS trigger "
        "LANGUAGE plpgsql AS $$\n"
        "BEGIN\n"
        "  UPDATE plugin SET current_version = NEW.version "
        "WHERE id = NEW.plugin_id AND current_version < NEW.version;\n"
        "  RETURN NULL;\n"
        "END\n"
        "$$"
    )
    op.execute(
        f"CREATE TRIGGER {_CURRENT_VERSION_TRIGGER} AFTER INSERT ON plugin_version "
        "FOR EACH ROW WHEN (NEW.state = 'accepted') "
        f"EXECUTE FUNCTION {_CURRENT_VERSION_FUNCTION}()"
    )
    # Every existing version is accepted, so the latest one is current.
    op.execute("UPDATE plugin SET current_version = latest_version")

    op.create_table(
        "calibration_run",
        sa.Column("created", sa.DateTime(timezone=True), nullable=False),
        sa.Column("updated", sa.DateTime(timezone=True), nullable=False),
        sa.Column("id", sa.Uuid(), nullable=False),
        sa.Column("owner_id", sa.Uuid(), nullable=False),
        sa.Column("evaluator_id", sa.Uuid(), nullable=False),
        sa.Column("evaluator_version_id", sa.Uuid(), nullable=False),
        sa.Column("version", sa.Integer(), nullable=False),
        sa.Column("compared_version", sa.Integer(), nullable=True),
        sa.Column("split", sa.String(length=16), nullable=False),
        sa.Column("params_hash", sa.String(length=64), nullable=False),
        sa.Column("labels", sa.Integer(), nullable=False),
        sa.Column("previous_run_id", sa.Uuid(), nullable=True),
        sa.Column("labels_added", sa.Integer(), nullable=True),
        sa.Column("labels_removed", sa.Integer(), nullable=True),
        sa.Column("labels_changed", sa.Integer(), nullable=True),
        sa.Column("status", sa.String(length=16), nullable=True),
        sa.Column("started_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("finished_at", sa.DateTime(timezone=True), nullable=True),
        sa.ForeignKeyConstraint(
            ["evaluator_id"],
            ["plugin.id"],
            name="fk_calibration_run_evaluator_id",
            ondelete="CASCADE",
        ),
        sa.ForeignKeyConstraint(
            ["evaluator_version_id"],
            ["plugin_version.id"],
            name="fk_calibration_run_evaluator_version_id",
            ondelete="CASCADE",
        ),
        sa.ForeignKeyConstraint(
            ["owner_id"], ["account.id"], name="fk_calibration_run_owner_id"
        ),
        sa.ForeignKeyConstraint(
            ["previous_run_id"],
            ["calibration_run.id"],
            name="fk_calibration_run_previous_run_id",
            ondelete="SET NULL",
        ),
        sa.PrimaryKeyConstraint("id"),
    )
    op.create_index(
        "ix_calibration_run_evaluator_id_id",
        "calibration_run",
        ["evaluator_id", "id"],
        unique=False,
    )
    op.create_index(
        "ix_calibration_run_evaluator_version_id_split_id",
        "calibration_run",
        ["evaluator_version_id", "split", "id"],
        unique=False,
    )
    op.create_index(
        "ix_calibration_run_owner_id", "calibration_run", ["owner_id"], unique=False
    )
    op.create_index(
        "ix_calibration_run_previous_run_id",
        "calibration_run",
        ["previous_run_id"],
        unique=False,
    )
    op.create_table(
        "calibration_run_job",
        sa.Column("created", sa.DateTime(timezone=True), nullable=False),
        sa.Column("updated", sa.DateTime(timezone=True), nullable=False),
        sa.Column("run_id", sa.Uuid(), nullable=False),
        sa.Column("job_id", sa.Uuid(), nullable=False),
        sa.Column("status", sa.String(length=16), nullable=True),
        sa.Column("started_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("ended_at", sa.DateTime(timezone=True), nullable=True),
        sa.ForeignKeyConstraint(
            ["run_id"],
            ["calibration_run.id"],
            name="fk_calibration_run_job_run_id",
            ondelete="CASCADE",
        ),
        sa.PrimaryKeyConstraint("run_id", "job_id"),
    )
    op.create_index(
        "ix_calibration_run_job_job_id", "calibration_run_job", ["job_id"], unique=False
    )
    op.create_table(
        "calibration_run_label",
        sa.Column("run_id", sa.Uuid(), nullable=False),
        sa.Column("expectation_id", sa.Uuid(), nullable=False),
        sa.Column("owner_id", sa.Uuid(), nullable=False),
        sa.Column("session_id", sa.Uuid(), nullable=False),
        sa.Column("name", sa.String(length=255), nullable=False),
        sa.Column("score", sa.Double(), nullable=True),
        sa.Column("value", sa.Text(), nullable=True),
        sa.Column("passed", sa.Boolean(), nullable=True),
        sa.Column("tolerance", sa.Double(), nullable=True),
        sa.Column("note", sa.Text(), nullable=True),
        sa.Column("source", sa.String(length=16), nullable=False),
        sa.Column("split", sa.String(length=16), nullable=False),
        sa.Column("expectation_created", sa.DateTime(timezone=True), nullable=False),
        sa.Column("expectation_updated", sa.DateTime(timezone=True), nullable=False),
        sa.ForeignKeyConstraint(
            ["run_id"],
            ["calibration_run.id"],
            name="fk_calibration_run_label_run_id",
            ondelete="CASCADE",
        ),
        sa.ForeignKeyConstraint(
            ["session_id"],
            ["session.id"],
            name="fk_calibration_run_label_session_id",
            ondelete="CASCADE",
        ),
        sa.PrimaryKeyConstraint("run_id", "expectation_id"),
    )
    op.create_index(
        "ix_calibration_run_label_session_id",
        "calibration_run_label",
        ["session_id"],
        unique=False,
    )

    op.create_table(
        "calibration_root_cause",
        sa.Column("created", sa.DateTime(timezone=True), nullable=False),
        sa.Column("updated", sa.DateTime(timezone=True), nullable=False),
        sa.Column("id", sa.Uuid(), nullable=False),
        sa.Column("owner_id", sa.Uuid(), nullable=False),
        sa.Column("evaluator_id", sa.Uuid(), nullable=False),
        sa.Column("title", sa.String(length=200), nullable=False),
        sa.Column("description", sa.Text(), nullable=True),
        sa.Column("source", sa.String(length=16), nullable=False),
        sa.ForeignKeyConstraint(
            ["evaluator_id"],
            ["plugin.id"],
            name="fk_calibration_root_cause_evaluator_id",
            ondelete="CASCADE",
        ),
        sa.ForeignKeyConstraint(
            ["owner_id"], ["account.id"], name="fk_calibration_root_cause_owner_id"
        ),
        sa.PrimaryKeyConstraint("id"),
        sa.UniqueConstraint(
            "evaluator_id", "title", name="uq_calibration_root_cause_evaluator_id_title"
        ),
    )
    with op.batch_alter_table("calibration_root_cause", schema=None) as batch_op:
        batch_op.create_index(
            "ix_calibration_root_cause_evaluator_id_id",
            ["evaluator_id", "id"],
            unique=False,
        )
        batch_op.create_index(
            "ix_calibration_root_cause_owner_id", ["owner_id"], unique=False
        )

    op.create_table(
        "evaluator_version_change",
        sa.Column("created", sa.DateTime(timezone=True), nullable=False),
        sa.Column("updated", sa.DateTime(timezone=True), nullable=False),
        sa.Column("evaluator_version_id", sa.Uuid(), nullable=False),
        sa.Column("root_cause_id", sa.Uuid(), nullable=False),
        sa.Column("change", sa.String(length=500), nullable=False),
        sa.ForeignKeyConstraint(
            ["evaluator_version_id"],
            ["plugin_version.id"],
            name="fk_evaluator_version_change_evaluator_version_id",
            ondelete="CASCADE",
        ),
        sa.ForeignKeyConstraint(
            ["root_cause_id"],
            ["calibration_root_cause.id"],
            name="fk_evaluator_version_change_root_cause_id",
            ondelete="CASCADE",
        ),
        sa.PrimaryKeyConstraint("evaluator_version_id", "root_cause_id"),
    )
    with op.batch_alter_table("evaluator_version_change", schema=None) as batch_op:
        batch_op.create_index(
            "ix_evaluator_version_change_root_cause_id", ["root_cause_id"], unique=False
        )

    op.create_table(
        "calibration_root_cause_assignment",
        sa.Column("created", sa.DateTime(timezone=True), nullable=False),
        sa.Column("updated", sa.DateTime(timezone=True), nullable=False),
        sa.Column("run_id", sa.Uuid(), nullable=False),
        sa.Column("expectation_id", sa.Uuid(), nullable=False),
        sa.Column("root_cause_id", sa.Uuid(), nullable=False),
        sa.ForeignKeyConstraint(
            ["root_cause_id"],
            ["calibration_root_cause.id"],
            name="fk_calibration_root_cause_assignment_root_cause_id",
            ondelete="CASCADE",
        ),
        sa.ForeignKeyConstraint(
            ["run_id", "expectation_id"],
            ["calibration_run_label.run_id", "calibration_run_label.expectation_id"],
            name="fk_calibration_root_cause_assignment_run_id_expectation_id",
            ondelete="CASCADE",
        ),
        sa.PrimaryKeyConstraint("run_id", "expectation_id"),
    )
    with op.batch_alter_table(
        "calibration_root_cause_assignment", schema=None
    ) as batch_op:
        batch_op.create_index(
            "ix_calibration_root_cause_assignment_root_cause_id",
            ["root_cause_id"],
            unique=False,
        )

    op.create_table(
        "calibration_auto_run",
        sa.Column("created", sa.DateTime(timezone=True), nullable=False),
        sa.Column("updated", sa.DateTime(timezone=True), nullable=False),
        sa.Column("id", sa.Uuid(), nullable=False),
        sa.Column("owner_id", sa.Uuid(), nullable=False),
        sa.Column("evaluator_id", sa.Uuid(), nullable=False),
        sa.Column("start_version", sa.Integer(), nullable=False),
        sa.Column("status", sa.String(length=16), nullable=False),
        sa.Column("max_rounds", sa.Integer(), nullable=False),
        sa.Column("target_agreement", sa.Double(), nullable=True),
        sa.Column("connection_id", sa.Uuid(), nullable=True),
        sa.Column("best_version", sa.Integer(), nullable=False),
        sa.Column("stop_reason", sa.String(length=16), nullable=True),
        sa.Column("test_run_id", sa.Uuid(), nullable=True),
        sa.Column("test_error", sa.Text(), nullable=True),
        sa.ForeignKeyConstraint(
            ["connection_id"],
            ["connection.id"],
            name="fk_calibration_auto_run_connection_id",
            ondelete="SET NULL",
        ),
        sa.ForeignKeyConstraint(
            ["evaluator_id"],
            ["plugin.id"],
            name="fk_calibration_auto_run_evaluator_id",
            ondelete="CASCADE",
        ),
        sa.ForeignKeyConstraint(
            ["owner_id"], ["account.id"], name="fk_calibration_auto_run_owner_id"
        ),
        sa.ForeignKeyConstraint(
            ["test_run_id"],
            ["calibration_run.id"],
            name="fk_calibration_auto_run_test_run_id",
            ondelete="SET NULL",
        ),
        sa.PrimaryKeyConstraint("id"),
    )
    with op.batch_alter_table("calibration_auto_run", schema=None) as batch_op:
        batch_op.create_index(
            "ix_calibration_auto_run_connection_id", ["connection_id"], unique=False
        )
        batch_op.create_index(
            "ix_calibration_auto_run_evaluator_id_id",
            ["evaluator_id", "id"],
            unique=False,
        )
        batch_op.create_index(
            "ix_calibration_auto_run_owner_id", ["owner_id"], unique=False
        )
        batch_op.create_index(
            "ix_calibration_auto_run_test_run_id", ["test_run_id"], unique=False
        )
        batch_op.create_index(
            "uq_calibration_auto_run_evaluator_id",
            ["evaluator_id"],
            unique=True,
            postgresql_where=sa.text("status IN ('running', 'paused')"),
        )

    op.create_table(
        "calibration_auto_run_round",
        sa.Column("created", sa.DateTime(timezone=True), nullable=False),
        sa.Column("updated", sa.DateTime(timezone=True), nullable=False),
        sa.Column("auto_run_id", sa.Uuid(), nullable=False),
        sa.Column("round", sa.Integer(), nullable=False),
        sa.Column("version", sa.Integer(), nullable=False),
        sa.Column("evaluator_version_id", sa.Uuid(), nullable=False),
        sa.Column("train_run_id", sa.Uuid(), nullable=True),
        sa.Column("validation_run_id", sa.Uuid(), nullable=True),
        sa.Column("validation_matches", sa.Integer(), nullable=False),
        sa.Column("validation_labels", sa.Integer(), nullable=False),
        sa.Column("train_disagreements", sa.Integer(), nullable=False),
        sa.ForeignKeyConstraint(
            ["auto_run_id"],
            ["calibration_auto_run.id"],
            name="fk_calibration_auto_run_round_auto_run_id",
            ondelete="CASCADE",
        ),
        sa.ForeignKeyConstraint(
            ["evaluator_version_id"],
            ["plugin_version.id"],
            name="fk_calibration_auto_run_round_evaluator_version_id",
            ondelete="CASCADE",
        ),
        sa.ForeignKeyConstraint(
            ["train_run_id"],
            ["calibration_run.id"],
            name="fk_calibration_auto_run_round_train_run_id",
            ondelete="SET NULL",
        ),
        sa.ForeignKeyConstraint(
            ["validation_run_id"],
            ["calibration_run.id"],
            name="fk_calibration_auto_run_round_validation_run_id",
            ondelete="SET NULL",
        ),
        sa.PrimaryKeyConstraint("auto_run_id", "round"),
    )
    with op.batch_alter_table("calibration_auto_run_round", schema=None) as batch_op:
        batch_op.create_index(
            "ix_calibration_auto_run_round_evaluator_version_id",
            ["evaluator_version_id"],
            unique=False,
        )
        batch_op.create_index(
            "ix_calibration_auto_run_round_train_run_id", ["train_run_id"], unique=False
        )
        batch_op.create_index(
            "ix_calibration_auto_run_round_validation_run_id",
            ["validation_run_id"],
            unique=False,
        )

    op.create_table(
        "calibration_labeling_round",
        sa.Column("created", sa.DateTime(timezone=True), nullable=False),
        sa.Column("updated", sa.DateTime(timezone=True), nullable=False),
        sa.Column("id", sa.Uuid(), nullable=False),
        sa.Column("owner_id", sa.Uuid(), nullable=False),
        sa.Column("evaluator_id", sa.Uuid(), nullable=False),
        sa.Column("target", sa.Integer(), nullable=False),
        sa.Column("status", sa.String(length=16), nullable=False),
        sa.Column("stop_reason", sa.String(length=16), nullable=True),
        sa.Column("finished_at", sa.DateTime(timezone=True), nullable=True),
        sa.ForeignKeyConstraint(
            ["evaluator_id"],
            ["plugin.id"],
            name="fk_calibration_labeling_round_evaluator_id",
            ondelete="CASCADE",
        ),
        sa.ForeignKeyConstraint(
            ["owner_id"], ["account.id"], name="fk_calibration_labeling_round_owner_id"
        ),
        sa.PrimaryKeyConstraint("id"),
    )
    with op.batch_alter_table("calibration_labeling_round", schema=None) as batch_op:
        batch_op.create_index(
            "ix_calibration_labeling_round_evaluator_id_id",
            ["evaluator_id", "id"],
            unique=False,
        )
        batch_op.create_index(
            "ix_calibration_labeling_round_owner_id", ["owner_id"], unique=False
        )
        batch_op.create_index(
            "uq_calibration_labeling_round_evaluator_id",
            ["evaluator_id"],
            unique=True,
            postgresql_where=sa.text("status = 'running'"),
        )


def downgrade() -> None:
    """Downgrade database schema and/or data back to the previous revision."""
    with op.batch_alter_table("calibration_labeling_round", schema=None) as batch_op:
        batch_op.drop_index(
            "uq_calibration_labeling_round_evaluator_id",
            postgresql_where=sa.text("status = 'running'"),
        )
        batch_op.drop_index("ix_calibration_labeling_round_owner_id")
        batch_op.drop_index("ix_calibration_labeling_round_evaluator_id_id")

    op.drop_table("calibration_labeling_round")

    with op.batch_alter_table("calibration_auto_run_round", schema=None) as batch_op:
        batch_op.drop_index("ix_calibration_auto_run_round_validation_run_id")
        batch_op.drop_index("ix_calibration_auto_run_round_train_run_id")
        batch_op.drop_index("ix_calibration_auto_run_round_evaluator_version_id")

    op.drop_table("calibration_auto_run_round")
    with op.batch_alter_table("calibration_auto_run", schema=None) as batch_op:
        batch_op.drop_index(
            "uq_calibration_auto_run_evaluator_id",
            postgresql_where=sa.text("status IN ('running', 'paused')"),
        )
        batch_op.drop_index("ix_calibration_auto_run_test_run_id")
        batch_op.drop_index("ix_calibration_auto_run_owner_id")
        batch_op.drop_index("ix_calibration_auto_run_evaluator_id_id")
        batch_op.drop_index("ix_calibration_auto_run_connection_id")

    op.drop_table("calibration_auto_run")

    with op.batch_alter_table(
        "calibration_root_cause_assignment", schema=None
    ) as batch_op:
        batch_op.drop_index("ix_calibration_root_cause_assignment_root_cause_id")

    op.drop_table("calibration_root_cause_assignment")
    with op.batch_alter_table("evaluator_version_change", schema=None) as batch_op:
        batch_op.drop_index("ix_evaluator_version_change_root_cause_id")

    op.drop_table("evaluator_version_change")
    with op.batch_alter_table("calibration_root_cause", schema=None) as batch_op:
        batch_op.drop_index("ix_calibration_root_cause_owner_id")
        batch_op.drop_index("ix_calibration_root_cause_evaluator_id_id")

    op.drop_table("calibration_root_cause")

    op.drop_index(
        "ix_calibration_run_label_session_id", table_name="calibration_run_label"
    )
    op.drop_table("calibration_run_label")
    op.drop_index("ix_calibration_run_job_job_id", table_name="calibration_run_job")
    op.drop_table("calibration_run_job")
    op.drop_index("ix_calibration_run_previous_run_id", table_name="calibration_run")
    op.drop_index("ix_calibration_run_owner_id", table_name="calibration_run")
    op.drop_index(
        "ix_calibration_run_evaluator_version_id_split_id", table_name="calibration_run"
    )
    op.drop_index("ix_calibration_run_evaluator_id_id", table_name="calibration_run")
    op.drop_table("calibration_run")

    op.execute(f"DROP TRIGGER IF EXISTS {_CURRENT_VERSION_TRIGGER} ON plugin_version")
    op.execute(f"DROP FUNCTION IF EXISTS {_CURRENT_VERSION_FUNCTION}()")
    with op.batch_alter_table("plugin_version", schema=None) as batch_op:
        batch_op.drop_constraint("ck_plugin_version_state", type_="check")
        batch_op.drop_column("decision_note")
        batch_op.drop_column("change_request")
        batch_op.drop_column("state")
    with op.batch_alter_table("plugin", schema=None) as batch_op:
        batch_op.drop_column("current_version")
    with op.batch_alter_table("plugin_version", schema=None) as batch_op:
        batch_op.drop_column("calibrated_from")
        batch_op.drop_column("description")
    with op.batch_alter_table("evaluator_expectation", schema=None) as batch_op:
        batch_op.drop_index("ix_evaluator_expectation_session_id")
        batch_op.drop_index("ix_evaluator_expectation_owner_id")
    op.drop_table("evaluator_expectation")
    op.execute(f"DROP TRIGGER IF EXISTS {_DEFAULT_SPEC_TRIGGER} ON plugin_version")
    op.execute(f"DROP FUNCTION IF EXISTS {_DEFAULT_SPEC_FUNCTION}()")
    with op.batch_alter_table("plugin_version", schema=None) as batch_op:
        batch_op.drop_constraint(_SPEC_CHECK, type_="check")
        batch_op.drop_column("spec_origin")
        batch_op.drop_column("spec")
