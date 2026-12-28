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
"""Evaluator version states, calibration runs, root causes, auto runs, and rounds.

Revision ID: 034_calibration_workflow
Revises: 033_evaluator_calibration
Create Date: 2026-12-25

"""

import sqlalchemy as sa
from alembic import op

# revision identifiers, used by Alembic.
revision = "034_calibration_workflow"
down_revision = "033_evaluator_calibration"
branch_labels = None
depends_on = None

_CURRENT_VERSION_FUNCTION = "plugin_version_advance_current_version"
_CURRENT_VERSION_TRIGGER = "plugin_version_advance_current_version"


def upgrade() -> None:
    """Upgrade database schema and/or data, creating a new revision."""
    # The server defaults backfill every existing row: each registered version
    # is accepted. They stay so servers from before this revision can still
    # insert rows during a rolling upgrade.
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
    # the trigger and function once no pre-034 server can run.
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
