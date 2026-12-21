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
"""Calibration runs: one row per calibrate call, its jobs, and its label snapshot.

Revision ID: 035_calibration_run
Revises: 034_evaluator_version_state
Create Date: 2026-12-21

"""

import sqlalchemy as sa
from alembic import op

# revision identifiers, used by Alembic.
revision = "035_calibration_run"
down_revision = "034_evaluator_version_state"
branch_labels = None
depends_on = None


def upgrade() -> None:
    """Upgrade database schema and/or data, creating a new revision."""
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


def downgrade() -> None:
    """Downgrade database schema and/or data back to the previous revision."""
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
