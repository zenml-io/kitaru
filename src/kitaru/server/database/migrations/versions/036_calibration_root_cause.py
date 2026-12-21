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
"""Calibration root causes, their run assignments, and version change lines.

Revision ID: 036_calibration_root_cause
Revises: 035_calibration_run
Create Date: 2026-12-21

"""

import sqlalchemy as sa
from alembic import op

# revision identifiers, used by Alembic.
revision = "036_calibration_root_cause"
down_revision = "035_calibration_run"
branch_labels = None
depends_on = None


def upgrade() -> None:
    """Upgrade database schema and/or data, creating a new revision."""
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


def downgrade() -> None:
    """Downgrade database schema and/or data back to the previous revision."""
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
