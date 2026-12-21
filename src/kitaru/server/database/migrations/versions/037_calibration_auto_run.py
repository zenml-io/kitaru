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
"""Calibration auto runs and the version each of their rounds tested.

Revision ID: 037_calibration_auto_run
Revises: 036_calibration_root_cause
Create Date: 2026-12-21

"""

import sqlalchemy as sa
from alembic import op

# revision identifiers, used by Alembic.
revision = "037_calibration_auto_run"
down_revision = "036_calibration_root_cause"
branch_labels = None
depends_on = None


def upgrade() -> None:
    """Upgrade database schema and/or data, creating a new revision."""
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


def downgrade() -> None:
    """Downgrade database schema and/or data back to the previous revision."""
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
