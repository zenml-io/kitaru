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
"""Calibration labeling rounds an agent proposes expected results in.

Revision ID: 038_calibration_labeling_round
Revises: 037_calibration_auto_run
Create Date: 2026-12-22

"""

import sqlalchemy as sa
from alembic import op

# revision identifiers, used by Alembic.
revision = "038_calibration_labeling_round"
down_revision = "037_calibration_auto_run"
branch_labels = None
depends_on = None


def upgrade() -> None:
    """Upgrade database schema and/or data, creating a new revision."""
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
