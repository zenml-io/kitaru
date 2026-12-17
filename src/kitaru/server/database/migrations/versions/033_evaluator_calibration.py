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
"""Evaluator calibration: expectations and calibration columns on versions.

Revision ID: 033_evaluator_calibration
Revises: 032_evaluator_spec
Create Date: 2026-12-01

"""

import sqlalchemy as sa
from alembic import op

# revision identifiers, used by Alembic.
revision = "033_evaluator_calibration"
down_revision = "032_evaluator_spec"
branch_labels = None
depends_on = None


def upgrade() -> None:
    """Upgrade database schema and/or data, creating a new revision."""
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


def downgrade() -> None:
    """Downgrade database schema and/or data back to the previous revision."""
    with op.batch_alter_table("plugin_version", schema=None) as batch_op:
        batch_op.drop_column("calibrated_from")
        batch_op.drop_column("description")
    with op.batch_alter_table("evaluator_expectation", schema=None) as batch_op:
        batch_op.drop_index("ix_evaluator_expectation_session_id")
        batch_op.drop_index("ix_evaluator_expectation_owner_id")
    op.drop_table("evaluator_expectation")
