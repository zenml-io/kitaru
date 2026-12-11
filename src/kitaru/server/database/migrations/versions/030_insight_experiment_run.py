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
"""Link insights to optional experiment runs.

Revision ID: 030_insight_experiment_run
Revises: 029_structured_insight_reports
Create Date: 2026-12-08

"""

import sqlalchemy as sa
from alembic import op

# revision identifiers, used by Alembic.
revision = "030_insight_experiment_run"
down_revision = "029_structured_insight_reports"
branch_labels = None
depends_on = None


def upgrade() -> None:
    """Upgrade database schema and/or data, creating a new revision."""
    with op.batch_alter_table("insight", schema=None) as batch_op:
        batch_op.add_column(sa.Column("experiment_run_id", sa.Uuid(), nullable=True))
        batch_op.create_index(
            "ix_insight_experiment_run_id", ["experiment_run_id"], unique=False
        )
        batch_op.create_foreign_key(
            "fk_insight_experiment_run_id",
            "experiment_run",
            ["experiment_run_id"],
            ["id"],
            ondelete="CASCADE",
        )


def downgrade() -> None:
    """Downgrade database schema and/or data back to the previous revision."""
    with op.batch_alter_table("insight", schema=None) as batch_op:
        batch_op.drop_constraint("fk_insight_experiment_run_id", type_="foreignkey")
        batch_op.drop_index("ix_insight_experiment_run_id")
        batch_op.drop_column("experiment_run_id")
