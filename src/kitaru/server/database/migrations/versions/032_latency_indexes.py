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
"""Index replay and investigation links and recent sessions per agent.

Revision ID: 032_latency_indexes
Revises: 031_server_workspace_identity
Create Date: 2026-12-31

"""

import sqlalchemy as sa
from alembic import op

# revision identifiers, used by Alembic.
revision = "032_latency_indexes"
down_revision = "031_server_workspace_identity"
branch_labels = None
depends_on = None


def upgrade() -> None:
    """Upgrade database schema and/or data, creating a new revision."""
    with op.batch_alter_table("annotation", schema=None) as batch_op:
        batch_op.create_index(
            "ix_annotation_investigation_session_id",
            ["investigation_session_id"],
            unique=False,
            postgresql_where=sa.text("investigation_session_id IS NOT NULL"),
        )

    with op.batch_alter_table("replay", schema=None) as batch_op:
        batch_op.create_index(
            "ix_replay_replay_config_id", ["replay_config_id"], unique=False
        )

    with op.batch_alter_table("replay_evaluation", schema=None) as batch_op:
        batch_op.create_index(
            "ix_replay_evaluation_evaluation_id", ["evaluation_id"], unique=False
        )

    with op.batch_alter_table("session", schema=None) as batch_op:
        batch_op.create_index(
            "ix_session_agent_id_started_at_id",
            [
                "agent_id",
                sa.literal_column("started_at DESC NULLS LAST"),
                sa.literal_column("id DESC"),
            ],
            unique=False,
        )


def downgrade() -> None:
    """Downgrade database schema and/or data back to the previous revision."""
    with op.batch_alter_table("session", schema=None) as batch_op:
        batch_op.drop_index("ix_session_agent_id_started_at_id")

    with op.batch_alter_table("replay_evaluation", schema=None) as batch_op:
        batch_op.drop_index("ix_replay_evaluation_evaluation_id")

    with op.batch_alter_table("replay", schema=None) as batch_op:
        batch_op.drop_index("ix_replay_replay_config_id")

    with op.batch_alter_table("annotation", schema=None) as batch_op:
        batch_op.drop_index(
            "ix_annotation_investigation_session_id",
            postgresql_where=sa.text("investigation_session_id IS NOT NULL"),
        )
