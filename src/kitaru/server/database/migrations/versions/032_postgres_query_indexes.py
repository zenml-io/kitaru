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
"""Consolidate Postgres sort, foreign-key, and cancel-sweep indexes.

Revision ID: 032_postgres_query_indexes
Revises: 031_server_workspace_identity
Create Date: 2026-12-30

"""

import sqlalchemy as sa
from alembic import op

# revision identifiers, used by Alembic.
revision = "032_postgres_query_indexes"
down_revision = "031_server_workspace_identity"
branch_labels = None
depends_on = None

_NARROW_CANCEL_REQUESTED_PREDICATE = (
    "cancel_requested_at IS NOT NULL "
    "AND status NOT IN ('completed', 'failed', 'canceled')"
)
_LEGACY_CANCEL_REQUESTED_PREDICATE = "cancel_requested_at IS NOT NULL"


def upgrade() -> None:
    """Upgrade database schema and/or data, creating a new revision."""
    with op.batch_alter_table("session", schema=None) as batch_op:
        batch_op.drop_index("ix_session_started_at_id")
        batch_op.create_index(
            "ix_session_started_at_id",
            [sa.desc("started_at").nulls_last(), sa.desc("id")],
            unique=False,
        )
        batch_op.create_index(
            "ix_session_agent_id_started_at_id",
            ["agent_id", sa.desc("started_at").nulls_last(), sa.desc("id")],
            unique=False,
        )
        batch_op.create_index(
            "ix_session_inputs_blob_id",
            ["inputs_blob_id"],
            unique=False,
            postgresql_where=sa.text("inputs_blob_id IS NOT NULL"),
        )
        batch_op.create_index(
            "ix_session_outputs_blob_id",
            ["outputs_blob_id"],
            unique=False,
            postgresql_where=sa.text("outputs_blob_id IS NOT NULL"),
        )

    with op.batch_alter_table("session_node", schema=None) as batch_op:
        batch_op.create_index(
            "ix_session_node_inputs_blob_id",
            ["inputs_blob_id"],
            unique=False,
            postgresql_where=sa.text("inputs_blob_id IS NOT NULL"),
        )
        batch_op.create_index(
            "ix_session_node_outputs_blob_id",
            ["outputs_blob_id"],
            unique=False,
            postgresql_where=sa.text("outputs_blob_id IS NOT NULL"),
        )
        batch_op.create_index(
            "ix_session_node_attributes_blob_id",
            ["attributes_blob_id"],
            unique=False,
            postgresql_where=sa.text("attributes_blob_id IS NOT NULL"),
        )

    with op.batch_alter_table("annotation", schema=None) as batch_op:
        batch_op.create_index(
            "ix_annotation_investigation_session_id",
            ["investigation_session_id"],
            unique=False,
            postgresql_where=sa.text("investigation_session_id IS NOT NULL"),
        )

    with op.batch_alter_table("task", schema=None) as batch_op:
        batch_op.create_index(
            "ix_task_worker_id",
            ["worker_id"],
            unique=False,
            postgresql_where=sa.text("worker_id IS NOT NULL"),
        )

    with op.batch_alter_table("import", schema=None) as batch_op:
        batch_op.create_index(
            "ix_import_payload_blob_id",
            ["payload_blob_id"],
            unique=False,
            postgresql_where=sa.text("payload_blob_id IS NOT NULL"),
        )

    with op.batch_alter_table("plugin_version", schema=None) as batch_op:
        batch_op.create_index(
            "ix_plugin_version_blob_id",
            ["blob_id"],
            unique=False,
            postgresql_where=sa.text("blob_id IS NOT NULL"),
        )

    with op.batch_alter_table("replay", schema=None) as batch_op:
        batch_op.create_index(
            "ix_replay_replay_config_id",
            ["replay_config_id"],
            unique=False,
        )

    with op.batch_alter_table("replay_evaluation", schema=None) as batch_op:
        batch_op.create_index(
            "ix_replay_evaluation_evaluation_id",
            ["evaluation_id"],
            unique=False,
        )

    with op.batch_alter_table("job", schema=None) as batch_op:
        batch_op.drop_index("ix_job_cancel_requested_at")
        batch_op.create_index(
            "ix_job_cancel_requested_at",
            ["cancel_requested_at"],
            unique=False,
            postgresql_where=sa.text(_NARROW_CANCEL_REQUESTED_PREDICATE),
        )


def downgrade() -> None:
    """Downgrade database schema and/or data back to the previous revision."""
    with op.batch_alter_table("job", schema=None) as batch_op:
        batch_op.drop_index("ix_job_cancel_requested_at")
        batch_op.create_index(
            "ix_job_cancel_requested_at",
            ["cancel_requested_at"],
            unique=False,
            postgresql_where=sa.text(_LEGACY_CANCEL_REQUESTED_PREDICATE),
        )

    with op.batch_alter_table("replay_evaluation", schema=None) as batch_op:
        batch_op.drop_index("ix_replay_evaluation_evaluation_id")

    with op.batch_alter_table("replay", schema=None) as batch_op:
        batch_op.drop_index("ix_replay_replay_config_id")

    with op.batch_alter_table("plugin_version", schema=None) as batch_op:
        batch_op.drop_index("ix_plugin_version_blob_id")

    with op.batch_alter_table("import", schema=None) as batch_op:
        batch_op.drop_index("ix_import_payload_blob_id")

    with op.batch_alter_table("task", schema=None) as batch_op:
        batch_op.drop_index("ix_task_worker_id")

    with op.batch_alter_table("annotation", schema=None) as batch_op:
        batch_op.drop_index("ix_annotation_investigation_session_id")

    with op.batch_alter_table("session_node", schema=None) as batch_op:
        batch_op.drop_index("ix_session_node_attributes_blob_id")
        batch_op.drop_index("ix_session_node_outputs_blob_id")
        batch_op.drop_index("ix_session_node_inputs_blob_id")

    with op.batch_alter_table("session", schema=None) as batch_op:
        batch_op.drop_index("ix_session_outputs_blob_id")
        batch_op.drop_index("ix_session_inputs_blob_id")
        batch_op.drop_index("ix_session_agent_id_started_at_id")
        batch_op.drop_index("ix_session_started_at_id")
        batch_op.create_index(
            "ix_session_started_at_id",
            ["started_at", "id"],
            unique=False,
        )
