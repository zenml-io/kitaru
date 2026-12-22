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
"""Evaluator version state: lifecycle state on versions, current version on plugins.

Revision ID: 034_evaluator_version_state
Revises: 033_evaluator_calibration
Create Date: 2026-12-21

"""

import sqlalchemy as sa
from alembic import op

# revision identifiers, used by Alembic.
revision = "034_evaluator_version_state"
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


def downgrade() -> None:
    """Downgrade database schema and/or data back to the previous revision."""
    op.execute(f"DROP TRIGGER IF EXISTS {_CURRENT_VERSION_TRIGGER} ON plugin_version")
    op.execute(f"DROP FUNCTION IF EXISTS {_CURRENT_VERSION_FUNCTION}()")
    with op.batch_alter_table("plugin_version", schema=None) as batch_op:
        batch_op.drop_constraint("ck_plugin_version_state", type_="check")
        batch_op.drop_column("change_request")
        batch_op.drop_column("state")
    with op.batch_alter_table("plugin", schema=None) as batch_op:
        batch_op.drop_column("current_version")
