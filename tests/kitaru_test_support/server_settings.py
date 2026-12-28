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
"""In-memory fake for the server settings."""

import uuid
from datetime import datetime

from kitaru.server.application.models.workspace_identity import WorkspaceIdentity


class FakeServerSettingsRepository:
    """In-memory server settings repository."""

    def __init__(self) -> None:
        """Create an empty server settings repository."""
        self.server_id: uuid.UUID | None = None
        self.last_user_activity: datetime | None = None
        self.workspace_identity: WorkspaceIdentity | None = None

    async def ensure_server_id(self, server_id: uuid.UUID) -> uuid.UUID:
        """Persist the server id when none is stored yet.

        Args:
            server_id: Server id stored when none is stored.

        Returns:
            Stored server id.
        """
        if self.server_id is None:
            self.server_id = server_id
        return self.server_id

    async def get_last_user_activity(self) -> datetime | None:
        """Load the time of the last recorded user activity.

        Returns:
            Stored timestamp, or ``None`` when none was recorded yet.
        """
        return self.last_user_activity

    async def record_user_activity(self, at: datetime) -> None:
        """Store a user activity time unless a later one is already stored.

        Args:
            at: Time of the activity.
        """
        if self.last_user_activity is None or self.last_user_activity < at:
            self.last_user_activity = at

    async def get_workspace_identity(self) -> WorkspaceIdentity | None:
        """Load the stored control plane workspace of this server.

        Returns:
            Stored workspace identity, or ``None`` when none was stored yet.
        """
        return self.workspace_identity

    async def update_workspace_identity(self, identity: WorkspaceIdentity) -> None:
        """Store the control plane workspace of this server.

        Args:
            identity: Workspace identity to store.
        """
        self.workspace_identity = identity
