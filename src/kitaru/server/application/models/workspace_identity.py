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
"""Workspace identity model."""

import uuid

from pydantic import Field

from kitaru.api_models.v1.base import PlainStr
from kitaru.server.base import FrozenModel
from kitaru.server.domain.names import MAX_NAME_LENGTH


class WorkspaceIdentity(FrozenModel):
    """The control plane workspace a server serves, as analytics name it."""

    organization_id: uuid.UUID
    organization_name: PlainStr = Field(min_length=1, max_length=MAX_NAME_LENGTH)
    workspace_name: PlainStr = Field(min_length=1, max_length=MAX_NAME_LENGTH)
