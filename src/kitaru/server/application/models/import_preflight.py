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
"""Import preflight command models."""

import uuid
from typing import Any

from pydantic import Field

from kitaru.api_models.v1.import_preflight import ImportPreflightBudget
from kitaru.base import FrozenModel


class ImportPreflightCreate(FrozenModel):
    """Import preflight create command."""

    importer: str
    version: int | None = None
    agent_id: uuid.UUID | None = None
    connection_id: uuid.UUID | None = None
    query: dict[str, Any]
    params: dict[str, Any] = Field(default_factory=dict)
    budget: ImportPreflightBudget = Field(default_factory=ImportPreflightBudget)
    windows: list[int] = Field(default_factory=list)
