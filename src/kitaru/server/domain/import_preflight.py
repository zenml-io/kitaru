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
"""Import preflight errors.

A preflight is an import preflight task and the job holding it; the entity
is `ImportPreflightTask` in the task module.
"""

import uuid

from kitaru.server.domain.base import NotFoundError

UNCLAIMED_PREFLIGHT_ERROR = (
    "No worker picked up the check. Start a worker or import without the estimate."
)


class ImportPreflightNotFound(NotFoundError):
    """Raised when an import preflight lookup does not resolve."""

    def __init__(self, preflight_id: uuid.UUID) -> None:
        """Initialize the error.

        Args:
            preflight_id: Id of the missing import preflight.
        """
        super().__init__(f"Import preflight {preflight_id} was not found")
