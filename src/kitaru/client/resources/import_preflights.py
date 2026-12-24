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
"""Provider import preflight requests."""

import uuid
from typing import TYPE_CHECKING

from kitaru.api_models.v1.import_preflight import (
    ImportPreflightCreateRequest,
    ImportPreflightResponse,
)

if TYPE_CHECKING:
    from kitaru.client.api_client import KitaruAPIClient


class ImportPreflightsResource:
    """Check provider access and estimate import volume."""

    def __init__(self, client: "KitaruAPIClient") -> None:
        """Initialize with the API client."""
        self._client = client

    async def create(
        self, request: ImportPreflightCreateRequest, idempotency_key: str | None = None
    ) -> ImportPreflightResponse:
        """Queue a read-only provider sample.

        Args:
            request: Importer, selection and sample budget.
            idempotency_key: Optional key for retries.

        Raises:
            APIError: Request failed, including 404 for a missing importer.

        Returns:
            Queued preflight.
        """
        response = await self._client.request(
            "POST",
            "/api/v1/import-preflights",
            json=request.model_dump(mode="json", exclude_unset=True),
            idempotency_key=idempotency_key,
        )
        return ImportPreflightResponse.model_validate(response.json())

    async def get(self, preflight_id: uuid.UUID) -> ImportPreflightResponse:
        """Read preflight status and results.

        Args:
            preflight_id: Preflight identifier.

        Raises:
            APIError: Request failed, including 404 for a missing preflight.

        Returns:
            Current preflight.
        """
        response = await self._client.request(
            "GET", f"/api/v1/import-preflights/{preflight_id}"
        )
        return ImportPreflightResponse.model_validate(response.json())
