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
"""Cohorts resource."""

import uuid
from collections.abc import AsyncIterator
from typing import TYPE_CHECKING

from kitaru.api_models.v1.base import Page
from kitaru.api_models.v1.cohort import (
    CohortCreateRequest,
    CohortListParams,
    CohortResponse,
    CohortUpdateRequest,
)
from kitaru.api_models.v1.cohort_version import (
    CohortVersionCreateRequest,
    CohortVersionListParams,
    CohortVersionResponse,
)
from kitaru.client.references import (
    resolve_named_resource,
    resolve_versioned_reference,
)
from kitaru.client.resources.pagination import iterate_pages

if TYPE_CHECKING:
    from kitaru.client.api_client import KitaruAPIClient


class CohortsResource:
    """Cohort API methods."""

    def __init__(self, client: "KitaruAPIClient") -> None:
        """Initialize the resource.

        Args:
            client: API client used to send requests.
        """
        self._client = client

    async def create(
        self, request: CohortCreateRequest, idempotency_key: str | None = None
    ) -> CohortResponse:
        """Create a cohort.

        Args:
            request: Cohort create request.
            idempotency_key: Idempotency key overriding the transport's
                random default.

        Raises:
            APIError: The request failed, including 404 when the agent does
                not exist, 409 for a duplicate name, and 422 for an invalid
                or mismatched member list.

        Returns:
            Created cohort.
        """
        response = await self._client.request(
            "POST",
            "/api/v1/cohorts",
            json=request.model_dump(mode="json", exclude_unset=True),
            idempotency_key=idempotency_key,
        )
        return CohortResponse.model_validate(response.json())

    async def get(
        self, cohort_id: uuid.UUID, *, max_bytes: int | None = None
    ) -> CohortResponse:
        """Get a cohort by id.

        Args:
            cohort_id: Id of the cohort.
            max_bytes: Maximum response bytes to read.

        Raises:
            APIError: The request failed, including 404 for a missing
                cohort.

        Returns:
            Stored cohort.
        """
        response = await self._client.request(
            "GET",
            f"/api/v1/cohorts/{cohort_id}",
            max_response_bytes=max_bytes,
        )
        return CohortResponse.model_validate(response.json())

    async def resolve(self, reference: uuid.UUID | str) -> CohortResponse:
        """Resolve a cohort by id or exact name.

        Args:
            reference: Cohort UUID or exact name.

        Raises:
            ValueError: The string reference is blank.
            NotFoundError: No cohort matches the UUID or exact name.
            AmbiguousReferenceError: More than one cohort has the exact name.
            APIError: The request failed.

        Returns:
            Stored cohort.
        """
        return await resolve_named_resource(
            self,
            reference,
            label="Cohort",
            params_type=CohortListParams,
        )

    async def list(
        self,
        params: CohortListParams | None = None,
    ) -> Page[CohortResponse]:
        """List cohorts.

        Args:
            params: Cohort list params.

        Raises:
            APIError: The request failed.

        Returns:
            Page of cohorts.
        """
        params = params or CohortListParams()
        response = await self._client.request(
            "GET",
            "/api/v1/cohorts",
            params=params.model_dump(mode="json", exclude_unset=True),
        )
        return Page[CohortResponse].model_validate(response.json())

    async def iter(
        self,
        params: CohortListParams | None = None,
    ) -> AsyncIterator[CohortResponse]:
        """Iterate over all cohorts.

        Args:
            params: Cohort list params.

        Raises:
            APIError: The request failed.

        Returns:
            Async iterator over every cohort.
        """
        async for item in iterate_pages(params or CohortListParams(), self.list):
            yield item

    async def update(
        self, cohort_id: uuid.UUID, request: CohortUpdateRequest
    ) -> CohortResponse:
        """Update a cohort's name and description.

        Args:
            cohort_id: Id of the cohort.
            request: Cohort update request, unset fields stay unchanged.

        Raises:
            APIError: The request failed, including 404 for a missing
                cohort.

        Returns:
            Updated cohort.
        """
        response = await self._client.request(
            "PATCH",
            f"/api/v1/cohorts/{cohort_id}",
            json=request.model_dump(mode="json", exclude_unset=True),
        )
        return CohortResponse.model_validate(response.json())

    async def delete(self, cohort_id: uuid.UUID) -> None:
        """Delete a cohort.

        Args:
            cohort_id: Id of the cohort.

        Raises:
            APIError: The request failed, including 404 for a missing
                cohort and 409 when an experiment run references one of
                its versions.
        """
        await self._client.request("DELETE", f"/api/v1/cohorts/{cohort_id}")

    async def create_version(
        self,
        cohort_id: uuid.UUID,
        request: CohortVersionCreateRequest,
        idempotency_key: str | None = None,
    ) -> CohortVersionResponse:
        """Create a new version of a cohort.

        Args:
            cohort_id: Id of the cohort.
            request: Cohort version create request.
            idempotency_key: Idempotency key overriding the transport's
                random default.

        Raises:
            APIError: The request failed, including 404 for a missing
                cohort or baseline version and 422 for an invalid or
                mismatched member list.

        Returns:
            Created cohort version.
        """
        response = await self._client.request(
            "POST",
            f"/api/v1/cohorts/{cohort_id}/versions",
            json=request.model_dump(mode="json", exclude_unset=True),
            idempotency_key=idempotency_key,
        )
        return CohortVersionResponse.model_validate(response.json())

    async def list_versions(
        self, cohort_id: uuid.UUID, params: CohortVersionListParams | None = None
    ) -> Page[CohortVersionResponse]:
        """List the versions of a cohort.

        Args:
            cohort_id: Id of the cohort.
            params: Cohort version list params.

        Raises:
            APIError: The request failed.

        Returns:
            Page of cohort versions.
        """
        params = params or CohortVersionListParams()
        response = await self._client.request(
            "GET",
            f"/api/v1/cohorts/{cohort_id}/versions",
            params=params.model_dump(mode="json", exclude_unset=True),
        )
        return Page[CohortVersionResponse].model_validate(response.json())

    async def iter_versions(
        self, cohort_id: uuid.UUID, params: CohortVersionListParams | None = None
    ) -> AsyncIterator[CohortVersionResponse]:
        """Iterate over every version of a cohort.

        Args:
            cohort_id: Id of the cohort.
            params: Cohort version list params.

        Raises:
            APIError: The request failed.

        Returns:
            Async iterator over every version of the cohort.
        """
        async for item in iterate_pages(
            params or CohortVersionListParams(),
            lambda page_params: self.list_versions(cohort_id, page_params),
        ):
            yield item

    async def resolve_version(
        self, reference: uuid.UUID | str
    ) -> CohortVersionResponse:
        """Resolve a cohort version by version UUID or ``PARENT@VERSION``.

        Args:
            reference: Cohort version UUID, ``PARENT@N``, or ``PARENT@latest``,
                where ``PARENT`` is a cohort UUID or exact name.

        Raises:
            ValueError: The reference is blank or malformed.
            NotFoundError: The cohort or version was not found.
            AmbiguousReferenceError: Multiple cohorts or versions match.
            APIError: The request failed.

        Returns:
            Stored cohort version.
        """
        return await resolve_versioned_reference(
            reference,
            label="Cohort",
            get_version=self._client.cohort_versions.get,
            resolve_parent=self.resolve,
            iter_versions=lambda cohort_id: self.iter_versions(
                cohort_id, CohortVersionListParams(size=1000)
            ),
        )
