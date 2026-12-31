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
"""Calibration root cause and evaluator version change resource."""

import uuid
from collections.abc import AsyncIterator
from typing import TYPE_CHECKING

from kitaru.api_models.v1.base import Page
from kitaru.api_models.v1.calibration_root_cause import (
    CalibrationRootCauseAssignmentsResponse,
    CalibrationRootCauseAssignRequest,
    CalibrationRootCauseCreateRequest,
    CalibrationRootCauseListParams,
    CalibrationRootCauseResponse,
    CalibrationRootCauseUpdateRequest,
    EvaluatorVersionChangesResponse,
    EvaluatorVersionChangesUpdateRequest,
)
from kitaru.client.resources.pagination import iterate_pages

if TYPE_CHECKING:
    from kitaru.client.api_client import KitaruAPIClient


class RootCausesResource:
    """Root causes of an evaluator's disagreements and versions' change lines."""

    def __init__(self, client: "KitaruAPIClient") -> None:
        """Initialize the resource.

        Args:
            client: Parent API client.
        """
        self._client = client

    async def create(
        self,
        evaluator_id: uuid.UUID,
        request: CalibrationRootCauseCreateRequest,
        idempotency_key: str | None = None,
    ) -> CalibrationRootCauseResponse:
        """Create a root cause of an evaluator.

        Args:
            evaluator_id: Id of the evaluator.
            request: Root cause create request.
            idempotency_key: Idempotency key overriding the transport's
                random default.

        Raises:
            APIError: The request failed, including 409 for a title the
                evaluator already has.

        Returns:
            Created root cause.
        """
        response = await self._client.request(
            "POST",
            f"/api/v1/evaluators/{evaluator_id}/root-causes",
            json=request.model_dump(mode="json", exclude_unset=True),
            idempotency_key=idempotency_key,
        )
        return CalibrationRootCauseResponse.model_validate(response.json())

    async def list(
        self,
        evaluator_id: uuid.UUID,
        params: CalibrationRootCauseListParams | None = None,
    ) -> Page[CalibrationRootCauseResponse]:
        """List the root causes of an evaluator.

        Args:
            evaluator_id: Id of the evaluator.
            params: Root cause list params.

        Raises:
            APIError: The request failed, including 404 for a missing
                evaluator.

        Returns:
            Page of root causes.
        """
        params = params or CalibrationRootCauseListParams()
        response = await self._client.request(
            "GET",
            f"/api/v1/evaluators/{evaluator_id}/root-causes",
            params=params.model_dump(mode="json", exclude_unset=True),
        )
        return Page[CalibrationRootCauseResponse].model_validate(response.json())

    async def iter(
        self,
        evaluator_id: uuid.UUID,
        params: CalibrationRootCauseListParams | None = None,
    ) -> AsyncIterator[CalibrationRootCauseResponse]:
        """Iterate over all root causes of an evaluator.

        Args:
            evaluator_id: Id of the evaluator.
            params: Root cause list params.

        Raises:
            APIError: The request failed.

        Returns:
            Async iterator over every root cause.
        """
        async for item in iterate_pages(
            params or CalibrationRootCauseListParams(),
            lambda page_params: self.list(evaluator_id, page_params),
        ):
            yield item

    async def get(
        self, evaluator_id: uuid.UUID, root_cause_id: uuid.UUID
    ) -> CalibrationRootCauseResponse:
        """Get a root cause of an evaluator.

        Args:
            evaluator_id: Id of the evaluator.
            root_cause_id: Id of the root cause.

        Raises:
            APIError: The request failed, including 404 for a missing root
                cause.

        Returns:
            Root cause.
        """
        response = await self._client.request(
            "GET", f"/api/v1/evaluators/{evaluator_id}/root-causes/{root_cause_id}"
        )
        return CalibrationRootCauseResponse.model_validate(response.json())

    async def update(
        self,
        evaluator_id: uuid.UUID,
        root_cause_id: uuid.UUID,
        request: CalibrationRootCauseUpdateRequest,
    ) -> CalibrationRootCauseResponse:
        """Rename a root cause or change its description.

        Args:
            evaluator_id: Id of the evaluator.
            root_cause_id: Id of the root cause.
            request: Root cause update request.

        Raises:
            APIError: The request failed, including 409 for a title another
                root cause has.

        Returns:
            Updated root cause.
        """
        response = await self._client.request(
            "PATCH",
            f"/api/v1/evaluators/{evaluator_id}/root-causes/{root_cause_id}",
            json=request.model_dump(mode="json", exclude_unset=True),
        )
        return CalibrationRootCauseResponse.model_validate(response.json())

    async def delete(self, evaluator_id: uuid.UUID, root_cause_id: uuid.UUID) -> None:
        """Delete a root cause with its assignments and draft change lines.

        Args:
            evaluator_id: Id of the evaluator.
            root_cause_id: Id of the root cause.

        Raises:
            APIError: The request failed, including 409 when a version that
                has run names it in a change line.
        """
        await self._client.request(
            "DELETE", f"/api/v1/evaluators/{evaluator_id}/root-causes/{root_cause_id}"
        )

    async def list_run_assignments(
        self, evaluator_id: uuid.UUID, run_id: uuid.UUID
    ) -> CalibrationRootCauseAssignmentsResponse:
        """List the root causes a calibration run's disagreements are assigned to.

        Args:
            evaluator_id: Id of the evaluator.
            run_id: Id of the calibration run.

        Raises:
            APIError: The request failed, including 404 for a missing run.

        Returns:
            Assignments of the run with the root causes they name.
        """
        response = await self._client.request(
            "GET",
            f"/api/v1/evaluators/{evaluator_id}/calibration-runs/{run_id}/root-causes",
        )
        return CalibrationRootCauseAssignmentsResponse.model_validate(response.json())

    async def assign(
        self,
        evaluator_id: uuid.UUID,
        run_id: uuid.UUID,
        request: CalibrationRootCauseAssignRequest,
    ) -> CalibrationRootCauseAssignmentsResponse:
        """Assign disagreements of a calibration run to root causes in one batch.

        Args:
            evaluator_id: Id of the evaluator.
            run_id: Id of the calibration run.
            request: Root cause assign request.

        Raises:
            APIError: The request failed, including 409 for an expectation
                the run agrees with and 422 for a test set run or an
                expectation outside the run's snapshot.

        Returns:
            Assignments of the run after the change.
        """
        response = await self._client.request(
            "POST",
            f"/api/v1/evaluators/{evaluator_id}/calibration-runs/{run_id}/root-causes",
            json=request.model_dump(mode="json", exclude_unset=True),
        )
        return CalibrationRootCauseAssignmentsResponse.model_validate(response.json())

    async def list_version_changes(
        self, evaluator_id: uuid.UUID, version: int
    ) -> EvaluatorVersionChangesResponse:
        """List the one-line change a version made for each root cause.

        Args:
            evaluator_id: Id of the evaluator.
            version: Version number.

        Raises:
            APIError: The request failed, including 404 for a missing
                version.

        Returns:
            Change lines of the version.
        """
        response = await self._client.request(
            "GET", f"/api/v1/evaluators/{evaluator_id}/versions/{version}/changes"
        )
        return EvaluatorVersionChangesResponse.model_validate(response.json())

    async def update_version_changes(
        self,
        evaluator_id: uuid.UUID,
        version: int,
        request: EvaluatorVersionChangesUpdateRequest,
    ) -> EvaluatorVersionChangesResponse:
        """Set or clear a version's change line per root cause in one batch.

        Args:
            evaluator_id: Id of the evaluator.
            version: Version number.
            request: Version changes update request.

        Raises:
            APIError: The request failed, including 409 for a version that
                has already run.

        Returns:
            Change lines of the version after the change.
        """
        response = await self._client.request(
            "POST",
            f"/api/v1/evaluators/{evaluator_id}/versions/{version}/changes",
            json=request.model_dump(mode="json", exclude_unset=True),
        )
        return EvaluatorVersionChangesResponse.model_validate(response.json())
