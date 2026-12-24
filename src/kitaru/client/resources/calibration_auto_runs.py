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
"""Calibration auto run API methods."""

import uuid
from collections.abc import AsyncIterator
from typing import TYPE_CHECKING

from kitaru.api_models.v1.base import Page
from kitaru.api_models.v1.calibration_auto_run import (
    DEFAULT_MAX_ROUNDS,
    CalibrationAutoRunCreateRequest,
    CalibrationAutoRunListParams,
    CalibrationAutoRunNextRequest,
    CalibrationAutoRunPreflightResponse,
    CalibrationAutoRunResponse,
    CalibrationAutoRunStepResponse,
)
from kitaru.client.resources.pagination import iterate_pages

if TYPE_CHECKING:
    from kitaru.client.api_client import KitaruAPIClient


class CalibrationAutoRunsResource:
    """Calibration auto run API methods, under an evaluator."""

    def __init__(self, client: "KitaruAPIClient") -> None:
        """Initialize the resource.

        Args:
            client: API client used to send requests.
        """
        self._client = client

    @staticmethod
    def _get_path(evaluator_id: uuid.UUID) -> str:
        """Build the collection path of an evaluator's auto runs.

        Args:
            evaluator_id: Id of the evaluator.

        Returns:
            Collection path.
        """
        return f"/api/v1/evaluators/{evaluator_id}/calibration-auto-runs"

    async def preflight(
        self,
        evaluator_id: uuid.UUID,
        version: int | None = None,
        max_rounds: int = DEFAULT_MAX_ROUNDS,
    ) -> CalibrationAutoRunPreflightResponse:
        """Check whether an auto run may start and estimate its scorings.

        Args:
            evaluator_id: Id of the evaluator.
            version: Start version number, None starts from the current one.
            max_rounds: Most rounds to estimate.

        Raises:
            APIError: The request failed, including 404 for a missing
                evaluator or version.

        Returns:
            Start checks and cost estimate.
        """
        params: dict[str, int] = {"max_rounds": max_rounds}
        if version is not None:
            params["version"] = version
        response = await self._client.request(
            "GET", f"{self._get_path(evaluator_id)}/preflight", params=params
        )
        return CalibrationAutoRunPreflightResponse.model_validate(response.json())

    async def start(
        self,
        evaluator_id: uuid.UUID,
        request: CalibrationAutoRunCreateRequest | None = None,
        idempotency_key: str | None = None,
    ) -> CalibrationAutoRunResponse:
        """Start an auto run.

        Args:
            evaluator_id: Id of the evaluator.
            request: Auto run create request.
            idempotency_key: Idempotency key overriding the transport's
                random default.

        Raises:
            APIError: The request failed, including 409 when a start check
                fails or the evaluator has a running or paused auto run.

        Returns:
            Started auto run.
        """
        request = request or CalibrationAutoRunCreateRequest()
        response = await self._client.request(
            "POST",
            self._get_path(evaluator_id),
            json=request.model_dump(mode="json", exclude_unset=True),
            idempotency_key=idempotency_key,
        )
        return CalibrationAutoRunResponse.model_validate(response.json())

    async def list(
        self,
        evaluator_id: uuid.UUID,
        params: CalibrationAutoRunListParams | None = None,
    ) -> Page[CalibrationAutoRunResponse]:
        """List the auto runs of an evaluator.

        Args:
            evaluator_id: Id of the evaluator.
            params: Auto run list params.

        Raises:
            APIError: The request failed, including 404 for a missing
                evaluator.

        Returns:
            Page of auto runs.
        """
        params = params or CalibrationAutoRunListParams()
        response = await self._client.request(
            "GET",
            self._get_path(evaluator_id),
            params=params.model_dump(mode="json", exclude_unset=True),
        )
        return Page[CalibrationAutoRunResponse].model_validate(response.json())

    async def iter(
        self,
        evaluator_id: uuid.UUID,
        params: CalibrationAutoRunListParams | None = None,
    ) -> AsyncIterator[CalibrationAutoRunResponse]:
        """Iterate over all of an evaluator's auto runs.

        Args:
            evaluator_id: Id of the evaluator.
            params: Auto run list params.

        Raises:
            APIError: The request failed.

        Returns:
            Async iterator over every auto run.
        """
        async for item in iterate_pages(
            params or CalibrationAutoRunListParams(),
            lambda page_params: self.list(evaluator_id, page_params),
        ):
            yield item

    async def get(
        self, evaluator_id: uuid.UUID, auto_run_id: uuid.UUID
    ) -> CalibrationAutoRunResponse:
        """Get an auto run.

        Args:
            evaluator_id: Id of the evaluator.
            auto_run_id: Id of the auto run.

        Raises:
            APIError: The request failed, including 404 for a missing run.

        Returns:
            Auto run.
        """
        response = await self._client.request(
            "GET", f"{self._get_path(evaluator_id)}/{auto_run_id}"
        )
        return CalibrationAutoRunResponse.model_validate(response.json())

    async def next(
        self,
        evaluator_id: uuid.UUID,
        auto_run_id: uuid.UUID,
        request: CalibrationAutoRunNextRequest | None = None,
    ) -> CalibrationAutoRunStepResponse:
        """Report a round's version and get the next instruction.

        Args:
            evaluator_id: Id of the evaluator.
            auto_run_id: Id of the auto run.
            request: Auto run next request, without a version to read the
                current instruction.

        Raises:
            APIError: The request failed, including 422 when the version
                does not belong to the run.

        Returns:
            Instruction and the auto run after the step.
        """
        request = request or CalibrationAutoRunNextRequest()
        response = await self._client.request(
            "POST",
            f"{self._get_path(evaluator_id)}/{auto_run_id}/next",
            json=request.model_dump(mode="json", exclude_unset=True),
        )
        return CalibrationAutoRunStepResponse.model_validate(response.json())

    async def pause(
        self, evaluator_id: uuid.UUID, auto_run_id: uuid.UUID
    ) -> CalibrationAutoRunResponse:
        """Pause an auto run.

        Args:
            evaluator_id: Id of the evaluator.
            auto_run_id: Id of the auto run.

        Raises:
            APIError: The request failed, including 409 for a stopped run.

        Returns:
            Paused auto run.
        """
        response = await self._client.request(
            "POST", f"{self._get_path(evaluator_id)}/{auto_run_id}/pause"
        )
        return CalibrationAutoRunResponse.model_validate(response.json())

    async def finish(
        self, evaluator_id: uuid.UUID, auto_run_id: uuid.UUID
    ) -> CalibrationAutoRunResponse:
        """Finish a running or paused auto run with its best version so far.

        The server then scores the best version on the test set. The run
        never accepts a version on its own.

        Args:
            evaluator_id: Id of the evaluator.
            auto_run_id: Id of the auto run.

        Raises:
            APIError: The request failed, including 409 for a stopped run.

        Returns:
            Finished auto run.
        """
        response = await self._client.request(
            "POST", f"{self._get_path(evaluator_id)}/{auto_run_id}/finish"
        )
        return CalibrationAutoRunResponse.model_validate(response.json())

    async def resume(
        self, evaluator_id: uuid.UUID, auto_run_id: uuid.UUID
    ) -> CalibrationAutoRunStepResponse:
        """Resume a paused auto run.

        Args:
            evaluator_id: Id of the evaluator.
            auto_run_id: Id of the auto run.

        Raises:
            APIError: The request failed, including 409 for a stopped run.

        Returns:
            Instruction to continue and the resumed auto run.
        """
        response = await self._client.request(
            "POST", f"{self._get_path(evaluator_id)}/{auto_run_id}/resume"
        )
        return CalibrationAutoRunStepResponse.model_validate(response.json())
