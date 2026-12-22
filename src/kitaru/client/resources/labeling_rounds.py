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
"""Calibration labeling round API methods."""

import uuid
from collections.abc import AsyncIterator
from typing import TYPE_CHECKING

from kitaru.api_models.v1.base import Page
from kitaru.api_models.v1.calibration_labeling_round import (
    CalibrationLabelingRoundCreateRequest,
    CalibrationLabelingRoundListParams,
    CalibrationLabelingRoundResponse,
)
from kitaru.client.resources.pagination import iterate_pages

if TYPE_CHECKING:
    from kitaru.client.api_client import KitaruAPIClient


class LabelingRoundsResource:
    """Calibration labeling round API methods, under an evaluator."""

    def __init__(self, client: "KitaruAPIClient") -> None:
        """Initialize the resource.

        Args:
            client: API client used to send requests.
        """
        self._client = client

    @staticmethod
    def _get_path(evaluator_id: uuid.UUID) -> str:
        """Build the collection path of an evaluator's labeling rounds.

        Args:
            evaluator_id: Id of the evaluator.

        Returns:
            Collection path.
        """
        return f"/api/v1/evaluators/{evaluator_id}/labeling-rounds"

    async def start(
        self,
        evaluator_id: uuid.UUID,
        request: CalibrationLabelingRoundCreateRequest,
        idempotency_key: str | None = None,
    ) -> CalibrationLabelingRoundResponse:
        """Start a labeling round.

        Args:
            evaluator_id: Id of the evaluator.
            request: Labeling round create request.
            idempotency_key: Idempotency key overriding the transport's
                random default.

        Raises:
            APIError: The request failed, including 409 when the evaluator
                already has a running labeling round.

        Returns:
            Started labeling round.
        """
        response = await self._client.request(
            "POST",
            self._get_path(evaluator_id),
            json=request.model_dump(mode="json"),
            idempotency_key=idempotency_key,
        )
        return CalibrationLabelingRoundResponse.model_validate(response.json())

    async def list(
        self,
        evaluator_id: uuid.UUID,
        params: CalibrationLabelingRoundListParams | None = None,
    ) -> Page[CalibrationLabelingRoundResponse]:
        """List the labeling rounds of an evaluator, newest first by default.

        Args:
            evaluator_id: Id of the evaluator.
            params: Labeling round list params.

        Raises:
            APIError: The request failed, including 404 for a missing
                evaluator.

        Returns:
            Page of labeling rounds.
        """
        params = params or CalibrationLabelingRoundListParams()
        response = await self._client.request(
            "GET",
            self._get_path(evaluator_id),
            params=params.model_dump(mode="json", exclude_unset=True),
        )
        return Page[CalibrationLabelingRoundResponse].model_validate(response.json())

    async def iter(
        self,
        evaluator_id: uuid.UUID,
        params: CalibrationLabelingRoundListParams | None = None,
    ) -> AsyncIterator[CalibrationLabelingRoundResponse]:
        """Iterate over all of an evaluator's labeling rounds.

        Args:
            evaluator_id: Id of the evaluator.
            params: Labeling round list params.

        Raises:
            APIError: The request failed.

        Returns:
            Async iterator over every labeling round.
        """
        async for item in iterate_pages(
            params or CalibrationLabelingRoundListParams(),
            lambda page_params: self.list(evaluator_id, page_params),
        ):
            yield item

    async def get_latest(
        self, evaluator_id: uuid.UUID
    ) -> CalibrationLabelingRoundResponse | None:
        """Get the newest labeling round of an evaluator.

        Args:
            evaluator_id: Id of the evaluator.

        Raises:
            APIError: The request failed, including 404 for a missing
                evaluator.

        Returns:
            Newest labeling round, running when the evaluator has an active
            one, None when the evaluator has none.
        """
        page = await self.list(evaluator_id, CalibrationLabelingRoundListParams(size=1))
        return page.items[0] if page.items else None

    async def get(
        self, evaluator_id: uuid.UUID, round_id: uuid.UUID
    ) -> CalibrationLabelingRoundResponse:
        """Get a labeling round with its progress.

        Args:
            evaluator_id: Id of the evaluator.
            round_id: Id of the labeling round.

        Raises:
            APIError: The request failed, including 404 for a missing round.

        Returns:
            Labeling round.
        """
        response = await self._client.request(
            "GET", f"{self._get_path(evaluator_id)}/{round_id}"
        )
        return CalibrationLabelingRoundResponse.model_validate(response.json())

    async def stop(
        self, evaluator_id: uuid.UUID, round_id: uuid.UUID
    ) -> CalibrationLabelingRoundResponse:
        """Stop a running labeling round.

        Args:
            evaluator_id: Id of the evaluator.
            round_id: Id of the labeling round.

        Raises:
            APIError: The request failed, including 404 for a missing round.

        Returns:
            Labeling round, unchanged when it had already ended.
        """
        response = await self._client.request(
            "POST", f"{self._get_path(evaluator_id)}/{round_id}/stop"
        )
        return CalibrationLabelingRoundResponse.model_validate(response.json())

    async def done(
        self, evaluator_id: uuid.UUID, round_id: uuid.UUID
    ) -> CalibrationLabelingRoundResponse:
        """Mark a running labeling round done.

        Args:
            evaluator_id: Id of the evaluator.
            round_id: Id of the labeling round.

        Raises:
            APIError: The request failed, including 404 for a missing round.

        Returns:
            Labeling round, unchanged when it had already ended.
        """
        response = await self._client.request(
            "POST", f"{self._get_path(evaluator_id)}/{round_id}/done"
        )
        return CalibrationLabelingRoundResponse.model_validate(response.json())
