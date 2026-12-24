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
"""Calibration labeling round use cases."""

import uuid

from kitaru.server.application.interfaces.calibration_labeling_round_repository import (
    CalibrationLabelingRoundRepository,
)
from kitaru.server.application.interfaces.plugin_repository import PluginRepository
from kitaru.server.application.models.auth import AuthContext
from kitaru.server.application.models.calibration_labeling_round import (
    CalibrationLabelingRoundCreate,
    CalibrationLabelingRoundFilter,
)
from kitaru.server.application.services.plugin_resolution import get_evaluator
from kitaru.server.domain.calibration_labeling_round import (
    CalibrationLabelingRound,
    CalibrationLabelingRoundNotFound,
    CalibrationLabelingRoundReport,
)


class CalibrationLabelingRoundService:
    """Calibration labeling round use cases.

    The agent starts a round, checks it between proposals and stops once
    it is no longer running, and marks it done when it proposed all it
    planned. A person stops it. Writes of expectations are never blocked.
    """

    def __init__(
        self,
        repository: CalibrationLabelingRoundRepository,
        plugin_repository: PluginRepository,
    ) -> None:
        """Initialize the service.

        Args:
            repository: Calibration labeling round repository.
            plugin_repository: Plugin repository, to resolve the evaluator.
        """
        self._repository = repository
        self._plugins = plugin_repository

    async def _get_round(
        self, evaluator_id: uuid.UUID, round_id: uuid.UUID, exclusive: bool = False
    ) -> CalibrationLabelingRound:
        """Load a labeling round of an evaluator.

        Args:
            evaluator_id: Id of the evaluator.
            round_id: Id of the labeling round.
            exclusive: Whether to lock the round until the transaction ends.

        Raises:
            CalibrationLabelingRoundNotFound: The evaluator has no labeling
                round with this id.

        Returns:
            Stored labeling round.
        """
        labeling_round = await self._repository.get(round_id, exclusive=exclusive)
        if labeling_round.evaluator_id != evaluator_id:
            raise CalibrationLabelingRoundNotFound(round_id)
        return labeling_round

    async def _build_report(
        self, labeling_round: CalibrationLabelingRound
    ) -> CalibrationLabelingRoundReport:
        """Read a labeling round together with its progress.

        Args:
            labeling_round: Stored labeling round.

        Returns:
            Labeling round report.
        """
        assert labeling_round.created is not None
        progress = await self._repository.count_progress(
            labeling_round.evaluator_id,
            labeling_round.created,
            labeling_round.finished_at,
        )
        return CalibrationLabelingRoundReport(
            labeling_round=labeling_round, progress=progress
        )

    async def start(
        self,
        evaluator_id: uuid.UUID,
        command: CalibrationLabelingRoundCreate,
        actor: AuthContext,
    ) -> CalibrationLabelingRoundReport:
        """Start a labeling round.

        Args:
            evaluator_id: Id of the evaluator.
            command: Number of sessions the agent plans to label.
            actor: Caller context.

        Raises:
            PluginNotFound: No evaluator has this id.
            ActiveCalibrationLabelingRound: The evaluator already has a
                running labeling round.

        Returns:
            Started labeling round.
        """
        await get_evaluator(self._plugins, evaluator_id)
        labeling_round = await self._repository.create(
            CalibrationLabelingRound(
                owner_id=actor.account.id,
                evaluator_id=evaluator_id,
                target=command.target,
            )
        )
        return await self._build_report(labeling_round)

    async def get(
        self, evaluator_id: uuid.UUID, round_id: uuid.UUID, actor: AuthContext
    ) -> CalibrationLabelingRoundReport:
        """Load a labeling round of an evaluator with its progress.

        Args:
            evaluator_id: Id of the evaluator.
            round_id: Id of the labeling round.
            actor: Caller context.

        Raises:
            CalibrationLabelingRoundNotFound: The evaluator has no labeling
                round with this id.

        Returns:
            Labeling round report.
        """
        _ = actor
        return await self._build_report(await self._get_round(evaluator_id, round_id))

    async def list_rounds(
        self, round_filter: CalibrationLabelingRoundFilter, actor: AuthContext
    ) -> tuple[list[CalibrationLabelingRoundReport], str | None]:
        """List the labeling rounds of an evaluator with their progress.

        Args:
            round_filter: Filter and pagination parameters.
            actor: Caller context.

        Raises:
            PluginNotFound: No evaluator has the filter's evaluator id.

        Returns:
            Page of labeling round reports and the next cursor.
        """
        _ = actor
        await get_evaluator(self._plugins, round_filter.evaluator_id)
        rounds, next_cursor = await self._repository.query(round_filter)
        return [await self._build_report(item) for item in rounds], next_cursor

    async def stop(
        self, evaluator_id: uuid.UUID, round_id: uuid.UUID, actor: AuthContext
    ) -> CalibrationLabelingRoundReport:
        """Stop a running labeling round on a person's request.

        Args:
            evaluator_id: Id of the evaluator.
            round_id: Id of the labeling round.
            actor: Caller context.

        Raises:
            CalibrationLabelingRoundNotFound: The evaluator has no labeling
                round with this id.

        Returns:
            Labeling round, unchanged when it had already ended.
        """
        _ = actor
        labeling_round = await self._get_round(evaluator_id, round_id, exclusive=True)
        labeling_round.stop()
        return await self._build_report(await self._repository.update(labeling_round))

    async def complete(
        self, evaluator_id: uuid.UUID, round_id: uuid.UUID, actor: AuthContext
    ) -> CalibrationLabelingRoundReport:
        """Mark a running labeling round done.

        Args:
            evaluator_id: Id of the evaluator.
            round_id: Id of the labeling round.
            actor: Caller context.

        Raises:
            CalibrationLabelingRoundNotFound: The evaluator has no labeling
                round with this id.

        Returns:
            Labeling round, unchanged when it had already ended.
        """
        _ = actor
        labeling_round = await self._get_round(evaluator_id, round_id, exclusive=True)
        labeling_round.complete()
        return await self._build_report(await self._repository.update(labeling_round))
