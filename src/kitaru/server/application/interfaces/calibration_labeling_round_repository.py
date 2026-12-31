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
"""Calibration labeling round repository interface."""

import uuid
from datetime import datetime
from typing import Protocol

from kitaru.server.application.models.calibration_labeling_round import (
    CalibrationLabelingRoundFilter,
)
from kitaru.server.domain.calibration_labeling_round import (
    CalibrationLabelingRound,
    CalibrationLabelingRoundProgress,
)


class CalibrationLabelingRoundRepository(Protocol):
    """Persistence for calibration labeling rounds."""

    async def create(
        self, labeling_round: CalibrationLabelingRound
    ) -> CalibrationLabelingRound:
        """Persist a new labeling round.

        Args:
            labeling_round: Labeling round to store.

        Raises:
            ActiveCalibrationLabelingRound: The evaluator already has a
                running labeling round.
            PluginNotFound: No evaluator has the round's evaluator id.

        Returns:
            Stored labeling round with timestamps set.
        """
        ...

    async def get(
        self, round_id: uuid.UUID, exclusive: bool = False
    ) -> CalibrationLabelingRound:
        """Load a labeling round by id.

        Args:
            round_id: Id of the labeling round.
            exclusive: Whether to lock the round until the transaction ends.

        Raises:
            CalibrationLabelingRoundNotFound: No labeling round has this id.

        Returns:
            Stored labeling round.
        """
        ...

    async def update(
        self, labeling_round: CalibrationLabelingRound
    ) -> CalibrationLabelingRound:
        """Persist a labeling round's status and outcome.

        Args:
            labeling_round: Labeling round with modified fields.

        Raises:
            CalibrationLabelingRoundNotFound: No labeling round has this id.

        Returns:
            Stored labeling round with the updated timestamp renewed.
        """
        ...

    async def query(
        self, round_filter: CalibrationLabelingRoundFilter
    ) -> tuple[list[CalibrationLabelingRound], str | None]:
        """Query the labeling rounds of an evaluator.

        Args:
            round_filter: Filter and pagination parameters.

        Returns:
            Page of matching labeling rounds and the next cursor.
        """
        ...

    async def count_progress(
        self, evaluator_id: uuid.UUID, since: datetime, until: datetime | None
    ) -> CalibrationLabelingRoundProgress:
        """Count an evaluator's expectations created in a time window.

        Args:
            evaluator_id: Id of the evaluator.
            since: Start of the window, inclusive.
            until: End of the window, inclusive, None for no end.

        Returns:
            Created expectations and how many of them are confirmed.
        """
        ...
