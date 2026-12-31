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
"""Calibration auto run repository interface."""

import uuid
from typing import Protocol

from kitaru.api_models.v1.evaluator_expectation import ExpectationSplit
from kitaru.server.application.models.calibration_auto_run import (
    CalibrationAutoRunFilter,
)
from kitaru.server.domain.calibration_auto_run import CalibrationAutoRun


class CalibrationAutoRunRepository(Protocol):
    """Persistence for calibration auto runs and their rounds."""

    async def create(self, auto_run: CalibrationAutoRun) -> CalibrationAutoRun:
        """Persist a new auto run with its recorded rounds.

        Args:
            auto_run: Auto run to store.

        Raises:
            ActiveCalibrationAutoRun: The evaluator already has a running or
                paused auto run.
            PluginNotFound: No evaluator has the run's evaluator id.
            ConnectionNotFound: No connection has the run's connection id.

        Returns:
            Stored auto run with timestamps set.
        """
        ...

    async def get(
        self, auto_run_id: uuid.UUID, exclusive: bool = False
    ) -> CalibrationAutoRun:
        """Load an auto run by id.

        Args:
            auto_run_id: Id of the auto run.
            exclusive: Whether to lock the auto run until the transaction ends.

        Raises:
            CalibrationAutoRunNotFound: No auto run has this id.

        Returns:
            Stored auto run with its rounds.
        """
        ...

    async def update(self, auto_run: CalibrationAutoRun) -> CalibrationAutoRun:
        """Persist an auto run's status, outcome, and newly recorded rounds.

        Args:
            auto_run: Auto run with modified fields and appended rounds.

        Raises:
            CalibrationAutoRunNotFound: No auto run has this id.
            ActiveCalibrationAutoRun: Resuming would leave the evaluator with
                two running or paused auto runs.

        Returns:
            Stored auto run with the updated timestamp renewed.
        """
        ...

    async def query(
        self, auto_run_filter: CalibrationAutoRunFilter
    ) -> tuple[list[CalibrationAutoRun], str | None]:
        """Query the auto runs of an evaluator.

        Args:
            auto_run_filter: Filter and pagination parameters.

        Returns:
            Page of matching auto runs and the next cursor.
        """
        ...

    async def get_active(self, evaluator_id: uuid.UUID) -> CalibrationAutoRun | None:
        """Find the running or paused auto run of an evaluator.

        Args:
            evaluator_id: Id of the evaluator.

        Returns:
            Active auto run, None when the evaluator has none.
        """
        ...

    async def count_confirmed_labels(
        self, evaluator_id: uuid.UUID
    ) -> dict[ExpectationSplit, int]:
        """Count an evaluator's confirmed expectations per set.

        Args:
            evaluator_id: Id of the evaluator.

        Returns:
            Count of every set, zero for a set without expectations.
        """
        ...
