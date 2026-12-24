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
"""Calibration activity application service."""

import uuid

from kitaru.api_models.v1.calibration_labeling_round import (
    CalibrationLabelingRoundStatus,
)
from kitaru.api_models.v1.evaluator_expectation import CalibrationRunStatus
from kitaru.api_models.v1.plugin import PluginVersionState
from kitaru.server.application.interfaces.calibration_auto_run_repository import (
    CalibrationAutoRunRepository,
)
from kitaru.server.application.interfaces.calibration_labeling_round_repository import (
    CalibrationLabelingRoundRepository,
)
from kitaru.server.application.interfaces.calibration_run_repository import (
    CalibrationRunRepository,
)
from kitaru.server.application.interfaces.plugin_repository import PluginRepository
from kitaru.server.application.models.auth import AuthContext
from kitaru.server.application.models.calibration_labeling_round import (
    CalibrationLabelingRoundFilter,
)
from kitaru.server.application.models.calibration_run import CalibrationRunFilter
from kitaru.server.application.models.plugin import PluginVersionFilter
from kitaru.server.application.services.plugin_resolution import get_evaluator
from kitaru.server.domain.calibration_status import CalibrationActivity
from kitaru.server.utils import paginate_all

# Unfinished runs are among the newest, so one page is enough to spot one.
_RECENT_RUNS = 50
_IN_FLIGHT = frozenset({CalibrationRunStatus.PENDING, CalibrationRunStatus.RUNNING})
_BEING_WRITTEN = frozenset({PluginVersionState.WRITING, PluginVersionState.DRAFT})


class CalibrationActivityService:
    """Calibration activity use cases."""

    def __init__(
        self,
        plugin_repository: PluginRepository,
        calibration_run_repository: CalibrationRunRepository,
        auto_run_repository: CalibrationAutoRunRepository,
        labeling_round_repository: CalibrationLabelingRoundRepository,
    ) -> None:
        """Initialize the service.

        Args:
            plugin_repository: Plugin repository, to resolve the evaluator
                and its versions.
            calibration_run_repository: Calibration run repository, to find
                unfinished runs.
            auto_run_repository: Calibration auto run repository, to find
                the active auto run.
            labeling_round_repository: Calibration labeling round
                repository, to find the running labeling round.
        """
        self._plugins = plugin_repository
        self._runs = calibration_run_repository
        self._auto_runs = auto_run_repository
        self._labeling_rounds = labeling_round_repository

    async def list_activities(
        self, evaluator_ids: list[uuid.UUID], actor: AuthContext
    ) -> list[CalibrationActivity]:
        """Report what is under way in each evaluator's calibration.

        Args:
            evaluator_ids: Ids of the evaluators.
            actor: Caller context.

        Raises:
            PluginNotFound: No evaluator has one of the ids.

        Returns:
            One activity per id, in the order given.
        """
        _ = actor
        return [await self._get_activity(item) for item in evaluator_ids]

    async def _get_activity(self, evaluator_id: uuid.UUID) -> CalibrationActivity:
        """Report what is under way in one evaluator's calibration.

        Args:
            evaluator_id: Id of the evaluator.

        Returns:
            Calibration activity of the evaluator.
        """
        await get_evaluator(self._plugins, evaluator_id)
        versions = await paginate_all(
            lambda cursor: self._plugins.query_versions(
                PluginVersionFilter(plugin_id=evaluator_id, cursor=cursor, size=1000)
            )
        )
        runs, _ = await self._runs.query(
            CalibrationRunFilter(evaluator_id=evaluator_id, size=_RECENT_RUNS)
        )
        auto_run = await self._auto_runs.get_active(evaluator_id)
        newest_rounds, _ = await self._labeling_rounds.query(
            CalibrationLabelingRoundFilter(evaluator_id=evaluator_id, size=1)
        )
        labeling_round = next(
            (
                item
                for item in newest_rounds
                if item.status is CalibrationLabelingRoundStatus.RUNNING
            ),
            None,
        )
        return CalibrationActivity(
            scoring=any(run.status in _IN_FLIGHT for run in runs),
            writing_version=max(
                (item.version for item in versions if item.state in _BEING_WRITTEN),
                default=None,
            ),
            auto_run_id=auto_run.id if auto_run else None,
            auto_run_status=auto_run.status if auto_run else None,
            labeling_round_id=labeling_round.id if labeling_round else None,
        )
