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
"""In-memory calibration auto run repository."""

import uuid
from datetime import UTC, datetime

from kitaru.api_models.v1.calibration_auto_run import CalibrationAutoRunStatus
from kitaru.api_models.v1.evaluator_expectation import (
    ExpectationSplit,
    ExpectationStatus,
)
from kitaru.server.application.models.calibration_auto_run import (
    CalibrationAutoRunFilter,
)
from kitaru.server.domain.calibration_auto_run import (
    ActiveCalibrationAutoRun,
    CalibrationAutoRun,
    CalibrationAutoRunNotFound,
)
from kitaru_test_support.common import _paginate_fake, _renewed_timestamp
from kitaru_test_support.evaluations import FakeEvaluatorExpectationRepository

_ACTIVE = (CalibrationAutoRunStatus.RUNNING, CalibrationAutoRunStatus.PAUSED)


class FakeCalibrationAutoRunRepository:
    """In-memory calibration auto run repository."""

    def __init__(self, expectations: FakeEvaluatorExpectationRepository) -> None:
        """Initialize the repository.

        Args:
            expectations: Fake expectation repository, counted per set.
        """
        self._auto_runs: dict[uuid.UUID, CalibrationAutoRun] = {}
        self._expectations = expectations

    def _check_active(self, auto_run: CalibrationAutoRun) -> None:
        """Mirror the partial unique index on an evaluator's active auto run.

        Args:
            auto_run: Auto run being written.

        Raises:
            ActiveCalibrationAutoRun: Another auto run of the evaluator is
                running or paused while this one is too.
        """
        if auto_run.status not in _ACTIVE:
            return
        for other in self._auto_runs.values():
            if (
                other.id != auto_run.id
                and other.evaluator_id == auto_run.evaluator_id
                and other.status in _ACTIVE
            ):
                raise ActiveCalibrationAutoRun(auto_run.evaluator_id)

    def _store(self, auto_run: CalibrationAutoRun) -> CalibrationAutoRun:
        """Store a copy, stamping new rounds with their creation time.

        Args:
            auto_run: Auto run to store.

        Returns:
            Copy of the stored auto run.
        """
        now = datetime.now(UTC)
        stored = auto_run.model_copy(deep=True)
        for item in stored.rounds:
            if item.created is None:
                item.created = now
        self._auto_runs[stored.id] = stored
        return stored.model_copy(deep=True)

    async def create(self, auto_run: CalibrationAutoRun) -> CalibrationAutoRun:
        """Persist a new auto run with its recorded rounds.

        Args:
            auto_run: Auto run to store.

        Returns:
            Stored auto run with timestamps set.
        """
        self._check_active(auto_run)
        now = datetime.now(UTC)
        return self._store(auto_run.model_copy(update={"created": now, "updated": now}))

    async def get(
        self, auto_run_id: uuid.UUID, exclusive: bool = False
    ) -> CalibrationAutoRun:
        """Load an auto run by id.

        Args:
            auto_run_id: Id of the auto run.
            exclusive: Ignored, the fake has no concurrent writers.

        Raises:
            CalibrationAutoRunNotFound: No auto run has this id.

        Returns:
            Stored auto run with its rounds.
        """
        _ = exclusive
        auto_run = self._auto_runs.get(auto_run_id)
        if auto_run is None:
            raise CalibrationAutoRunNotFound(auto_run_id)
        return auto_run.model_copy(deep=True)

    async def update(self, auto_run: CalibrationAutoRun) -> CalibrationAutoRun:
        """Persist an auto run's status, outcome, and newly recorded rounds.

        Args:
            auto_run: Auto run with modified fields and appended rounds.

        Raises:
            CalibrationAutoRunNotFound: No auto run has this id.

        Returns:
            Stored auto run with the updated timestamp renewed.
        """
        stored = self._auto_runs.get(auto_run.id)
        if stored is None:
            raise CalibrationAutoRunNotFound(auto_run.id)
        self._check_active(auto_run)
        rounds = [*stored.rounds, *auto_run.rounds[len(stored.rounds) :]]
        return self._store(
            stored.model_copy(
                update={
                    "status": auto_run.status,
                    "best_version": auto_run.best_version,
                    "stop_reason": auto_run.stop_reason,
                    "test_run_id": auto_run.test_run_id,
                    "rounds": rounds,
                    "updated": _renewed_timestamp(stored.updated),
                }
            )
        )

    async def query(
        self, auto_run_filter: CalibrationAutoRunFilter
    ) -> tuple[list[CalibrationAutoRun], str | None]:
        """Query the auto runs of an evaluator.

        Args:
            auto_run_filter: Filter and pagination parameters.

        Returns:
            Page of matching auto runs and the next cursor.
        """
        items = [
            item.model_copy(deep=True)
            for item in self._auto_runs.values()
            if item.evaluator_id == auto_run_filter.evaluator_id
        ]
        return _paginate_fake(items, auto_run_filter)

    async def get_active(self, evaluator_id: uuid.UUID) -> CalibrationAutoRun | None:
        """Find the running or paused auto run of an evaluator.

        Args:
            evaluator_id: Id of the evaluator.

        Returns:
            Active auto run, None when the evaluator has none.
        """
        return next(
            (
                item.model_copy(deep=True)
                for item in self._auto_runs.values()
                if item.evaluator_id == evaluator_id and item.status in _ACTIVE
            ),
            None,
        )

    async def count_confirmed_labels(
        self, evaluator_id: uuid.UUID
    ) -> dict[ExpectationSplit, int]:
        """Count an evaluator's confirmed expectations per set.

        Args:
            evaluator_id: Id of the evaluator.

        Returns:
            Count of every set, zero for a set without expectations.
        """
        counts = dict.fromkeys(ExpectationSplit, 0)
        for expectation in self._expectations._expectations.values():
            if (
                expectation.evaluator_id == evaluator_id
                and expectation.status is ExpectationStatus.CONFIRMED
            ):
                counts[expectation.split] += 1
        return counts
