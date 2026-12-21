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
"""Calibration auto run repository backed by the application database."""

import uuid
from collections.abc import Callable, Sequence

from sqlalchemy import func, select

from kitaru.api_models.v1.calibration_auto_run import CalibrationAutoRunStatus
from kitaru.api_models.v1.evaluator_expectation import (
    ExpectationSplit,
    ExpectationStatus,
)
from kitaru.server.adapters.db.orm.calibration_auto_run import (
    CALIBRATION_AUTO_RUN_ACTIVE_UNIQUE_CONSTRAINT,
    CALIBRATION_AUTO_RUN_CONNECTION_ID_FOREIGN_KEY,
    CALIBRATION_AUTO_RUN_EVALUATOR_ID_FOREIGN_KEY,
    CalibrationAutoRunORM,
    CalibrationAutoRunRoundORM,
)
from kitaru.server.adapters.db.orm.evaluator_expectation import (
    EvaluatorExpectationORM,
)
from kitaru.server.adapters.db.pagination import IdOrder, paginate
from kitaru.server.adapters.db.repositories.base import (
    BaseSQLRepository,
    ConstraintErrors,
)
from kitaru.server.application.models.calibration_auto_run import (
    CalibrationAutoRunFilter,
)
from kitaru.server.domain.base import DomainError, NotFoundError
from kitaru.server.domain.calibration_auto_run import (
    ActiveCalibrationAutoRun,
    CalibrationAutoRun,
    CalibrationAutoRunNotFound,
    CalibrationAutoRunRound,
)
from kitaru.server.domain.connection import ConnectionNotFound
from kitaru.server.domain.plugin import PluginNotFound

_ACTIVE_STATUSES = (
    CalibrationAutoRunStatus.RUNNING.value,
    CalibrationAutoRunStatus.PAUSED.value,
)


class SQLCalibrationAutoRunRepository(BaseSQLRepository[CalibrationAutoRunORM]):
    """Calibration auto run repository backed by the application database."""

    orm_class = CalibrationAutoRunORM

    def _not_found(self, entity_id: uuid.UUID) -> NotFoundError:
        """Build the not-found error for an id.

        Args:
            entity_id: Id of the missing row.

        Returns:
            Not-found error.
        """
        return CalibrationAutoRunNotFound(entity_id)

    def _get_constraint_errors(self, auto_run: CalibrationAutoRun) -> ConstraintErrors:
        """Map the constraints a write of an auto run may violate.

        Args:
            auto_run: Auto run being written.

        Returns:
            Domain error factories keyed by constraint name.
        """
        errors: dict[str, Callable[[], DomainError]] = {
            CALIBRATION_AUTO_RUN_ACTIVE_UNIQUE_CONSTRAINT: lambda: (
                ActiveCalibrationAutoRun(auto_run.evaluator_id)
            ),
            CALIBRATION_AUTO_RUN_EVALUATOR_ID_FOREIGN_KEY: lambda: PluginNotFound(
                auto_run.evaluator_id
            ),
        }
        connection_id = auto_run.connection_id
        if connection_id is not None:
            errors[CALIBRATION_AUTO_RUN_CONNECTION_ID_FOREIGN_KEY] = lambda: (
                ConnectionNotFound(connection_id)
            )
        return errors

    async def _to_domain(
        self, rows: Sequence[CalibrationAutoRunORM]
    ) -> list[CalibrationAutoRun]:
        """Build domain auto runs from rows with their rounds.

        Args:
            rows: Auto run rows.

        Returns:
            Auto runs in row order.
        """
        rounds: dict[uuid.UUID, list[CalibrationAutoRunRound]] = {
            row.id: [] for row in rows
        }
        if rows:
            round_rows = await self._session.scalars(
                select(CalibrationAutoRunRoundORM)
                .where(CalibrationAutoRunRoundORM.auto_run_id.in_(list(rounds)))
                .order_by(CalibrationAutoRunRoundORM.round)
            )
            for round_row in round_rows:
                rounds[round_row.auto_run_id].append(round_row.to_domain())
        return [row.to_domain(rounds[row.id]) for row in rows]

    async def _add_rounds(
        self, auto_run: CalibrationAutoRun, stored_rounds: int
    ) -> None:
        """Insert the rounds recorded after the stored ones.

        Args:
            auto_run: Auto run with appended rounds.
            stored_rounds: Number of rounds already stored.
        """
        self._session.add_all(
            CalibrationAutoRunRoundORM.from_domain(auto_run.id, item)
            for item in auto_run.rounds[stored_rounds:]
        )
        await self._flush()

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
        row = CalibrationAutoRunORM.from_domain(auto_run)
        await self._add(row, self._get_constraint_errors(auto_run))
        await self._add_rounds(auto_run, 0)
        return (await self._to_domain([row]))[0]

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
        row = await self._get_row(auto_run_id, exclusive=exclusive)
        return (await self._to_domain([row]))[0]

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
        row = await self._get_row(auto_run.id)
        stored_rounds = await self._session.scalar(
            select(func.count()).where(
                CalibrationAutoRunRoundORM.auto_run_id == auto_run.id
            )
        )
        row.apply(auto_run)
        await self._flush(self._get_constraint_errors(auto_run))
        await self._add_rounds(auto_run, stored_rounds or 0)
        return (await self._to_domain([row]))[0]

    async def query(
        self, auto_run_filter: CalibrationAutoRunFilter
    ) -> tuple[list[CalibrationAutoRun], str | None]:
        """Query the auto runs of an evaluator.

        Args:
            auto_run_filter: Filter and pagination parameters.

        Returns:
            Page of matching auto runs and the next cursor.
        """
        statement = select(CalibrationAutoRunORM).where(
            CalibrationAutoRunORM.evaluator_id == auto_run_filter.evaluator_id
        )
        rows, next_cursor = await paginate(
            self._session,
            statement,
            auto_run_filter,
            IdOrder(CalibrationAutoRunORM.id, auto_run_filter.sort),
        )
        return await self._to_domain(rows), next_cursor

    async def get_active(self, evaluator_id: uuid.UUID) -> CalibrationAutoRun | None:
        """Find the running or paused auto run of an evaluator.

        Args:
            evaluator_id: Id of the evaluator.

        Returns:
            Active auto run, None when the evaluator has none.
        """
        row = (
            await self._session.scalars(
                select(CalibrationAutoRunORM)
                .where(
                    CalibrationAutoRunORM.evaluator_id == evaluator_id,
                    CalibrationAutoRunORM.status.in_(_ACTIVE_STATUSES),
                )
                .limit(1)
            )
        ).one_or_none()
        return (await self._to_domain([row]))[0] if row is not None else None

    async def count_confirmed_labels(
        self, evaluator_id: uuid.UUID
    ) -> dict[ExpectationSplit, int]:
        """Count an evaluator's confirmed expectations per set.

        Args:
            evaluator_id: Id of the evaluator.

        Returns:
            Count of every set, zero for a set without expectations.
        """
        expectation = EvaluatorExpectationORM
        rows = await self._session.execute(
            select(expectation.split, func.count())
            .where(
                expectation.evaluator_id == evaluator_id,
                expectation.status == ExpectationStatus.CONFIRMED.value,
            )
            .group_by(expectation.split)
        )
        counts = dict.fromkeys(ExpectationSplit, 0)
        for split, count in rows.all():
            counts[ExpectationSplit(split)] = count
        return counts
