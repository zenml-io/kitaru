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
"""Calibration labeling round repository backed by the application database."""

import uuid
from datetime import datetime

from sqlalchemy import func, select

from kitaru.api_models.v1.evaluator_expectation import ExpectationStatus
from kitaru.server.adapters.db.orm.calibration_labeling_round import (
    CALIBRATION_LABELING_ROUND_EVALUATOR_ID_FOREIGN_KEY,
    CALIBRATION_LABELING_ROUND_RUNNING_UNIQUE_CONSTRAINT,
    CalibrationLabelingRoundORM,
)
from kitaru.server.adapters.db.orm.evaluator_expectation import (
    EvaluatorExpectationORM,
)
from kitaru.server.adapters.db.pagination import IdOrder, paginate
from kitaru.server.adapters.db.repositories.base import (
    BaseSQLRepository,
    ConstraintErrors,
)
from kitaru.server.application.models.calibration_labeling_round import (
    CalibrationLabelingRoundFilter,
)
from kitaru.server.domain.base import NotFoundError
from kitaru.server.domain.calibration_labeling_round import (
    ActiveCalibrationLabelingRound,
    CalibrationLabelingRound,
    CalibrationLabelingRoundNotFound,
    CalibrationLabelingRoundProgress,
)
from kitaru.server.domain.plugin import PluginNotFound


class SQLCalibrationLabelingRoundRepository(
    BaseSQLRepository[CalibrationLabelingRoundORM]
):
    """Calibration labeling round repository backed by the application database."""

    orm_class = CalibrationLabelingRoundORM

    def _not_found(self, entity_id: uuid.UUID) -> NotFoundError:
        """Build the not-found error for an id.

        Args:
            entity_id: Id of the missing row.

        Returns:
            Not-found error.
        """
        return CalibrationLabelingRoundNotFound(entity_id)

    @staticmethod
    def _get_constraint_errors(
        labeling_round: CalibrationLabelingRound,
    ) -> ConstraintErrors:
        """Map the constraints a write of a labeling round may violate.

        Args:
            labeling_round: Labeling round being written.

        Returns:
            Domain error factories keyed by constraint name.
        """
        evaluator_id = labeling_round.evaluator_id
        return {
            CALIBRATION_LABELING_ROUND_RUNNING_UNIQUE_CONSTRAINT: lambda: (
                ActiveCalibrationLabelingRound(evaluator_id)
            ),
            CALIBRATION_LABELING_ROUND_EVALUATOR_ID_FOREIGN_KEY: lambda: PluginNotFound(
                evaluator_id
            ),
        }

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
        row = CalibrationLabelingRoundORM.from_domain(labeling_round)
        await self._add(row, self._get_constraint_errors(labeling_round))
        return row.to_domain()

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
        return (await self._get_row(round_id, exclusive=exclusive)).to_domain()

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
        row = await self._get_row(labeling_round.id)
        row.apply(labeling_round)
        await self._flush(self._get_constraint_errors(labeling_round))
        return row.to_domain()

    async def query(
        self, round_filter: CalibrationLabelingRoundFilter
    ) -> tuple[list[CalibrationLabelingRound], str | None]:
        """Query the labeling rounds of an evaluator.

        Args:
            round_filter: Filter and pagination parameters.

        Returns:
            Page of matching labeling rounds and the next cursor.
        """
        statement = select(CalibrationLabelingRoundORM).where(
            CalibrationLabelingRoundORM.evaluator_id == round_filter.evaluator_id
        )
        rows, next_cursor = await paginate(
            self._session,
            statement,
            round_filter,
            IdOrder(CalibrationLabelingRoundORM.id, round_filter.sort),
        )
        return [row.to_domain() for row in rows], next_cursor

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
        expectation = EvaluatorExpectationORM
        statement = select(
            func.count(),
            func.count().filter(
                expectation.status == ExpectationStatus.CONFIRMED.value
            ),
        ).where(
            expectation.evaluator_id == evaluator_id,
            expectation.created >= since,
        )
        if until is not None:
            statement = statement.where(expectation.created <= until)
        proposed, confirmed = (await self._session.execute(statement)).one()
        return CalibrationLabelingRoundProgress(proposed=proposed, confirmed=confirmed)
