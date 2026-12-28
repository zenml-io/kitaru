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
"""Calibration labeling round entity and errors.

A labeling round records that an agent is proposing expected results for
an evaluator's sessions, so people can follow its progress and stop it.
Progress is not stored: it counts the evaluator's expectations created
while the round ran.
"""

import uuid
from datetime import UTC, datetime

from pydantic import Field

from kitaru.api_models.v1.calibration_labeling_round import (
    CalibrationLabelingRoundStatus,
    CalibrationLabelingRoundStopReason,
)
from kitaru.server.domain.base import ConflictError, DomainModel, NotFoundError
from kitaru.server.domain.ids import uuid7


class CalibrationLabelingRoundNotFound(NotFoundError):
    """Raised when a calibration labeling round lookup does not resolve."""

    def __init__(self, round_id: uuid.UUID) -> None:
        """Initialize the error.

        Args:
            round_id: Id of the missing labeling round.
        """
        super().__init__(f"Calibration labeling round {round_id} was not found")


class ActiveCalibrationLabelingRound(ConflictError):
    """Raised when an evaluator already has a running labeling round."""

    def __init__(self, evaluator_id: uuid.UUID) -> None:
        """Initialize the error.

        Args:
            evaluator_id: Id of the evaluator.
        """
        super().__init__(
            f"Evaluator {evaluator_id} already has a running labeling round"
        )


class TooFewCalibrationSessions(ConflictError):
    """Raised when an agent has too few finished sessions to calibrate on."""

    def __init__(self, agent_id: uuid.UUID, sessions: int, needed: int) -> None:
        """Initialize the error.

        Args:
            agent_id: Id of the agent.
            sessions: Finished sessions the agent has.
            needed: Finished sessions a calibration needs.
        """
        super().__init__(
            f"Calibration needs at least {needed} finished sessions; agent "
            f"{agent_id} has {sessions}"
        )


class CalibrationLabelingRound(DomainModel):
    """An agent's round of proposing expected results for an evaluator."""

    id: uuid.UUID = Field(default_factory=uuid7)
    owner_id: uuid.UUID
    evaluator_id: uuid.UUID
    target: int = Field(ge=1)
    status: CalibrationLabelingRoundStatus = CalibrationLabelingRoundStatus.RUNNING
    stop_reason: CalibrationLabelingRoundStopReason | None = None
    finished_at: datetime | None = None
    created: datetime | None = None
    updated: datetime | None = None

    @property
    def should_stop(self) -> bool:
        """Whether the agent stops proposing labels.

        Returns:
            True once the round is no longer running.
        """
        return self.status is not CalibrationLabelingRoundStatus.RUNNING

    def _end(
        self,
        status: CalibrationLabelingRoundStatus,
        reason: CalibrationLabelingRoundStopReason,
    ) -> None:
        """End a running round; an ended round stays as it is.

        A person's stop and the agent's done may race, so whichever lands
        first decides the outcome and the other changes nothing.

        Args:
            status: Status to end with.
            reason: Why the round ended.
        """
        if self.should_stop:
            return
        self.status = status
        self.stop_reason = reason
        self.finished_at = datetime.now(UTC)

    def stop(self) -> None:
        """End a running round on a person's request."""
        self._end(
            CalibrationLabelingRoundStatus.STOPPED,
            CalibrationLabelingRoundStopReason.STOPPED_BY_USER,
        )

    def complete(self) -> None:
        """End a running round because the agent proposed all it planned."""
        self._end(
            CalibrationLabelingRoundStatus.DONE,
            CalibrationLabelingRoundStopReason.DONE,
        )


class CalibrationLabelingRoundProgress(DomainModel):
    """Expectations of an evaluator created while a labeling round ran."""

    proposed: int = 0
    confirmed: int = 0


class CalibrationLabelingRoundReport(DomainModel):
    """Labeling round with its derived progress."""

    labeling_round: CalibrationLabelingRound
    progress: CalibrationLabelingRoundProgress
