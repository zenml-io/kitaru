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
"""Calibration session repository interface."""

import uuid
from typing import Protocol

from kitaru.server.application.models.calibration_session import (
    CalibrationSessionFilter,
)
from kitaru.server.domain.calibration_session import (
    CalibrationSession,
    CalibrationSessionCounts,
)


class CalibrationSessionRepository(Protocol):
    """Calibration session repository."""

    async def query(
        self,
        evaluator_id: uuid.UUID,
        evaluator_version_id: uuid.UUID | None,
        agent_id: uuid.UUID,
        session_filter: CalibrationSessionFilter,
    ) -> tuple[list[CalibrationSession], str | None]:
        """Query an agent's finished sessions with an evaluator's labels.

        Args:
            evaluator_id: Id of the evaluator whose expectations label them.
            evaluator_version_id: Id of the version whose evaluations give the
                verdict, None for no verdict.
            agent_id: Id of the agent whose sessions to list.
            session_filter: Filters and pagination; its agent_id is ignored.

        Returns:
            Page of matching sessions, newest first, and the next cursor.
        """
        ...

    async def count(
        self,
        evaluator_id: uuid.UUID,
        evaluator_version_id: uuid.UUID | None,
        agent_id: uuid.UUID,
        session_filter: CalibrationSessionFilter,
    ) -> CalibrationSessionCounts:
        """Count an agent's finished sessions matching a filter.

        Args:
            evaluator_id: Id of the evaluator whose expectations label them.
            evaluator_version_id: Id of the version whose evaluations give the
                verdict, None for no verdict.
            agent_id: Id of the agent whose sessions to count.
            session_filter: Filters; its pagination and agent_id are ignored.

        Returns:
            Counts over every matching session.
        """
        ...
