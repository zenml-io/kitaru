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
"""Calibration session use cases."""

import uuid

from kitaru.server.application.interfaces.calibration_session_repository import (
    CalibrationSessionRepository,
)
from kitaru.server.application.interfaces.plugin_repository import PluginRepository
from kitaru.server.application.models.auth import AuthContext
from kitaru.server.application.models.calibration_session import (
    CalibrationSessionFilter,
)
from kitaru.server.application.services.plugin_resolution import get_evaluator
from kitaru.server.domain.base import ValidationError
from kitaru.server.domain.calibration_session import CalibrationSessionPage
from kitaru.server.domain.plugin import Plugin


def _get_pool_agent_id(
    evaluator: Plugin, requested_agent_id: uuid.UUID | None
) -> uuid.UUID:
    """Get the agent whose sessions make up an evaluator's labeling pool.

    Args:
        evaluator: Evaluator.
        requested_agent_id: Agent the caller asked for, if any.

    Raises:
        ValidationError: The evaluator is scoped to no agent and none was
            requested, or to a different agent than the one requested.

    Returns:
        Id of the evaluator's agent, else the requested one.
    """
    if evaluator.agent_id is None:
        if requested_agent_id is None:
            raise ValidationError(
                f"Evaluator {evaluator.id} is scoped to no agent; pass agent_id "
                f"to choose whose sessions to list"
            )
        return requested_agent_id
    if requested_agent_id is not None and requested_agent_id != evaluator.agent_id:
        raise ValidationError(
            f"Evaluator {evaluator.id} is scoped to agent {evaluator.agent_id}, "
            f"not {requested_agent_id}"
        )
    return evaluator.agent_id


class CalibrationSessionService:
    """Calibration session use cases."""

    def __init__(
        self,
        repository: CalibrationSessionRepository,
        plugin_repository: PluginRepository,
    ) -> None:
        """Initialize the service.

        Args:
            repository: Calibration session repository.
            plugin_repository: Plugin repository, to resolve the evaluator
                and its current version.
        """
        self._repository = repository
        self._plugins = plugin_repository

    async def list_sessions(
        self,
        evaluator_id: uuid.UUID,
        session_filter: CalibrationSessionFilter,
        actor: AuthContext,
    ) -> CalibrationSessionPage:
        """List the finished sessions a person can label for an evaluator.

        The pool is the finished sessions of the evaluator's agent, or of the
        filter's agent for an evaluator scoped to no agent. Each session
        carries the evaluator's labels and the current version's verdict.

        Args:
            evaluator_id: Id of the evaluator.
            session_filter: Filters and pagination.
            actor: Caller context.

        Raises:
            PluginNotFound: No evaluator has this id.
            ValidationError: The filter's agent is missing for an evaluator
                scoped to no agent, or differs from the evaluator's agent.

        Returns:
            Page of sessions, newest first, with counts over every page.
        """
        _ = actor
        evaluator = await get_evaluator(self._plugins, evaluator_id)
        agent_id = _get_pool_agent_id(evaluator, session_filter.agent_id)
        version_id = (
            (
                await self._plugins.get_version(evaluator_id, evaluator.current_version)
            ).id
            if evaluator.current_version
            else None
        )
        items, next_cursor = await self._repository.query(
            evaluator_id, version_id, agent_id, session_filter
        )
        counts = await self._repository.count(
            evaluator_id, version_id, agent_id, session_filter
        )
        return CalibrationSessionPage(
            items=items, next_cursor=next_cursor, counts=counts
        )
