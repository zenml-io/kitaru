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
"""Evaluation use cases."""

import uuid
from collections.abc import Sequence

from kitaru.server.application.interfaces.evaluation_repository import (
    EvaluationRepository,
    EvaluationWithEvaluator,
)
from kitaru.server.application.interfaces.session_repository import (
    SessionRepository,
)
from kitaru.server.application.interfaces.task_repository import TaskRepository
from kitaru.server.application.models.auth import AuthContext
from kitaru.server.application.models.evaluation import (
    EvaluationCreate,
    EvaluationFilter,
)
from kitaru.server.application.services.resource_access import (
    check_task_running_attempt,
    check_task_session_evaluate,
)
from kitaru.server.domain.evaluation import DuplicateEvaluationNameInBatch, Evaluation


class EvaluationService:
    """Evaluation use cases."""

    def __init__(
        self,
        repository: EvaluationRepository,
        session_repository: SessionRepository,
        task_repository: TaskRepository,
    ) -> None:
        """Initialize the service.

        Args:
            repository: Evaluation repository.
            session_repository: Session repository, for the create existence
                check.
            task_repository: Task repository, for the running-attempt fence.
        """
        self._repository = repository
        self._sessions = session_repository
        self._tasks = task_repository

    async def get_evaluation(
        self, evaluation_id: uuid.UUID, actor: AuthContext
    ) -> EvaluationWithEvaluator:
        """Get an evaluation by id.

        Args:
            evaluation_id: Id of the evaluation.
            actor: Caller context.

        Raises:
            EvaluationNotFound: No evaluation has this id.

        Returns:
            Stored evaluation paired with its evaluator name and version.
        """
        _ = actor
        return await self._repository.get(evaluation_id)

    async def list_evaluations(
        self, evaluation_filter: EvaluationFilter, actor: AuthContext
    ) -> tuple[list[EvaluationWithEvaluator], str | None]:
        """List evaluations matching a filter.

        Args:
            evaluation_filter: Filter and pagination parameters.
            actor: Caller context.

        Returns:
            Page of matching evaluations and the next cursor.
        """
        _ = actor
        return await self._repository.query(evaluation_filter)

    async def list_replay_evaluations(
        self, replay_ids: Sequence[uuid.UUID], actor: AuthContext
    ) -> list[tuple[uuid.UUID, EvaluationWithEvaluator]]:
        """List the evaluations linked to a set of replays.

        Args:
            replay_ids: Ids of the replays.
            actor: Caller context.

        Returns:
            (replay_id, evaluation) pairs, each evaluation paired with its
            evaluator name and version.
        """
        _ = actor
        return await self._repository.list_replay_evaluations(replay_ids)

    async def list_session_evaluations(
        self, session_ids: Sequence[uuid.UUID], actor: AuthContext
    ) -> list[EvaluationWithEvaluator]:
        """List every evaluation of a set of sessions, newest first.

        Args:
            session_ids: Ids of the sessions.
            actor: Caller context.

        Returns:
            Matching evaluations ordered by id descending, each paired with
            its evaluator name and version.
        """
        _ = actor
        return await self._repository.list_by_session_ids(session_ids)

    async def create_evaluations(
        self,
        session_id: uuid.UUID,
        commands: list[EvaluationCreate],
        actor: AuthContext,
    ) -> list[Evaluation]:
        """Create manual evaluations on a session.

        The stored rows carry no evaluator_version_id or task_id. A task
        principal creates into a session it owns or holds a grant
        covering.

        Args:
            session_id: Id of the session to create evaluations on.
            commands: Evaluations to create, in request order.
            actor: Caller context.

        Raises:
            TaskNotFound: A task principal names a task that no longer exists.
            TaskNotRunning: A task principal's task is not running.
            TaskAttemptMismatch: A task principal's token is fenced by an
                attempt the task has moved past.
            SessionNotFound: No session has this id.
            SessionAccessDenied: A task principal neither owns the session nor
                holds a direct session grant covering it.
            SessionNotEvaluatable: The session is in progress.
            DuplicateEvaluationNameInBatch: The request names the same
                evaluation twice.
            EvaluationNameConflict: A name in the batch already exists for
                the session.

        Returns:
            Stored evaluations in request order.
        """
        task = await check_task_running_attempt(actor, self._tasks)
        # Lock the session so a concurrent delete cannot land between this
        # read and the create insert, whose foreign key would otherwise fail.
        session = await self._sessions.get(
            session_id, include_payloads=False, exclusive=True
        )
        check_task_session_evaluate(session, actor, task)
        session.check_evaluate()
        seen: set[str] = set()
        for command in commands:
            if command.name in seen:
                raise DuplicateEvaluationNameInBatch(command.name)
            seen.add(command.name)
        evaluations = [
            Evaluation(
                owner_id=actor.account.id,
                session_id=session_id,
                name=command.name,
                data_type=command.data_type,
                score=command.score,
                value=command.value,
                explanation=command.explanation,
                passed=command.passed,
                min_score=command.min_score,
                max_score=command.max_score,
                target_score=command.target_score,
            )
            for command in commands
        ]
        return await self._repository.create_session_evaluations(
            session_id, evaluations
        )
