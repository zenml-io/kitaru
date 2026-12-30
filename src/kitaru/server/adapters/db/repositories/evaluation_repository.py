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
"""SQL evaluation repository."""

import uuid
from collections.abc import Mapping, Sequence

from sqlalchemy import ColumnElement, func, select
from sqlalchemy.exc import IntegrityError

from kitaru.server.adapters.db.errors import violated_constraint
from kitaru.server.adapters.db.filtering import (
    FilterBinding,
    build_scope_condition_binding,
    compile_filter_expression,
)
from kitaru.server.adapters.db.orm.cohort_version import CohortVersionORM
from kitaru.server.adapters.db.orm.cohort_version_session import (
    CohortVersionSessionORM,
)
from kitaru.server.adapters.db.orm.evaluation import (
    EVALUATION_SESSION_ID_NAME_UNIQUE_INDEX,
    EvaluationORM,
)
from kitaru.server.adapters.db.orm.plugin import PluginORM, PluginVersionORM
from kitaru.server.adapters.db.orm.replay import ReplayORM
from kitaru.server.adapters.db.orm.replay_evaluation import ReplayEvaluationORM
from kitaru.server.adapters.db.orm.session import SessionORM
from kitaru.server.adapters.db.pagination import IdOrder, paginate
from kitaru.server.adapters.db.repositories.base import BaseSQLRepository
from kitaru.server.application.interfaces.evaluation_repository import (
    EvaluationIdentity,
    EvaluationWithEvaluator,
)
from kitaru.server.application.models.evaluation import EvaluationFilter
from kitaru.server.domain.base import NotFoundError
from kitaru.server.domain.evaluation import (
    Evaluation,
    EvaluationNameConflict,
    EvaluationNotFound,
)
from kitaru.server.domain.plugin import PluginVersionIdNotFound
from kitaru.server.filtering import FilterCondition

EvaluatorInfo = tuple[str, int]


# Sessions hang off a cohort version, so a cohort scope spans every version of
# the cohort rather than only its latest.
_scopes_to_cohort = build_scope_condition_binding(
    local_column=CohortVersionSessionORM.cohort_version_id,
    related_key=CohortVersionORM.id,
    scope_column=CohortVersionORM.cohort_id,
)

# A linked evaluation's run is the run of the replay it is linked to.
_scopes_to_experiment_run = build_scope_condition_binding(
    local_column=ReplayEvaluationORM.replay_id,
    related_key=ReplayORM.id,
    scope_column=ReplayORM.experiment_run_id,
)

_scopes_to_replay = build_scope_condition_binding(
    local_column=EvaluationORM.id,
    related_key=ReplayEvaluationORM.evaluation_id,
    scope_column=ReplayEvaluationORM.replay_id,
)


def _compile_cohort_condition(condition: FilterCondition) -> ColumnElement[bool]:
    """Compile a cohort scope condition into a session membership predicate.

    Args:
        condition: Validated cohort condition.

    Returns:
        SQL predicate.
    """
    memberships = (
        select(CohortVersionSessionORM.session_id)
        .where(
            CohortVersionSessionORM.session_id == EvaluationORM.session_id,
            _scopes_to_cohort(condition),
        )
        .correlate(EvaluationORM)
    )
    return memberships.exists()


def _compile_experiment_run_condition(
    condition: FilterCondition,
) -> ColumnElement[bool]:
    """Compile an experiment run scope condition into a replay link predicate.

    Args:
        condition: Validated experiment run condition.

    Returns:
        SQL predicate.
    """
    # Scoped through the replay link table, so a linked adopted row matches
    # and a standalone task-born row, never linked to a replay, does not.
    linked_evaluations = (
        select(ReplayEvaluationORM.evaluation_id)
        .where(
            ReplayEvaluationORM.evaluation_id == EvaluationORM.id,
            _scopes_to_experiment_run(condition),
        )
        .correlate(EvaluationORM)
    )
    return linked_evaluations.exists()


EVALUATION_FILTER_BINDINGS: Mapping[str, FilterBinding] = {
    "id": EvaluationORM.id,
    "session_id": EvaluationORM.session_id,
    "task_id": EvaluationORM.task_id,
    "evaluator_version_id": EvaluationORM.evaluator_version_id,
    "name": EvaluationORM.name,
    "data_type": EvaluationORM.data_type,
    "agent_id": build_scope_condition_binding(
        local_column=EvaluationORM.session_id,
        related_key=SessionORM.id,
        scope_column=SessionORM.agent_id,
    ),
    "cohort_id": _compile_cohort_condition,
    "experiment_run_id": _compile_experiment_run_condition,
    "replay_id": _scopes_to_replay,
}


class SQLEvaluationRepository(BaseSQLRepository[EvaluationORM]):
    """Evaluation repository backed by the application database."""

    orm_class = EvaluationORM

    def _not_found(self, entity_id: uuid.UUID) -> NotFoundError:
        """Build the not-found error for an id.

        Args:
            entity_id: Id of the missing row.

        Returns:
            Not-found error.
        """
        return EvaluationNotFound(entity_id)

    async def _load_evaluators(
        self, version_ids: set[uuid.UUID]
    ) -> dict[uuid.UUID, EvaluatorInfo]:
        """Bulk-load evaluator name and version for a set of plugin version ids.

        Args:
            version_ids: Ids of the referenced plugin versions.

        Returns:
            Evaluator (name, version) pairs keyed by plugin version id,
            missing ids omitted.
        """
        if not version_ids:
            return {}
        statement = (
            select(PluginVersionORM.id, PluginORM.name, PluginVersionORM.version)
            .join(PluginORM, PluginORM.id == PluginVersionORM.plugin_id)
            .where(PluginVersionORM.id.in_(version_ids))
        )
        rows = (await self._session.execute(statement)).all()
        return {row.id: (row.name, row.version) for row in rows}

    async def get(self, evaluation_id: uuid.UUID) -> EvaluationWithEvaluator:
        """Load an evaluation by id, joined with its evaluator name and version.

        One statement carries both, unlike the bulk lookup ``query()`` uses,
        since there is exactly one row to join here.

        Args:
            evaluation_id: Id of the evaluation.

        Raises:
            EvaluationNotFound: No evaluation has this id.

        Returns:
            Stored evaluation paired with its evaluator name and version,
            both ``None`` on a manual evaluation.
        """
        statement = (
            select(EvaluationORM, PluginORM.name, PluginVersionORM.version)
            .outerjoin(
                PluginVersionORM,
                PluginVersionORM.id == EvaluationORM.evaluator_version_id,
            )
            .outerjoin(PluginORM, PluginORM.id == PluginVersionORM.plugin_id)
            .where(EvaluationORM.id == evaluation_id)
        )
        row = (await self._session.execute(statement)).one_or_none()
        if row is None:
            raise EvaluationNotFound(evaluation_id)
        evaluation_row, evaluator_name, evaluator_version = row
        return EvaluationWithEvaluator(
            evaluation_row.to_domain(), evaluator_name, evaluator_version
        )

    async def query(
        self, evaluation_filter: EvaluationFilter
    ) -> tuple[list[EvaluationWithEvaluator], str | None]:
        """Query evaluations matching a filter.

        Args:
            evaluation_filter: Filter and pagination parameters.

        Returns:
            Page of matching evaluations, each paired with its evaluator name
            and version, and the next cursor.
        """
        statement = select(EvaluationORM)
        if evaluation_filter.expression is not None:
            statement = statement.where(
                compile_filter_expression(
                    evaluation_filter.expression, EVALUATION_FILTER_BINDINGS
                )
            )
        rows, next_cursor = await paginate(
            self._session,
            statement,
            evaluation_filter,
            IdOrder(EvaluationORM.id, evaluation_filter.sort),
        )
        version_ids = {
            row.evaluator_version_id
            for row in rows
            if row.evaluator_version_id is not None
        }
        evaluators = await self._load_evaluators(version_ids)
        items = [
            EvaluationWithEvaluator(
                row.to_domain(),
                *evaluators.get(row.evaluator_version_id, (None, None)),
            )
            for row in rows
        ]
        return items, next_cursor

    async def create_session_evaluations(
        self, session_id: uuid.UUID, evaluations: list[Evaluation]
    ) -> list[Evaluation]:
        """Insert manual evaluations into a session.

        ``evaluator_version_id`` and ``task_id`` stay null for every row this
        writes.

        Args:
            session_id: Id of the session the evaluations belong to.
            evaluations: Fully resolved evaluations to store, in request
                order.

        Raises:
            EvaluationNameConflict: A name in the batch already exists for
                the session.

        Returns:
            Stored evaluations in request order.
        """
        if not evaluations:
            return []
        rows = [
            EvaluationORM(**EvaluationORM.column_values(evaluation))
            for evaluation in evaluations
        ]
        try:
            await self._add_all(rows)
        except IntegrityError as exc:
            if violated_constraint(exc) != EVALUATION_SESSION_ID_NAME_UNIQUE_INDEX:
                raise
            existing = await self._session.scalars(
                select(EvaluationORM.name).where(
                    EvaluationORM.session_id == session_id,
                    EvaluationORM.evaluator_version_id.is_(None),
                    EvaluationORM.name.in_([e.name for e in evaluations]),
                )
            )
            existing_names = set(existing.all())
            conflict_name = next(
                (e.name for e in evaluations if e.name in existing_names),
                evaluations[0].name,
            )
            raise EvaluationNameConflict(conflict_name, session_id) from exc
        return [row.to_domain() for row in rows]

    async def create_task_evaluations(
        self, evaluations: list[Evaluation], replay_id: uuid.UUID | None
    ) -> list[Evaluation]:
        """Insert evaluation rows produced by a completed evaluator task.

        Args:
            evaluations: Fully resolved evaluations to store, in result order.
            replay_id: Replay to link each stored row to, ``None`` for a
                standalone evaluation batch.

        Raises:
            PluginVersionIdNotFound: No plugin version has the evaluator
                version id, including one deleted concurrently with the task
                it scored.

        Returns:
            Stored evaluations in result order.
        """
        if not evaluations:
            return []
        evaluator_version_id = evaluations[0].evaluator_version_id
        if evaluator_version_id is not None:
            exists = await self._session.scalar(
                select(PluginVersionORM.id).where(
                    PluginVersionORM.id == evaluator_version_id
                )
            )
            if exists is None:
                raise PluginVersionIdNotFound(evaluator_version_id)
        rows = [
            EvaluationORM(**EvaluationORM.column_values(evaluation))
            for evaluation in evaluations
        ]
        await self._add_all(rows)
        if replay_id is not None:
            self._session.add_all(
                ReplayEvaluationORM(replay_id=replay_id, evaluation_id=row.id)
                for row in rows
            )
            await self._flush()
        return [row.to_domain() for row in rows]

    async def get_latest_evaluation_ids_by_identity(
        self, session_ids: Sequence[uuid.UUID]
    ) -> dict[EvaluationIdentity, list[uuid.UUID]]:
        """Read the latest invocation's evaluation ids per identity.

        An identity is (session, evaluator version, params hash). Only rows
        carrying an evaluator version id, a params hash, and an invocation
        id are considered, and every row sharing the latest invocation id
        for an identity is returned, not just one.

        Args:
            session_ids: Ids of the candidate sessions.

        Returns:
            Evaluation ids of the latest invocation keyed by (session_id,
            evaluator_version_id, params_hash), identities without a match
            omitted.
        """
        if not session_ids:
            return {}
        ranked = (
            select(
                EvaluationORM.session_id,
                EvaluationORM.evaluator_version_id,
                EvaluationORM.params_hash,
                EvaluationORM.invocation_id,
                EvaluationORM.id,
                func.first_value(EvaluationORM.invocation_id)
                .over(
                    partition_by=(
                        EvaluationORM.session_id,
                        EvaluationORM.evaluator_version_id,
                        EvaluationORM.params_hash,
                    ),
                    order_by=(EvaluationORM.created.desc(), EvaluationORM.id.desc()),
                )
                .label("latest_invocation_id"),
            )
            .where(
                EvaluationORM.session_id.in_(session_ids),
                EvaluationORM.evaluator_version_id.is_not(None),
                EvaluationORM.params_hash.is_not(None),
                EvaluationORM.invocation_id.is_not(None),
            )
            .subquery()
        )
        statement = (
            select(
                ranked.c.session_id,
                ranked.c.evaluator_version_id,
                ranked.c.params_hash,
                ranked.c.id,
            )
            .where(ranked.c.invocation_id == ranked.c.latest_invocation_id)
            .order_by(
                ranked.c.session_id,
                ranked.c.evaluator_version_id,
                ranked.c.params_hash,
                ranked.c.id,
            )
        )
        rows = (await self._session.execute(statement)).all()
        result: dict[EvaluationIdentity, list[uuid.UUID]] = {}
        for session_id, evaluator_version_id, params_hash, evaluation_id in rows:
            identity = (session_id, evaluator_version_id, params_hash)
            result.setdefault(identity, []).append(evaluation_id)
        return result

    async def add_replay_links(
        self, links: Sequence[tuple[uuid.UUID, uuid.UUID]]
    ) -> None:
        """Link replays to evaluations they adopted instead of re-running.

        Args:
            links: (replay_id, evaluation_id) pairs to link.
        """
        if not links:
            return
        self._session.add_all(
            ReplayEvaluationORM(replay_id=replay_id, evaluation_id=evaluation_id)
            for replay_id, evaluation_id in links
        )
        await self._flush()

    async def list_replay_evaluations(
        self, replay_ids: Sequence[uuid.UUID]
    ) -> list[tuple[uuid.UUID, EvaluationWithEvaluator]]:
        """Load the evaluations linked to a set of replays.

        Args:
            replay_ids: Ids of the replays.

        Returns:
            (replay_id, evaluation) pairs ordered by replay id then
            evaluation id, each evaluation paired with its evaluator name
            and version.
        """
        if not replay_ids:
            return []
        statement = (
            select(ReplayEvaluationORM.replay_id, EvaluationORM)
            .join(EvaluationORM, EvaluationORM.id == ReplayEvaluationORM.evaluation_id)
            .where(ReplayEvaluationORM.replay_id.in_(replay_ids))
            .order_by(ReplayEvaluationORM.replay_id, EvaluationORM.id)
        )
        rows = (await self._session.execute(statement)).all()
        version_ids = {
            row.evaluator_version_id
            for _, row in rows
            if row.evaluator_version_id is not None
        }
        evaluators = await self._load_evaluators(version_ids)
        return [
            (
                replay_id,
                EvaluationWithEvaluator(
                    row.to_domain(),
                    *evaluators.get(row.evaluator_version_id, (None, None)),
                ),
            )
            for replay_id, row in rows
        ]

    async def list_by_session_ids(
        self, session_ids: Sequence[uuid.UUID]
    ) -> list[EvaluationWithEvaluator]:
        """Load every evaluation of the given sessions, newest first.

        Args:
            session_ids: Ids of the sessions.

        Returns:
            Matching evaluations ordered by id descending, each paired with
            its evaluator name and version.
        """
        if not session_ids:
            return []
        statement = (
            select(EvaluationORM)
            .where(EvaluationORM.session_id.in_(session_ids))
            .order_by(EvaluationORM.id.desc())
        )
        rows = (await self._session.scalars(statement)).all()
        version_ids = {
            row.evaluator_version_id
            for row in rows
            if row.evaluator_version_id is not None
        }
        evaluators = await self._load_evaluators(version_ids)
        return [
            EvaluationWithEvaluator(
                row.to_domain(),
                *evaluators.get(row.evaluator_version_id, (None, None)),
            )
            for row in rows
        ]
