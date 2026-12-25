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
"""Calibration session repository backed by the application database."""

import uuid
from collections.abc import Sequence
from typing import Any, TypeVar

from sqlalchemy import (
    ColumnElement,
    Select,
    Subquery,
    case,
    func,
    null,
    select,
)
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.orm import load_only

from kitaru.api_models.v1.evaluation import EvaluationDataType
from kitaru.api_models.v1.evaluator_expectation import (
    ExpectationSplit,
    ExpectationStatus,
    SessionLabelStatus,
    SessionVerdict,
)
from kitaru.api_models.v1.session import SessionStatus
from kitaru.server.adapters.db.orm.evaluation import EvaluationORM
from kitaru.server.adapters.db.orm.evaluator_expectation import (
    EvaluatorExpectationORM,
)
from kitaru.server.adapters.db.orm.session import SessionORM
from kitaru.server.adapters.db.orm.tag import TagLinkORM, TagORM
from kitaru.server.adapters.db.pagination import IdOrder, paginate
from kitaru.server.application.models.calibration_session import (
    CalibrationSessionFilter,
)
from kitaru.server.domain.calibration_session import (
    CalibrationSession,
    CalibrationSessionCounts,
)
from kitaru.server.domain.evaluator_expectation import DEFAULT_PARAMS_HASH

SelectT = TypeVar("SelectT", bound=Select[*tuple[Any, ...]])

_FINISHED_STATUSES = (SessionStatus.COMPLETED.value, SessionStatus.FAILED.value)

_SessionScope = Select[uuid.UUID] | Sequence[uuid.UUID]


def _build_label_subquery(evaluator_id: uuid.UUID, sessions: _SessionScope) -> Subquery:
    """Build the per-session summary of an evaluator's expectations.

    Args:
        evaluator_id: Id of the evaluator.
        sessions: Sessions to summarize.

    Returns:
        Subquery with the session id, its set, and whether any expectation
        is still proposed, one row per session with an expectation.
    """
    # Every expectation of a session shares one set, so min picks that set.
    return (
        select(
            EvaluatorExpectationORM.session_id.label("session_id"),
            func.min(EvaluatorExpectationORM.split).label("split"),
            func.bool_or(
                EvaluatorExpectationORM.status == ExpectationStatus.PROPOSED.value
            ).label("proposed"),
        )
        .where(
            EvaluatorExpectationORM.evaluator_id == evaluator_id,
            EvaluatorExpectationORM.session_id.in_(sessions),
        )
        .group_by(EvaluatorExpectationORM.session_id)
        .subquery("labels")
    )


def _build_verdict_subquery(
    evaluator_version_id: uuid.UUID, sessions: _SessionScope
) -> Subquery:
    """Build the per-session verdict of an evaluator version.

    Args:
        evaluator_version_id: Id of the version.
        sessions: Sessions to give a verdict for.

    Returns:
        Subquery with the session id and its verdict, one row per session
        the version scored.
    """
    verdict = func.coalesce(
        EvaluationORM.passed,
        case(
            (
                EvaluationORM.data_type == EvaluationDataType.BOOL.value,
                EvaluationORM.numerical_value != 0,
            )
        ),
    )
    # Rank instead of DISTINCT ON, whose SQLAlchemy spelling differs between the
    # supported 2.0 and 2.1 releases. The UUIDv7 id sorts by creation time.
    ranked = (
        select(
            EvaluationORM.session_id,
            verdict.label("verdict"),
            func.row_number()
            .over(
                partition_by=(EvaluationORM.session_id, EvaluationORM.name),
                order_by=EvaluationORM.id.desc(),
            )
            .label("recency"),
        )
        .where(
            EvaluationORM.evaluator_version_id == evaluator_version_id,
            EvaluationORM.params_hash == DEFAULT_PARAMS_HASH,
            EvaluationORM.session_id.in_(sessions),
        )
        .subquery("ranked")
    )
    return (
        select(
            ranked.c.session_id,
            case(
                (func.bool_or(ranked.c.verdict.is_(False)), SessionVerdict.FAIL.value),
                (func.bool_or(ranked.c.verdict.is_(True)), SessionVerdict.PASS.value),
            ).label("verdict"),
        )
        .where(ranked.c.recency == 1)
        .group_by(ranked.c.session_id)
        .subquery("verdicts")
    )


class _Pool:
    """An agent's finished sessions joined to an evaluator's labels and verdicts."""

    def __init__(
        self,
        evaluator_id: uuid.UUID,
        evaluator_version_id: uuid.UUID | None,
        agent_id: uuid.UUID,
        session_filter: CalibrationSessionFilter,
        session_ids: Sequence[uuid.UUID] | None = None,
    ) -> None:
        """Build the joined subqueries and the filter predicates.

        Args:
            evaluator_id: Id of the evaluator.
            evaluator_version_id: Id of the version giving the verdict, None
                for no verdict.
            agent_id: Id of the agent.
            session_filter: Filters to apply.
            session_ids: Ids to narrow the pool to, None for all of it.
        """
        in_pool = [
            SessionORM.agent_id == agent_id,
            SessionORM.status.in_(_FINISHED_STATUSES),
        ]
        # Bound the label and verdict summaries to the pool's sessions, so
        # they never group the evaluator's or version's rows of other agents.
        scope: _SessionScope = (
            session_ids
            if session_ids is not None
            else select(SessionORM.id).where(*in_pool)
        )
        labels = _build_label_subquery(evaluator_id, scope)
        verdicts = (
            _build_verdict_subquery(evaluator_version_id, scope)
            if evaluator_version_id is not None
            else None
        )
        self._labels = labels
        self._verdicts = verdicts
        self.split = labels.c.split
        self.verdict: ColumnElement[Any] = (
            verdicts.c.verdict if verdicts is not None else null()
        )
        self.label_status = case(
            (labels.c.session_id.is_(None), SessionLabelStatus.NONE.value),
            (labels.c.proposed, SessionLabelStatus.PROPOSED.value),
            else_=SessionLabelStatus.CONFIRMED.value,
        )
        conditions: list[ColumnElement[bool]] = list(in_pool)
        if session_ids is not None:
            conditions.append(SessionORM.id.in_(session_ids))
        if session_filter.verdict is not None:
            conditions.append(self.verdict == session_filter.verdict.value)
        if session_filter.labeled is not None:
            is_confirmed = self.label_status == SessionLabelStatus.CONFIRMED.value
            conditions.append(is_confirmed if session_filter.labeled else ~is_confirmed)
        if session_filter.tag is not None:
            conditions.append(
                select(TagLinkORM.id)
                .join(TagORM, TagORM.id == TagLinkORM.tag_id)
                .where(
                    TagLinkORM.session_id == SessionORM.id,
                    TagORM.name == session_filter.tag,
                )
                .correlate(SessionORM)
                .exists()
            )
        self._conditions = conditions

    def apply(self, statement: SelectT) -> SelectT:
        """Restrict a select to the filtered pool.

        Args:
            statement: Select of session columns and pool columns.

        Returns:
            Select over the pool's sessions, unordered.
        """
        statement = statement.select_from(SessionORM).outerjoin(
            self._labels, self._labels.c.session_id == SessionORM.id
        )
        if self._verdicts is not None:
            statement = statement.outerjoin(
                self._verdicts, self._verdicts.c.session_id == SessionORM.id
            )
        return statement.where(*self._conditions)


class SQLCalibrationSessionRepository:
    """Calibration session repository backed by the application database."""

    def __init__(self, session: AsyncSession) -> None:
        """Initialize the repository.

        Args:
            session: Database session.
        """
        self._session = session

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
        pool = _Pool(evaluator_id, evaluator_version_id, agent_id, session_filter)
        statement = pool.apply(select(SessionORM)).options(
            load_only(
                SessionORM.id, SessionORM.name, SessionORM.number, SessionORM.created
            )
        )
        rows, next_cursor = await paginate(
            self._session,
            statement,
            session_filter,
            IdOrder(SessionORM.id, session_filter.sort),
        )
        if not rows:
            return [], next_cursor
        # The page already passed the filters, so the narrowed pool needs none.
        annotations = await self._load_annotations(
            _Pool(
                evaluator_id,
                evaluator_version_id,
                agent_id,
                CalibrationSessionFilter(),
                [row.id for row in rows],
            )
        )
        items = []
        for row in rows:
            # A session deleted between the two reads has no annotation.
            if row.id not in annotations:
                continue
            split, label_status, verdict = annotations[row.id]
            items.append(
                CalibrationSession(
                    session_id=row.id,
                    title=row.name,
                    number=row.number,
                    created=row.created,
                    split=ExpectationSplit(split) if split is not None else None,
                    label_status=SessionLabelStatus(label_status),
                    verdict=SessionVerdict(verdict) if verdict is not None else None,
                )
            )
        return items, next_cursor

    async def _load_annotations(
        self, pool: _Pool
    ) -> dict[uuid.UUID, tuple[str | None, str, str | None]]:
        """Load the set, label status, and verdict of a page's sessions.

        Args:
            pool: Pool narrowed to the page's sessions.

        Returns:
            Set, label status, and verdict by session id.
        """
        statement = pool.apply(
            select(SessionORM.id, pool.split, pool.label_status, pool.verdict)
        )
        rows = (await self._session.execute(statement)).all()
        return {row[0]: (row[1], row[2], row[3]) for row in rows}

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
        pool = _Pool(evaluator_id, evaluator_version_id, agent_id, session_filter)
        statement = pool.apply(
            select(
                func.count(),
                func.count().filter(
                    pool.label_status == SessionLabelStatus.CONFIRMED.value
                ),
                func.count().filter(pool.label_status == SessionLabelStatus.NONE.value),
                func.count().filter(pool.verdict == SessionVerdict.PASS.value),
                func.count().filter(pool.verdict == SessionVerdict.FAIL.value),
            )
        )
        total, labeled, unlabeled, passed, failed = (
            await self._session.execute(statement)
        ).one()
        return CalibrationSessionCounts(
            total=total,
            labeled=labeled,
            unlabeled=unlabeled,
            passed=passed,
            failed=failed,
        )
