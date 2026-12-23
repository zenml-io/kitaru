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
"""Evaluator expectation repository backed by the application database."""

import uuid
from collections.abc import Mapping

from sqlalchemy import func, select, update

from kitaru.api_models.v1.evaluator_expectation import (
    ExpectationSplit,
    ExpectationStatus,
)
from kitaru.server.adapters.db.filtering import FilterBinding, compile_filter_expression
from kitaru.server.adapters.db.orm.evaluation import EvaluationORM
from kitaru.server.adapters.db.orm.evaluator_expectation import (
    EVALUATOR_EXPECTATION_EVALUATOR_ID_FOREIGN_KEY,
    EVALUATOR_EXPECTATION_EVALUATOR_ID_SESSION_ID_NAME_UNIQUE_CONSTRAINT,
    EVALUATOR_EXPECTATION_SESSION_ID_FOREIGN_KEY,
    EvaluatorExpectationORM,
)
from kitaru.server.adapters.db.orm.session import SessionORM
from kitaru.server.adapters.db.orm.task import TaskORM
from kitaru.server.adapters.db.pagination import IdOrder, paginate
from kitaru.server.adapters.db.repositories.base import BaseSQLRepository
from kitaru.server.adapters.db.repositories.evaluation_scoring import (
    get_scoring_conditions,
)
from kitaru.server.application.models.evaluator_expectation import (
    EvaluatorExpectationFilter,
)
from kitaru.server.domain.base import NotFoundError
from kitaru.server.domain.evaluator_expectation import (
    DEFAULT_PARAMS_HASH,
    CalibrationPair,
    DuplicateEvaluatorExpectation,
    EvaluatorExpectation,
    EvaluatorExpectationNotFound,
)
from kitaru.server.domain.plugin import PluginNotFound
from kitaru.server.domain.session import SessionNotFound

EVALUATOR_EXPECTATION_FILTER_BINDINGS: Mapping[str, FilterBinding] = {
    "id": EvaluatorExpectationORM.id,
    "session_id": EvaluatorExpectationORM.session_id,
    "name": EvaluatorExpectationORM.name,
    "status": EvaluatorExpectationORM.status,
    "source": EvaluatorExpectationORM.source,
    "split": EvaluatorExpectationORM.split,
}


class SQLEvaluatorExpectationRepository(BaseSQLRepository[EvaluatorExpectationORM]):
    """Evaluator expectation repository backed by the application database."""

    orm_class = EvaluatorExpectationORM

    def _not_found(self, entity_id: uuid.UUID) -> NotFoundError:
        """Build the not-found error for an id.

        Args:
            entity_id: Id of the missing row.

        Returns:
            Not-found error.
        """
        return EvaluatorExpectationNotFound(entity_id)

    async def create(self, expectation: EvaluatorExpectation) -> EvaluatorExpectation:
        """Persist a new evaluator expectation.

        Args:
            expectation: Evaluator expectation to store.

        Raises:
            PluginNotFound: No plugin has the expectation's evaluator id.
            SessionNotFound: No session has the expectation's session id.
            DuplicateEvaluatorExpectation: The evaluator already has an
                expectation for the session and name.

        Returns:
            Stored evaluator expectation with timestamps set.
        """
        row = EvaluatorExpectationORM.from_domain(expectation)
        await self._add(
            row,
            {
                EVALUATOR_EXPECTATION_EVALUATOR_ID_FOREIGN_KEY: lambda: PluginNotFound(
                    expectation.evaluator_id
                ),
                EVALUATOR_EXPECTATION_SESSION_ID_FOREIGN_KEY: lambda: SessionNotFound(
                    expectation.session_id
                ),
                EVALUATOR_EXPECTATION_EVALUATOR_ID_SESSION_ID_NAME_UNIQUE_CONSTRAINT: (
                    lambda: DuplicateEvaluatorExpectation(
                        expectation.name, expectation.session_id
                    )
                ),
            },
        )
        return row.to_domain()

    async def get(
        self, expectation_id: uuid.UUID, exclusive: bool = False
    ) -> EvaluatorExpectation:
        """Load an evaluator expectation by id.

        Args:
            expectation_id: Id of the evaluator expectation.
            exclusive: Whether to lock the row for the duration of the
                transaction.

        Raises:
            EvaluatorExpectationNotFound: No evaluator expectation has this id.

        Returns:
            Stored evaluator expectation.
        """
        row = await self._get_row(expectation_id, exclusive=exclusive)
        return row.to_domain()

    async def query(
        self, expectation_filter: EvaluatorExpectationFilter
    ) -> tuple[list[EvaluatorExpectation], str | None]:
        """Query evaluator expectations matching a filter.

        Args:
            expectation_filter: Filter and pagination parameters.

        Returns:
            Page of matching evaluator expectations and the next cursor.
        """
        statement = select(EvaluatorExpectationORM).where(
            EvaluatorExpectationORM.evaluator_id == expectation_filter.evaluator_id
        )
        if expectation_filter.expression is not None:
            statement = statement.where(
                compile_filter_expression(
                    expectation_filter.expression,
                    EVALUATOR_EXPECTATION_FILTER_BINDINGS,
                )
            )
        rows, next_cursor = await paginate(
            self._session,
            statement,
            expectation_filter,
            IdOrder(EvaluatorExpectationORM.id, expectation_filter.sort),
        )
        return [row.to_domain() for row in rows], next_cursor

    async def update(self, expectation: EvaluatorExpectation) -> EvaluatorExpectation:
        """Persist changes to an existing evaluator expectation.

        Args:
            expectation: Evaluator expectation with modified fields.

        Raises:
            EvaluatorExpectationNotFound: No evaluator expectation has this id.

        Returns:
            Stored evaluator expectation with the updated timestamp renewed.
        """
        row = await self._get_row(expectation.id)
        row.score = expectation.score
        row.value = expectation.value
        row.passed = expectation.passed
        row.tolerance = expectation.tolerance
        row.note = expectation.note
        row.status = expectation.status.value
        row.source = expectation.source.value
        await self._flush()
        return row.to_domain()

    async def delete(self, expectation_id: uuid.UUID) -> None:
        """Delete an evaluator expectation by id.

        Args:
            expectation_id: Id of the evaluator expectation.

        Raises:
            EvaluatorExpectationNotFound: No evaluator expectation has this id.
        """
        await self._delete_row(expectation_id)

    async def get_session_split(
        self, evaluator_id: uuid.UUID, session_id: uuid.UUID
    ) -> ExpectationSplit | None:
        """Get the set a session's expectations of an evaluator belong to.

        Args:
            evaluator_id: Id of the evaluator.
            session_id: Id of the session.

        Returns:
            Set of the session's earliest expectation, None when it has none.
        """
        # Order by the UUIDv7 id so the first row is the earliest expectation.
        # Sessions stored before sets were kept per session can hold several
        # sets, and the earliest one never changes as more expectations are
        # added, unlike the most common one.
        statement = (
            select(EvaluatorExpectationORM.split)
            .where(
                EvaluatorExpectationORM.evaluator_id == evaluator_id,
                EvaluatorExpectationORM.session_id == session_id,
            )
            .order_by(EvaluatorExpectationORM.id)
            .limit(1)
        )
        split = (await self._session.execute(statement)).scalar_one_or_none()
        return ExpectationSplit(split) if split is not None else None

    async def count_split_sessions(
        self,
        evaluator_id: uuid.UUID,
        name: str | None = None,
        passed: bool | None = None,
        value: str | None = None,
    ) -> dict[ExpectationSplit, int]:
        """Count the sessions with an expectation of an evaluator per set.

        Args:
            evaluator_id: Id of the evaluator.
            name: Result name to count, None counts every result.
            passed: Expected verdict to count, None counts any.
            value: Expected label to count, None counts any.

        Returns:
            Distinct sessions per set, sets without any left out.
        """
        statement = (
            select(
                EvaluatorExpectationORM.split,
                func.count(EvaluatorExpectationORM.session_id.distinct()),
            )
            .where(EvaluatorExpectationORM.evaluator_id == evaluator_id)
            .group_by(EvaluatorExpectationORM.split)
        )
        for column, expected in (
            (EvaluatorExpectationORM.name, name),
            (EvaluatorExpectationORM.passed, passed),
            (EvaluatorExpectationORM.value, value),
        ):
            if expected is not None:
                statement = statement.where(column == expected)
        rows = await self._session.execute(statement)
        return {ExpectationSplit(split): count for split, count in rows.tuples()}

    async def move_session(
        self,
        evaluator_id: uuid.UUID,
        session_id: uuid.UUID,
        split: ExpectationSplit,
    ) -> None:
        """Move every expectation of a session to another set.

        Args:
            evaluator_id: Id of the evaluator.
            session_id: Id of the session.
            split: Set to move the expectations to.
        """
        await self._session.execute(
            update(EvaluatorExpectationORM)
            .where(
                EvaluatorExpectationORM.evaluator_id == evaluator_id,
                EvaluatorExpectationORM.session_id == session_id,
            )
            .values(split=split.value)
        )

    async def lock_calibration(
        self, evaluator_version_id: uuid.UUID, split: ExpectationSplit
    ) -> None:
        """Lock calibration of an evaluator version on a set until commit.

        A transaction-scoped advisory lock rather than a row lock, so that
        recording evaluations of the version, whose foreign key takes a key
        share lock on the version row, never waits on a calibration.

        Args:
            evaluator_version_id: Id of the evaluator version.
            split: Set the expectations belong to.
        """
        await self._lock_advisory(
            f"evaluator-calibration:{evaluator_version_id}:{split.value}"
        )

    async def list_unscored_sessions(
        self,
        evaluator_id: uuid.UUID,
        evaluator_version_id: uuid.UUID,
        split: ExpectationSplit,
    ) -> list[tuple[uuid.UUID, uuid.UUID]]:
        """List the expected sessions an evaluator version has not scored.

        Args:
            evaluator_id: Id of the evaluator.
            evaluator_version_id: Id of the evaluator version.
            split: Set the expectations belong to.

        Returns:
            (session_id, agent_id) of every session holding a confirmed
            expectation of the evaluator in the set, no evaluation of the
            version run without params, and no pending or running evaluation
            task of the version without params, in session id order.
        """
        scored = (
            select(EvaluationORM.id)
            .where(
                EvaluationORM.session_id == EvaluatorExpectationORM.session_id,
                EvaluationORM.evaluator_version_id == evaluator_version_id,
                EvaluationORM.params_hash == DEFAULT_PARAMS_HASH,
            )
            .correlate(EvaluatorExpectationORM)
            .exists()
        )
        # A session whose scoring is still queued or running would be scored
        # twice by a second calibrate call before the first one finishes.
        scoring = (
            select(TaskORM.id)
            .where(
                TaskORM.input_session_id == EvaluatorExpectationORM.session_id,
                *get_scoring_conditions(evaluator_version_id),
            )
            .correlate(EvaluatorExpectationORM)
            .exists()
        )
        statement = (
            select(SessionORM.id, SessionORM.agent_id)
            .join(
                EvaluatorExpectationORM,
                EvaluatorExpectationORM.session_id == SessionORM.id,
            )
            .where(
                EvaluatorExpectationORM.evaluator_id == evaluator_id,
                EvaluatorExpectationORM.split == split.value,
                EvaluatorExpectationORM.status == ExpectationStatus.CONFIRMED.value,
                ~scored,
                ~scoring,
            )
            .distinct()
            .order_by(SessionORM.id)
        )
        rows = (await self._session.execute(statement)).all()
        return [(row[0], row[1]) for row in rows]

    async def list_scoring_job_ids(
        self,
        evaluator_id: uuid.UUID,
        evaluator_version_id: uuid.UUID,
        split: ExpectationSplit,
    ) -> list[uuid.UUID]:
        """List the jobs still scoring expected sessions with an evaluator version.

        Args:
            evaluator_id: Id of the evaluator.
            evaluator_version_id: Id of the evaluator version.
            split: Set the expectations belong to.

        Returns:
            Ids of the jobs holding a pending or running evaluation task of
            the version without params on a session holding a confirmed
            expectation of the evaluator in the set, in id order.
        """
        statement = (
            select(TaskORM.job_id)
            .join(
                EvaluatorExpectationORM,
                EvaluatorExpectationORM.session_id == TaskORM.input_session_id,
            )
            .where(
                EvaluatorExpectationORM.evaluator_id == evaluator_id,
                EvaluatorExpectationORM.split == split.value,
                EvaluatorExpectationORM.status == ExpectationStatus.CONFIRMED.value,
                *get_scoring_conditions(evaluator_version_id),
            )
            .distinct()
            .order_by(TaskORM.job_id)
        )
        return list((await self._session.scalars(statement)).all())

    async def list_calibration_pairs(
        self,
        evaluator_id: uuid.UUID,
        evaluator_version_id: uuid.UUID | None,
    ) -> list[CalibrationPair]:
        """Pair an evaluator's expectations with a version's evaluation.

        Args:
            evaluator_id: Id of the evaluator.
            evaluator_version_id: Id of the evaluator version, None pairs
                every expectation with no evaluation.

        Returns:
            Every expectation of the evaluator in every set in id order, each
            paired with the version's newest evaluation of the same session
            and name run without params.
        """
        if evaluator_version_id is None:
            expectations = await self._session.scalars(
                select(EvaluatorExpectationORM)
                .where(EvaluatorExpectationORM.evaluator_id == evaluator_id)
                .order_by(EvaluatorExpectationORM.id)
            )
            return [
                CalibrationPair(expectation=row.to_domain()) for row in expectations
            ]
        # Order by the UUIDv7 id because it sorts by creation time, which
        # makes the first row the version's newest evaluation.
        newest = (
            select(EvaluationORM.id)
            .where(
                EvaluationORM.session_id == EvaluatorExpectationORM.session_id,
                EvaluationORM.name == EvaluatorExpectationORM.name,
                EvaluationORM.evaluator_version_id == evaluator_version_id,
                EvaluationORM.params_hash == DEFAULT_PARAMS_HASH,
            )
            .order_by(EvaluationORM.id.desc())
            .limit(1)
            .correlate(EvaluatorExpectationORM)
            .scalar_subquery()
        )
        statement = (
            select(EvaluatorExpectationORM, EvaluationORM)
            .outerjoin(EvaluationORM, EvaluationORM.id == newest)
            .where(
                EvaluatorExpectationORM.evaluator_id == evaluator_id,
            )
            .order_by(EvaluatorExpectationORM.id)
        )
        rows = (await self._session.execute(statement)).all()
        return [
            CalibrationPair(
                expectation=row[0].to_domain(),
                evaluation=row[1].to_domain() if row[1] is not None else None,
            )
            for row in rows
        ]
