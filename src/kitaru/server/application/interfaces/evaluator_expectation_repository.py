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
"""Evaluator expectation repository interface."""

import uuid
from typing import Protocol

from kitaru.api_models.v1.evaluator_expectation import ExpectationSplit
from kitaru.server.application.models.evaluator_expectation import (
    EvaluatorExpectationFilter,
)
from kitaru.server.domain.evaluator_expectation import (
    CalibrationPair,
    EvaluatorExpectation,
)


class EvaluatorExpectationRepository(Protocol):
    """Evaluator expectation persistence operations."""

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
        ...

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
        ...

    async def query(
        self, expectation_filter: EvaluatorExpectationFilter
    ) -> tuple[list[EvaluatorExpectation], str | None]:
        """Query evaluator expectations matching a filter.

        Args:
            expectation_filter: Filter and pagination parameters.

        Returns:
            Page of matching evaluator expectations and the next cursor.
        """
        ...

    async def update(self, expectation: EvaluatorExpectation) -> EvaluatorExpectation:
        """Persist changes to an existing evaluator expectation.

        Args:
            expectation: Evaluator expectation with modified fields.

        Raises:
            EvaluatorExpectationNotFound: No evaluator expectation has this id.

        Returns:
            Stored evaluator expectation with the updated timestamp renewed.
        """
        ...

    async def delete(self, expectation_id: uuid.UUID) -> None:
        """Delete an evaluator expectation by id.

        Args:
            expectation_id: Id of the evaluator expectation.

        Raises:
            EvaluatorExpectationNotFound: No evaluator expectation has this id.
        """
        ...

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
        ...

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
        ...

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
        ...

    async def lock_calibration(
        self, evaluator_version_id: uuid.UUID, split: ExpectationSplit
    ) -> None:
        """Lock calibration of an evaluator version on a set until commit.

        Args:
            evaluator_version_id: Id of the evaluator version.
            split: Set the expectations belong to.
        """
        ...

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
        ...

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
        ...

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
        ...
