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
"""Evaluator expectation use cases."""

import uuid

from kitaru.api_models.v1.evaluator_expectation import ExpectationAgreement
from kitaru.server.application.interfaces.evaluator_expectation_repository import (
    EvaluatorExpectationRepository,
)
from kitaru.server.application.interfaces.plugin_repository import PluginRepository
from kitaru.server.application.interfaces.session_repository import SessionRepository
from kitaru.server.application.models.auth import AuthContext
from kitaru.server.application.models.evaluator_expectation import (
    EvaluatorExpectationCreate,
    EvaluatorExpectationFilter,
    EvaluatorExpectationUpdate,
)
from kitaru.server.domain.base import ValidationError
from kitaru.server.domain.evaluator_expectation import (
    CalibrationPair,
    CalibrationRow,
    EvaluatorCalibration,
    EvaluatorExpectation,
    EvaluatorExpectationNotFound,
    summarize_calibration,
)
from kitaru.server.domain.plugin import Plugin, PluginKind, PluginNotFound

MAX_CALIBRATION_ROWS = 1000

_AGREEMENT_ORDER: dict[ExpectationAgreement | None, int] = {
    ExpectationAgreement.MISMATCH: 0,
    ExpectationAgreement.INCOMPARABLE: 1,
    None: 2,
    ExpectationAgreement.MATCH: 3,
}


class EvaluatorExpectationService:
    """Evaluator expectation use cases."""

    def __init__(
        self,
        repository: EvaluatorExpectationRepository,
        plugin_repository: PluginRepository,
        session_repository: SessionRepository,
    ) -> None:
        """Initialize the service.

        Args:
            repository: Evaluator expectation repository.
            plugin_repository: Plugin repository, to resolve the evaluator
                and its versions.
            session_repository: Session repository, to validate the expected
                session.
        """
        self._repository = repository
        self._plugins = plugin_repository
        self._sessions = session_repository

    async def _get_evaluator(self, evaluator_id: uuid.UUID) -> Plugin:
        """Load an evaluator by id.

        Args:
            evaluator_id: Id of the evaluator.

        Raises:
            PluginNotFound: No evaluator has this id.

        Returns:
            Stored evaluator.
        """
        plugin = await self._plugins.get(evaluator_id)
        if plugin.kind is not PluginKind.EVALUATOR:
            raise PluginNotFound(evaluator_id)
        return plugin

    async def _get_expectation(
        self, evaluator_id: uuid.UUID, expectation_id: uuid.UUID
    ) -> EvaluatorExpectation:
        """Load an expectation of an evaluator by id.

        Args:
            evaluator_id: Id of the evaluator.
            expectation_id: Id of the evaluator expectation.

        Raises:
            EvaluatorExpectationNotFound: The evaluator has no expectation
                with this id.

        Returns:
            Stored evaluator expectation.
        """
        expectation = await self._repository.get(expectation_id)
        if expectation.evaluator_id != evaluator_id:
            raise EvaluatorExpectationNotFound(expectation_id)
        return expectation

    async def create_expectation(
        self,
        evaluator_id: uuid.UUID,
        command: EvaluatorExpectationCreate,
        actor: AuthContext,
    ) -> EvaluatorExpectation:
        """Create an expectation of an evaluator for a session.

        Args:
            evaluator_id: Id of the evaluator.
            command: Session, name, and expected result.
            actor: Caller context.

        Raises:
            PluginNotFound: No evaluator has this id.
            SessionNotFound: No session has the command's session id.
            SessionNotEvaluatable: The session is in progress.
            ValidationError: The evaluator is scoped to a different agent
                than the session's.
            InvalidEvaluatorExpectation: The expected result is incomplete.
            DuplicateEvaluatorExpectation: The evaluator already has an
                expectation for the session and name.

        Returns:
            Created evaluator expectation.
        """
        evaluator = await self._get_evaluator(evaluator_id)
        session = await self._sessions.get(command.session_id, include_payloads=False)
        session.check_evaluate()
        if evaluator.agent_id is not None and evaluator.agent_id != session.agent_id:
            raise ValidationError(
                f"Evaluator '{evaluator.name}' is scoped to a different agent"
            )
        expectation = EvaluatorExpectation(
            owner_id=actor.account.id,
            evaluator_id=evaluator_id,
            session_id=command.session_id,
            name=command.name,
            score=command.score,
            value=command.value,
            passed=command.passed,
            tolerance=command.tolerance,
            note=command.note,
        )
        return await self._repository.create(expectation)

    async def list_expectations(
        self, expectation_filter: EvaluatorExpectationFilter, actor: AuthContext
    ) -> tuple[list[EvaluatorExpectation], str | None]:
        """List the expectations of an evaluator matching a filter.

        Args:
            expectation_filter: Filter and pagination parameters.
            actor: Caller context.

        Raises:
            PluginNotFound: No evaluator has the filter's evaluator id.

        Returns:
            Page of matching evaluator expectations and the next cursor.
        """
        _ = actor
        await self._get_evaluator(expectation_filter.evaluator_id)
        return await self._repository.query(expectation_filter)

    async def update_expectation(
        self,
        evaluator_id: uuid.UUID,
        expectation_id: uuid.UUID,
        command: EvaluatorExpectationUpdate,
        actor: AuthContext,
    ) -> EvaluatorExpectation:
        """Partially update an expectation of an evaluator.

        Args:
            evaluator_id: Id of the evaluator.
            expectation_id: Id of the evaluator expectation.
            command: Fields to change, built from the request's set fields.
            actor: Caller context.

        Raises:
            EvaluatorExpectationNotFound: The evaluator has no expectation
                with this id.
            InvalidEvaluatorExpectation: The resulting expected result is
                incomplete.

        Returns:
            Updated evaluator expectation.
        """
        _ = actor
        expectation = await self._get_expectation(evaluator_id, expectation_id)
        fields = command.model_fields_set
        expectation = expectation.update_expected(
            score=command.score if "score" in fields else expectation.score,
            value=command.value if "value" in fields else expectation.value,
            passed=command.passed if "passed" in fields else expectation.passed,
            tolerance=command.tolerance
            if "tolerance" in fields
            else expectation.tolerance,
        )
        if "note" in fields:
            expectation.update_note(command.note)
        return await self._repository.update(expectation)

    async def delete_expectation(
        self, evaluator_id: uuid.UUID, expectation_id: uuid.UUID, actor: AuthContext
    ) -> None:
        """Delete an expectation of an evaluator.

        Args:
            evaluator_id: Id of the evaluator.
            expectation_id: Id of the evaluator expectation.
            actor: Caller context.

        Raises:
            EvaluatorExpectationNotFound: The evaluator has no expectation
                with this id.
        """
        _ = actor
        await self._get_expectation(evaluator_id, expectation_id)
        await self._repository.delete(expectation_id)

    async def list_unscored_sessions(
        self, evaluator_id: uuid.UUID, version: int, actor: AuthContext
    ) -> tuple[Plugin, dict[uuid.UUID, list[uuid.UUID]]]:
        """List the expected sessions an evaluator version has not scored.

        Args:
            evaluator_id: Id of the evaluator.
            version: Version number.
            actor: Caller context.

        Raises:
            PluginNotFound: No evaluator has this id.
            PluginVersionNotFound: The evaluator has no version with this
                number.

        Returns:
            Evaluator, and the ids of the sessions holding an expectation
            of it and no evaluation of the version, grouped by agent id.
        """
        _ = actor
        evaluator = await self._get_evaluator(evaluator_id)
        evaluator_version = await self._plugins.get_version(evaluator_id, version)
        grouped: dict[uuid.UUID, list[uuid.UUID]] = {}
        for session_id, agent_id in await self._repository.list_unscored_sessions(
            evaluator_id, evaluator_version.id
        ):
            grouped.setdefault(agent_id, []).append(session_id)
        return evaluator, grouped

    async def _list_named_pairs(
        self, evaluator_id: uuid.UUID, version: int, name: str | None
    ) -> tuple[list[str], list[CalibrationPair]]:
        """Pair an evaluator's expectations with a version's evaluations.

        Args:
            evaluator_id: Id of the evaluator.
            version: Version number.
            name: Evaluation name to keep, None keeps every name.

        Raises:
            PluginVersionNotFound: The evaluator has no version with this
                number.

        Returns:
            Every evaluation name the evaluator has an expectation for, and
            the pairs of the kept names.
        """
        evaluator_version = await self._plugins.get_version(evaluator_id, version)
        pairs = await self._repository.list_calibration_pairs(
            evaluator_id, evaluator_version.id
        )
        names = sorted({pair.expectation.name for pair in pairs})
        if name is not None:
            pairs = [pair for pair in pairs if pair.expectation.name == name]
        return names, pairs

    async def get_calibration(
        self,
        evaluator_id: uuid.UUID,
        version: int,
        name: str | None,
        compared_version: int | None,
        actor: AuthContext,
    ) -> EvaluatorCalibration:
        """Compare an evaluator version's evaluations with its expectations.

        Rows are ordered mismatches first, then incomparable, unscored, and
        matching ones, and capped at MAX_CALIBRATION_ROWS. The summaries
        cover every expectation, including rows beyond the cap.

        Args:
            evaluator_id: Id of the evaluator.
            version: Version number.
            name: Evaluation name to calibrate, None covers every name.
            compared_version: Second version number to compare alongside.
            actor: Caller context.

        Raises:
            PluginNotFound: No evaluator has this id.
            PluginVersionNotFound: The evaluator has no version with one of
                the version numbers.

        Returns:
            Evaluator calibration.
        """
        _ = actor
        evaluator = await self._get_evaluator(evaluator_id)
        names, pairs = await self._list_named_pairs(evaluator_id, version, name)
        compared: dict[uuid.UUID, CalibrationPair] = {}
        compared_summary = None
        if compared_version is not None:
            _, compared_pairs = await self._list_named_pairs(
                evaluator_id, compared_version, name
            )
            compared = {pair.expectation.id: pair for pair in compared_pairs}
            compared_summary = summarize_calibration(compared_pairs)
        rows = []
        for pair in pairs:
            compared_pair = compared.get(pair.expectation.id)
            rows.append(
                CalibrationRow(
                    expectation=pair.expectation,
                    evaluation=pair.evaluation,
                    agreement=pair.agreement,
                    compared_evaluation=compared_pair.evaluation
                    if compared_pair is not None
                    else None,
                    compared_agreement=compared_pair.agreement
                    if compared_pair is not None
                    else None,
                )
            )
        rows.sort(key=lambda row: _AGREEMENT_ORDER[row.agreement])
        return EvaluatorCalibration(
            evaluator_name=evaluator.name,
            version=version,
            compared_version=compared_version,
            names=names,
            summary=summarize_calibration(pairs),
            compared_summary=compared_summary,
            rows=rows[:MAX_CALIBRATION_ROWS],
            truncated=len(rows) > MAX_CALIBRATION_ROWS,
        )
