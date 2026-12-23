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

import random
import uuid

from kitaru.api_models.v1.evaluator_expectation import (
    ExpectationSplit,
    ExpectationStatus,
)
from kitaru.api_models.v1.evaluator_spec import EvaluatorSpecOrigin
from kitaru.api_models.v1.plugin import PluginVersionState
from kitaru.server.application.interfaces.calibration_root_cause_repository import (
    CalibrationRootCauseRepository,
)
from kitaru.server.application.interfaces.evaluator_expectation_repository import (
    EvaluatorExpectationRepository,
)
from kitaru.server.application.interfaces.plugin_repository import PluginRepository
from kitaru.server.application.interfaces.session_repository import SessionRepository
from kitaru.server.application.models.auth import AuthContext
from kitaru.server.application.models.evaluator_expectation import (
    CalibrationBacklog,
    EvaluatorExpectationCreate,
    EvaluatorExpectationFilter,
    EvaluatorExpectationUpdate,
)
from kitaru.server.application.models.plugin import PluginVersionFilter
from kitaru.server.application.services.calibration_root_cause_service import (
    SplitAssignments,
    load_calibration_assignments,
)
from kitaru.server.application.services.plugin_resolution import get_evaluator
from kitaru.server.domain.base import ValidationError
from kitaru.server.domain.calibration_comparison import (
    CALIBRATION_SPLITS,
    SplitPairs,
    SplitSummaries,
    compare_calibration,
    group_calibration_pairs,
)
from kitaru.server.domain.calibration_status import (
    MIN_CALIBRATION_LABELS,
    MIN_CATEGORY_LABELS,
    MIN_VERDICT_LABELS,
    EvaluatorCalibrationStatus,
    get_evaluator_calibration_status,
)
from kitaru.server.domain.evaluator_expectation import (
    EvaluatorCalibration,
    EvaluatorExpectation,
    EvaluatorExpectationNotFound,
    HiddenProposalNotConfirmable,
    InvalidEvaluatorExpectation,
)
from kitaru.server.domain.plugin import (
    Plugin,
    PluginVersion,
)
from kitaru.server.utils import paginate_all

MAX_CALIBRATION_ROWS = 1000

# Share of new sessions assigned to each set when the caller names none.
DEFAULT_SPLIT_WEIGHTS: dict[ExpectationSplit, int] = {
    ExpectationSplit.TRAIN: 20,
    ExpectationSplit.VALIDATION: 50,
    ExpectationSplit.TEST: 30,
}

# Test sessions an evaluator needs before its measured agreement says much.
MIN_TEST_SESSIONS = MIN_CALIBRATION_LABELS


def _pick_split(
    session_counts: dict[ExpectationSplit, int],
    answer_counts: dict[ExpectationSplit, int] | None,
    minimum: int,
) -> ExpectationSplit:
    """Pick the set of a session no caller named one for.

    Args:
        session_counts: Sessions with an expectation of the evaluator, per set.
        answer_counts: Sessions expecting the same answer, per set. None for
            a score, which has no fixed answers.
        minimum: Test sessions the answer needs.

    Returns:
        Test once the evaluator has enough sessions to calibrate on but too
        few of them, or of this answer, in test. Else the set furthest below
        its share of the answer, or for a score one at random, both weighted
        by DEFAULT_SPLIT_WEIGHTS.
    """
    # No version has learned from a session added after the first ones, so it
    # can go to test.
    if sum(session_counts.values()) >= MIN_CALIBRATION_LABELS and (
        session_counts.get(ExpectationSplit.TEST, 0) < MIN_TEST_SESSIONS
        or (
            answer_counts is not None
            and answer_counts.get(ExpectationSplit.TEST, 0) < minimum
        )
    ):
        return ExpectationSplit.TEST
    if answer_counts is None:
        return random.choices(
            list(DEFAULT_SPLIT_WEIGHTS),
            weights=list(DEFAULT_SPLIT_WEIGHTS.values()),
        )[0]
    # Dealt per answer rather than drawn, so a rare answer does not end up in
    # one set by chance.
    total = sum(answer_counts.values()) + 1
    weights = sum(DEFAULT_SPLIT_WEIGHTS.values())
    return max(
        DEFAULT_SPLIT_WEIGHTS,
        key=lambda split: (
            DEFAULT_SPLIT_WEIGHTS[split] * total
            - answer_counts.get(split, 0) * weights,
            split is ExpectationSplit.TEST,
        ),
    )


def _get_session_split(
    session_id: uuid.UUID,
    requested: ExpectationSplit | None,
    existing: ExpectationSplit | None,
) -> ExpectationSplit | None:
    """Get the set a new expectation for a session has to go in.

    Args:
        session_id: Id of the session.
        requested: Set the caller named, None when it named none.
        existing: Set the session's expectations already belong to, None
            when it has none.

    Raises:
        InvalidEvaluatorExpectation: The caller named a set other than the
            session's.

    Returns:
        The session's set, else the named set, None when neither is known.
    """
    if existing is not None:
        if requested is not None and requested is not existing:
            raise InvalidEvaluatorExpectation(
                f"Session {session_id} is in the {existing.value} set of this "
                f"evaluator; every expectation of a session belongs to the same "
                f"set, so it cannot go in the {requested.value} set"
            )
        return existing
    return requested


class EvaluatorExpectationService:
    """Evaluator expectation use cases."""

    def __init__(
        self,
        repository: EvaluatorExpectationRepository,
        plugin_repository: PluginRepository,
        session_repository: SessionRepository,
        root_cause_repository: CalibrationRootCauseRepository,
    ) -> None:
        """Initialize the service.

        Args:
            repository: Evaluator expectation repository.
            plugin_repository: Plugin repository, to resolve the evaluator
                and its versions.
            session_repository: Session repository, to validate the expected
                session.
            root_cause_repository: Calibration root cause repository, to
                group disagreements by root cause.
        """
        self._repository = repository
        self._plugins = plugin_repository
        self._sessions = session_repository
        self._root_causes = root_cause_repository

    async def _get_expectation(
        self,
        evaluator_id: uuid.UUID,
        expectation_id: uuid.UUID,
        exclusive: bool = False,
    ) -> EvaluatorExpectation:
        """Load an expectation of an evaluator by id.

        Args:
            evaluator_id: Id of the evaluator.
            expectation_id: Id of the evaluator expectation.
            exclusive: Whether to lock the row for the duration of the
                transaction.

        Raises:
            EvaluatorExpectationNotFound: The evaluator has no expectation
                with this id.

        Returns:
            Stored evaluator expectation.
        """
        expectation = await self._repository.get(expectation_id, exclusive=exclusive)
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

        Every expectation of the evaluator for one session belongs to the
        same set. The first one for a session takes the command's set, and
        later ones take the session's set. When the command names none, the
        set is drawn at random until the evaluator has enough sessions to
        calibrate on, then it is test until that set has enough too.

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
            InvalidEvaluatorExpectation: The expected result is incomplete,
                or the command names a set other than the session's.
            DuplicateEvaluatorExpectation: The evaluator already has an
                expectation for the session and name.

        Returns:
            Created evaluator expectation.
        """
        evaluator = await get_evaluator(self._plugins, evaluator_id)
        # Lock the session so concurrent first expectations for it serialize
        # and each reads the set the earlier one stored, rather than all
        # reading none and picking sets independently.
        session = await self._sessions.get(
            command.session_id, include_payloads=False, exclusive=True
        )
        session.check_evaluate()
        if evaluator.agent_id is not None and evaluator.agent_id != session.agent_id:
            raise ValidationError(
                f"Evaluator '{evaluator.name}' is scoped to a different agent"
            )
        await self._check_declared_name(evaluator, command.name)
        split = _get_session_split(
            command.session_id,
            command.split,
            await self._repository.get_session_split(evaluator_id, command.session_id),
        )
        if split is None:
            split = _pick_split(
                await self._repository.count_split_sessions(evaluator_id),
                await self._repository.count_split_sessions(
                    evaluator_id,
                    name=command.name,
                    passed=command.passed,
                    value=command.value,
                )
                if command.passed is not None or command.value is not None
                else None,
                MIN_VERDICT_LABELS
                if command.passed is not None
                else MIN_CATEGORY_LABELS,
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
            status=command.status,
            source=command.source,
            split=split,
        )
        return await self._repository.create(expectation)

    async def _check_declared_name(self, evaluator: Plugin, name: str) -> None:
        """Reject a result name the current version's declared spec does not cover.

        An inferred spec only reflects results seen so far, so it does not
        reject names, the same as for evaluation results.

        Args:
            evaluator: Stored evaluator.
            name: Expected result name.

        Raises:
            InvalidEvaluatorExpectation: The current version declares its
                results and none of them matches the name.
        """
        if not evaluator.current_version:
            return
        version = await self._plugins.get_version(
            evaluator.id, evaluator.current_version
        )
        if (
            version.spec is None
            or version.spec_origin is not EvaluatorSpecOrigin.DECLARED
        ):
            return
        if any(result.matches_name(name) for result in version.spec.results):
            return
        declared = ", ".join(result.label for result in version.spec.results)
        raise InvalidEvaluatorExpectation(
            f"Evaluator '{evaluator.name}' version {version.version} returns no "
            f"result named '{name}'; it declares: {declared}"
        )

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
        await get_evaluator(self._plugins, expectation_filter.evaluator_id)
        return await self._repository.query(expectation_filter)

    async def update_expectation(
        self,
        evaluator_id: uuid.UUID,
        expectation_id: uuid.UUID,
        command: EvaluatorExpectationUpdate,
        actor: AuthContext,
    ) -> EvaluatorExpectation:
        """Partially update an expectation of an evaluator.

        Changing the expected result confirms the expectation unless the
        command sets a status itself. A hidden proposal, see
        `EvaluatorExpectation.proposal_hidden`, is replaced as a whole by the
        command's expected result and note, confirmed, and attributed to a
        person, since nobody who updates it has seen it.

        Args:
            evaluator_id: Id of the evaluator.
            expectation_id: Id of the evaluator expectation.
            command: Fields to change, built from the request's set fields.
            actor: Caller context.

        Raises:
            EvaluatorExpectationNotFound: The evaluator has no expectation
                with this id.
            InvalidEvaluatorExpectation: The resulting expected result is
                incomplete, or the command moves a session that is not in test.
            HiddenProposalNotConfirmable: The expectation is a hidden
                proposal and the command sets none of score, value, and
                passed, or keeps it a proposal.

        Returns:
            Updated evaluator expectation.
        """
        _ = actor
        # Lock the row so a concurrent update cannot validate against the same
        # stale snapshot and clear a different outcome field.
        expectation = await self._get_expectation(
            evaluator_id, expectation_id, exclusive=True
        )
        fields = command.model_fields_set
        if expectation.proposal_hidden:
            # A replacement is always a person's confirmed label; keeping it a
            # proposal would store new values that nobody can see.
            if (
                not fields & {"score", "value", "passed"}
                or command.status is ExpectationStatus.PROPOSED
            ):
                raise HiddenProposalNotConfirmable(expectation_id)
            return await self._repository.update(
                expectation.replace_hidden_proposal(
                    score=command.score,
                    value=command.value,
                    passed=command.passed,
                    tolerance=command.tolerance,
                    note=command.note,
                )
            )
        if fields & {"score", "value", "passed", "tolerance"}:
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
        if command.status is not None:
            expectation.update_status(command.status)
        if command.split is not None and command.split is not expectation.split:
            # A version may have learned from any other set, so nothing moves
            # into test or between the rest.
            if expectation.split is not ExpectationSplit.TEST:
                raise InvalidEvaluatorExpectation(
                    f"Session {expectation.session_id} is in the "
                    f"{expectation.split.value} set; only a test session can move"
                )
            await self._repository.move_session(
                evaluator_id, expectation.session_id, command.split
            )
            expectation.split = command.split
        return await self._repository.update(expectation)

    async def confirm_expectations(
        self,
        evaluator_id: uuid.UUID,
        expectation_ids: list[uuid.UUID],
        actor: AuthContext,
    ) -> list[EvaluatorExpectation]:
        """Confirm expectations of an evaluator.

        Args:
            evaluator_id: Id of the evaluator.
            expectation_ids: Ids of the evaluator expectations.
            actor: Caller context.

        Raises:
            EvaluatorExpectationNotFound: The evaluator has no expectation
                with one of the ids.
            HiddenProposalNotConfirmable: One of the expectations is a hidden
                proposal, see `EvaluatorExpectation.proposal_hidden`.

        Returns:
            Confirmed evaluator expectations in request order.
        """
        _ = actor
        # Lock rows in one global order so concurrent confirms cannot deadlock.
        confirmed: dict[uuid.UUID, EvaluatorExpectation] = {}
        for expectation_id in sorted(set(expectation_ids)):
            expectation = await self._get_expectation(
                evaluator_id, expectation_id, exclusive=True
            )
            if expectation.proposal_hidden:
                raise HiddenProposalNotConfirmable(expectation_id)
            expectation.update_status(ExpectationStatus.CONFIRMED)
            confirmed[expectation_id] = await self._repository.update(expectation)
        return [confirmed[expectation_id] for expectation_id in expectation_ids]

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

    async def get_calibration_backlog(
        self,
        evaluator_id: uuid.UUID,
        version: int,
        split: ExpectationSplit,
        actor: AuthContext,
    ) -> CalibrationBacklog:
        """Find the expected sessions of a set an evaluator version has not scored.

        Locks calibration of the version on the set until the transaction
        ends, so jobs created for the backlog in the same transaction are
        the only ones scoring it. A draft is marked tested, which locks its
        code, since its scores must stay true to the code that produced them.

        Args:
            evaluator_id: Id of the evaluator.
            version: Version number.
            split: Set the expectations belong to.
            actor: Caller context.

        Raises:
            PluginNotFound: No evaluator has this id.
            PluginVersionNotFound: The evaluator has no version with this
                number.
            InvalidPluginVersionState: The version is still being written or
                was discarded.

        Returns:
            Sessions holding a confirmed expectation of the evaluator in the
            set and no evaluation of the version, split into those no job
            is scoring yet and the jobs scoring the rest.
        """
        _ = actor
        evaluator = await get_evaluator(self._plugins, evaluator_id)
        evaluator_version = await self._plugins.get_version(evaluator_id, version)
        if evaluator_version.is_editable():
            # Only an editable version can still change state or code, so only
            # it needs the row lock, re-read under the lock in case an edit,
            # discard, or other calibration committed first.
            evaluator_version = await self._plugins.get_version(
                evaluator_id, version, exclusive=True
            )
        was_editable = evaluator_version.is_editable()
        # Refuses a discarded version; a locked one stays as it is.
        evaluator_version.lock_for_calibration()
        if was_editable:
            evaluator_version = await self._plugins.update_version(evaluator_version)
        # Lock before reading the backlog and hold the lock until the caller's
        # jobs commit, so a concurrent calibration sees them as in flight
        # instead of scoring the same sessions again.
        await self._repository.lock_calibration(evaluator_version.id, split)
        grouped: dict[uuid.UUID, list[uuid.UUID]] = {}
        for session_id, agent_id in await self._repository.list_unscored_sessions(
            evaluator_id, evaluator_version.id, split
        ):
            grouped.setdefault(agent_id, []).append(session_id)
        return CalibrationBacklog(
            evaluator_name=evaluator.name,
            unscored_session_ids=grouped,
            scoring_job_ids=await self._repository.list_scoring_job_ids(
                evaluator_id, evaluator_version.id, split
            ),
        )

    async def _list_versions(self, evaluator_id: uuid.UUID) -> list[PluginVersion]:
        """List every version of an evaluator.

        Args:
            evaluator_id: Id of the evaluator.

        Returns:
            Versions in ascending version order.
        """
        versions = await paginate_all(
            lambda cursor: self._plugins.query_versions(
                PluginVersionFilter(plugin_id=evaluator_id, cursor=cursor, size=1000)
            )
        )
        return sorted(versions, key=lambda item: item.version)

    async def list_calibration_statuses(
        self, evaluator_ids: list[uuid.UUID], actor: AuthContext
    ) -> list[EvaluatorCalibrationStatus]:
        """Work out how far each evaluator's current version is calibrated.

        Args:
            evaluator_ids: Ids of the evaluators.
            actor: Caller context.

        Raises:
            PluginNotFound: No evaluator has one of the ids.

        Returns:
            One status per id, in the order given.
        """
        _ = actor
        statuses = []
        for evaluator_id in evaluator_ids:
            evaluator = await get_evaluator(self._plugins, evaluator_id)
            version = (
                await self._plugins.get_version(evaluator_id, evaluator.current_version)
                if evaluator.current_version
                else None
            )
            status = await self._get_version_status(evaluator_id, version)
            pending = max(
                (
                    item
                    for item in await self._list_versions(evaluator_id)
                    if item.state is PluginVersionState.TESTED
                ),
                key=lambda item: item.version,
                default=None,
            )
            if pending is not None:
                pending_status = await self._get_version_status(evaluator_id, pending)
                status.pending_version = pending.version
                status.pending_state = pending_status.state
                status.pending_quality = pending_status.quality
            statuses.append(status)
        return statuses

    async def get_version_calibration_status(
        self, evaluator_id: uuid.UUID, version: int, actor: AuthContext
    ) -> EvaluatorCalibrationStatus:
        """Work out how far one version of an evaluator is calibrated.

        Args:
            evaluator_id: Id of the evaluator.
            version: Version number.
            actor: Caller context.

        Raises:
            PluginNotFound: No evaluator has this id.
            PluginVersionNotFound: The evaluator has no version with this
                number.

        Returns:
            Calibration status of the version.
        """
        _ = actor
        await get_evaluator(self._plugins, evaluator_id)
        plugin_version = await self._plugins.get_version(evaluator_id, version)
        return await self._get_version_status(evaluator_id, plugin_version)

    async def _get_version_status(
        self, evaluator_id: uuid.UUID, version: PluginVersion | None
    ) -> EvaluatorCalibrationStatus:
        """Work out how far one version of an evaluator is calibrated.

        Args:
            evaluator_id: Id of the evaluator.
            version: Version, None for an evaluator without one.

        Returns:
            Calibration status of the version.
        """
        pairs = await self._repository.list_calibration_pairs(
            evaluator_id, version.id if version else None
        )
        return get_evaluator_calibration_status(
            evaluator_id,
            version.version if version else None,
            version.spec.results if version and version.spec else [],
            pairs,
            results_declared=version is not None
            and version.spec is not None
            and version.spec_origin is EvaluatorSpecOrigin.DECLARED,
        )

    async def get_calibration(
        self,
        evaluator_id: uuid.UUID,
        version: int,
        name: str | None,
        split: ExpectationSplit | None,
        compared_version: int | None,
        actor: AuthContext,
    ) -> EvaluatorCalibration:
        """Compare an evaluator version's evaluations with its expectations.

        Only confirmed expectations are compared. Rows are ordered
        regressions first, then other mismatches, incomparable, unscored,
        and matching ones, and capped at MAX_CALIBRATION_ROWS. The
        summaries cover every confirmed expectation of each set, including
        rows beyond the cap. Without a compared version, the newest earlier
        version that scored an expectation in any set is compared.
        Disagreements carry the root causes assigned in each version's newest
        calibration run of their set.

        Args:
            evaluator_id: Id of the evaluator.
            version: Version number.
            name: Evaluation name to calibrate, None covers every name.
            split: Set to list rows of, None lists the rows of every set.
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
        evaluator = await get_evaluator(self._plugins, evaluator_id)
        await self._plugins.get_version(evaluator_id, version)
        if compared_version is not None:
            await self._plugins.get_version(evaluator_id, compared_version)
        names: set[str] = set()
        confirmed: dict[int, SplitPairs] = {}
        summaries: dict[int, SplitSummaries] = {}
        version_ids: dict[int, uuid.UUID] = {}
        for item in await self._list_versions(evaluator_id):
            version_ids[item.version] = item.id
            pairs = await self._repository.list_calibration_pairs(evaluator_id, item.id)
            names.update(pair.expectation.name for pair in pairs)
            if name is not None:
                pairs = [pair for pair in pairs if pair.expectation.name == name]
            confirmed[item.version], summaries[item.version] = group_calibration_pairs(
                pairs
            )
        if compared_version is None:
            compared_version = max(
                (
                    number
                    for number, by_split_summary in summaries.items()
                    if number < version
                    and any(item.scored > 0 for item in by_split_summary.values())
                ),
                default=None,
            )
        current: SplitAssignments = {}
        compared: SplitAssignments = {}
        for key in CALIBRATION_SPLITS:
            current[key] = await self._root_causes.list_version_assignments(
                version_ids[version], key, None
            )
            if compared_version is not None:
                compared[key] = await self._root_causes.list_version_assignments(
                    version_ids[compared_version], key, None
                )
        assignments = await load_calibration_assignments(
            self._root_causes, current, compared
        )
        return compare_calibration(
            evaluator.name,
            version,
            split,
            sorted(names),
            confirmed[version],
            summaries,
            compared_version,
            confirmed[compared_version] if compared_version is not None else None,
            MAX_CALIBRATION_ROWS,
            assignments,
        )
