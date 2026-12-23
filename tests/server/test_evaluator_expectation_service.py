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
"""Tests for the evaluator expectation service."""

import uuid
from collections import Counter

import pytest

from kitaru.api_models.v1.evaluation import EvaluationResult
from kitaru.api_models.v1.evaluator_expectation import (
    CalibrationDifference,
    CalibrationState,
    ExpectationAgreement,
    ExpectationChange,
    ExpectationSource,
    ExpectationSplit,
    ExpectationStatus,
)
from kitaru.api_models.v1.evaluator_spec import EvaluatorSpec, EvaluatorSpecOrigin
from kitaru.api_models.v1.session import SessionStatus
from kitaru.server.application.models.auth import AuthContext
from kitaru.server.application.models.evaluator_expectation import (
    EvaluatorExpectationCreate,
    EvaluatorExpectationUpdate,
)
from kitaru.server.application.services import evaluator_expectation_service
from kitaru.server.application.services.evaluator_expectation_service import (
    EvaluatorExpectationService,
)
from kitaru.server.domain.account import Account
from kitaru.server.domain.base import ValidationError
from kitaru.server.domain.evaluation import Evaluation
from kitaru.server.domain.evaluator_expectation import (
    CalibrationSplitSummary,
    EvaluatorCalibration,
    EvaluatorExpectation,
    EvaluatorExpectationNotFound,
    HiddenProposalNotConfirmable,
    InvalidEvaluatorExpectation,
)
from kitaru.server.domain.plugin import (
    PackagePluginSource,
    Plugin,
    PluginKind,
    PluginNotFound,
    PluginVersion,
    PluginVersionNotFound,
)
from kitaru.server.domain.session import SessionNotEvaluatable
from kitaru.server.utils import hash_params
from kitaru_test_support import (
    FakeCalibrationRootCauseRepository,
    FakeCalibrationRunRepository,
    FakeEvaluationRepository,
    FakeEvaluatorExpectationRepository,
    FakePluginRepository,
    FakeSessionRepository,
    create_plugin,
    create_session,
)

ACCOUNT = Account(id=uuid.uuid4(), name="ann")
ACTOR = AuthContext(account=ACCOUNT)
SOURCE = PackagePluginSource(requirement="kitaru-scorer==1.0.0", entrypoint="pkg:score")


class Harness:
    """Evaluator expectation service over fake repositories."""

    def __init__(self) -> None:
        """Wire the fakes and the service."""
        self.plugins = FakePluginRepository()
        self.evaluations = FakeEvaluationRepository(self.plugins)
        self.sessions = FakeSessionRepository(evaluations=self.evaluations)
        self.expectations = FakeEvaluatorExpectationRepository(
            self.sessions, self.evaluations
        )
        self.service = EvaluatorExpectationService(
            repository=self.expectations,
            plugin_repository=self.plugins,
            session_repository=self.sessions,
            root_cause_repository=FakeCalibrationRootCauseRepository(
                FakeCalibrationRunRepository(self.expectations, self.evaluations)
            ),
        )

    async def create_evaluator(self, agent_id: uuid.UUID | None = None) -> Plugin:
        """Store an evaluator."""
        return await create_plugin(
            self.plugins,
            ACCOUNT.id,
            PluginKind.EVALUATOR,
            "accuracy",
            agent_id=agent_id,
        )

    async def create_session(
        self,
        agent_id: uuid.UUID | None = None,
        status: SessionStatus = SessionStatus.COMPLETED,
    ) -> uuid.UUID:
        """Store a session and return its id."""
        session = await create_session(
            self.sessions, ACCOUNT.id, agent_id=agent_id or uuid.uuid4(), status=status
        )
        return session.id

    async def score(
        self, evaluator_version_id: uuid.UUID, session_id: uuid.UUID, passed: bool
    ) -> None:
        """Store an evaluation of an evaluator version."""
        result = EvaluationResult(name="accuracy", score=passed)
        await self.evaluations.create_task_evaluations(
            [
                Evaluation(
                    owner_id=ACCOUNT.id,
                    evaluator_version_id=evaluator_version_id,
                    session_id=session_id,
                    name=result.name,
                    data_type=result.data_type,
                    score=result.score,
                    evaluator_params={},
                    params_hash=hash_params({}),
                )
            ],
            None,
        )


@pytest.fixture
def harness() -> Harness:
    """Provide the service over fresh fakes."""
    return Harness()


def _create(session_id: uuid.UUID, passed: bool = True) -> EvaluatorExpectationCreate:
    """Build a create command expecting a verdict."""
    return EvaluatorExpectationCreate(
        session_id=session_id,
        name="accuracy",
        passed=passed,
        split=ExpectationSplit.VALIDATION,
    )


def _get_split(
    calibration: EvaluatorCalibration, split: ExpectationSplit
) -> CalibrationSplitSummary:
    """Pick the summary of a set."""
    return next(item for item in calibration.splits if item.split is split)


async def test_create_requires_an_evaluator(harness: Harness) -> None:
    """Reject an unknown id and a plugin of another kind."""
    session_id = await harness.create_session()
    with pytest.raises(PluginNotFound):
        await harness.service.create_expectation(
            uuid.uuid4(), _create(session_id), ACTOR
        )
    importer = await create_plugin(harness.plugins, ACCOUNT.id, PluginKind.IMPORTER)
    with pytest.raises(PluginNotFound):
        await harness.service.create_expectation(
            importer.id, _create(session_id), ACTOR
        )


async def test_create_rejects_a_session_in_progress(harness: Harness) -> None:
    """Expect only sessions that accept evaluations."""
    evaluator = await harness.create_evaluator()
    session_id = await harness.create_session(status=SessionStatus.IN_PROGRESS)
    with pytest.raises(SessionNotEvaluatable):
        await harness.service.create_expectation(
            evaluator.id, _create(session_id), ACTOR
        )


async def test_create_rejects_a_session_of_another_agent(harness: Harness) -> None:
    """Keep a scoped evaluator's expectations within its agent."""
    agent_id = uuid.uuid4()
    evaluator = await harness.create_evaluator(agent_id=agent_id)
    own = await harness.create_session(agent_id=agent_id)
    foreign = await harness.create_session()
    await harness.service.create_expectation(evaluator.id, _create(own), ACTOR)
    with pytest.raises(ValidationError):
        await harness.service.create_expectation(evaluator.id, _create(foreign), ACTOR)


async def test_update_changes_only_the_set_fields(harness: Harness) -> None:
    """Keep unset fields, and reject clearing the whole expected result."""
    evaluator = await harness.create_evaluator()
    session_id = await harness.create_session()
    created = await harness.service.create_expectation(
        evaluator.id,
        EvaluatorExpectationCreate(
            session_id=session_id,
            name="accuracy",
            score=0.8,
            note="first",
            status=ExpectationStatus.PROPOSED,
            split=ExpectationSplit.VALIDATION,
        ),
        ACTOR,
    )
    updated = await harness.service.update_expectation(
        evaluator.id, created.id, EvaluatorExpectationUpdate(tolerance=0.1), ACTOR
    )
    assert updated.score == 0.8
    assert updated.tolerance == 0.1
    assert updated.note == "first"
    assert updated.status is ExpectationStatus.CONFIRMED
    updated = await harness.service.update_expectation(
        evaluator.id, created.id, EvaluatorExpectationUpdate(note=None), ACTOR
    )
    assert updated.note is None
    with pytest.raises(InvalidEvaluatorExpectation):
        await harness.service.update_expectation(
            evaluator.id,
            created.id,
            EvaluatorExpectationUpdate(score=None, tolerance=None),
            ACTOR,
        )


async def test_expectation_is_addressed_through_its_evaluator(
    harness: Harness,
) -> None:
    """Answer not found for an expectation of another evaluator."""
    evaluator = await harness.create_evaluator()
    other = await create_plugin(
        harness.plugins, ACCOUNT.id, PluginKind.EVALUATOR, "tone"
    )
    session_id = await harness.create_session()
    created = await harness.service.create_expectation(
        evaluator.id, _create(session_id), ACTOR
    )
    with pytest.raises(EvaluatorExpectationNotFound):
        await harness.service.update_expectation(
            other.id, created.id, EvaluatorExpectationUpdate(passed=False), ACTOR
        )
    with pytest.raises(EvaluatorExpectationNotFound):
        await harness.service.delete_expectation(other.id, created.id, ACTOR)
    await harness.service.delete_expectation(evaluator.id, created.id, ACTOR)


async def test_list_unscored_sessions_groups_by_agent(harness: Harness) -> None:
    """Group the sessions the version has not scored by their agent."""
    evaluator = await harness.create_evaluator()
    version = await harness.plugins.create_version(evaluator.id, SOURCE, None)
    first_agent, second_agent = uuid.uuid4(), uuid.uuid4()
    scored = await harness.create_session(agent_id=first_agent)
    first = await harness.create_session(agent_id=first_agent)
    second = await harness.create_session(agent_id=second_agent)
    for session_id in (scored, first, second):
        await harness.service.create_expectation(
            evaluator.id, _create(session_id), ACTOR
        )
    await harness.score(version.id, scored, True)
    backlog = await harness.service.get_calibration_backlog(
        evaluator.id, version.version, ExpectationSplit.VALIDATION, ACTOR
    )
    assert backlog.evaluator_name == evaluator.name
    assert backlog.unscored_session_ids == {
        first_agent: [first],
        second_agent: [second],
    }
    assert backlog.scoring_job_ids == []
    with pytest.raises(PluginVersionNotFound):
        await harness.service.get_calibration_backlog(
            evaluator.id, 99, ExpectationSplit.VALIDATION, ACTOR
        )


async def test_get_calibration_orders_mismatches_first(harness: Harness) -> None:
    """Order rows by agreement and summarize both versions."""
    evaluator = await harness.create_evaluator()
    first_version = await harness.plugins.create_version(evaluator.id, SOURCE, None)
    second_version = await harness.plugins.create_version(evaluator.id, SOURCE, None)
    matching = await harness.create_session()
    mismatching = await harness.create_session()
    unscored = await harness.create_session()
    for session_id in (matching, mismatching, unscored):
        await harness.service.create_expectation(
            evaluator.id, _create(session_id), ACTOR
        )
    await harness.service.create_expectation(
        evaluator.id,
        EvaluatorExpectationCreate(
            session_id=matching,
            name="tone",
            value="kind",
            split=ExpectationSplit.VALIDATION,
        ),
        ACTOR,
    )
    await harness.score(second_version.id, matching, True)
    await harness.score(second_version.id, mismatching, False)
    await harness.score(first_version.id, mismatching, True)

    calibration = await harness.service.get_calibration(
        evaluator.id,
        second_version.version,
        "accuracy",
        ExpectationSplit.VALIDATION,
        first_version.version,
        ACTOR,
    )
    assert calibration.evaluator_name == "accuracy"
    assert calibration.names == ["accuracy", "tone"]
    assert [row.expectation.session_id for row in calibration.rows] == [
        mismatching,
        unscored,
        matching,
    ]
    assert [row.agreement for row in calibration.rows] == [
        ExpectationAgreement.MISMATCH,
        None,
        ExpectationAgreement.MATCH,
    ]
    assert calibration.rows[0].compared_agreement is ExpectationAgreement.MATCH
    summary = _get_split(calibration, ExpectationSplit.VALIDATION)
    assert summary.summary.labeled == 3
    assert summary.summary.scored == 2
    assert summary.summary.matches == 1
    assert summary.summary.false_fail == 1
    assert summary.compared_summary is not None
    assert summary.compared_summary.scored == 1
    assert summary.compared_summary.matches == 1
    assert calibration.truncated is False
    assert [row.change for row in calibration.rows] == [
        ExpectationChange.REGRESSED,
        None,
        ExpectationChange.NEWLY_SCORED,
    ]
    assert summary.changes is not None
    assert summary.changes.regressed == 1
    assert summary.changes.newly_scored == 1
    assert [item.version for item in calibration.versions] == [1, 2]
    assert calibration.versions[0].splits[1].summary.matches == 1
    assert calibration.versions[0].splits[1].summary.scored == 1

    every_name = await harness.service.get_calibration(
        evaluator.id,
        second_version.version,
        None,
        ExpectationSplit.VALIDATION,
        None,
        ACTOR,
    )
    assert _get_split(every_name, ExpectationSplit.VALIDATION).summary.labeled == 4
    assert every_name.compared_version == first_version.version

    oldest = await harness.service.get_calibration(
        evaluator.id,
        first_version.version,
        None,
        ExpectationSplit.VALIDATION,
        None,
        ACTOR,
    )
    assert oldest.compared_version is None
    assert all(item.changes is None for item in oldest.splits)
    assert all(item.get_comparison() is None for item in oldest.splits)
    assert all(row.change is None for row in oldest.rows)


async def test_proposed_expectations_are_not_counted(harness: Harness) -> None:
    """Leave proposed expectations out of rows, summaries, and runs."""
    evaluator = await harness.create_evaluator()
    version = await harness.plugins.create_version(evaluator.id, SOURCE, None)
    confirmed = await harness.create_session()
    proposed = await harness.create_session()
    await harness.service.create_expectation(evaluator.id, _create(confirmed), ACTOR)
    suggestion = await harness.service.create_expectation(
        evaluator.id,
        EvaluatorExpectationCreate(
            session_id=proposed,
            name="accuracy",
            passed=True,
            status=ExpectationStatus.PROPOSED,
            source=ExpectationSource.AGENT,
            split=ExpectationSplit.VALIDATION,
        ),
        ACTOR,
    )
    calibration = await harness.service.get_calibration(
        evaluator.id, version.version, None, ExpectationSplit.VALIDATION, None, ACTOR
    )
    validation = _get_split(calibration, ExpectationSplit.VALIDATION)
    assert validation.summary.labeled == 1
    assert validation.summary.proposed == 1
    assert [row.expectation.session_id for row in calibration.rows] == [confirmed]
    backlog = await harness.service.get_calibration_backlog(
        evaluator.id, version.version, ExpectationSplit.VALIDATION, ACTOR
    )
    assert list(backlog.unscored_session_ids.values()) == [[confirmed]]

    accepted = await harness.service.confirm_expectations(
        evaluator.id, [suggestion.id], ACTOR
    )
    assert accepted[0].status is ExpectationStatus.CONFIRMED
    assert accepted[0].source is ExpectationSource.AGENT
    calibration = await harness.service.get_calibration(
        evaluator.id, version.version, None, ExpectationSplit.VALIDATION, None, ACTOR
    )
    validation = _get_split(calibration, ExpectationSplit.VALIDATION)
    assert validation.summary.labeled == 2
    assert validation.summary.proposed == 0


def _propose_test(session_id: uuid.UUID) -> EvaluatorExpectationCreate:
    """Build an agent's proposal on the test set."""
    return EvaluatorExpectationCreate(
        session_id=session_id,
        name="accuracy",
        passed=False,
        note="looks wrong",
        status=ExpectationStatus.PROPOSED,
        source=ExpectationSource.AGENT,
        split=ExpectationSplit.TEST,
    )


async def test_confirm_rejects_a_hidden_test_proposal(harness: Harness) -> None:
    """Refuse to confirm a test proposal nobody has seen, by bulk or by status."""
    evaluator = await harness.create_evaluator()
    proposal = await harness.service.create_expectation(
        evaluator.id, _propose_test(await harness.create_session()), ACTOR
    )
    with pytest.raises(HiddenProposalNotConfirmable):
        await harness.service.confirm_expectations(evaluator.id, [proposal.id], ACTOR)
    for command in (
        EvaluatorExpectationUpdate(status=ExpectationStatus.CONFIRMED),
        EvaluatorExpectationUpdate(note="agree"),
        EvaluatorExpectationUpdate(tolerance=0.1),
        EvaluatorExpectationUpdate(passed=True, status=ExpectationStatus.PROPOSED),
    ):
        with pytest.raises(HiddenProposalNotConfirmable):
            await harness.service.update_expectation(
                evaluator.id, proposal.id, command, ACTOR
            )
    stored = await harness.expectations.get(proposal.id)
    assert stored.status is ExpectationStatus.PROPOSED
    assert stored.passed is False


async def test_labeling_a_hidden_proposal_replaces_it(harness: Harness) -> None:
    """Store only the person's label, confirmed and attributed to a person."""
    evaluator = await harness.create_evaluator()
    proposal = await harness.service.create_expectation(
        evaluator.id, _propose_test(await harness.create_session()), ACTOR
    )

    labeled = await harness.service.update_expectation(
        evaluator.id,
        proposal.id,
        EvaluatorExpectationUpdate(score=0.9, tolerance=0.05),
        ACTOR,
    )

    assert (labeled.score, labeled.tolerance, labeled.passed, labeled.note) == (
        0.9,
        0.05,
        None,
        None,
    )
    assert labeled.status is ExpectationStatus.CONFIRMED
    assert labeled.source is ExpectationSource.HUMAN
    assert labeled.split is ExpectationSplit.TEST


async def test_test_agreement_counts_only_labeled_proposals(
    harness: Harness,
) -> None:
    """Score the test set against the person's label, never the proposal."""
    evaluator = await harness.create_evaluator()
    version = await harness.plugins.create_version(evaluator.id, SOURCE, None)
    session_id = await harness.create_session()
    proposal = await harness.service.create_expectation(
        evaluator.id, _propose_test(session_id), ACTOR
    )
    await harness.score(version.id, session_id, passed=True)

    calibration = await harness.service.get_calibration(
        evaluator.id, version.version, None, ExpectationSplit.TEST, None, ACTOR
    )
    test = _get_split(calibration, ExpectationSplit.TEST)
    assert (test.summary.labeled, test.summary.proposed) == (0, 1)
    assert calibration.rows == []

    await harness.service.update_expectation(
        evaluator.id, proposal.id, EvaluatorExpectationUpdate(passed=True), ACTOR
    )
    calibration = await harness.service.get_calibration(
        evaluator.id, version.version, None, ExpectationSplit.TEST, None, ACTOR
    )
    test = _get_split(calibration, ExpectationSplit.TEST)
    assert (test.summary.labeled, test.summary.proposed) == (1, 0)
    assert test.summary.matches == 1
    assert [row.agreement for row in calibration.rows] == [ExpectationAgreement.MATCH]


async def test_confirm_locks_each_row_once_in_id_order(
    harness: Harness, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Lock sorted, distinct ids, and return the rows in request order."""
    evaluator = await harness.create_evaluator()
    created = [
        await harness.service.create_expectation(
            evaluator.id, _create(await harness.create_session()), ACTOR
        )
        for _ in range(3)
    ]
    ids = [created[2].id, created[0].id, created[1].id, created[2].id]
    locked: list[uuid.UUID] = []
    get = harness.expectations.get

    async def record_get(
        expectation_id: uuid.UUID, exclusive: bool = False
    ) -> EvaluatorExpectation:
        if exclusive:
            locked.append(expectation_id)
        return await get(expectation_id, exclusive)

    monkeypatch.setattr(harness.expectations, "get", record_get)

    confirmed = await harness.service.confirm_expectations(evaluator.id, ids, ACTOR)

    assert locked == sorted(set(ids))
    assert [item.id for item in confirmed] == ids
    assert all(item.status is ExpectationStatus.CONFIRMED for item in confirmed)


async def test_sets_are_calibrated_separately(harness: Harness) -> None:
    """Assign a set at random when none is named, and keep sets apart."""
    evaluator = await harness.create_evaluator()
    version = await harness.plugins.create_version(evaluator.id, SOURCE, None)
    assigned = await harness.service.create_expectation(
        evaluator.id,
        EvaluatorExpectationCreate(
            session_id=await harness.create_session(), name="accuracy", passed=True
        ),
        ACTOR,
    )
    assert assigned.split in set(ExpectationSplit)
    await harness.service.delete_expectation(evaluator.id, assigned.id, ACTOR)
    placed = await harness.service.create_expectation(
        evaluator.id,
        EvaluatorExpectationCreate(
            session_id=await harness.create_session(),
            name="accuracy",
            passed=True,
            split=ExpectationSplit.TEST,
        ),
        ACTOR,
    )
    assert placed.split is ExpectationSplit.TEST
    test_set = await harness.service.get_calibration(
        evaluator.id, version.version, None, ExpectationSplit.TEST, None, ACTOR
    )
    validation_set = await harness.service.get_calibration(
        evaluator.id, version.version, None, ExpectationSplit.VALIDATION, None, ACTOR
    )
    assert _get_split(test_set, ExpectationSplit.TEST).summary.labeled == 1
    assert _get_split(validation_set, ExpectationSplit.VALIDATION).summary.labeled == 0


async def test_create_reuses_the_session_set(harness: Harness) -> None:
    """Put every later expectation of a session in the session's set."""
    evaluator = await harness.create_evaluator()
    session_id = await harness.create_session()
    first = await harness.service.create_expectation(
        evaluator.id,
        EvaluatorExpectationCreate(
            session_id=session_id,
            name="accuracy",
            passed=True,
            split=ExpectationSplit.TEST,
        ),
        ACTOR,
    )
    unnamed = await harness.service.create_expectation(
        evaluator.id,
        EvaluatorExpectationCreate(session_id=session_id, name="tone", value="kind"),
        ACTOR,
    )
    named = await harness.service.create_expectation(
        evaluator.id,
        EvaluatorExpectationCreate(
            session_id=session_id,
            name="polite",
            passed=True,
            split=ExpectationSplit.TEST,
        ),
        ACTOR,
    )
    assert [first.split, unnamed.split, named.split] == [ExpectationSplit.TEST] * 3


async def test_create_rejects_a_set_other_than_the_session_set(
    harness: Harness,
) -> None:
    """Reject a named set that differs from the session's set."""
    evaluator = await harness.create_evaluator()
    session_id = await harness.create_session()
    await harness.service.create_expectation(
        evaluator.id,
        EvaluatorExpectationCreate(
            session_id=session_id,
            name="accuracy",
            passed=True,
            split=ExpectationSplit.TRAIN,
        ),
        ACTOR,
    )
    with pytest.raises(InvalidEvaluatorExpectation, match="train set"):
        await harness.service.create_expectation(
            evaluator.id,
            EvaluatorExpectationCreate(
                session_id=session_id,
                name="tone",
                value="kind",
                split=ExpectationSplit.TEST,
            ),
            ACTOR,
        )
    other = await create_plugin(
        harness.plugins, ACCOUNT.id, PluginKind.EVALUATOR, "tone"
    )
    elsewhere = await harness.service.create_expectation(
        other.id,
        EvaluatorExpectationCreate(
            session_id=session_id,
            name="tone",
            value="kind",
            split=ExpectationSplit.TEST,
        ),
        ACTOR,
    )
    assert elsewhere.split is ExpectationSplit.TEST


async def test_create_draws_one_set_for_a_new_session(
    harness: Harness, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Draw a weighted set once for a new scored session and share it across results."""
    draws: list[list[int]] = []
    outcomes = iter([ExpectationSplit.TRAIN, ExpectationSplit.TEST])

    def choose(
        population: list[ExpectationSplit], weights: list[int]
    ) -> list[ExpectationSplit]:
        draws.append(weights)
        assert population == list(evaluator_expectation_service.DEFAULT_SPLIT_WEIGHTS)
        return [next(outcomes)]

    monkeypatch.setattr(evaluator_expectation_service.random, "choices", choose)
    evaluator = await harness.create_evaluator()
    session_id = await harness.create_session()
    created = [
        await harness.service.create_expectation(
            evaluator.id,
            EvaluatorExpectationCreate(session_id=session_id, name=name, score=1.0),
            ACTOR,
        )
        for name in ("accuracy", "tone", "polite")
    ]
    assert [item.split for item in created] == [ExpectationSplit.TRAIN] * 3
    assert draws == [[20, 50, 30]]
    fresh = await harness.service.create_expectation(
        evaluator.id,
        EvaluatorExpectationCreate(
            session_id=await harness.create_session(), name="accuracy", score=1.0
        ),
        ACTOR,
    )
    assert fresh.split is ExpectationSplit.TEST
    assert len(draws) == 2


async def _create_splits(
    harness: Harness, evaluator_id: uuid.UUID, verdicts: list[bool]
) -> list[ExpectationSplit]:
    """Label one new session per verdict and return the sets they went to."""
    return [
        (
            await harness.service.create_expectation(
                evaluator_id,
                EvaluatorExpectationCreate(
                    session_id=await harness.create_session(),
                    name="accuracy",
                    passed=passed,
                ),
                ACTOR,
            )
        ).split
        for passed in verdicts
    ]


async def test_create_spreads_each_answer_over_the_sets(harness: Harness) -> None:
    """Give every set its share of the passes and of the few failures."""
    evaluator = await harness.create_evaluator()
    verdicts = [index % 4 != 0 for index in range(20)]
    splits = await _create_splits(harness, evaluator.id, verdicts)
    failed = [
        split for split, passed in zip(splits, verdicts, strict=True) if not passed
    ]
    assert Counter(failed) == {
        ExpectationSplit.TRAIN: 1,
        ExpectationSplit.VALIDATION: 2,
        ExpectationSplit.TEST: 2,
    }
    assert Counter(splits)[ExpectationSplit.TEST] in (6, 7)


async def test_create_fills_test_after_the_first_sessions(harness: Harness) -> None:
    """Send sessions to test until it has enough of them and of each answer."""
    evaluator = await harness.create_evaluator()
    first = await _create_splits(harness, evaluator.id, [True] * 20)
    in_test = first.count(ExpectationSplit.TEST)
    fill = await _create_splits(harness, evaluator.id, [True] * (20 - in_test))
    assert set(fill) == {ExpectationSplit.TEST}
    after = await _create_splits(harness, evaluator.id, [True])
    assert after != [ExpectationSplit.TEST]
    failures = await _create_splits(harness, evaluator.id, [False] * 6)
    assert failures[:5] == [ExpectationSplit.TEST] * 5
    assert failures[5] is not ExpectationSplit.TEST


async def test_update_moves_a_test_session_to_train(harness: Harness) -> None:
    """Move every expectation of the session, and only out of test."""
    evaluator = await harness.create_evaluator()
    session_id = await harness.create_session()
    created = [
        await harness.service.create_expectation(
            evaluator.id,
            EvaluatorExpectationCreate(
                session_id=session_id,
                name=name,
                passed=True,
                split=ExpectationSplit.TEST,
            ),
            ACTOR,
        )
        for name in ("accuracy", "tone")
    ]
    await harness.service.update_expectation(
        evaluator.id,
        created[0].id,
        EvaluatorExpectationUpdate(split=ExpectationSplit.TRAIN),
        ACTOR,
    )
    assert await harness.expectations.count_split_sessions(evaluator.id) == {
        ExpectationSplit.TRAIN: 1
    }
    with pytest.raises(InvalidEvaluatorExpectation):
        await harness.service.update_expectation(
            evaluator.id,
            created[1].id,
            EvaluatorExpectationUpdate(split=ExpectationSplit.VALIDATION),
            ACTOR,
        )


async def test_create_follows_the_earliest_set_of_a_mixed_session(
    harness: Harness,
) -> None:
    """Follow the earliest set when stored data holds several for a session."""
    evaluator = await harness.create_evaluator()
    session_id = await harness.create_session()
    for name, split in (
        ("accuracy", ExpectationSplit.VALIDATION),
        ("tone", ExpectationSplit.TEST),
    ):
        await harness.expectations.create(
            EvaluatorExpectation(
                owner_id=ACCOUNT.id,
                evaluator_id=evaluator.id,
                session_id=session_id,
                name=name,
                passed=True,
                split=split,
            )
        )
    created = await harness.service.create_expectation(
        evaluator.id,
        EvaluatorExpectationCreate(session_id=session_id, name="polite", passed=True),
        ACTOR,
    )
    assert created.split is ExpectationSplit.VALIDATION


async def test_get_calibration_caps_the_rows(
    harness: Harness, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Truncate the rows at the cap while the summary covers all of them."""
    monkeypatch.setattr(evaluator_expectation_service, "MAX_CALIBRATION_ROWS", 2)
    evaluator = await harness.create_evaluator()
    version = await harness.plugins.create_version(evaluator.id, SOURCE, None)
    for _ in range(3):
        await harness.service.create_expectation(
            evaluator.id, _create(await harness.create_session()), ACTOR
        )
    calibration = await harness.service.get_calibration(
        evaluator.id, version.version, None, ExpectationSplit.VALIDATION, None, ACTOR
    )
    assert len(calibration.rows) == 2
    assert calibration.truncated is True
    assert _get_split(calibration, ExpectationSplit.VALIDATION).summary.labeled == 3


async def test_get_calibration_summarizes_every_set(harness: Harness) -> None:
    """Return three ordered sets with their own summaries, versions, and changes."""
    evaluator = await harness.create_evaluator()
    first_version = await harness.plugins.create_version(evaluator.id, SOURCE, None)
    second_version = await harness.plugins.create_version(evaluator.id, SOURCE, None)
    train = await harness.create_session()
    validation = await harness.create_session()
    test = await harness.create_session()
    for session_id, split in (
        (train, ExpectationSplit.TRAIN),
        (validation, ExpectationSplit.VALIDATION),
        (test, ExpectationSplit.TEST),
    ):
        await harness.service.create_expectation(
            evaluator.id,
            EvaluatorExpectationCreate(
                session_id=session_id, name="accuracy", passed=True, split=split
            ),
            ACTOR,
        )
    await harness.service.create_expectation(
        evaluator.id,
        EvaluatorExpectationCreate(
            session_id=test,
            name="tone",
            value="kind",
            split=ExpectationSplit.TEST,
        ),
        ACTOR,
    )
    await harness.score(first_version.id, train, False)
    await harness.score(first_version.id, validation, True)
    await harness.score(second_version.id, train, True)
    await harness.score(second_version.id, validation, False)

    calibration = await harness.service.get_calibration(
        evaluator.id, second_version.version, None, None, None, ACTOR
    )
    assert calibration.split is None
    assert calibration.compared_version == first_version.version
    assert calibration.names == ["accuracy", "tone"]
    assert [item.split for item in calibration.splits] == list(ExpectationSplit)
    train_set, validation_set, test_set = calibration.splits
    assert (train_set.summary.labeled, train_set.summary.matches) == (1, 1)
    assert (validation_set.summary.labeled, validation_set.summary.matches) == (1, 0)
    assert (test_set.summary.labeled, test_set.summary.scored) == (2, 0)
    assert train_set.compared_summary is not None
    assert train_set.compared_summary.matches == 0
    assert train_set.changes is not None
    assert train_set.changes.fixed == 1
    assert validation_set.changes is not None
    assert validation_set.changes.regressed == 1
    assert test_set.changes is not None
    assert test_set.changes.newly_scored == 0
    assert train_set.summary.agreement_low == pytest.approx(0.2065, abs=1e-4)
    assert train_set.summary.agreement_high == 1.0
    train_comparison = train_set.get_comparison()
    assert train_comparison is not None
    assert train_comparison.difference is CalibrationDifference.INCONCLUSIVE
    assert train_comparison.labels_needed == 3
    validation_comparison = validation_set.get_comparison()
    assert validation_comparison is not None
    assert validation_comparison.difference is CalibrationDifference.INCONCLUSIVE
    assert test_set.summary.agreement_low is None
    assert test_set.get_comparison() is None
    assert {row.expectation.split for row in calibration.rows} == set(ExpectationSplit)
    assert len(calibration.rows) == 4
    assert [item.version for item in calibration.versions] == [1, 2]
    for version_summary in calibration.versions:
        assert [item.split for item in version_summary.splits] == list(ExpectationSplit)
    first = calibration.versions[0].splits
    assert [item.summary.matches for item in first] == [0, 1, 0]

    only_train = await harness.service.get_calibration(
        evaluator.id,
        second_version.version,
        None,
        ExpectationSplit.TRAIN,
        None,
        ACTOR,
    )
    assert only_train.split is ExpectationSplit.TRAIN
    assert [row.expectation.session_id for row in only_train.rows] == [train]
    assert [item.summary.labeled for item in only_train.splits] == [1, 1, 2]

    filtered = await harness.service.get_calibration(
        evaluator.id, second_version.version, "tone", None, None, ACTOR
    )
    assert filtered.names == ["accuracy", "tone"]
    assert [item.summary.labeled for item in filtered.splits] == [0, 0, 1]
    assert [item.summary.labeled for item in filtered.versions[0].splits] == [0, 0, 1]
    assert len(filtered.rows) == 1


async def _create_declared_version(
    harness: Harness, evaluator: Plugin
) -> PluginVersion:
    """Store a version declaring an exact result and a result name pattern."""
    spec = EvaluatorSpec.model_validate(
        {
            "results": [
                {
                    "name": "accuracy",
                    "types": ["bool"],
                    "verdict": "always",
                    "method": "code",
                    "description": "Whether the answer is right.",
                },
                {
                    "name_pattern": "{question}_correct",
                    "types": ["bool"],
                    "verdict": "always",
                    "method": "model",
                    "description": "Whether each question is answered.",
                },
            ]
        }
    )
    return await harness.plugins.create_version(evaluator.id, SOURCE, None, spec=spec)


async def test_create_rejects_a_name_the_declared_spec_does_not_cover(
    harness: Harness,
) -> None:
    """Catch a mistyped result name before it becomes a label nothing scores."""
    evaluator = await harness.create_evaluator()
    await _create_declared_version(harness, evaluator)
    session_id = await harness.create_session()

    await harness.service.create_expectation(evaluator.id, _create(session_id), ACTOR)
    await harness.service.create_expectation(
        evaluator.id,
        EvaluatorExpectationCreate(
            session_id=session_id, name="refund_correct", passed=True
        ),
        ACTOR,
    )
    with pytest.raises(
        InvalidEvaluatorExpectation, match=r"accuracy, \{question\}_correct"
    ):
        await harness.service.create_expectation(
            evaluator.id,
            EvaluatorExpectationCreate(
                session_id=session_id, name="precision", passed=True
            ),
            ACTOR,
        )


async def test_create_accepts_any_name_under_an_inferred_spec(harness: Harness) -> None:
    """Leave names alone when the spec only reflects results seen so far."""
    evaluator = await harness.create_evaluator()
    version = await _create_declared_version(harness, evaluator)
    harness.plugins._versions[version.id] = version.model_copy(
        update={"spec_origin": EvaluatorSpecOrigin.INFERRED}
    )
    session_id = await harness.create_session()

    created = await harness.service.create_expectation(
        evaluator.id,
        EvaluatorExpectationCreate(session_id=session_id, name="latency", passed=True),
        ACTOR,
    )

    assert created.name == "latency"


async def test_status_skips_results_the_latest_version_does_not_declare(
    harness: Harness,
) -> None:
    """Mark labels of a renamed result not applicable instead of not run."""
    evaluator = await harness.create_evaluator()
    await _create_declared_version(harness, evaluator)
    session_id = await harness.create_session()
    await harness.service.create_expectation(evaluator.id, _create(session_id), ACTOR)
    renamed = EvaluatorSpec.model_validate(
        {"results": [{"name": "correct", "types": ["bool"], "verdict": "always"}]}
    )
    await harness.plugins.create_version(evaluator.id, SOURCE, None, spec=renamed)

    [status] = await harness.service.list_calibration_statuses([evaluator.id], ACTOR)

    states = {item.name: item.state for item in status.results}
    assert states == {
        "accuracy": CalibrationState.NOT_APPLICABLE,
        "correct": CalibrationState.NOT_CALIBRATED,
    }
    assert status.version == 2
