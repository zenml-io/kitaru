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
"""Tests for the calibration root cause service and root cause grouping."""

import uuid

import pytest

from kitaru.api_models.v1.evaluation import EvaluationResult
from kitaru.api_models.v1.evaluator_expectation import (
    ExpectationChange,
    ExpectationSource,
    ExpectationSplit,
)
from kitaru.api_models.v1.plugin import PluginVersionState
from kitaru.api_models.v1.session import SessionStatus
from kitaru.server.application.models.auth import AuthContext
from kitaru.server.application.models.calibration_root_cause import (
    CalibrationRootCauseAssign,
    CalibrationRootCauseFilter,
    CalibrationRootCauseGroup,
    CalibrationRootCauseUpdate,
    EvaluatorVersionChangeSet,
)
from kitaru.server.application.models.evaluator_expectation import (
    EvaluatorExpectationCreate,
)
from kitaru.server.application.services.calibration_root_cause_service import (
    CalibrationRootCauseService,
)
from kitaru.server.application.services.calibration_run_service import (
    CalibrationRunService,
)
from kitaru.server.application.services.evaluator_expectation_service import (
    EvaluatorExpectationService,
)
from kitaru.server.domain.account import Account
from kitaru.server.domain.calibration_root_cause import (
    CalibrationRootCauseNotFound,
    CalibrationRootCauseTitleNotFound,
    DuplicateRootCauseTitle,
    ExpectationNotInRun,
    HeldOutRootCauseAssignment,
    NotADisagreement,
    RootCauseInUse,
)
from kitaru.server.domain.calibration_run import CalibrationRun
from kitaru.server.domain.evaluation import Evaluation
from kitaru.server.domain.evaluator_expectation import (
    EvaluatorCalibration,
    EvaluatorExpectation,
)
from kitaru.server.domain.plugin import (
    InvalidPluginVersionState,
    PackagePluginSource,
    PluginKind,
    PluginVersion,
)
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
SPLIT = ExpectationSplit.VALIDATION


class Harness:
    """Root cause, run, and expectation services over shared fakes."""

    def __init__(self) -> None:
        """Wire the fakes and the services."""
        self.plugins = FakePluginRepository()
        self.evaluations = FakeEvaluationRepository(self.plugins)
        self.sessions = FakeSessionRepository(evaluations=self.evaluations)
        expectations = FakeEvaluatorExpectationRepository(
            self.sessions, self.evaluations
        )
        runs = FakeCalibrationRunRepository(expectations, self.evaluations)
        root_causes = FakeCalibrationRootCauseRepository(runs)
        self.expectations = EvaluatorExpectationService(
            repository=expectations,
            plugin_repository=self.plugins,
            session_repository=self.sessions,
            root_cause_repository=root_causes,
        )
        self.runs = CalibrationRunService(
            repository=runs,
            plugin_repository=self.plugins,
            root_cause_repository=root_causes,
        )
        self.service = CalibrationRootCauseService(
            repository=root_causes,
            run_repository=runs,
            plugin_repository=self.plugins,
        )

    async def create_evaluator(self) -> uuid.UUID:
        """Store an evaluator and return its id."""
        plugin = await create_plugin(
            self.plugins, ACCOUNT.id, PluginKind.EVALUATOR, "accuracy"
        )
        return plugin.id

    async def create_evaluator_named(self, name: str) -> uuid.UUID:
        """Store another evaluator and return its id."""
        plugin = await create_plugin(
            self.plugins, ACCOUNT.id, PluginKind.EVALUATOR, name
        )
        return plugin.id

    async def create_version(
        self,
        evaluator_id: uuid.UUID,
        calibrated_from: int | None = None,
        state: PluginVersionState = PluginVersionState.ACCEPTED,
    ) -> PluginVersion:
        """Store a version of an evaluator."""
        return await self.plugins.create_version(
            evaluator_id, SOURCE, None, calibrated_from=calibrated_from, state=state
        )

    async def expect(
        self, evaluator_id: uuid.UUID, split: ExpectationSplit = SPLIT
    ) -> EvaluatorExpectation:
        """Store a confirmed expectation of a pass on a new session."""
        session = await create_session(
            self.sessions,
            ACCOUNT.id,
            agent_id=uuid.uuid4(),
            status=SessionStatus.COMPLETED,
        )
        return await self.expectations.create_expectation(
            evaluator_id,
            EvaluatorExpectationCreate(
                session_id=session.id, name="accuracy", passed=True, split=split
            ),
            ACTOR,
        )

    async def score(
        self, version: PluginVersion, expectation: EvaluatorExpectation, passed: bool
    ) -> None:
        """Store an evaluation of an evaluator version for an expectation."""
        result = EvaluationResult(name="accuracy", score=passed)
        await self.evaluations.create_task_evaluations(
            [
                Evaluation(
                    owner_id=ACCOUNT.id,
                    evaluator_version_id=version.id,
                    session_id=expectation.session_id,
                    name=result.name,
                    data_type=result.data_type,
                    score=result.score,
                    evaluator_params={},
                    params_hash=hash_params({}),
                )
            ],
            None,
        )


class Scenario:
    """Two versions scored on four labels, each run assigned root causes.

    v1 fails labels 0, 1, and 3 and passes 2. v2 fixes 0, still fails 1
    and 3, and regresses 2.
    """

    def __init__(
        self,
        evaluator_id: uuid.UUID,
        labels: list[EvaluatorExpectation],
        first: CalibrationRun,
        second: CalibrationRun,
    ) -> None:
        """Hold the scenario's ids."""
        self.evaluator_id = evaluator_id
        self.labels = labels
        self.first = first
        self.second = second


def _group(title: str, labels: list[EvaluatorExpectation]) -> CalibrationRootCauseGroup:
    """Build a group assigning labels to a root cause by title."""
    return CalibrationRootCauseGroup(
        title=title, expectation_ids=[label.id for label in labels]
    )


@pytest.fixture
def harness() -> Harness:
    """Provide the services over fresh fakes."""
    return Harness()


@pytest.fixture
async def scenario(harness: Harness) -> Scenario:
    """Run both versions and assign each run's disagreements."""
    evaluator_id = await harness.create_evaluator()
    first = await harness.create_version(evaluator_id)
    second = await harness.create_version(evaluator_id, calibrated_from=1)
    labels = [await harness.expect(evaluator_id) for _ in range(4)]
    for label, (old, new) in zip(
        labels,
        [(False, True), (False, False), (True, False), (False, False)],
        strict=True,
    ):
        await harness.score(first, label, old)
        await harness.score(second, label, new)
    first_run = await harness.runs.start_run(evaluator_id, 1, SPLIT, [], [], ACTOR)
    await harness.service.assign_root_causes(
        evaluator_id,
        first_run.id,
        CalibrationRootCauseAssign(
            groups=[
                _group("Accepts any policy", labels[:2]),
                _group("Fails allowed escalations", [labels[3]]),
            ],
            unassign_expectation_ids=[],
            source=ExpectationSource.AGENT,
        ),
        ACTOR,
    )
    second_run = await harness.runs.start_run(evaluator_id, 2, SPLIT, [], [], ACTOR)
    await harness.service.assign_root_causes(
        evaluator_id,
        second_run.id,
        CalibrationRootCauseAssign(
            groups=[
                _group("Accepts any policy", labels[1:3]),
                _group("Fails allowed escalations", [labels[3]]),
            ],
            unassign_expectation_ids=[],
        ),
        ACTOR,
    )
    return Scenario(evaluator_id, labels, first_run, second_run)


def _check_grouping(calibration: EvaluatorCalibration, scenario: Scenario) -> None:
    """Assert the grouping of the scenario's second run."""
    summary = next(item for item in calibration.splits if item.split is SPLIT)
    assert [
        (
            item.title,
            item.disagreements,
            item.compared_disagreements,
            item.fixed,
            item.regressed,
        )
        for item in summary.root_causes
    ] == [
        ("Accepts any policy", 2, 2, 1, 1),
        ("Fails allowed escalations", 1, 1, 0, 0),
    ]
    assert summary.unassigned_disagreements == 0
    rows = {row.expectation.id: row for row in calibration.rows}
    regressed = rows[scenario.labels[2].id]
    assert calibration.rows[0].expectation.id == scenario.labels[2].id
    assert regressed.change is ExpectationChange.REGRESSED
    assert regressed.root_cause is not None
    assert regressed.root_cause.title == "Accepts any policy"
    assert regressed.compared_root_cause is None
    fixed = rows[scenario.labels[0].id]
    assert fixed.change is ExpectationChange.FIXED
    assert fixed.root_cause is None
    assert fixed.compared_root_cause is not None
    assert fixed.compared_root_cause.title == "Accepts any policy"


async def test_run_calibration_groups_disagreements_by_root_cause(
    harness: Harness, scenario: Scenario
) -> None:
    """Count each root cause now, in the compared run, fixed, and regressed."""
    calibration = await harness.runs.get_run_calibration(
        scenario.evaluator_id, scenario.second.id, None, ACTOR
    )
    _check_grouping(calibration, scenario)


async def test_live_calibration_uses_each_versions_newest_run(
    harness: Harness, scenario: Scenario
) -> None:
    """Read live rows against the newest run of each version on the set."""
    calibration = await harness.expectations.get_calibration(
        scenario.evaluator_id, 2, None, SPLIT, None, ACTOR
    )
    _check_grouping(calibration, scenario)
    other = next(
        item for item in calibration.splits if item.split is ExpectationSplit.TRAIN
    )
    assert other.root_causes == []


async def test_first_run_has_no_compared_counts(
    harness: Harness, scenario: Scenario
) -> None:
    """Leave the compared count empty without a compared version."""
    calibration = await harness.runs.get_run_calibration(
        scenario.evaluator_id, scenario.first.id, None, ACTOR
    )
    summary = next(item for item in calibration.splits if item.split is SPLIT)
    assert [
        (item.title, item.disagreements, item.compared_disagreements)
        for item in summary.root_causes
    ] == [("Accepts any policy", 2, None), ("Fails allowed escalations", 1, None)]


async def test_unassigned_disagreements_are_counted(
    harness: Harness, scenario: Scenario
) -> None:
    """Count disagreements left without a root cause after unassigning."""
    result = await harness.service.assign_root_causes(
        scenario.evaluator_id,
        scenario.second.id,
        CalibrationRootCauseAssign(
            groups=[], unassign_expectation_ids=[scenario.labels[3].id]
        ),
        ACTOR,
    )
    assert [item.expectation_id for item in result.assignments] == sorted(
        [scenario.labels[1].id, scenario.labels[2].id]
    )
    calibration = await harness.runs.get_run_calibration(
        scenario.evaluator_id, scenario.second.id, None, ACTOR
    )
    summary = next(item for item in calibration.splits if item.split is SPLIT)
    assert summary.unassigned_disagreements == 1
    fails = next(item for item in summary.root_causes if item.title.startswith("Fails"))
    assert (fails.disagreements, fails.compared_disagreements) == (0, 1)


async def test_assignment_reuses_titles_and_moves_expectations(
    harness: Harness, scenario: Scenario
) -> None:
    """Reuse a root cause by title and replace an expectation's assignment."""
    page, _ = await harness.service.list_root_causes(
        CalibrationRootCauseFilter(evaluator_id=scenario.evaluator_id), ACTOR
    )
    page.reverse()
    assert [item.title for item in page] == [
        "Accepts any policy",
        "Fails allowed escalations",
    ]
    assert page[0].source is ExpectationSource.AGENT
    result = await harness.service.assign_root_causes(
        scenario.evaluator_id,
        scenario.second.id,
        CalibrationRootCauseAssign(
            groups=[
                CalibrationRootCauseGroup(
                    root_cause_id=page[1].id, expectation_ids=[scenario.labels[1].id]
                )
            ],
            unassign_expectation_ids=[],
        ),
        ACTOR,
    )
    by_expectation = {
        item.expectation_id: item.root_cause_id for item in result.assignments
    }
    assert by_expectation[scenario.labels[1].id] == page[1].id
    replaced = await harness.service.assign_root_causes(
        scenario.evaluator_id,
        scenario.second.id,
        CalibrationRootCauseAssign(
            groups=[_group("Promises another action", [scenario.labels[3]])],
            unassign_expectation_ids=[],
            replace=True,
        ),
        ACTOR,
    )
    assert [item.expectation_id for item in replaced.assignments] == [
        scenario.labels[3].id
    ]
    assert [item.title for item in replaced.root_causes] == ["Promises another action"]


async def test_assignment_rejects_invalid_expectations(
    harness: Harness, scenario: Scenario
) -> None:
    """Reject agreements, expectations outside the snapshot, and test runs."""
    with pytest.raises(NotADisagreement):
        await harness.service.assign_root_causes(
            scenario.evaluator_id,
            scenario.first.id,
            CalibrationRootCauseAssign(
                groups=[_group("Anything", [scenario.labels[2]])],
                unassign_expectation_ids=[],
            ),
            ACTOR,
        )
    late = await harness.expect(scenario.evaluator_id)
    with pytest.raises(ExpectationNotInRun):
        await harness.service.assign_root_causes(
            scenario.evaluator_id,
            scenario.first.id,
            CalibrationRootCauseAssign(
                groups=[_group("Anything", [late])], unassign_expectation_ids=[]
            ),
            ACTOR,
        )
    held_out = await harness.expect(scenario.evaluator_id, ExpectationSplit.TEST)
    test_run = await harness.runs.start_run(
        scenario.evaluator_id, 1, ExpectationSplit.TEST, [], [], ACTOR
    )
    with pytest.raises(HeldOutRootCauseAssignment):
        await harness.service.assign_root_causes(
            scenario.evaluator_id,
            test_run.id,
            CalibrationRootCauseAssign(
                groups=[_group("Anything", [held_out])], unassign_expectation_ids=[]
            ),
            ACTOR,
        )
    page, _ = await harness.service.list_root_causes(
        CalibrationRootCauseFilter(evaluator_id=scenario.evaluator_id), ACTOR
    )
    assert "Anything" not in [item.title for item in page]


async def test_root_cause_crud(harness: Harness) -> None:
    """Create, rename, clear the description of, and delete a root cause."""
    evaluator_id = await harness.create_evaluator()
    first = await harness.service.create_root_cause(
        evaluator_id, "One", "Why", ExpectationSource.HUMAN, ACTOR
    )
    second = await harness.service.create_root_cause(
        evaluator_id, "Two", None, ExpectationSource.HUMAN, ACTOR
    )
    with pytest.raises(DuplicateRootCauseTitle):
        await harness.service.create_root_cause(
            evaluator_id, "One", None, ExpectationSource.HUMAN, ACTOR
        )
    with pytest.raises(DuplicateRootCauseTitle):
        await harness.service.update_root_cause(
            evaluator_id, second.id, CalibrationRootCauseUpdate(title="One"), ACTOR
        )
    updated = await harness.service.update_root_cause(
        evaluator_id,
        first.id,
        CalibrationRootCauseUpdate(title="Uno", description=None),
        ACTOR,
    )
    assert (updated.title, updated.description) == ("Uno", None)
    assert updated.source is ExpectationSource.HUMAN
    edited = await harness.service.update_root_cause(
        evaluator_id,
        first.id,
        CalibrationRootCauseUpdate(description="Agent", source=ExpectationSource.AGENT),
        ACTOR,
    )
    assert (edited.title, edited.source) == ("Uno", ExpectationSource.AGENT)
    other = await harness.create_evaluator_named("other")
    with pytest.raises(CalibrationRootCauseNotFound):
        await harness.service.get_root_cause(other, first.id, ACTOR)
    await harness.service.delete_root_cause(evaluator_id, first.id, ACTOR)
    with pytest.raises(CalibrationRootCauseNotFound):
        await harness.service.get_root_cause(evaluator_id, first.id, ACTOR)


async def test_change_lines_lock_once_the_draft_runs(harness: Harness) -> None:
    """Set and clear change lines on a draft, and refuse them after it runs."""
    evaluator_id = await harness.create_evaluator()
    await harness.create_version(evaluator_id)
    draft = await harness.create_version(
        evaluator_id, calibrated_from=1, state=PluginVersionState.DRAFT
    )
    first = await harness.service.create_root_cause(
        evaluator_id, "Any policy", None, ExpectationSource.AGENT, ACTOR
    )
    await harness.service.create_root_cause(
        evaluator_id, "Escalations", None, ExpectationSource.AGENT, ACTOR
    )
    result = await harness.service.update_version_changes(
        evaluator_id,
        2,
        [
            EvaluatorVersionChangeSet(
                root_cause_id=first.id, change="Checks the matched policy"
            ),
            EvaluatorVersionChangeSet(title="Escalations", change="Allows them"),
        ],
        ACTOR,
    )
    assert result.editable
    assert [
        (result.root_causes[item.root_cause_id].title, item.change)
        for item in result.changes
    ] == [("Any policy", "Checks the matched policy"), ("Escalations", "Allows them")]
    cleared = await harness.service.update_version_changes(
        evaluator_id,
        2,
        [EvaluatorVersionChangeSet(title="Escalations", change=None)],
        ACTOR,
    )
    assert [item.change for item in cleared.changes] == ["Checks the matched policy"]
    with pytest.raises(CalibrationRootCauseTitleNotFound):
        await harness.service.update_version_changes(
            evaluator_id,
            2,
            [EvaluatorVersionChangeSet(title="Missing", change="x")],
            ACTOR,
        )
    with pytest.raises(InvalidPluginVersionState):
        await harness.service.update_version_changes(
            evaluator_id,
            1,
            [EvaluatorVersionChangeSet(root_cause_id=first.id, change="x")],
            ACTOR,
        )

    draft.lock_for_calibration()
    await harness.plugins.update_version(draft)
    locked = await harness.service.list_version_changes(evaluator_id, 2, ACTOR)
    assert not locked.editable
    assert [item.change for item in locked.changes] == ["Checks the matched policy"]
    with pytest.raises(InvalidPluginVersionState):
        await harness.service.update_version_changes(
            evaluator_id,
            2,
            [EvaluatorVersionChangeSet(root_cause_id=first.id, change="Later")],
            ACTOR,
        )
    with pytest.raises(RootCauseInUse):
        await harness.service.delete_root_cause(evaluator_id, first.id, ACTOR)


async def test_deleting_a_root_cause_drops_draft_change_lines(
    harness: Harness,
) -> None:
    """Delete a root cause named only by an unrun draft's change line."""
    evaluator_id = await harness.create_evaluator()
    await harness.create_version(evaluator_id)
    await harness.create_version(
        evaluator_id, calibrated_from=1, state=PluginVersionState.WRITING
    )
    root_cause = await harness.service.create_root_cause(
        evaluator_id, "Any policy", None, ExpectationSource.AGENT, ACTOR
    )
    await harness.service.update_version_changes(
        evaluator_id,
        2,
        [EvaluatorVersionChangeSet(root_cause_id=root_cause.id, change="Checks")],
        ACTOR,
    )
    await harness.service.delete_root_cause(evaluator_id, root_cause.id, ACTOR)
    result = await harness.service.list_version_changes(evaluator_id, 2, ACTOR)
    assert result.changes == []
