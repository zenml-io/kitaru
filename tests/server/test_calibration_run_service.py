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
"""Tests for the calibration run service."""

import uuid
from datetime import UTC, datetime, timedelta

import pytest

from kitaru.api_models.v1.evaluation import EvaluationResult
from kitaru.api_models.v1.evaluator_expectation import (
    CalibrationLabelChangeKind,
    CalibrationRunStatus,
    ExpectationSplit,
    ExpectationStatus,
)
from kitaru.api_models.v1.job import JobKind, JobStatus
from kitaru.api_models.v1.session import SessionStatus
from kitaru.server.application.events import JobsSettled
from kitaru.server.application.models.auth import AuthContext
from kitaru.server.application.models.calibration_run import CalibrationRunFilter
from kitaru.server.application.models.evaluator_expectation import (
    EvaluatorExpectationCreate,
    EvaluatorExpectationUpdate,
)
from kitaru.server.application.services.calibration_run_service import (
    CalibrationRunService,
)
from kitaru.server.application.services.calibration_run_settlement import (
    settle_calibration_runs,
)
from kitaru.server.application.services.evaluator_expectation_service import (
    EvaluatorExpectationService,
)
from kitaru.server.domain.account import Account
from kitaru.server.domain.calibration_root_cause import (
    CalibrationRootCause,
    RootCauseAssignment,
)
from kitaru.server.domain.calibration_run import (
    CalibrationLabelChangeCounts,
    CalibrationRun,
    CalibrationRunJob,
    CalibrationRunNotFound,
)
from kitaru.server.domain.evaluation import Evaluation
from kitaru.server.domain.evaluator_expectation import EvaluatorExpectation
from kitaru.server.domain.job import Job
from kitaru.server.domain.plugin import (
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
    FakeJobRepository,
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
    """Calibration run service over fake repositories."""

    def __init__(self) -> None:
        """Wire the fakes and the services."""
        self.plugins = FakePluginRepository()
        self.evaluations = FakeEvaluationRepository(self.plugins)
        self.sessions = FakeSessionRepository(evaluations=self.evaluations)
        self.jobs = FakeJobRepository()
        self.expectation_repository = FakeEvaluatorExpectationRepository(
            self.sessions, self.evaluations
        )
        self.runs = FakeCalibrationRunRepository(
            self.expectation_repository, self.evaluations, self.jobs
        )
        self.root_causes = FakeCalibrationRootCauseRepository(self.runs)
        self.expectations = EvaluatorExpectationService(
            repository=self.expectation_repository,
            plugin_repository=self.plugins,
            session_repository=self.sessions,
            root_cause_repository=self.root_causes,
        )
        self.service = CalibrationRunService(
            repository=self.runs,
            plugin_repository=self.plugins,
            root_cause_repository=self.root_causes,
        )

    async def create_evaluator(self) -> uuid.UUID:
        """Store an evaluator and return its id."""
        plugin = await create_plugin(
            self.plugins, ACCOUNT.id, PluginKind.EVALUATOR, "accuracy"
        )
        return plugin.id

    async def create_version(
        self, evaluator_id: uuid.UUID, calibrated_from: int | None = None
    ) -> PluginVersion:
        """Store a version of an evaluator."""
        return await self.plugins.create_version(
            evaluator_id, SOURCE, None, calibrated_from=calibrated_from
        )

    async def expect(
        self, evaluator_id: uuid.UUID, passed: bool
    ) -> EvaluatorExpectation:
        """Store a confirmed verdict expectation on a new session."""
        session = await create_session(
            self.sessions,
            ACCOUNT.id,
            agent_id=uuid.uuid4(),
            status=SessionStatus.COMPLETED,
        )
        return await self.expectations.create_expectation(
            evaluator_id,
            EvaluatorExpectationCreate(
                session_id=session.id, name="accuracy", passed=passed, split=SPLIT
            ),
            ACTOR,
        )

    async def score(
        self, version: PluginVersion, session_id: uuid.UUID, passed: bool
    ) -> None:
        """Store an evaluation of an evaluator version."""
        result = EvaluationResult(name="accuracy", score=passed)
        await self.evaluations.create_task_evaluations(
            [
                Evaluation(
                    owner_id=ACCOUNT.id,
                    evaluator_version_id=version.id,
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

    async def create_job(self) -> Job:
        """Store a pending evaluation job."""
        return await self.jobs.create(Job(owner_id=ACCOUNT.id, kind=JobKind.EVALUATION))

    async def settle_job(self, job: Job, status: JobStatus) -> Job:
        """Settle a job and publish its settlement to the calibration runs."""
        stored = await self.jobs.get(job.id)
        now = datetime.now(UTC)
        stored.start(now)
        stored.settle(status, None, now)
        settled = await self.jobs.update(stored)
        await settle_calibration_runs(JobsSettled(jobs=[settled]), self.runs)
        return settled


@pytest.fixture
def harness() -> Harness:
    """Provide the service over fresh fakes."""
    return Harness()


async def test_run_snapshots_the_confirmed_labels_of_its_set(
    harness: Harness,
) -> None:
    """Copy confirmed expectations of the set only."""
    evaluator_id = await harness.create_evaluator()
    await harness.create_version(evaluator_id)
    await harness.expect(evaluator_id, True)
    proposed = await harness.expect(evaluator_id, False)
    await harness.expectations.update_expectation(
        evaluator_id,
        proposed.id,
        EvaluatorExpectationUpdate(status=ExpectationStatus.PROPOSED),
        ACTOR,
    )
    run = await harness.service.start_run(evaluator_id, 1, SPLIT, [], [], ACTOR)
    assert run.labels == 1
    assert run.status is CalibrationRunStatus.COMPLETED
    assert run.previous_run_id is None
    assert run.label_changes is None
    other = await harness.service.start_run(
        evaluator_id, 1, ExpectationSplit.TEST, [], [], ACTOR
    )
    assert other.labels == 0
    assert other.previous_run_id is None


async def test_frozen_results_ignore_label_edits_after_the_run(
    harness: Harness,
) -> None:
    """Keep an old run's numbers after a label it scored is edited."""
    evaluator_id = await harness.create_evaluator()
    first = await harness.create_version(evaluator_id)
    second = await harness.create_version(evaluator_id, calibrated_from=1)
    labels = [await harness.expect(evaluator_id, True) for _ in range(3)]
    for label in labels:
        await harness.score(first, label.session_id, False)
        await harness.score(second, label.session_id, True)
    run = await harness.service.start_run(evaluator_id, 2, SPLIT, [], [], ACTOR)
    assert run.compared_version == 1
    before = await harness.service.get_run_calibration(
        evaluator_id, run.id, None, ACTOR
    )
    changes = before.splits[1].changes
    assert changes is not None
    assert changes.fixed == 3

    await harness.expectations.update_expectation(
        evaluator_id, labels[0].id, EvaluatorExpectationUpdate(passed=False), ACTOR
    )
    live = await harness.expectations.get_calibration(
        evaluator_id, 2, None, SPLIT, None, ACTOR
    )
    live_changes = live.splits[1].changes
    assert live_changes is not None
    assert (live_changes.fixed, live_changes.regressed) == (2, 1)

    after = await harness.service.get_run_calibration(evaluator_id, run.id, None, ACTOR)
    assert after == before
    assert after.rows[0].expectation.passed is True


async def test_next_run_counts_the_label_changes(harness: Harness) -> None:
    """Diff a run's snapshot against the previous run on the same set."""
    evaluator_id = await harness.create_evaluator()
    await harness.create_version(evaluator_id)
    await harness.create_version(evaluator_id, calibrated_from=1)
    edited = await harness.expect(evaluator_id, True)
    removed = await harness.expect(evaluator_id, True)
    await harness.expect(evaluator_id, True)
    first = await harness.service.start_run(evaluator_id, 1, SPLIT, [], [], ACTOR)
    await harness.expectations.update_expectation(
        evaluator_id, edited.id, EvaluatorExpectationUpdate(passed=False), ACTOR
    )
    await harness.expectations.update_expectation(
        evaluator_id, edited.id, EvaluatorExpectationUpdate(note="why"), ACTOR
    )
    await harness.expectations.delete_expectation(evaluator_id, removed.id, ACTOR)
    added = await harness.expect(evaluator_id, False)

    second = await harness.service.start_run(evaluator_id, 2, SPLIT, [], [], ACTOR)
    assert second.previous_run_id == first.id
    assert second.label_changes == CalibrationLabelChangeCounts(
        added=1, removed=1, changed=1
    )
    run, changes = await harness.service.list_label_changes(
        evaluator_id, second.id, ACTOR
    )
    assert run.id == second.id
    by_kind = {change.kind: change for change in changes}
    assert by_kind[CalibrationLabelChangeKind.ADDED].expectation_id == added.id
    assert by_kind[CalibrationLabelChangeKind.REMOVED].expectation_id == removed.id
    edit = by_kind[CalibrationLabelChangeKind.CHANGED]
    assert edit.expectation_id == edited.id
    assert edit.before is not None and edit.before.passed is True
    assert edit.after is not None and edit.after.passed is False
    _, none = await harness.service.list_label_changes(evaluator_id, first.id, ACTOR)
    assert none == []


async def test_call_without_new_jobs_joins_the_unfinished_run(
    harness: Harness,
) -> None:
    """Return the unfinished run instead of starting a second one."""
    evaluator_id = await harness.create_evaluator()
    await harness.create_version(evaluator_id)
    await harness.expect(evaluator_id, True)
    job = await harness.create_job()
    run = await harness.service.start_run(evaluator_id, 1, SPLIT, [job.id], [], ACTOR)
    assert run.status is CalibrationRunStatus.PENDING
    joined = await harness.service.start_run(
        evaluator_id, 1, SPLIT, [], [job.id], ACTOR
    )
    assert joined.id == run.id

    stored = await harness.jobs.get(job.id)
    now = datetime.now(UTC)
    stored.start(now)
    stored.settle(JobStatus.COMPLETED, None, now)
    await harness.jobs.update(stored)
    finished = await harness.service.get_run(evaluator_id, run.id, ACTOR)
    assert finished.status is CalibrationRunStatus.COMPLETED
    again = await harness.service.start_run(evaluator_id, 1, SPLIT, [], [], ACTOR)
    assert again.id == run.id


async def test_identical_calibration_returns_the_latest_run(
    harness: Harness,
) -> None:
    """Return the version's latest run while its labels are unchanged."""
    evaluator_id = await harness.create_evaluator()
    await harness.create_version(evaluator_id)
    await harness.create_version(evaluator_id, calibrated_from=1)
    labeled = await harness.expect(evaluator_id, True)
    first = await harness.service.start_run(evaluator_id, 1, SPLIT, [], [], ACTOR)
    other_version = await harness.service.start_run(
        evaluator_id, 2, SPLIT, [], [], ACTOR
    )
    assert other_version.id != first.id

    # Notes and proposals do not decide agreement, so they change nothing.
    await harness.expectations.update_expectation(
        evaluator_id, labeled.id, EvaluatorExpectationUpdate(note="why"), ACTOR
    )
    proposed = await harness.expect(evaluator_id, False)
    await harness.expectations.update_expectation(
        evaluator_id,
        proposed.id,
        EvaluatorExpectationUpdate(status=ExpectationStatus.PROPOSED),
        ACTOR,
    )
    same = await harness.service.start_run(evaluator_id, 1, SPLIT, [], [], ACTOR)
    assert same.id == first.id
    runs, _ = await harness.service.list_runs(
        CalibrationRunFilter(evaluator_id=evaluator_id), ACTOR
    )
    assert len(runs) == 2


@pytest.mark.parametrize("edit", ["add", "remove", "change"])
async def test_label_change_records_a_new_run(harness: Harness, edit: str) -> None:
    """Record a new run once a label of the set was added, removed, or changed."""
    evaluator_id = await harness.create_evaluator()
    await harness.create_version(evaluator_id)
    labeled = await harness.expect(evaluator_id, True)
    await harness.expect(evaluator_id, True)
    first = await harness.service.start_run(evaluator_id, 1, SPLIT, [], [], ACTOR)
    if edit == "add":
        await harness.expect(evaluator_id, False)
    elif edit == "remove":
        await harness.expectations.delete_expectation(evaluator_id, labeled.id, ACTOR)
    else:
        await harness.expectations.update_expectation(
            evaluator_id, labeled.id, EvaluatorExpectationUpdate(passed=False), ACTOR
        )
    second = await harness.service.start_run(evaluator_id, 1, SPLIT, [], [], ACTOR)
    assert second.id != first.id
    assert second.previous_run_id == first.id
    assert second.label_changes == CalibrationLabelChangeCounts(
        added=int(edit == "add"),
        removed=int(edit == "remove"),
        changed=int(edit == "change"),
    )


async def test_new_run_keeps_root_causes_of_unchanged_labels(
    harness: Harness,
) -> None:
    """Carry root causes over, except the one of a label that changed."""
    evaluator_id = await harness.create_evaluator()
    await harness.create_version(evaluator_id)
    kept = await harness.expect(evaluator_id, True)
    corrected = await harness.expect(evaluator_id, True)
    first = await harness.service.start_run(evaluator_id, 1, SPLIT, [], [], ACTOR)
    root_cause = await harness.root_causes.create(
        CalibrationRootCause(
            owner_id=ACCOUNT.id,
            evaluator_id=evaluator_id,
            title="Too strict",
        )
    )
    await harness.root_causes.save_assignments(
        [
            RootCauseAssignment(
                run_id=first.id, expectation_id=label.id, root_cause_id=root_cause.id
            )
            for label in (kept, corrected)
        ]
    )
    await harness.expectations.update_expectation(
        evaluator_id, corrected.id, EvaluatorExpectationUpdate(passed=False), ACTOR
    )
    second = await harness.service.start_run(evaluator_id, 1, SPLIT, [], [], ACTOR)
    assert second.id != first.id
    assert await harness.root_causes.list_run_assignments(second.id) == [
        RootCauseAssignment(
            run_id=second.id, expectation_id=kept.id, root_cause_id=root_cause.id
        )
    ]


async def test_replacing_a_removed_label_records_a_new_run(
    harness: Harness,
) -> None:
    """Compare expectation ids, not only the expected results they carry."""
    evaluator_id = await harness.create_evaluator()
    await harness.create_version(evaluator_id)
    labeled = await harness.expect(evaluator_id, True)
    first = await harness.service.start_run(evaluator_id, 1, SPLIT, [], [], ACTOR)
    await harness.expectations.update_expectation(
        evaluator_id,
        labeled.id,
        EvaluatorExpectationUpdate(status=ExpectationStatus.PROPOSED),
        ACTOR,
    )
    await harness.expect(evaluator_id, True)
    second = await harness.service.start_run(evaluator_id, 1, SPLIT, [], [], ACTOR)
    assert second.id != first.id
    assert second.label_changes == CalibrationLabelChangeCounts(added=1, removed=1)


async def test_new_or_unlinked_jobs_record_a_new_run(harness: Harness) -> None:
    """Record a new run when scoring the latest run does not wait on happens."""
    evaluator_id = await harness.create_evaluator()
    await harness.create_version(evaluator_id)
    await harness.expect(evaluator_id, True)
    first = await harness.service.start_run(evaluator_id, 1, SPLIT, [], [], ACTOR)
    job = await harness.create_job()
    created = await harness.service.start_run(
        evaluator_id, 1, SPLIT, [job.id], [], ACTOR
    )
    assert created.id != first.id
    assert created.label_changes == CalibrationLabelChangeCounts()

    unlinked = await harness.create_job()
    joined = await harness.service.start_run(
        evaluator_id, 1, SPLIT, [], [job.id], ACTOR
    )
    assert joined.id == created.id
    waiting = await harness.service.start_run(
        evaluator_id, 1, SPLIT, [], [job.id, unlinked.id], ACTOR
    )
    assert waiting.id != created.id
    assert {item.job_id for item in waiting.jobs} == {job.id, unlinked.id}


async def test_settled_run_survives_rescoring_and_job_deletion(
    harness: Harness,
) -> None:
    """Keep a finished run's status, timing, and results unchanged."""
    evaluator_id = await harness.create_evaluator()
    version = await harness.create_version(evaluator_id)
    labeled = await harness.expect(evaluator_id, True)
    job = await harness.create_job()
    run = await harness.service.start_run(evaluator_id, 1, SPLIT, [job.id], [], ACTOR)
    await harness.score(version, labeled.session_id, True)
    settled_job = await harness.settle_job(job, JobStatus.COMPLETED)
    finished = await harness.service.get_run(evaluator_id, run.id, ACTOR)
    assert finished.settled
    assert finished.status is CalibrationRunStatus.COMPLETED
    assert finished.finished_at == settled_job.ended_at
    before = await harness.service.get_run_calibration(
        evaluator_id, run.id, None, ACTOR
    )
    assert before.splits[1].summary.matches == 1

    # Re-score the set: a new label brings a new job, and the labeled
    # session is scored again with the opposite verdict.
    await harness.expect(evaluator_id, True)
    rescoring = await harness.create_job()
    rerun = await harness.service.start_run(
        evaluator_id, 1, SPLIT, [rescoring.id], [], ACTOR
    )
    assert rerun.id != run.id
    await harness.score(version, labeled.session_id, False)
    await harness.settle_job(rescoring, JobStatus.FAILED)
    await harness.jobs.delete(job.id)

    after = await harness.service.get_run(evaluator_id, run.id, ACTOR)
    assert after.status is CalibrationRunStatus.COMPLETED
    assert (after.started_at, after.finished_at) == (
        finished.started_at,
        finished.finished_at,
    )
    assert after.jobs == finished.jobs
    assert (
        await harness.service.get_run_calibration(evaluator_id, run.id, None, ACTOR)
        == before
    )


async def test_job_deleted_before_the_run_settles_keeps_its_outcome(
    harness: Harness,
) -> None:
    """Settle on the copied outcome of a job deleted while another ran."""
    evaluator_id = await harness.create_evaluator()
    await harness.create_version(evaluator_id)
    await harness.expect(evaluator_id, True)
    failed = await harness.create_job()
    running = await harness.create_job()
    run = await harness.service.start_run(
        evaluator_id, 1, SPLIT, [failed.id, running.id], [], ACTOR
    )
    await harness.settle_job(failed, JobStatus.FAILED)
    await harness.jobs.delete(failed.id)
    unsettled = await harness.service.get_run(evaluator_id, run.id, ACTOR)
    assert unsettled.status is CalibrationRunStatus.RUNNING
    assert not unsettled.settled

    await harness.settle_job(running, JobStatus.COMPLETED)
    settled = await harness.service.get_run(evaluator_id, run.id, ACTOR)
    assert settled.settled
    assert settled.status is CalibrationRunStatus.FAILED


async def test_run_waiting_on_settled_jobs_settles_at_once(
    harness: Harness,
) -> None:
    """Copy the outcome of jobs that settled before the run was recorded."""
    evaluator_id = await harness.create_evaluator()
    await harness.create_version(evaluator_id)
    await harness.expect(evaluator_id, True)
    job = await harness.create_job()
    await harness.settle_job(job, JobStatus.CANCELED)
    run = await harness.service.start_run(evaluator_id, 1, SPLIT, [job.id], [], ACTOR)
    assert run.settled
    assert run.status is CalibrationRunStatus.CANCELED
    await harness.jobs.delete(job.id)
    stored = await harness.service.get_run(evaluator_id, run.id, ACTOR)
    assert stored.status is CalibrationRunStatus.CANCELED
    assert stored.finished_at == run.finished_at


async def test_label_edit_while_jobs_are_in_flight_records_a_linked_run(
    harness: Harness,
) -> None:
    """Record a new run waiting on the in-flight jobs after a label edit."""
    evaluator_id = await harness.create_evaluator()
    await harness.create_version(evaluator_id)
    labeled = await harness.expect(evaluator_id, True)
    job = await harness.create_job()
    first = await harness.service.start_run(evaluator_id, 1, SPLIT, [job.id], [], ACTOR)
    await harness.expectations.update_expectation(
        evaluator_id, labeled.id, EvaluatorExpectationUpdate(passed=False), ACTOR
    )
    second = await harness.service.start_run(
        evaluator_id, 1, SPLIT, [], [job.id], ACTOR
    )
    assert second.id != first.id
    assert second.previous_run_id == first.id
    assert second.label_changes == CalibrationLabelChangeCounts(changed=1)
    assert [item.job_id for item in second.jobs] == [job.id]
    assert second.status is CalibrationRunStatus.PENDING

    await harness.settle_job(job, JobStatus.COMPLETED)
    for run_id in (first.id, second.id):
        settled = await harness.service.get_run(evaluator_id, run_id, ACTOR)
        assert settled.settled
        assert settled.status is CalibrationRunStatus.COMPLETED


async def test_runs_list_newest_first_and_filter_by_version(
    harness: Harness,
) -> None:
    """List an evaluator's runs, optionally of one version."""
    evaluator_id = await harness.create_evaluator()
    await harness.create_version(evaluator_id)
    await harness.create_version(evaluator_id, calibrated_from=1)
    first = await harness.service.start_run(evaluator_id, 1, SPLIT, [], [], ACTOR)
    second = await harness.service.start_run(evaluator_id, 2, SPLIT, [], [], ACTOR)
    runs, _ = await harness.service.list_runs(
        CalibrationRunFilter(evaluator_id=evaluator_id), ACTOR
    )
    assert [run.id for run in runs] == [second.id, first.id]
    runs, _ = await harness.service.list_runs(
        CalibrationRunFilter(evaluator_id=evaluator_id, version=1), ACTOR
    )
    assert [run.id for run in runs] == [first.id]


async def test_run_is_addressed_through_its_evaluator(harness: Harness) -> None:
    """Answer not found for a run of another evaluator."""
    evaluator_id = await harness.create_evaluator()
    other = await create_plugin(
        harness.plugins, ACCOUNT.id, PluginKind.EVALUATOR, "tone"
    )
    await harness.create_version(evaluator_id)
    run = await harness.service.start_run(evaluator_id, 1, SPLIT, [], [], ACTOR)
    with pytest.raises(CalibrationRunNotFound):
        await harness.service.get_run(other.id, run.id, ACTOR)
    with pytest.raises(CalibrationRunNotFound):
        await harness.service.get_run_calibration(other.id, run.id, None, ACTOR)


def _run_with(*statuses: JobStatus) -> CalibrationRun:
    """Build a run waiting on jobs of the given statuses."""
    start = datetime(2026, 1, 1, tzinfo=UTC)
    return CalibrationRun(
        owner_id=ACCOUNT.id,
        evaluator_id=uuid.uuid4(),
        evaluator_version_id=uuid.uuid4(),
        version=1,
        split=SPLIT,
        params_hash="x",
        created=start,
        jobs=[
            CalibrationRunJob(
                job_id=uuid.uuid4(),
                status=status,
                started_at=None
                if status is JobStatus.PENDING
                else start + timedelta(minutes=index),
                ended_at=start + timedelta(minutes=10 + index)
                if status not in (JobStatus.PENDING, JobStatus.RUNNING)
                else None,
            )
            for index, status in enumerate(statuses)
        ],
    )


@pytest.mark.parametrize(
    ("statuses", "expected"),
    [
        ((), CalibrationRunStatus.COMPLETED),
        ((JobStatus.PENDING, JobStatus.PENDING), CalibrationRunStatus.PENDING),
        ((JobStatus.PENDING, JobStatus.COMPLETED), CalibrationRunStatus.RUNNING),
        ((JobStatus.RUNNING,), CalibrationRunStatus.RUNNING),
        ((JobStatus.COMPLETED, JobStatus.FAILED), CalibrationRunStatus.FAILED),
        ((JobStatus.CANCELED, JobStatus.COMPLETED), CalibrationRunStatus.CANCELED),
        ((JobStatus.COMPLETED, JobStatus.COMPLETED), CalibrationRunStatus.COMPLETED),
    ],
)
def test_status_derives_from_the_jobs(
    statuses: tuple[JobStatus, ...], expected: CalibrationRunStatus
) -> None:
    """Derive the run's status and timing from its jobs."""
    run = _run_with(*statuses)
    assert run.status is expected
    if not statuses:
        assert run.started_at == run.finished_at == run.created
    elif run.finished:
        assert run.finished_at is not None
        assert run.started_at is not None
        assert run.started_at < run.finished_at
    else:
        assert run.finished_at is None


async def test_run_queues_labels_confirmed_after_the_backlog_read(
    harness: Harness,
) -> None:
    """Queue a snapshotted label whose session no job scores yet."""
    evaluator_id = await harness.create_evaluator()
    version = await harness.create_version(evaluator_id)
    scored = await harness.expect(evaluator_id, True)
    await harness.score(version, scored.session_id, True)
    # The backlog read found nothing to score, then this label was confirmed.
    late = await harness.expect(evaluator_id, False)
    job = await harness.create_job()
    queued: list[dict[uuid.UUID, list[uuid.UUID]]] = []

    async def queue_sessions(
        session_ids_by_agent: dict[uuid.UUID, list[uuid.UUID]],
    ) -> list[uuid.UUID]:
        queued.append(session_ids_by_agent)
        return [job.id]

    run = await harness.service.start_run(
        evaluator_id, 1, SPLIT, [], [], ACTOR, queue_sessions=queue_sessions
    )
    assert [
        session_id for batch in queued for ids in batch.values() for session_id in ids
    ] == [late.session_id]
    assert run.labels == 2
    assert [item.job_id for item in run.jobs] == [job.id]
    assert run.status is CalibrationRunStatus.PENDING


async def test_run_queues_nothing_when_every_label_is_scored(
    harness: Harness,
) -> None:
    """Leave the queue callback unused when the snapshot is fully scored."""
    evaluator_id = await harness.create_evaluator()
    version = await harness.create_version(evaluator_id)
    label = await harness.expect(evaluator_id, True)
    await harness.score(version, label.session_id, True)

    async def queue_sessions(
        session_ids_by_agent: dict[uuid.UUID, list[uuid.UUID]],
    ) -> list[uuid.UUID]:
        raise AssertionError(session_ids_by_agent)

    run = await harness.service.start_run(
        evaluator_id, 1, SPLIT, [], [], ACTOR, queue_sessions=queue_sessions
    )
    assert run.status is CalibrationRunStatus.COMPLETED
