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
"""In-memory calibration run repository."""

import uuid
from datetime import UTC, datetime

from kitaru.api_models.v1.evaluator_expectation import (
    ExpectationSplit,
    ExpectationStatus,
)
from kitaru.api_models.v1.job import JobStatus
from kitaru.server.application.models.calibration_run import CalibrationRunFilter
from kitaru.server.domain.calibration_run import (
    CalibrationRun,
    CalibrationRunJob,
    CalibrationRunLabel,
    CalibrationRunNotFound,
)
from kitaru.server.domain.evaluator_expectation import (
    DEFAULT_PARAMS_HASH,
    CalibrationPair,
)
from kitaru.server.domain.job import Job
from kitaru.server.domain.task import EvaluationTask
from kitaru_test_support.common import _paginate_fake, _renewed_timestamp
from kitaru_test_support.evaluations import (
    FakeEvaluationRepository,
    FakeEvaluatorExpectationRepository,
)
from kitaru_test_support.jobs_tasks import FakeJobRepository


def _to_run_job(job: Job) -> CalibrationRunJob:
    """Build a run's job progress from a job.

    Args:
        job: Job the run waits on.

    Returns:
        Progress of the job.
    """
    return CalibrationRunJob(
        job_id=job.id,
        status=job.status,
        started_at=job.started_at,
        ended_at=job.ended_at,
    )


class FakeCalibrationRunRepository:
    """In-memory calibration run repository."""

    def __init__(
        self,
        expectations: FakeEvaluatorExpectationRepository,
        evaluations: FakeEvaluationRepository,
        jobs: FakeJobRepository | None = None,
    ) -> None:
        """Initialize the repository.

        Args:
            expectations: Fake expectation repository, copied into snapshots.
            evaluations: Fake evaluation repository, paired with snapshots.
            jobs: Fake job repository, consulted for the progress of a run's
                jobs.
        """
        self._runs: dict[uuid.UUID, CalibrationRun] = {}
        self._job_ids: dict[uuid.UUID, list[uuid.UUID]] = {}
        self._job_outcomes: dict[tuple[uuid.UUID, uuid.UUID], CalibrationRunJob] = {}
        self._labels: dict[uuid.UUID, list[CalibrationRunLabel]] = {}
        self._expectations = expectations
        self._evaluations = evaluations
        self._jobs = jobs

    def _get_live_job(self, job_id: uuid.UUID) -> Job | None:
        """Load a job of the fake job repository.

        Args:
            job_id: Id of the job.

        Returns:
            Stored job, None when absent.
        """
        if self._jobs is None:
            return None
        return self._jobs._jobs.get(job_id)

    def _hydrate(self, run: CalibrationRun) -> CalibrationRun:
        """Copy a stored run with the progress of its jobs.

        Args:
            run: Stored calibration run.

        Returns:
            Run copy carrying its jobs, a copied outcome before the live job
            and a deleted job without one counted as canceled.
        """
        jobs = []
        for job_id in self._job_ids[run.id]:
            outcome = self._job_outcomes.get((run.id, job_id))
            if outcome is not None:
                jobs.append(outcome.model_copy())
                continue
            job = self._get_live_job(job_id)
            jobs.append(
                CalibrationRunJob(job_id=job_id, status=JobStatus.CANCELED)
                if job is None
                else _to_run_job(job)
            )
        return run.model_copy(update={"jobs": jobs}, deep=True)

    async def lock_runs(self, evaluator_id: uuid.UUID, split: ExpectationSplit) -> None:
        """Lock recording runs of an evaluator on a set, a no-op in memory.

        Args:
            evaluator_id: Id of the evaluator.
            split: Set the runs score.
        """
        _ = evaluator_id, split

    async def create(
        self, run: CalibrationRun, job_ids: list[uuid.UUID]
    ) -> CalibrationRun:
        """Persist a new calibration run linked to the jobs it waits on.

        Args:
            run: Calibration run to store.
            job_ids: Ids of the jobs whose scores the run waits on.

        Returns:
            Stored calibration run with timestamps and job progress set.
        """
        now = datetime.now(UTC)
        stored = run.model_copy(update={"created": now, "updated": now, "jobs": []})
        self._runs[stored.id] = stored
        self._job_ids[stored.id] = sorted(job_ids)
        self._labels[stored.id] = []
        for job_id in job_ids:
            job = self._get_live_job(job_id)
            if job is not None and job.settled:
                self._job_outcomes[(stored.id, job_id)] = _to_run_job(job)
        return self._hydrate(stored)

    async def link_jobs(
        self, run: CalibrationRun, job_ids: list[uuid.UUID]
    ) -> CalibrationRun:
        """Link more jobs to a stored calibration run.

        Args:
            run: Stored calibration run.
            job_ids: Ids of further jobs whose scores the run waits on.

        Raises:
            CalibrationRunNotFound: No calibration run has this id.

        Returns:
            Stored calibration run with the progress of all its jobs.
        """
        stored = self._runs.get(run.id)
        if stored is None:
            raise CalibrationRunNotFound(run.id)
        self._job_ids[run.id] = sorted({*self._job_ids[run.id], *job_ids})
        for job_id in job_ids:
            job = self._get_live_job(job_id)
            if job is not None and job.settled:
                self._job_outcomes[(run.id, job_id)] = _to_run_job(job)
        return self._hydrate(stored)

    def _list_queued_session_ids(
        self, evaluator_version_id: uuid.UUID
    ) -> set[uuid.UUID]:
        """List the sessions an unfinished evaluation task of a version scores.

        Args:
            evaluator_version_id: Id of the evaluator version.

        Returns:
            Input session ids of the version's unfinished evaluator tasks
            without params, none without a fake task repository.
        """
        if self._jobs is None or self._jobs._tasks is None:
            return set()
        return {
            task.input_session_id
            for task in self._jobs._tasks._tasks.values()
            if isinstance(task, EvaluationTask)
            and task.plugin_version_id == evaluator_version_id
            and not task.terminal
            and not task.params
        }

    async def list_unqueued_sessions(
        self, run: CalibrationRun
    ) -> list[tuple[uuid.UUID, uuid.UUID]]:
        """List the sessions of a run's snapshot its version neither scored nor queued.

        Args:
            run: Stored calibration run with its snapshot.

        Returns:
            (session_id, agent_id) of every such session in session id order.
        """
        sessions = self._expectations._sessions
        assert sessions is not None
        skipped = {
            evaluation.session_id
            for evaluation in self._expectations._version_evaluations(
                run.evaluator_version_id
            )
        } | self._list_queued_session_ids(run.evaluator_version_id)
        session_ids = {
            label.session_id
            for label in self._labels.get(run.id, [])
            if label.session_id not in skipped
        }
        return [
            (session_id, sessions._sessions[session_id].agent_id)
            for session_id in sorted(session_ids)
        ]

    async def record_job_outcomes(self, jobs: list[Job]) -> list[CalibrationRun]:
        """Copy settled jobs' outcomes onto their unsettled runs.

        Args:
            jobs: Settled jobs.

        Returns:
            Unsettled runs waiting on one of the jobs in id order.
        """
        runs = []
        for run_id in sorted(self._runs):
            run = self._runs[run_id]
            if run.settled:
                continue
            linked = [job for job in jobs if job.id in self._job_ids[run_id]]
            if not linked:
                continue
            for job in linked:
                self._job_outcomes[(run_id, job.id)] = _to_run_job(job)
            runs.append(self._hydrate(run))
        return runs

    async def list_current_labels(
        self, run: CalibrationRun
    ) -> list[CalibrationRunLabel]:
        """Read the labels a snapshot of the run would copy now, without storing.

        Args:
            run: Calibration run.

        Returns:
            Confirmed expectations of the run's evaluator and set as copies
            attributed to the run.
        """
        return [
            CalibrationRunLabel(
                run_id=run.id,
                expectation_id=expectation.id,
                owner_id=expectation.owner_id,
                session_id=expectation.session_id,
                name=expectation.name,
                score=expectation.score,
                value=expectation.value,
                passed=expectation.passed,
                tolerance=expectation.tolerance,
                note=expectation.note,
                source=expectation.source,
                split=expectation.split,
                expectation_created=expectation.created,
                expectation_updated=expectation.updated,
            )
            for expectation in sorted(
                self._expectations._expectations.values(), key=lambda e: e.id
            )
            if expectation.evaluator_id == run.evaluator_id
            and expectation.split is run.split
            and expectation.status is ExpectationStatus.CONFIRMED
            and expectation.created is not None
            and expectation.updated is not None
        ]

    async def snapshot_labels(self, run: CalibrationRun) -> int:
        """Copy the confirmed expectations of the run's evaluator and set.

        Args:
            run: Stored calibration run.

        Returns:
            Number of expectations copied.
        """
        labels = await self.list_current_labels(run)
        self._labels[run.id] = labels
        return len(labels)

    async def update(self, run: CalibrationRun) -> CalibrationRun:
        """Persist the snapshot summary of a calibration run.

        Args:
            run: Calibration run with modified fields.

        Raises:
            CalibrationRunNotFound: No calibration run has this id.

        Returns:
            Stored calibration run with the updated timestamp renewed.
        """
        stored = self._runs.get(run.id)
        if stored is None:
            raise CalibrationRunNotFound(run.id)
        updated = stored.model_copy(
            update={
                "labels": run.labels,
                "previous_run_id": run.previous_run_id,
                "label_changes": run.label_changes,
                "settled_status": run.settled_status,
                "settled_started_at": run.settled_started_at,
                "settled_finished_at": run.settled_finished_at,
                "updated": _renewed_timestamp(stored.updated),
            }
        )
        self._runs[run.id] = updated
        return self._hydrate(updated)

    async def get(self, run_id: uuid.UUID) -> CalibrationRun:
        """Load a calibration run by id.

        Args:
            run_id: Id of the calibration run.

        Raises:
            CalibrationRunNotFound: No calibration run has this id.

        Returns:
            Stored calibration run.
        """
        run = self._runs.get(run_id)
        if run is None:
            raise CalibrationRunNotFound(run_id)
        return self._hydrate(run)

    async def query(
        self, run_filter: CalibrationRunFilter
    ) -> tuple[list[CalibrationRun], str | None]:
        """Query the calibration runs of an evaluator matching a filter.

        Args:
            run_filter: Filter and pagination parameters.

        Returns:
            Page of matching calibration runs and the next cursor.
        """
        runs = [
            run
            for run in self._runs.values()
            if run.evaluator_id == run_filter.evaluator_id
            and (run_filter.version is None or run.version == run_filter.version)
            and (run_filter.split is None or run.split is run_filter.split)
        ]
        page, next_cursor = _paginate_fake(runs, run_filter)
        return [self._hydrate(run) for run in page], next_cursor

    async def get_latest_run(
        self, evaluator_version_id: uuid.UUID, split: ExpectationSplit
    ) -> CalibrationRun | None:
        """Find the newest calibration run of a version on a set.

        Args:
            evaluator_version_id: Id of the evaluator version.
            split: Set the run scored.

        Returns:
            Newest calibration run, None when the version has none on the set.
        """
        runs = [
            run
            for run in self._runs.values()
            if run.evaluator_version_id == evaluator_version_id and run.split is split
        ]
        return self._hydrate(max(runs, key=lambda run: run.id)) if runs else None

    async def get_previous_run(self, run: CalibrationRun) -> CalibrationRun | None:
        """Find the calibration run of the same evaluator and set before a run.

        Args:
            run: Stored calibration run.

        Returns:
            Newest earlier run of any version of the evaluator on the run's
            set, None when the run is the first.
        """
        runs = [
            other
            for other in self._runs.values()
            if other.evaluator_id == run.evaluator_id
            and other.split is run.split
            and other.id < run.id
        ]
        return self._hydrate(max(runs, key=lambda other: other.id)) if runs else None

    async def list_labels(self, run_id: uuid.UUID) -> list[CalibrationRunLabel]:
        """List the label snapshot of a calibration run.

        Args:
            run_id: Id of the calibration run.

        Returns:
            Copied expectations in expectation id order.
        """
        return [label.model_copy() for label in self._labels.get(run_id, [])]

    async def list_label_pairs(
        self,
        run: CalibrationRun,
        evaluator_version_id: uuid.UUID,
        created_before: datetime | None,
    ) -> list[CalibrationPair]:
        """Pair a run's label snapshot with a version's evaluations.

        Args:
            run: Stored calibration run.
            evaluator_version_id: Id of the evaluator version whose
                evaluations to pair.
            created_before: Latest creation time of a paired evaluation,
                None pairs evaluations of any time.

        Returns:
            Every copied expectation in expectation id order, rebuilt as it
            stood when the run started and paired with the version's newest
            evaluation of the same session and name run without params.
        """
        newest = {
            (evaluation.session_id, evaluation.name): evaluation
            for evaluation in sorted(
                self._evaluations._evaluations.values(), key=lambda e: e.id
            )
            if evaluation.evaluator_version_id == evaluator_version_id
            and evaluation.params_hash == DEFAULT_PARAMS_HASH
            and (
                created_before is None
                or evaluation.created is None
                or evaluation.created <= created_before
            )
        }
        return [
            CalibrationPair(
                expectation=label.to_expectation(run.evaluator_id),
                evaluation=newest.get((label.session_id, label.name)),
            )
            for label in self._labels.get(run.id, [])
        ]
