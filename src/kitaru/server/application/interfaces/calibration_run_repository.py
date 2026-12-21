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
"""Calibration run repository interface."""

import uuid
from datetime import datetime
from typing import Protocol

from kitaru.api_models.v1.evaluator_expectation import ExpectationSplit
from kitaru.server.application.models.calibration_run import CalibrationRunFilter
from kitaru.server.domain.calibration_run import CalibrationRun, CalibrationRunLabel
from kitaru.server.domain.evaluator_expectation import CalibrationPair
from kitaru.server.domain.job import Job


class CalibrationRunRepository(Protocol):
    """Persistence for calibration runs and their label snapshots."""

    async def lock_runs(self, evaluator_id: uuid.UUID, split: ExpectationSplit) -> None:
        """Lock recording runs of an evaluator on a set until commit.

        Args:
            evaluator_id: Id of the evaluator.
            split: Set the runs score.
        """
        ...

    async def create(
        self, run: CalibrationRun, job_ids: list[uuid.UUID]
    ) -> CalibrationRun:
        """Persist a new calibration run linked to the jobs it waits on.

        Args:
            run: Calibration run to store.
            job_ids: Ids of the jobs whose scores the run waits on.

        Raises:
            PluginNotFound: No evaluator has the run's evaluator id.
            PluginVersionNotFound: No version has the run's version id.
            JobNotFound: No job has one of the ids.

        Returns:
            Stored calibration run with timestamps and job progress set,
            carrying the outcome of every job already settled.
        """
        ...

    async def link_jobs(
        self, run: CalibrationRun, job_ids: list[uuid.UUID]
    ) -> CalibrationRun:
        """Link more jobs to a stored calibration run.

        Args:
            run: Stored calibration run.
            job_ids: Ids of further jobs whose scores the run waits on.

        Raises:
            CalibrationRunNotFound: No calibration run has this id.
            JobNotFound: No job has one of the ids.

        Returns:
            Stored calibration run with the progress of all its jobs,
            carrying the outcome of every job already settled.
        """
        ...

    async def list_unqueued_sessions(
        self, run: CalibrationRun
    ) -> list[tuple[uuid.UUID, uuid.UUID]]:
        """List the sessions of a run's snapshot its version neither scored nor queued.

        Args:
            run: Stored calibration run with its snapshot.

        Returns:
            (session_id, agent_id) of every session holding a copied label
            of the run, no evaluation of the run's version without params,
            and no pending or running evaluation task of the version without
            params, in session id order.
        """
        ...

    async def record_job_outcomes(self, jobs: list[Job]) -> list[CalibrationRun]:
        """Copy settled jobs' outcomes onto their runs and lock the unsettled runs.

        Args:
            jobs: Settled jobs.

        Returns:
            Unsettled runs waiting on one of the jobs in id order, locked
            until commit and read after the copy.
        """
        ...

    async def snapshot_labels(self, run: CalibrationRun) -> int:
        """Copy the confirmed expectations of the run's evaluator and set.

        Args:
            run: Stored calibration run.

        Returns:
            Number of expectations copied.
        """
        ...

    async def update(self, run: CalibrationRun) -> CalibrationRun:
        """Persist the snapshot summary and settlement of a calibration run.

        Args:
            run: Calibration run with modified fields.

        Raises:
            CalibrationRunNotFound: No calibration run has this id.

        Returns:
            Stored calibration run with the updated timestamp renewed.
        """
        ...

    async def get(self, run_id: uuid.UUID) -> CalibrationRun:
        """Load a calibration run by id.

        Args:
            run_id: Id of the calibration run.

        Raises:
            CalibrationRunNotFound: No calibration run has this id.

        Returns:
            Stored calibration run.
        """
        ...

    async def query(
        self, run_filter: CalibrationRunFilter
    ) -> tuple[list[CalibrationRun], str | None]:
        """Query the calibration runs of an evaluator matching a filter.

        Args:
            run_filter: Filter and pagination parameters.

        Returns:
            Page of matching calibration runs and the next cursor.
        """
        ...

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
        ...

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
        ...

    async def get_previous_run(self, run: CalibrationRun) -> CalibrationRun | None:
        """Find the calibration run of the same evaluator and set before a run.

        Args:
            run: Stored calibration run.

        Returns:
            Newest earlier run of any version of the evaluator on the run's
            set, None when the run is the first.
        """
        ...

    async def list_labels(self, run_id: uuid.UUID) -> list[CalibrationRunLabel]:
        """List the label snapshot of a calibration run.

        Args:
            run_id: Id of the calibration run.

        Returns:
            Copied expectations in expectation id order.
        """
        ...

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
        ...
