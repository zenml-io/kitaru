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
"""Calibration run use cases."""

import uuid
from collections.abc import Awaitable, Callable
from datetime import datetime
from typing import TypeAlias

from kitaru.api_models.v1.evaluator_expectation import ExpectationSplit
from kitaru.server.application.interfaces.calibration_root_cause_repository import (
    CalibrationRootCauseRepository,
)
from kitaru.server.application.interfaces.calibration_run_repository import (
    CalibrationRunRepository,
)
from kitaru.server.application.interfaces.plugin_repository import PluginRepository
from kitaru.server.application.models.auth import AuthContext
from kitaru.server.application.models.calibration_run import CalibrationRunFilter
from kitaru.server.application.services.calibration_root_cause_service import (
    SplitAssignments,
    load_calibration_assignments,
)
from kitaru.server.application.services.plugin_resolution import get_evaluator
from kitaru.server.domain.calibration_comparison import (
    SplitPairs,
    SplitSummaries,
    compare_calibration,
    group_calibration_pairs,
)
from kitaru.server.domain.calibration_run import (
    CalibrationLabelChange,
    CalibrationRun,
    CalibrationRunNotFound,
    count_label_changes,
    diff_run_labels,
)
from kitaru.server.domain.evaluator_expectation import (
    DEFAULT_PARAMS_HASH,
    CalibrationSummary,
    EvaluatorCalibration,
)

MAX_CALIBRATION_RUN_ROWS = 1000

QueueSessions: TypeAlias = Callable[
    [dict[uuid.UUID, list[uuid.UUID]]], Awaitable[list[uuid.UUID]]
]


class CalibrationRunService:
    """Calibration run use cases."""

    def __init__(
        self,
        repository: CalibrationRunRepository,
        plugin_repository: PluginRepository,
        root_cause_repository: CalibrationRootCauseRepository,
    ) -> None:
        """Initialize the service.

        Args:
            repository: Calibration run repository.
            plugin_repository: Plugin repository, to resolve the evaluator
                and its versions.
            root_cause_repository: Calibration root cause repository, to
                group a run's disagreements by root cause.
        """
        self._repository = repository
        self._plugins = plugin_repository
        self._root_causes = root_cause_repository

    async def start_run(
        self,
        evaluator_id: uuid.UUID,
        version: int,
        split: ExpectationSplit,
        created_job_ids: list[uuid.UUID],
        in_flight_job_ids: list[uuid.UUID],
        actor: AuthContext,
        queue_sessions: QueueSessions | None = None,
    ) -> CalibrationRun:
        """Record a calibration of an evaluator version on a set.

        The run copies the confirmed expectations of the set, so its results
        can later be read against the labels it scored rather than the
        current ones. A run whose jobs all ended settles at once. A call
        that created no jobs, waits on no job the newest run of the version
        on the set does not already wait on, and would copy the same
        expected results as that run returns that run instead of recording
        an identical one. A new run keeps the root causes the version's
        newest run on the set assigned to labels that did not change.

        Args:
            evaluator_id: Id of the evaluator.
            version: Version number.
            split: Set the calibration scores.
            created_job_ids: Ids of the jobs the calibration created.
            in_flight_job_ids: Ids of earlier jobs still scoring sessions of
                the set with the version.
            actor: Caller context.
            queue_sessions: Creates scoring jobs for sessions of the
                snapshot the version neither scored nor queued, grouped by
                agent, and returns their ids. None queues nothing.

        Raises:
            PluginNotFound: No evaluator has this id.
            PluginVersionNotFound: The evaluator has no version with this
                number.

        Returns:
            Created calibration run, or the latest one it repeats.
        """
        await get_evaluator(self._plugins, evaluator_id)
        evaluator_version = await self._plugins.get_version(evaluator_id, version)
        # Serialize run recording per evaluator and set before reading the
        # newest runs, so concurrent calibrations of different versions chain
        # their runs in id order and each diffs against the run just before.
        await self._repository.lock_runs(evaluator_id, split)
        latest = await self._repository.get_latest_run(evaluator_version.id, split)
        if (
            latest is not None
            and not created_job_ids
            and await self._repeats_run(latest, in_flight_job_ids)
        ):
            return latest
        run = await self._repository.create(
            CalibrationRun(
                owner_id=actor.account.id,
                evaluator_id=evaluator_id,
                evaluator_version_id=evaluator_version.id,
                version=version,
                compared_version=evaluator_version.calibrated_from,
                split=split,
                params_hash=DEFAULT_PARAMS_HASH,
            ),
            sorted({*created_job_ids, *in_flight_job_ids}),
        )
        labels = await self._repository.snapshot_labels(run)
        if latest is not None:
            await self._carry_root_causes(latest, run)
        previous = await self._repository.get_previous_run(run)
        changes = (
            count_label_changes(
                diff_run_labels(
                    await self._repository.list_labels(previous.id),
                    await self._repository.list_labels(run.id),
                )
            )
            if previous is not None
            else None
        )
        if queue_sessions is not None:
            # A label confirmed after the caller read its backlog is in the
            # snapshot without a job, so queue it here to score every label.
            unqueued: dict[uuid.UUID, list[uuid.UUID]] = {}
            for session_id, agent_id in await self._repository.list_unqueued_sessions(
                run
            ):
                unqueued.setdefault(agent_id, []).append(session_id)
            if unqueued:
                run = await self._repository.link_jobs(
                    run, await queue_sessions(unqueued)
                )
        run.record_snapshot(
            labels, previous.id if previous is not None else None, changes
        )
        run.settle()
        return await self._repository.update(run)

    async def _carry_root_causes(
        self, source: CalibrationRun, target: CalibrationRun
    ) -> None:
        """Copy root causes to a newer run of the same version and set.

        A label whose expected result changed is left without one, since it
        may no longer disagree.

        Args:
            source: Run to copy the assignments from.
            target: Run to copy the assignments to.
        """
        if source.params_hash != target.params_hash:
            return
        assignments = await self._root_causes.list_run_assignments(source.id)
        if not assignments:
            return
        before = {
            label.expectation_id: label
            for label in await self._repository.list_labels(source.id)
        }
        unchanged = {
            label.expectation_id
            for label in await self._repository.list_labels(target.id)
            if label.expectation_id in before
            and label.has_same_expected(before[label.expectation_id])
        }
        await self._root_causes.save_assignments(
            [
                item.model_copy(update={"run_id": target.id})
                for item in assignments
                if item.expectation_id in unchanged
            ]
        )

    async def _repeats_run(
        self, run: CalibrationRun, in_flight_job_ids: list[uuid.UUID]
    ) -> bool:
        """Tell whether a calibration without new jobs would repeat a run.

        Args:
            run: Newest run of the version on the set.
            in_flight_job_ids: Ids of earlier jobs still scoring sessions of
                the set with the version.

        Returns:
            Whether the run waits on every in-flight job, scores without
            params, and copied the same expected results the set holds now.
        """
        if run.params_hash != DEFAULT_PARAMS_HASH:
            return False
        if not set(in_flight_job_ids) <= {job.job_id for job in run.jobs}:
            return False
        return await self.has_current_labels(run)

    async def has_current_labels(self, run: CalibrationRun) -> bool:
        """Tell whether a run's snapshot matches the set's expected results now.

        Args:
            run: Calibration run.

        Returns:
            Whether no expected result was added, removed, or changed in a way
            that decides agreement since the run copied them.
        """
        return not diff_run_labels(
            await self._repository.list_labels(run.id),
            await self._repository.list_current_labels(run),
        )

    async def get_run(
        self, evaluator_id: uuid.UUID, run_id: uuid.UUID, actor: AuthContext
    ) -> CalibrationRun:
        """Load a calibration run of an evaluator.

        Args:
            evaluator_id: Id of the evaluator.
            run_id: Id of the calibration run.
            actor: Caller context.

        Raises:
            CalibrationRunNotFound: The evaluator has no calibration run with
                this id.

        Returns:
            Stored calibration run.
        """
        _ = actor
        run = await self._repository.get(run_id)
        if run.evaluator_id != evaluator_id:
            raise CalibrationRunNotFound(run_id)
        return run

    async def list_runs(
        self, run_filter: CalibrationRunFilter, actor: AuthContext
    ) -> tuple[list[CalibrationRun], str | None]:
        """List the calibration runs of an evaluator matching a filter.

        Args:
            run_filter: Filter and pagination parameters.
            actor: Caller context.

        Raises:
            PluginNotFound: No evaluator has the filter's evaluator id.

        Returns:
            Page of matching calibration runs and the next cursor.
        """
        _ = actor
        await get_evaluator(self._plugins, run_filter.evaluator_id)
        return await self._repository.query(run_filter)

    async def _pair_snapshot(
        self,
        run: CalibrationRun,
        evaluator_version_id: uuid.UUID,
        created_before: datetime | None,
        name: str | None,
    ) -> tuple[list[str], SplitPairs, SplitSummaries]:
        """Pair a run's snapshot with a version's evaluations and summarize it.

        Args:
            run: Stored calibration run.
            evaluator_version_id: Id of the evaluator version.
            created_before: Latest creation time of a paired evaluation,
                None pairs evaluations of any time.
            name: Evaluation name to keep, None keeps every name.

        Returns:
            Every name the snapshot covers, the confirmed pairs per set, and
            the summary of each set.
        """
        pairs = await self._repository.list_label_pairs(
            run, evaluator_version_id, created_before
        )
        names = sorted({pair.expectation.name for pair in pairs})
        if name is not None:
            pairs = [pair for pair in pairs if pair.expectation.name == name]
        confirmed, summaries = group_calibration_pairs(pairs)
        return names, confirmed, summaries

    async def summarize_run(self, run: CalibrationRun) -> CalibrationSummary:
        """Summarize how a run's version agrees with its snapshot's set.

        Args:
            run: Stored calibration run.

        Returns:
            Summary of the run's set, counted as get_run_calibration counts it.
        """
        _, _, summaries = await self._pair_snapshot(
            run, run.evaluator_version_id, run.finished_at, None
        )
        return summaries[run.split]

    async def get_run_calibration(
        self,
        evaluator_id: uuid.UUID,
        run_id: uuid.UUID,
        name: str | None,
        actor: AuthContext,
    ) -> EvaluatorCalibration:
        """Compare a run's version with its snapshot of expected results.

        Labels edited after the run started do not change the result. The
        version's evaluations count up to the time the run finished, and
        the compared version's evaluations up to the time the run started,
        so later scoring does not change it either, nor does deleting one of
        its jobs. Deleting a session removes its rows. Until the run
        finishes, the version's evaluations of any time count.

        Args:
            evaluator_id: Id of the evaluator.
            run_id: Id of the calibration run.
            name: Evaluation name to calibrate, None covers every name.
            actor: Caller context.

        Raises:
            CalibrationRunNotFound: The evaluator has no calibration run with
                this id.

        Returns:
            Evaluator calibration of the run's set against its snapshot,
            compared with the run's compared version. Disagreements carry
            the root causes assigned in this run and in the compared
            version's newest run of the set before it.
        """
        run = await self.get_run(evaluator_id, run_id, actor=actor)
        evaluator = await get_evaluator(self._plugins, evaluator_id)
        names, confirmed, summary = await self._pair_snapshot(
            run, run.evaluator_version_id, run.finished_at, name
        )
        summaries = {run.version: summary}
        compared_version = run.compared_version
        compared_confirmed = None
        compared_assignments: SplitAssignments = {}
        if compared_version is not None:
            compared = await self._plugins.get_version(evaluator_id, compared_version)
            (
                _,
                compared_confirmed,
                summaries[compared_version],
            ) = await self._pair_snapshot(run, compared.id, run.created, name)
            compared_assignments[
                run.split
            ] = await self._root_causes.list_version_assignments(
                compared.id, run.split, run.id
            )
        assignments = await load_calibration_assignments(
            self._root_causes,
            {run.split: await self._root_causes.list_run_assignments(run.id)},
            compared_assignments,
        )
        return compare_calibration(
            evaluator.name,
            run.version,
            run.split,
            names,
            confirmed,
            summaries,
            compared_version,
            compared_confirmed,
            MAX_CALIBRATION_RUN_ROWS,
            assignments,
        )

    async def list_label_changes(
        self, evaluator_id: uuid.UUID, run_id: uuid.UUID, actor: AuthContext
    ) -> tuple[CalibrationRun, list[CalibrationLabelChange]]:
        """List how a run's snapshot differs from the previous run's.

        Args:
            evaluator_id: Id of the evaluator.
            run_id: Id of the calibration run.
            actor: Caller context.

        Raises:
            CalibrationRunNotFound: The evaluator has no calibration run with
                this id.

        Returns:
            The run and its changed expected results in expectation id
            order, none when it has no previous run.
        """
        run = await self.get_run(evaluator_id, run_id, actor=actor)
        if run.previous_run_id is None:
            return run, []
        return run, diff_run_labels(
            await self._repository.list_labels(run.previous_run_id),
            await self._repository.list_labels(run.id),
        )
