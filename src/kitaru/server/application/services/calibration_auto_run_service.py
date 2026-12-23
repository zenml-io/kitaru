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
"""Calibration auto run use cases."""

import uuid

from kitaru.api_models.v1.calibration_auto_run import (
    CalibrationAutoRunCheck,
    CalibrationAutoRunReason,
    CalibrationAutoRunStatus,
)
from kitaru.api_models.v1.evaluator_expectation import (
    CalibrationRunStatus,
    ExpectationSplit,
)
from kitaru.api_models.v1.plugin import PluginVersionState
from kitaru.server.application.interfaces.calibration_auto_run_repository import (
    CalibrationAutoRunRepository,
)
from kitaru.server.application.interfaces.calibration_run_repository import (
    CalibrationRunRepository,
)
from kitaru.server.application.interfaces.plugin_repository import PluginRepository
from kitaru.server.application.models.auth import AuthContext
from kitaru.server.application.models.calibration_auto_run import (
    CalibrationAutoRunCreate,
    CalibrationAutoRunFilter,
)
from kitaru.server.application.models.plugin import PluginVersionFilter
from kitaru.server.application.services.calibration_run_service import (
    CalibrationRunService,
)
from kitaru.server.application.services.plugin_resolution import get_evaluator
from kitaru.server.domain.calibration_auto_run import (
    ActiveCalibrationAutoRun,
    CalibrationAutoRun,
    CalibrationAutoRunChecksFailed,
    CalibrationAutoRunDecision,
    CalibrationAutoRunEstimate,
    CalibrationAutoRunNotFound,
    CalibrationAutoRunPreflight,
    CalibrationAutoRunProgress,
    CalibrationAutoRunReport,
    CalibrationAutoRunRound,
    CalibrationAutoRunTest,
    CalibrationScore,
    check_auto_run_start,
)
from kitaru.server.domain.calibration_run import CalibrationRun
from kitaru.server.domain.plugin import (
    PluginVersion,
)
from kitaru.server.utils import paginate_all

_ROUND_SPLITS = (ExpectationSplit.TRAIN, ExpectationSplit.VALIDATION)
_OPEN_STATES = (
    PluginVersionState.WRITING,
    PluginVersionState.DRAFT,
    PluginVersionState.TESTED,
)


class CalibrationAutoRunService:
    """Calibration auto run use cases.

    The server judges every round: an agent reports the version it wrote
    and calibrated, and the run decides from the version's train and
    validation runs whether to continue, wait, or stop.
    """

    def __init__(
        self,
        repository: CalibrationAutoRunRepository,
        calibration_run_repository: CalibrationRunRepository,
        calibration_run_service: CalibrationRunService,
        plugin_repository: PluginRepository,
    ) -> None:
        """Initialize the service.

        Args:
            repository: Calibration auto run repository.
            calibration_run_repository: Calibration run repository, to find
                a version's newest runs.
            calibration_run_service: Calibration run service, to score runs
                against their label snapshots.
            plugin_repository: Plugin repository, to resolve the evaluator
                and its versions.
        """
        self._repository = repository
        self._runs = calibration_run_repository
        self._run_service = calibration_run_service
        self._plugins = plugin_repository

    async def _get_auto_run(
        self, evaluator_id: uuid.UUID, auto_run_id: uuid.UUID, exclusive: bool = False
    ) -> CalibrationAutoRun:
        """Load an auto run of an evaluator.

        Args:
            evaluator_id: Id of the evaluator.
            auto_run_id: Id of the auto run.
            exclusive: Whether to lock the auto run until the transaction ends.

        Raises:
            CalibrationAutoRunNotFound: The evaluator has no auto run with
                this id.

        Returns:
            Stored auto run.
        """
        auto_run = await self._repository.get(auto_run_id, exclusive=exclusive)
        if auto_run.evaluator_id != evaluator_id:
            raise CalibrationAutoRunNotFound(auto_run_id)
        return auto_run

    async def _score_run(self, run: CalibrationRun) -> CalibrationScore:
        """Score a calibration run against its label snapshot.

        Args:
            run: Stored calibration run.

        Returns:
            Labels, scored, compared, and matching counts of the run's set.
        """
        summary = await self._run_service.summarize_run(run)
        return CalibrationScore(
            labels=summary.labeled,
            scored=summary.scored,
            compared=summary.compared,
            matches=summary.matches,
        )

    async def _load_round(
        self, plugin_version: PluginVersion, actor: AuthContext
    ) -> CalibrationAutoRunRound | CalibrationAutoRunReason:
        """Build a round from a version's newest train and validation runs.

        Args:
            plugin_version: Version to judge.
            actor: Caller context.

        Returns:
            Round with the version's results, or why it cannot be judged.
        """
        runs: dict[ExpectationSplit, CalibrationRun] = {}
        for split in _ROUND_SPLITS:
            run = await self._runs.get_latest_run(plugin_version.id, split)
            if run is None:
                return CalibrationAutoRunReason.CALIBRATION_MISSING
            runs[split] = run
        if not all(run.finished for run in runs.values()):
            return CalibrationAutoRunReason.CALIBRATION_RUNNING
        if any(
            run.status is not CalibrationRunStatus.COMPLETED for run in runs.values()
        ):
            return CalibrationAutoRunReason.CALIBRATION_FAILED
        train = await self._score_run(runs[ExpectationSplit.TRAIN])
        validation = await self._score_run(runs[ExpectationSplit.VALIDATION])
        return CalibrationAutoRunRound(
            round=0,
            version=plugin_version.version,
            evaluator_version_id=plugin_version.id,
            train_run_id=runs[ExpectationSplit.TRAIN].id,
            validation_run_id=runs[ExpectationSplit.VALIDATION].id,
            validation_matches=validation.matches,
            validation_labels=validation.labels,
            train_disagreements=train.disagreements,
        )

    async def _check_start(
        self,
        evaluator_id: uuid.UUID,
        version: int | None,
        max_rounds: int,
        actor: AuthContext,
    ) -> tuple[CalibrationAutoRunPreflight, CalibrationAutoRunRound | None]:
        """Run the start checks and estimate the cost.

        Args:
            evaluator_id: Id of the evaluator.
            version: Start version number, None starts from the current one.
            max_rounds: Most rounds the run may take.
            actor: Caller context.

        Raises:
            PluginNotFound: No evaluator has this id.
            PluginVersionNotFound: The evaluator has no such version.

        Returns:
            Preflight result and the start version's round, None when its
            runs are missing or unfinished.
        """
        evaluator = await get_evaluator(self._plugins, evaluator_id)
        plugin_version = await self._plugins.get_version(
            evaluator_id, evaluator.get_default_version(version)
        )
        labels = await self._repository.count_confirmed_labels(evaluator_id)
        loaded = await self._load_round(plugin_version, actor)
        start_round = loaded if isinstance(loaded, CalibrationAutoRunRound) else None
        active = await self._repository.get_active(evaluator_id)
        preflight = CalibrationAutoRunPreflight(
            version=plugin_version.version,
            checks=check_auto_run_start(
                plugin_version.version,
                labels[ExpectationSplit.VALIDATION],
                labels[ExpectationSplit.TEST],
                start_round,
                active is not None,
            ),
            estimate=CalibrationAutoRunEstimate(
                max_rounds=max_rounds,
                scorings_per_round=labels[ExpectationSplit.TRAIN]
                + labels[ExpectationSplit.VALIDATION],
                test_scorings=labels[ExpectationSplit.TEST],
            ),
        )
        return preflight, start_round

    async def preflight(
        self,
        evaluator_id: uuid.UUID,
        version: int | None,
        max_rounds: int,
        actor: AuthContext,
    ) -> CalibrationAutoRunPreflight:
        """Check whether an auto run may start and estimate its cost.

        Args:
            evaluator_id: Id of the evaluator.
            version: Start version number, None starts from the current one.
            max_rounds: Most rounds the run may take.
            actor: Caller context.

        Raises:
            PluginNotFound: No evaluator has this id.
            PluginVersionNotFound: The evaluator has no such version.

        Returns:
            Every start check and the estimated session scorings.
        """
        preflight, _ = await self._check_start(evaluator_id, version, max_rounds, actor)
        return preflight

    async def start(
        self,
        evaluator_id: uuid.UUID,
        command: CalibrationAutoRunCreate,
        actor: AuthContext,
    ) -> CalibrationAutoRun:
        """Start an auto run from a version whose results are known.

        The start version is recorded as round 0, the baseline every new
        version is judged against.

        Args:
            evaluator_id: Id of the evaluator.
            command: Start version and settings.
            actor: Caller context.

        Raises:
            PluginNotFound: No evaluator has this id.
            PluginVersionNotFound: The evaluator has no such version.
            ActiveCalibrationAutoRun: The evaluator already has a running or
                paused auto run.
            CalibrationAutoRunChecksFailed: Another start check failed.
            ConnectionNotFound: No connection has the command's id.

        Returns:
            Started auto run.
        """
        preflight, start_round = await self._check_start(
            evaluator_id, command.version, command.max_rounds, actor
        )
        failed = preflight.failed_checks
        if any(
            check.check is CalibrationAutoRunCheck.NO_ACTIVE_RUN for check in failed
        ):
            raise ActiveCalibrationAutoRun(evaluator_id)
        if failed:
            raise CalibrationAutoRunChecksFailed(failed)
        assert start_round is not None
        auto_run = CalibrationAutoRun(
            owner_id=actor.account.id,
            evaluator_id=evaluator_id,
            start_version=preflight.version,
            max_rounds=command.max_rounds,
            target_agreement=command.target_agreement,
            connection_id=command.connection_id,
            best_version=preflight.version,
        )
        auto_run.record_round(start_round)
        return await self._repository.create(auto_run)

    async def advance(
        self,
        evaluator_id: uuid.UUID,
        auto_run_id: uuid.UUID,
        version: int | None,
        actor: AuthContext,
    ) -> tuple[CalibrationAutoRun, CalibrationAutoRunDecision]:
        """Judge the version the agent reported and tell it what to do next.

        A reported version is recorded as the next round once its newest
        train and validation runs completed. Until then the agent is told to
        wait, naming whether the runs are missing, running, or failed. A
        version already recorded, or none, only repeats the instruction. The
        stop rules then run against every recorded round, and a run they
        stop keeps its best version.

        Args:
            evaluator_id: Id of the evaluator.
            auto_run_id: Id of the auto run.
            version: Version written this round, None asks for the current
                instruction.
            actor: Caller context.

        Raises:
            CalibrationAutoRunNotFound: The evaluator has no auto run with
                this id.
            PluginVersionNotFound: The evaluator has no such version.
            InvalidCalibrationAutoRunVersion: The version was not drafted
                from a version the run tested, or is older than one.

        Returns:
            Auto run after the step, and the instruction.
        """
        auto_run = await self._get_auto_run(evaluator_id, auto_run_id, exclusive=True)
        if (
            version is not None
            and auto_run.status is CalibrationAutoRunStatus.RUNNING
            and auto_run.get_round(version) is None
        ):
            plugin_version = await self._plugins.get_version(evaluator_id, version)
            auto_run.check_round_version(plugin_version)
            loaded = await self._load_round(plugin_version, actor)
            if isinstance(loaded, CalibrationAutoRunReason):
                return auto_run, auto_run.wait(loaded)
            auto_run.record_round(loaded)
        was_stopped = auto_run.status is CalibrationAutoRunStatus.STOPPED
        decision = auto_run.decide()
        if not was_stopped and auto_run.status is CalibrationAutoRunStatus.STOPPED:
            await self._reject_losing_rounds(auto_run)
        return await self._repository.update(auto_run), decision

    async def lock_for_test_run(
        self, evaluator_id: uuid.UUID, auto_run_id: uuid.UUID, actor: AuthContext
    ) -> CalibrationAutoRun | None:
        """Lock an auto run until the transaction ends if it needs its test scoring.

        Args:
            evaluator_id: Id of the evaluator.
            auto_run_id: Id of the auto run.
            actor: Caller context.

        Raises:
            CalibrationAutoRunNotFound: The evaluator has no auto run with
                this id.

        Returns:
            Locked auto run when it stopped without a test run or a test
            error, None otherwise.
        """
        _ = actor
        auto_run = await self._get_auto_run(evaluator_id, auto_run_id, exclusive=True)
        return auto_run if auto_run.needs_test_run() else None

    async def record_test_error(
        self,
        evaluator_id: uuid.UUID,
        auto_run_id: uuid.UUID,
        error: str,
        actor: AuthContext,
    ) -> CalibrationAutoRun:
        """Record why a stopped auto run's test scoring could not start.

        A run that meanwhile got a test run or an error keeps it.

        Args:
            evaluator_id: Id of the evaluator.
            auto_run_id: Id of the auto run.
            error: Reason the test calibration failed to start.
            actor: Caller context.

        Raises:
            CalibrationAutoRunNotFound: The evaluator has no auto run with
                this id.

        Returns:
            Auto run, failed when this call recorded the error.
        """
        _ = actor
        auto_run = await self._get_auto_run(evaluator_id, auto_run_id, exclusive=True)
        if not auto_run.needs_test_run():
            return auto_run
        auto_run.record_test_error(error)
        return await self._repository.update(auto_run)

    async def update_test_run_id(
        self,
        evaluator_id: uuid.UUID,
        auto_run_id: uuid.UUID,
        test_run_id: uuid.UUID,
        actor: AuthContext,
    ) -> CalibrationAutoRun:
        """Link the test calibration run of a stopped auto run's best version.

        Args:
            evaluator_id: Id of the evaluator.
            auto_run_id: Id of the auto run.
            test_run_id: Id of the test calibration run.
            actor: Caller context.

        Raises:
            CalibrationAutoRunNotFound: The evaluator has no auto run with
                this id.

        Returns:
            Auto run linked to its test run.
        """
        _ = actor
        auto_run = await self._get_auto_run(evaluator_id, auto_run_id, exclusive=True)
        auto_run.update_test_run_id(test_run_id)
        return await self._repository.update(auto_run)

    async def pause(
        self, evaluator_id: uuid.UUID, auto_run_id: uuid.UUID, actor: AuthContext
    ) -> CalibrationAutoRun:
        """Pause an auto run, so the agent's next step tells it to stop.

        Args:
            evaluator_id: Id of the evaluator.
            auto_run_id: Id of the auto run.
            actor: Caller context.

        Raises:
            CalibrationAutoRunNotFound: The evaluator has no auto run with
                this id.
            InvalidCalibrationAutoRunState: The auto run stopped.

        Returns:
            Paused auto run.
        """
        _ = actor
        auto_run = await self._get_auto_run(evaluator_id, auto_run_id, exclusive=True)
        auto_run.pause()
        return await self._repository.update(auto_run)

    async def resume(
        self, evaluator_id: uuid.UUID, auto_run_id: uuid.UUID, actor: AuthContext
    ) -> CalibrationAutoRun:
        """Resume a paused auto run.

        Args:
            evaluator_id: Id of the evaluator.
            auto_run_id: Id of the auto run.
            actor: Caller context.

        Raises:
            CalibrationAutoRunNotFound: The evaluator has no auto run with
                this id.
            InvalidCalibrationAutoRunState: The auto run stopped.

        Returns:
            Running auto run.
        """
        _ = actor
        auto_run = await self._get_auto_run(evaluator_id, auto_run_id, exclusive=True)
        auto_run.resume()
        return await self._repository.update(auto_run)

    async def finish(
        self, evaluator_id: uuid.UUID, auto_run_id: uuid.UUID, actor: AuthContext
    ) -> CalibrationAutoRun:
        """Stop a running or paused auto run with its best version so far.

        Args:
            evaluator_id: Id of the evaluator.
            auto_run_id: Id of the auto run.
            actor: Caller context.

        Raises:
            CalibrationAutoRunNotFound: The evaluator has no auto run with
                this id.
            InvalidCalibrationAutoRunState: A stop rule stopped the auto run.

        Returns:
            Stopped auto run, without its test run unless it was finished
            before.
        """
        _ = actor
        auto_run = await self._get_auto_run(evaluator_id, auto_run_id, exclusive=True)
        was_stopped = auto_run.status is CalibrationAutoRunStatus.STOPPED
        auto_run.finish()
        if not was_stopped:
            await self._close_round_in_progress(auto_run)
            await self._reject_losing_rounds(auto_run)
        return await self._repository.update(auto_run)

    async def _close_round_in_progress(self, auto_run: CalibrationAutoRun) -> None:
        """Close the version an auto run finished in the middle of.

        Left open, the round's draft would read as one a person made by hand.
        An unrun draft is discarded and one that already ran is rejected; both
        stay in the history.

        Args:
            auto_run: Auto run a person just finished.
        """
        versions = await self._list_versions(auto_run.evaluator_id)
        tested = {item.version for item in auto_run.rounds}
        last_tested = max(tested)
        open_numbers = sorted(
            item.version
            for item in versions.values()
            if item.version > last_tested
            and item.calibrated_from in tested
            and item.state in _OPEN_STATES
        )
        if not open_numbers:
            return
        # Same lock order as a person's decision: the evaluator, then its
        # versions in number order.
        plugin = await self._plugins.get(auto_run.evaluator_id, exclusive=True)
        for number in open_numbers:
            version = await self._plugins.get_version(
                auto_run.evaluator_id, number, exclusive=True
            )
            if version.is_editable():
                version.discard()
            elif version.state is PluginVersionState.TESTED:
                version.reject(plugin.current_version)
            else:
                continue
            await self._plugins.update_version(version)

    async def _reject_losing_rounds(self, auto_run: CalibrationAutoRun) -> None:
        """Reject the tested versions the stopped auto run did not pick.

        Rejected versions stay acceptable, so a person can still use one of
        them. The start version and the best version are left alone.

        Args:
            auto_run: Auto run that just stopped.
        """
        losing = sorted(
            item.version
            for item in auto_run.rounds
            if item.version not in (auto_run.start_version, auto_run.best_version)
        )
        if not losing:
            return
        # Lock the evaluator before its versions, in number order, the same
        # order a person's accept or reject takes, so the two cannot deadlock.
        plugin = await self._plugins.get(auto_run.evaluator_id, exclusive=True)
        for number in losing:
            version = await self._plugins.get_version(
                auto_run.evaluator_id, number, exclusive=True
            )
            if version.state is not PluginVersionState.TESTED:
                continue
            version.reject(plugin.current_version)
            await self._plugins.update_version(version)

    async def _list_versions(self, evaluator_id: uuid.UUID) -> dict[int, PluginVersion]:
        """Load every version of an evaluator.

        Args:
            evaluator_id: Id of the evaluator.

        Returns:
            Versions keyed by version number.
        """
        versions = await paginate_all(
            lambda cursor: self._plugins.query_versions(
                PluginVersionFilter(plugin_id=evaluator_id, cursor=cursor, size=1000)
            )
        )
        return {item.version: item for item in versions}

    async def _get_progress(
        self,
        auto_run: CalibrationAutoRun,
        versions: dict[int, PluginVersion],
        actor: AuthContext,
    ) -> CalibrationAutoRunProgress | None:
        """Find the version of the round in progress and its scoring progress.

        Args:
            auto_run: Running or paused auto run.
            versions: Every version of the evaluator.
            actor: Caller context.

        Returns:
            Newest open version drafted from a tested version after the
            newest tested one, None when the agent has not drafted one yet.
        """
        tested = {item.version for item in auto_run.rounds}
        pending = [
            item
            for item in versions.values()
            if item.version > max(tested)
            and item.calibrated_from in tested
            and item.state in _OPEN_STATES
        ]
        if not pending:
            return None
        plugin_version = max(pending, key=lambda item: item.version)
        labels = await self._repository.count_confirmed_labels(auto_run.evaluator_id)
        total = scored = 0
        for split in _ROUND_SPLITS:
            run = await self._runs.get_latest_run(plugin_version.id, split)
            if run is None:
                total += labels[split]
                continue
            total += run.labels
            scored += (await self._score_run(run)).scored
        return CalibrationAutoRunProgress(
            version=plugin_version, labels=total, scored=scored
        )

    async def _get_test(
        self, auto_run: CalibrationAutoRun, actor: AuthContext
    ) -> CalibrationAutoRunTest | None:
        """Read the final test scoring of a stopped auto run.

        Args:
            auto_run: Auto run.
            actor: Caller context.

        Returns:
            Test scoring, with its score once it completed, None before the
            run stopped.
        """
        if auto_run.test_run_id is None:
            return None
        run = await self._runs.get(auto_run.test_run_id)
        score = (
            await self._score_run(run)
            if run.status is CalibrationRunStatus.COMPLETED
            else None
        )
        return CalibrationAutoRunTest(
            run_id=run.id, version=run.version, status=run.status, score=score
        )

    async def _build_report(
        self,
        auto_run: CalibrationAutoRun,
        versions: dict[int, PluginVersion],
        actor: AuthContext,
    ) -> CalibrationAutoRunReport:
        """Read an auto run together with its versions, progress, and test.

        Args:
            auto_run: Stored auto run.
            versions: Every version of the auto run's evaluator.
            actor: Caller context.

        Returns:
            Auto run report.
        """
        active = auto_run.status is not CalibrationAutoRunStatus.STOPPED
        return CalibrationAutoRunReport(
            auto_run=auto_run,
            versions=versions,
            current=await self._get_progress(auto_run, versions, actor)
            if active
            else None,
            test=await self._get_test(auto_run, actor),
        )

    async def get_report(
        self, evaluator_id: uuid.UUID, auto_run_id: uuid.UUID, actor: AuthContext
    ) -> CalibrationAutoRunReport:
        """Load an auto run of an evaluator with its versions and results.

        Args:
            evaluator_id: Id of the evaluator.
            auto_run_id: Id of the auto run.
            actor: Caller context.

        Raises:
            CalibrationAutoRunNotFound: The evaluator has no auto run with
                this id.

        Returns:
            Auto run report.
        """
        auto_run = await self._get_auto_run(evaluator_id, auto_run_id)
        versions = await self._list_versions(evaluator_id)
        return await self._build_report(auto_run, versions, actor)

    async def list_reports(
        self, auto_run_filter: CalibrationAutoRunFilter, actor: AuthContext
    ) -> tuple[list[CalibrationAutoRunReport], str | None]:
        """List the auto runs of an evaluator with their results.

        Args:
            auto_run_filter: Filter and pagination parameters.
            actor: Caller context.

        Raises:
            PluginNotFound: No evaluator has the filter's evaluator id.

        Returns:
            Page of auto run reports and the next cursor.
        """
        await get_evaluator(self._plugins, auto_run_filter.evaluator_id)
        auto_runs, next_cursor = await self._repository.query(auto_run_filter)
        versions = await self._list_versions(auto_run_filter.evaluator_id)
        return [
            await self._build_report(item, versions, actor) for item in auto_runs
        ], next_cursor
