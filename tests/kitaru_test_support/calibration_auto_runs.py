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
"""In-memory calibration auto run repository."""

import uuid
from datetime import UTC, datetime

from fastapi import FastAPI

from kitaru.api_models.v1.calibration_auto_run import CalibrationAutoRunStatus
from kitaru.api_models.v1.evaluation import EvaluationResult
from kitaru.api_models.v1.evaluator_expectation import (
    ExpectationSplit,
    ExpectationStatus,
)
from kitaru.api_models.v1.plugin import PluginVersionState
from kitaru.api_models.v1.session import SessionStatus
from kitaru.server.adapters.rest.dependencies import (
    authorize,
    get_calibration_auto_run_service,
    get_calibration_run_service,
    get_evaluator_expectation_service,
    get_job_service,
    get_session,
)
from kitaru.server.api.app import create_app
from kitaru.server.api.config import APISettings
from kitaru.server.application.models.auth import AuthContext
from kitaru.server.application.models.calibration_auto_run import (
    CalibrationAutoRunCreate,
    CalibrationAutoRunFilter,
)
from kitaru.server.application.models.evaluator_expectation import (
    EvaluatorExpectationCreate,
)
from kitaru.server.application.services.calibration_auto_run_service import (
    CalibrationAutoRunService,
)
from kitaru.server.application.services.calibration_run_service import (
    CalibrationRunService,
)
from kitaru.server.application.services.evaluator_expectation_service import (
    EvaluatorExpectationService,
)
from kitaru.server.domain.account import Account
from kitaru.server.domain.calibration_auto_run import (
    ActiveCalibrationAutoRun,
    CalibrationAutoRun,
    CalibrationAutoRunDecision,
    CalibrationAutoRunNotFound,
)
from kitaru.server.domain.evaluation import Evaluation
from kitaru.server.domain.plugin import PackagePluginSource, PluginKind, PluginVersion
from kitaru.server.utils import hash_params
from kitaru_test_support.accounts import override_idempotency
from kitaru_test_support.blobs_plugins import FakePluginRepository, create_plugin
from kitaru_test_support.calibration_root_causes import (
    FakeCalibrationRootCauseRepository,
)
from kitaru_test_support.calibration_runs import FakeCalibrationRunRepository
from kitaru_test_support.common import _paginate_fake, _renewed_timestamp
from kitaru_test_support.evaluations import (
    FakeEvaluationRepository,
    FakeEvaluatorExpectationRepository,
)
from kitaru_test_support.jobs_tasks import FakeJobRepository
from kitaru_test_support.services import build_job_and_task_services
from kitaru_test_support.sessions import FakeSessionRepository, create_session

_ACTIVE = (CalibrationAutoRunStatus.RUNNING, CalibrationAutoRunStatus.PAUSED)


class FakeCalibrationAutoRunRepository:
    """In-memory calibration auto run repository."""

    def __init__(self, expectations: FakeEvaluatorExpectationRepository) -> None:
        """Initialize the repository.

        Args:
            expectations: Fake expectation repository, counted per set.
        """
        self._auto_runs: dict[uuid.UUID, CalibrationAutoRun] = {}
        self._expectations = expectations

    def _check_active(self, auto_run: CalibrationAutoRun) -> None:
        """Mirror the partial unique index on an evaluator's active auto run.

        Args:
            auto_run: Auto run being written.

        Raises:
            ActiveCalibrationAutoRun: Another auto run of the evaluator is
                running or paused while this one is too.
        """
        if auto_run.status not in _ACTIVE:
            return
        for other in self._auto_runs.values():
            if (
                other.id != auto_run.id
                and other.evaluator_id == auto_run.evaluator_id
                and other.status in _ACTIVE
            ):
                raise ActiveCalibrationAutoRun(auto_run.evaluator_id)

    def _store(self, auto_run: CalibrationAutoRun) -> CalibrationAutoRun:
        """Store a copy, stamping new rounds with their creation time.

        Args:
            auto_run: Auto run to store.

        Returns:
            Copy of the stored auto run.
        """
        now = datetime.now(UTC)
        stored = auto_run.model_copy(deep=True)
        for item in stored.rounds:
            if item.created is None:
                item.created = now
        self._auto_runs[stored.id] = stored
        return stored.model_copy(deep=True)

    async def create(self, auto_run: CalibrationAutoRun) -> CalibrationAutoRun:
        """Persist a new auto run with its recorded rounds.

        Args:
            auto_run: Auto run to store.

        Returns:
            Stored auto run with timestamps set.
        """
        self._check_active(auto_run)
        now = datetime.now(UTC)
        return self._store(auto_run.model_copy(update={"created": now, "updated": now}))

    async def get(
        self, auto_run_id: uuid.UUID, exclusive: bool = False
    ) -> CalibrationAutoRun:
        """Load an auto run by id.

        Args:
            auto_run_id: Id of the auto run.
            exclusive: Ignored, the fake has no concurrent writers.

        Raises:
            CalibrationAutoRunNotFound: No auto run has this id.

        Returns:
            Stored auto run with its rounds.
        """
        _ = exclusive
        auto_run = self._auto_runs.get(auto_run_id)
        if auto_run is None:
            raise CalibrationAutoRunNotFound(auto_run_id)
        return auto_run.model_copy(deep=True)

    async def update(self, auto_run: CalibrationAutoRun) -> CalibrationAutoRun:
        """Persist an auto run's status, outcome, and newly recorded rounds.

        Args:
            auto_run: Auto run with modified fields and appended rounds.

        Raises:
            CalibrationAutoRunNotFound: No auto run has this id.

        Returns:
            Stored auto run with the updated timestamp renewed.
        """
        stored = self._auto_runs.get(auto_run.id)
        if stored is None:
            raise CalibrationAutoRunNotFound(auto_run.id)
        self._check_active(auto_run)
        rounds = [*stored.rounds, *auto_run.rounds[len(stored.rounds) :]]
        return self._store(
            stored.model_copy(
                update={
                    "status": auto_run.status,
                    "best_version": auto_run.best_version,
                    "stop_reason": auto_run.stop_reason,
                    "test_run_id": auto_run.test_run_id,
                    "test_error": auto_run.test_error,
                    "rounds": rounds,
                    "updated": _renewed_timestamp(stored.updated),
                }
            )
        )

    async def query(
        self, auto_run_filter: CalibrationAutoRunFilter
    ) -> tuple[list[CalibrationAutoRun], str | None]:
        """Query the auto runs of an evaluator.

        Args:
            auto_run_filter: Filter and pagination parameters.

        Returns:
            Page of matching auto runs and the next cursor.
        """
        items = [
            item.model_copy(deep=True)
            for item in self._auto_runs.values()
            if item.evaluator_id == auto_run_filter.evaluator_id
        ]
        return _paginate_fake(items, auto_run_filter)

    async def get_active(self, evaluator_id: uuid.UUID) -> CalibrationAutoRun | None:
        """Find the running or paused auto run of an evaluator.

        Args:
            evaluator_id: Id of the evaluator.

        Returns:
            Active auto run, None when the evaluator has none.
        """
        return next(
            (
                item.model_copy(deep=True)
                for item in self._auto_runs.values()
                if item.evaluator_id == evaluator_id and item.status in _ACTIVE
            ),
            None,
        )

    async def count_confirmed_labels(
        self, evaluator_id: uuid.UUID
    ) -> dict[ExpectationSplit, int]:
        """Count an evaluator's confirmed expectations per set.

        Args:
            evaluator_id: Id of the evaluator.

        Returns:
            Count of every set, zero for a set without expectations.
        """
        counts = dict.fromkeys(ExpectationSplit, 0)
        for expectation in self._expectations._expectations.values():
            if (
                expectation.evaluator_id == evaluator_id
                and expectation.status is ExpectationStatus.CONFIRMED
            ):
                counts[expectation.split] += 1
        return counts


class _NoDatabaseSession:
    """Request session stand-in for routes whose services all use fakes."""

    async def commit(self) -> None:
        """Commit nothing, since the fakes store every write at once."""

    async def rollback(self) -> None:
        """Roll back nothing, since the fakes keep no transaction."""


AUTO_RUN_ACCOUNT = Account(id=uuid.uuid4(), name="ann")
AUTO_RUN_ACTOR = AuthContext(account=AUTO_RUN_ACCOUNT)
SOURCE = PackagePluginSource(requirement="kitaru-scorer==1.0.0", entrypoint="pkg:score")
TRAIN = ExpectationSplit.TRAIN
VALIDATION = ExpectationSplit.VALIDATION
TEST = ExpectationSplit.TEST


class CalibrationAutoRunHarness:
    """Auto run service over fake repositories, with one evaluator's labels.

    Every label expects a pass, so a version is right on a session exactly
    when it scores a pass there.
    """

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
        self.run_service = CalibrationRunService(
            repository=self.runs,
            plugin_repository=self.plugins,
            root_cause_repository=self.root_causes,
        )
        self.auto_runs = FakeCalibrationAutoRunRepository(self.expectation_repository)
        self.service = CalibrationAutoRunService(
            repository=self.auto_runs,
            calibration_run_repository=self.runs,
            calibration_run_service=self.run_service,
            plugin_repository=self.plugins,
        )
        self.evaluator_id = uuid.uuid4()
        self.sessions_by_split: dict[ExpectationSplit, list[uuid.UUID]] = {}

    async def setup(self, train: int = 10, validation: int = 20, test: int = 5) -> None:
        """Store the evaluator and its confirmed labels per set."""
        plugin = await create_plugin(
            self.plugins, AUTO_RUN_ACCOUNT.id, PluginKind.EVALUATOR, "accuracy"
        )
        self.evaluator_id = plugin.id
        for split, count in ((TRAIN, train), (VALIDATION, validation), (TEST, test)):
            self.sessions_by_split[split] = []
            for _ in range(count):
                session = await create_session(
                    self.sessions,
                    AUTO_RUN_ACCOUNT.id,
                    agent_id=uuid.uuid4(),
                    status=SessionStatus.COMPLETED,
                )
                await self.expectations.create_expectation(
                    self.evaluator_id,
                    EvaluatorExpectationCreate(
                        session_id=session.id, name="accuracy", passed=True, split=split
                    ),
                    AUTO_RUN_ACTOR,
                )
                self.sessions_by_split[split].append(session.id)

    async def score(
        self, version: PluginVersion, split: ExpectationSplit, right: int
    ) -> None:
        """Score a set, right on the first sessions and wrong on the rest."""
        evaluations = [
            Evaluation(
                owner_id=AUTO_RUN_ACCOUNT.id,
                evaluator_version_id=version.id,
                session_id=session_id,
                name="accuracy",
                data_type=EvaluationResult(name="accuracy", score=True).data_type,
                score=index < right,
                evaluator_params={},
                params_hash=hash_params({}),
            )
            for index, session_id in enumerate(self.sessions_by_split[split])
        ]
        await self.evaluations.create_task_evaluations(evaluations, None)

    async def calibrate(self, version: int, split: ExpectationSplit) -> uuid.UUID:
        """Record a finished calibration run of a version on a set."""
        run = await self.run_service.start_run(
            self.evaluator_id, version, split, [], [], AUTO_RUN_ACTOR
        )
        return run.id

    async def tested_version(
        self,
        calibrated_from: int | None,
        train_wrong: int,
        validation_right: int,
        test_right: int = 0,
        calibrate: bool = True,
    ) -> PluginVersion:
        """Store a version, score it, and calibrate it on train and validation."""
        version = await self.plugins.create_version(
            self.evaluator_id,
            SOURCE,
            None,
            description=f"change from {calibrated_from}",
            calibrated_from=calibrated_from,
            state=PluginVersionState.ACCEPTED
            if calibrated_from is None
            else PluginVersionState.TESTED,
        )
        train = len(self.sessions_by_split[TRAIN])
        await self.score(version, TRAIN, train - train_wrong)
        await self.score(version, VALIDATION, validation_right)
        await self.score(version, TEST, test_right)
        if calibrate:
            await self.calibrate(version.version, TRAIN)
            await self.calibrate(version.version, VALIDATION)
        return version

    async def start(self, **fields: object) -> uuid.UUID:
        """Start an auto run and return its id."""
        auto_run = await self.service.start(
            self.evaluator_id,
            CalibrationAutoRunCreate.model_validate(fields),
            AUTO_RUN_ACTOR,
        )
        return auto_run.id

    async def next(
        self, auto_run_id: uuid.UUID, version: int | None = None
    ) -> CalibrationAutoRunDecision:
        """Take one step and return the instruction."""
        _, decision = await self.service.advance(
            self.evaluator_id, auto_run_id, version, AUTO_RUN_ACTOR
        )
        return decision

    def build_app(self) -> FastAPI:
        """Build the app with the auto run routes backed by these fakes.

        Every session is scored before it is calibrated, so a test
        calibration the routes start creates no jobs.

        Returns:
            App whose auto run, calibration, and job services use the fakes.
        """
        app = create_app(
            APISettings(
                DB_HOST="localhost",
                SECRET_ENCRYPTION_KEY="test-encryption-key",
                JWT_SIGNING_KEY="test-signing-key-0123456789abcdef",
            )
        )
        job_service = build_job_and_task_services().job_service
        app.dependency_overrides[get_calibration_auto_run_service] = lambda: (
            self.service
        )
        app.dependency_overrides[get_calibration_run_service] = lambda: self.run_service
        app.dependency_overrides[get_evaluator_expectation_service] = lambda: (
            self.expectations
        )
        app.dependency_overrides[get_job_service] = lambda: job_service
        app.dependency_overrides[get_session] = _NoDatabaseSession
        app.dependency_overrides[authorize] = lambda: AUTO_RUN_ACTOR
        override_idempotency(app, AUTO_RUN_ACCOUNT)
        return app

    async def finish_test(self, auto_run_id: uuid.UUID) -> None:
        """Do what the route does once a step stopped the run."""
        auto_run = await self.auto_runs.get(auto_run_id)
        assert auto_run.needs_test_run()
        run_id = await self.calibrate(auto_run.best_version, TEST)
        await self.service.update_test_run_id(
            self.evaluator_id, auto_run_id, run_id, AUTO_RUN_ACTOR
        )
