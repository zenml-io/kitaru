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
"""In-memory calibration labeling round repository and harness."""

import uuid
from datetime import UTC, datetime

from fastapi import FastAPI

from kitaru.api_models.v1.calibration_labeling_round import (
    CalibrationLabelingRoundStatus,
)
from kitaru.api_models.v1.evaluator_expectation import (
    ExpectationSource,
    ExpectationSplit,
    ExpectationStatus,
)
from kitaru.api_models.v1.session import SessionStatus
from kitaru.server.adapters.rest.dependencies import (
    get_calibration_labeling_round_service,
)
from kitaru.server.application.models.calibration_labeling_round import (
    CalibrationLabelingRoundFilter,
)
from kitaru.server.application.models.calibration_session import (
    CalibrationSessionFilter,
)
from kitaru.server.application.models.evaluator_expectation import (
    EvaluatorExpectationCreate,
)
from kitaru.server.application.services.calibration_labeling_round_service import (
    CalibrationLabelingRoundService,
)
from kitaru.server.domain.calibration_labeling_round import (
    ActiveCalibrationLabelingRound,
    CalibrationLabelingRound,
    CalibrationLabelingRoundNotFound,
    CalibrationLabelingRoundProgress,
)
from kitaru.server.domain.calibration_session import (
    CalibrationSession,
    CalibrationSessionCounts,
)
from kitaru.server.domain.evaluator_expectation import EvaluatorExpectation
from kitaru_test_support.calibration_auto_runs import (
    AUTO_RUN_ACCOUNT,
    AUTO_RUN_ACTOR,
    CalibrationAutoRunHarness,
)
from kitaru_test_support.common import _paginate_fake, _renewed_timestamp
from kitaru_test_support.evaluations import FakeEvaluatorExpectationRepository
from kitaru_test_support.sessions import create_session

_RUNNING = CalibrationLabelingRoundStatus.RUNNING


class FakeCalibrationLabelingRoundRepository:
    """In-memory calibration labeling round repository."""

    def __init__(self, expectations: FakeEvaluatorExpectationRepository) -> None:
        """Initialize the repository.

        Args:
            expectations: Fake expectation repository, counted for progress.
        """
        self._rounds: dict[uuid.UUID, CalibrationLabelingRound] = {}
        self._expectations = expectations

    def _check_running(self, labeling_round: CalibrationLabelingRound) -> None:
        """Mirror the partial unique index on an evaluator's running round.

        Args:
            labeling_round: Labeling round being written.

        Raises:
            ActiveCalibrationLabelingRound: Another round of the evaluator is
                running while this one is too.
        """
        if labeling_round.status is not _RUNNING:
            return
        for other in self._rounds.values():
            if (
                other.id != labeling_round.id
                and other.evaluator_id == labeling_round.evaluator_id
                and other.status is _RUNNING
            ):
                raise ActiveCalibrationLabelingRound(labeling_round.evaluator_id)

    async def create(
        self, labeling_round: CalibrationLabelingRound
    ) -> CalibrationLabelingRound:
        """Persist a new labeling round.

        Args:
            labeling_round: Labeling round to store.

        Returns:
            Stored labeling round with timestamps set.
        """
        self._check_running(labeling_round)
        now = datetime.now(UTC)
        stored = labeling_round.model_copy(update={"created": now, "updated": now})
        self._rounds[stored.id] = stored
        return stored.model_copy()

    async def get(
        self, round_id: uuid.UUID, exclusive: bool = False
    ) -> CalibrationLabelingRound:
        """Load a labeling round by id.

        Args:
            round_id: Id of the labeling round.
            exclusive: Ignored, the fake has no concurrent writers.

        Raises:
            CalibrationLabelingRoundNotFound: No labeling round has this id.

        Returns:
            Stored labeling round.
        """
        _ = exclusive
        labeling_round = self._rounds.get(round_id)
        if labeling_round is None:
            raise CalibrationLabelingRoundNotFound(round_id)
        return labeling_round.model_copy()

    async def update(
        self, labeling_round: CalibrationLabelingRound
    ) -> CalibrationLabelingRound:
        """Persist a labeling round's status and outcome.

        Args:
            labeling_round: Labeling round with modified fields.

        Raises:
            CalibrationLabelingRoundNotFound: No labeling round has this id.

        Returns:
            Stored labeling round with the updated timestamp renewed.
        """
        stored = self._rounds.get(labeling_round.id)
        if stored is None:
            raise CalibrationLabelingRoundNotFound(labeling_round.id)
        self._check_running(labeling_round)
        updated = stored.model_copy(
            update={
                "status": labeling_round.status,
                "stop_reason": labeling_round.stop_reason,
                "finished_at": labeling_round.finished_at,
                "updated": _renewed_timestamp(stored.updated),
            }
        )
        self._rounds[updated.id] = updated
        return updated.model_copy()

    async def query(
        self, round_filter: CalibrationLabelingRoundFilter
    ) -> tuple[list[CalibrationLabelingRound], str | None]:
        """Query the labeling rounds of an evaluator.

        Args:
            round_filter: Filter and pagination parameters.

        Returns:
            Page of matching labeling rounds and the next cursor.
        """
        items = [
            item.model_copy()
            for item in self._rounds.values()
            if item.evaluator_id == round_filter.evaluator_id
        ]
        return _paginate_fake(items, round_filter)

    async def count_progress(
        self, evaluator_id: uuid.UUID, since: datetime, until: datetime | None
    ) -> CalibrationLabelingRoundProgress:
        """Count an evaluator's expectations created in a time window.

        Args:
            evaluator_id: Id of the evaluator.
            since: Start of the window, inclusive.
            until: End of the window, inclusive, None for no end.

        Returns:
            Created expectations and how many of them are confirmed.
        """
        matched: list[EvaluatorExpectation] = [
            item
            for item in self._expectations._expectations.values()
            if item.evaluator_id == evaluator_id
            and item.created is not None
            and item.created >= since
            and (until is None or item.created <= until)
        ]
        return CalibrationLabelingRoundProgress(
            proposed=len(matched),
            confirmed=sum(
                item.status is ExpectationStatus.CONFIRMED for item in matched
            ),
        )


class FakeCalibrationSessionRepository:
    """Calibration session repository that only counts a set number of sessions."""

    def __init__(self) -> None:
        """Start with enough sessions to calibrate on."""
        self.total = 20

    async def query(
        self,
        evaluator_id: uuid.UUID,
        evaluator_version_id: uuid.UUID | None,
        agent_id: uuid.UUID,
        session_filter: CalibrationSessionFilter,
    ) -> tuple[list[CalibrationSession], str | None]:
        """Refuse to list, as only the count is faked.

        Raises:
            NotImplementedError: Always.
        """
        raise NotImplementedError

    async def count(
        self,
        evaluator_id: uuid.UUID,
        evaluator_version_id: uuid.UUID | None,
        agent_id: uuid.UUID,
        session_filter: CalibrationSessionFilter,
    ) -> CalibrationSessionCounts:
        """Return the set number of sessions, none of them labeled."""
        return CalibrationSessionCounts(total=self.total, labeled=0, passed=0, failed=0)


class LabelingRoundHarness(CalibrationAutoRunHarness):
    """Labeling round service over the auto run harness's fakes."""

    def __init__(self) -> None:
        """Wire the labeling round fakes next to the auto run ones."""
        super().__init__()
        self.labeling_rounds = FakeCalibrationLabelingRoundRepository(
            self.expectation_repository
        )
        self.calibration_sessions = FakeCalibrationSessionRepository()
        self.round_service = CalibrationLabelingRoundService(
            repository=self.labeling_rounds,
            plugin_repository=self.plugins,
            session_repository=self.calibration_sessions,
        )

    async def propose(
        self,
        count: int,
        status: ExpectationStatus = ExpectationStatus.PROPOSED,
        split: ExpectationSplit | None = None,
    ) -> list[uuid.UUID]:
        """Create expectations on new sessions, as an agent proposing labels.

        Returns:
            Ids of the created expectations.
        """
        ids: list[uuid.UUID] = []
        for _ in range(count):
            session = await create_session(
                self.sessions,
                AUTO_RUN_ACCOUNT.id,
                agent_id=uuid.uuid4(),
                status=SessionStatus.COMPLETED,
            )
            expectation = await self.expectations.create_expectation(
                self.evaluator_id,
                EvaluatorExpectationCreate(
                    session_id=session.id,
                    name="accuracy",
                    passed=True,
                    status=status,
                    source=ExpectationSource.AGENT,
                    split=split,
                ),
                AUTO_RUN_ACTOR,
            )
            ids.append(expectation.id)
        return ids

    def build_app(self) -> FastAPI:
        """Build the app with the labeling round routes backed by these fakes.

        Returns:
            App whose labeling round and auto run services use the fakes.
        """
        app = super().build_app()
        app.dependency_overrides[get_calibration_labeling_round_service] = lambda: (
            self.round_service
        )
        return app
