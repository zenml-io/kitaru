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
"""Tests for the calibration session service."""

import uuid

import pytest

from kitaru.server.application.models.auth import AuthContext
from kitaru.server.application.models.calibration_session import (
    CalibrationSessionFilter,
)
from kitaru.server.application.services.calibration_session_service import (
    CalibrationSessionService,
)
from kitaru.server.domain.account import Account
from kitaru.server.domain.base import ValidationError
from kitaru.server.domain.calibration_session import (
    CalibrationSession,
    CalibrationSessionCounts,
)
from kitaru.server.domain.plugin import PackagePluginSource, PluginKind, PluginNotFound
from kitaru_test_support import FakePluginRepository, create_plugin

ACCOUNT = Account(id=uuid.uuid4(), name="ann")
ACTOR = AuthContext(account=ACCOUNT)
SOURCE = PackagePluginSource(requirement="kitaru-scorer==1.0.0", entrypoint="pkg:score")


class RecordingCalibrationSessionRepository:
    """Calibration session repository recording the pool it is asked for."""

    def __init__(self) -> None:
        """Initialize the repository."""
        self.calls: list[tuple[uuid.UUID, uuid.UUID | None, uuid.UUID]] = []

    async def query(
        self,
        evaluator_id: uuid.UUID,
        evaluator_version_id: uuid.UUID | None,
        agent_id: uuid.UUID,
        session_filter: CalibrationSessionFilter,
    ) -> tuple[list[CalibrationSession], str | None]:
        """Record the pool and return an empty page."""
        _ = session_filter
        self.calls.append((evaluator_id, evaluator_version_id, agent_id))
        return [], "next"

    async def count(
        self,
        evaluator_id: uuid.UUID,
        evaluator_version_id: uuid.UUID | None,
        agent_id: uuid.UUID,
        session_filter: CalibrationSessionFilter,
    ) -> CalibrationSessionCounts:
        """Record the pool and return fixed counts."""
        _ = session_filter
        self.calls.append((evaluator_id, evaluator_version_id, agent_id))
        return CalibrationSessionCounts(total=3, labeled=1, passed=1, failed=2)


@pytest.fixture
def plugins() -> FakePluginRepository:
    """Provide a fake plugin repository."""
    return FakePluginRepository()


@pytest.fixture
def repository() -> RecordingCalibrationSessionRepository:
    """Provide a recording calibration session repository."""
    return RecordingCalibrationSessionRepository()


@pytest.fixture
def service(
    plugins: FakePluginRepository, repository: RecordingCalibrationSessionRepository
) -> CalibrationSessionService:
    """Provide the service over the fakes."""
    return CalibrationSessionService(repository=repository, plugin_repository=plugins)


async def test_pool_is_the_evaluators_agent_with_its_current_version(
    service: CalibrationSessionService,
    plugins: FakePluginRepository,
    repository: RecordingCalibrationSessionRepository,
) -> None:
    """List the evaluator's agent's sessions scored by its current version."""
    agent_id = uuid.uuid4()
    evaluator = await create_plugin(
        plugins, ACCOUNT.id, PluginKind.EVALUATOR, "accuracy", agent_id=agent_id
    )
    await plugins.create_version(evaluator.id, SOURCE, None)
    current = await plugins.create_version(evaluator.id, SOURCE, None)

    page = await service.list_sessions(
        evaluator.id, CalibrationSessionFilter(agent_id=agent_id), ACTOR
    )

    assert page.next_cursor == "next"
    assert page.counts.total == 3
    assert repository.calls == [(evaluator.id, current.id, agent_id)] * 2


async def test_unversioned_evaluator_has_no_verdict_version(
    service: CalibrationSessionService,
    plugins: FakePluginRepository,
    repository: RecordingCalibrationSessionRepository,
) -> None:
    """Pass no version for an evaluator without a current version."""
    agent_id = uuid.uuid4()
    evaluator = await create_plugin(
        plugins, ACCOUNT.id, PluginKind.EVALUATOR, "accuracy", agent_id=agent_id
    )

    await service.list_sessions(evaluator.id, CalibrationSessionFilter(), ACTOR)

    assert repository.calls[0] == (evaluator.id, None, agent_id)


async def test_global_evaluator_needs_an_agent(
    service: CalibrationSessionService,
    plugins: FakePluginRepository,
    repository: RecordingCalibrationSessionRepository,
) -> None:
    """Require an agent for an evaluator scoped to none, and use the one given."""
    evaluator = await create_plugin(
        plugins, ACCOUNT.id, PluginKind.EVALUATOR, "accuracy"
    )
    with pytest.raises(ValidationError):
        await service.list_sessions(evaluator.id, CalibrationSessionFilter(), ACTOR)

    agent_id = uuid.uuid4()
    await service.list_sessions(
        evaluator.id, CalibrationSessionFilter(agent_id=agent_id), ACTOR
    )
    assert repository.calls[0] == (evaluator.id, None, agent_id)


async def test_scoped_evaluator_rejects_another_agent(
    service: CalibrationSessionService, plugins: FakePluginRepository
) -> None:
    """Reject an agent other than the evaluator's."""
    evaluator = await create_plugin(
        plugins, ACCOUNT.id, PluginKind.EVALUATOR, "accuracy", agent_id=uuid.uuid4()
    )
    with pytest.raises(ValidationError):
        await service.list_sessions(
            evaluator.id, CalibrationSessionFilter(agent_id=uuid.uuid4()), ACTOR
        )


async def test_unknown_or_non_evaluator_plugin_is_not_found(
    service: CalibrationSessionService, plugins: FakePluginRepository
) -> None:
    """Raise not found for a missing evaluator and for another plugin kind."""
    analyzer = await create_plugin(plugins, ACCOUNT.id, PluginKind.ANALYZER, "tone")
    for evaluator_id in (uuid.uuid4(), analyzer.id):
        with pytest.raises(PluginNotFound):
            await service.list_sessions(
                evaluator_id, CalibrationSessionFilter(agent_id=uuid.uuid4()), ACTOR
            )
