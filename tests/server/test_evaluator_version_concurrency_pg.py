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
"""Evaluator version lifecycle races against PostgreSQL."""

import asyncio
import uuid
from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager

import pytest
from sqlalchemy import text
from sqlalchemy.exc import DBAPIError
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, async_sessionmaker

from conftest import pg_session_with_engine, postgres_available
from kitaru.api_models.v1.evaluator_expectation import (
    ExpectationSource,
    ExpectationSplit,
)
from kitaru.api_models.v1.plugin import PluginVersionState
from kitaru.server.adapters.db.repositories.account_repository import (
    SQLAccountRepository,
)
from kitaru.server.adapters.db.repositories.blob_repository import SQLBlobRepository
from kitaru.server.adapters.db.repositories.calibration_root_cause_repository import (
    SQLCalibrationRootCauseRepository,
)
from kitaru.server.adapters.db.repositories.calibration_run_repository import (
    SQLCalibrationRunRepository,
)
from kitaru.server.adapters.db.repositories.evaluator_expectation_repository import (
    SQLEvaluatorExpectationRepository,
)
from kitaru.server.adapters.db.repositories.plugin_repository import (
    SQLPluginRepository,
)
from kitaru.server.adapters.db.repositories.session_repository import (
    SQLSessionRepository,
)
from kitaru.server.application.models.auth import AuthContext
from kitaru.server.application.models.calibration_root_cause import (
    EvaluatorVersionChangeSet,
)
from kitaru.server.application.models.plugin import (
    PluginCreate,
    PluginDraftCreate,
    PluginVersionUpdate,
)
from kitaru.server.application.services.calibration_root_cause_service import (
    CalibrationRootCauseService,
)
from kitaru.server.application.services.evaluator_expectation_service import (
    EvaluatorExpectationService,
)
from kitaru.server.application.services.plugin_service import PluginService
from kitaru.server.domain.account import Account
from kitaru.server.domain.calibration_root_cause import RootCauseInUse
from kitaru.server.domain.plugin import (
    InvalidPluginVersionState,
    PackagePluginSource,
    Plugin,
    PluginKind,
    PluginVersion,
    UnconfirmedPluginVersionRollback,
)
from kitaru_test_support import OPEN_EVALUATOR_SPEC

SOURCE_V1 = PackagePluginSource(requirement="judge==1.0.0", entrypoint="judge:run")
SOURCE_V2 = PackagePluginSource(requirement="judge==2.0.0", entrypoint="judge:run")


class BarrierPluginRepository(SQLPluginRepository):
    """Plugin repository that holds every locking read at a shared barrier.

    Both racing transactions reach their row lock together, so neither
    commits before the other has started.
    """

    def __init__(self, session: AsyncSession, barrier: asyncio.Barrier) -> None:
        """Initialize the repository.

        Args:
            session: Database session for all operations.
            barrier: Barrier the first locking read of each transaction waits at.
        """
        super().__init__(session)
        self._barrier: asyncio.Barrier | None = barrier

    async def _wait(self, exclusive: bool) -> None:
        """Wait at the barrier before the first locking read only."""
        if exclusive and self._barrier is not None:
            barrier, self._barrier = self._barrier, None
            await asyncio.wait_for(barrier.wait(), timeout=5)

    async def get_version(
        self, plugin_id: uuid.UUID, version: int, exclusive: bool = False
    ) -> PluginVersion:
        """Load a version, first waiting at the barrier when locking."""
        await self._wait(exclusive)
        return await super().get_version(plugin_id, version, exclusive=exclusive)

    async def get(self, plugin_id: uuid.UUID, exclusive: bool = False) -> Plugin:
        """Load a plugin, first waiting at the barrier when locking."""
        await self._wait(exclusive)
        return await super().get(plugin_id, exclusive=exclusive)


def _get_plugin_service(
    session: AsyncSession, repository: SQLPluginRepository | None = None
) -> PluginService:
    """Build an evaluator service over one transaction."""
    return PluginService(
        kind=PluginKind.EVALUATOR,
        repository=repository or SQLPluginRepository(session),
        blob_repository=SQLBlobRepository(session),
    )


def _get_expectation_service(
    session: AsyncSession, engine: AsyncEngine, repository: SQLPluginRepository
) -> EvaluatorExpectationService:
    """Build the calibration service over one transaction."""
    return EvaluatorExpectationService(
        SQLEvaluatorExpectationRepository(session),
        repository,
        SQLSessionRepository(session, engine),
        SQLCalibrationRootCauseRepository(session),
    )


@asynccontextmanager
async def _seed() -> AsyncGenerator[
    tuple[async_sessionmaker[AsyncSession], AsyncEngine, AuthContext, uuid.UUID],
    None,
]:
    """Store an evaluator with one accepted version on a fresh database."""
    if not await postgres_available():
        pytest.skip("PostgreSQL is not reachable")
    async with pg_session_with_engine() as (seed, engine):
        owner = await SQLAccountRepository(seed).create(Account(name="owner"))
        actor = AuthContext(account=owner)
        service = _get_plugin_service(seed)
        plugin = await service.create_plugin(PluginCreate(name="judge"), actor=actor)
        await service.create_version(
            plugin.id, SOURCE_V1, "1.0.0", actor=actor, spec=OPEN_EVALUATOR_SPEC
        )
        await seed.commit()
        yield (
            async_sessionmaker(engine, expire_on_commit=False),
            engine,
            actor,
            plugin.id,
        )


async def _create_draft(
    factory: async_sessionmaker[AsyncSession], actor: AuthContext, plugin_id: uuid.UUID
) -> int:
    """Commit a draft of version 1 ready to run and return its number."""
    async with factory() as session:
        service = _get_plugin_service(session)
        draft = await service.create_draft(
            plugin_id, PluginDraftCreate(calibrated_from=1), actor=actor
        )
        await service.mark_version_ready(plugin_id, draft.version, actor=actor)
        await session.commit()
    return draft.version


async def test_version_lock_does_not_block_key_share() -> None:
    """Let foreign key checks on a version through while an edit holds its row."""
    async with _seed() as (factory, _, actor, plugin_id):
        version = await _create_draft(factory, actor, plugin_id)
        async with factory() as editing, factory() as referencing:
            repository = SQLPluginRepository(editing)
            locked = await repository.get_version(plugin_id, version, exclusive=True)
            await _get_plugin_service(editing, repository).update_version(
                plugin_id, version, PluginVersionUpdate(source=SOURCE_V2), actor=actor
            )
            await referencing.execute(text("SET LOCAL lock_timeout = '1s'"))
            # A row inserted with a foreign key to the version takes exactly
            # this lock on it, so this fails with a lock timeout if the edit
            # held FOR UPDATE.
            referenced = await referencing.scalar(
                text("SELECT id FROM plugin_version WHERE id = :id FOR KEY SHARE"),
                {"id": locked.id},
            )
            assert referenced == locked.id
            await referencing.rollback()
            await editing.rollback()


async def test_decision_lock_does_not_block_key_share() -> None:
    """Let foreign key checks on the evaluator through while a decision holds it."""
    async with _seed() as (factory, _, actor, plugin_id):
        version = await _create_draft(factory, actor, plugin_id)
        async with factory() as deciding, factory() as referencing:
            await _get_plugin_service(deciding).discard_version(
                plugin_id, version, actor=actor
            )
            await referencing.execute(text("SET LOCAL lock_timeout = '1s'"))
            # A calibration run inserted while the decision waits takes this
            # lock through its foreign key to the evaluator, so FOR UPDATE
            # here deadlocked a calibration holding the version.
            referenced = await referencing.scalar(
                text("SELECT id FROM plugin WHERE id = :id FOR KEY SHARE"),
                {"id": plugin_id},
            )
            assert referenced == plugin_id
            await referencing.rollback()
            await deciding.rollback()


def _get_root_cause_service(session: AsyncSession) -> CalibrationRootCauseService:
    """Build the root cause service over one transaction."""
    return CalibrationRootCauseService(
        SQLCalibrationRootCauseRepository(session),
        SQLCalibrationRunRepository(session),
        SQLPluginRepository(session),
    )


async def test_root_cause_delete_locks_versions_with_change_lines() -> None:
    """Hold a draft's row while deleting its change line's root cause."""
    async with _seed() as (factory, _, actor, plugin_id):
        version = await _create_draft(factory, actor, plugin_id)
        async with factory() as session:
            service = _get_root_cause_service(session)
            root_cause = await service.create_root_cause(
                plugin_id, "Wrong lookup", None, ExpectationSource.HUMAN, actor
            )
            await service.update_version_changes(
                plugin_id,
                version,
                [
                    EvaluatorVersionChangeSet(
                        root_cause_id=root_cause.id, change="Check the order"
                    )
                ],
                actor,
            )
            await session.commit()
        async with factory() as deleting, factory() as calibrating:
            await _get_root_cause_service(deleting).delete_root_cause(
                plugin_id, root_cause.id, actor
            )
            await calibrating.execute(text("SET LOCAL lock_timeout = '200ms'"))
            # Calibration locks the version before it locks the code, so it
            # must wait until the delete commits or rolls back.
            with pytest.raises(DBAPIError):
                await calibrating.execute(
                    text(
                        "SELECT id FROM plugin_version WHERE plugin_id = :id "
                        "AND version = :version FOR NO KEY UPDATE"
                    ),
                    {"id": plugin_id, "version": version},
                )
            await calibrating.rollback()
            await deleting.rollback()


async def test_root_cause_delete_waits_for_a_change_line_being_written() -> None:
    """Refuse a delete when a line written meanwhile names a calibrated version."""
    async with _seed() as (factory, _, actor, plugin_id):
        version = await _create_draft(factory, actor, plugin_id)
        async with factory() as session:
            root_cause = await _get_root_cause_service(session).create_root_cause(
                plugin_id, "Wrong lookup", None, ExpectationSource.HUMAN, actor
            )
            await session.commit()
        async with factory() as writing, factory() as deleting:
            await _get_root_cause_service(writing).update_version_changes(
                plugin_id,
                version,
                [
                    EvaluatorVersionChangeSet(
                        root_cause_id=root_cause.id, change="Check the order"
                    )
                ],
                actor,
            )
            delete = asyncio.create_task(
                _get_root_cause_service(deleting).delete_root_cause(
                    plugin_id, root_cause.id, actor
                )
            )
            await asyncio.sleep(0.2)
            assert not delete.done()
            # Calibrating the version freezes its change lines.
            await writing.execute(
                text(
                    "UPDATE plugin_version SET state = 'tested' "
                    "WHERE plugin_id = :id AND version = :version"
                ),
                {"id": plugin_id, "version": version},
            )
            await writing.commit()
            with pytest.raises(RootCauseInUse):
                await asyncio.wait_for(delete, timeout=5)
            await deleting.rollback()


async def test_calibrate_does_not_block_key_share() -> None:
    """Let foreign key checks on a version through while calibration locks it."""
    async with _seed() as (factory, engine, actor, plugin_id):
        version = await _create_draft(factory, actor, plugin_id)
        async with factory() as calibrating, factory() as referencing:
            repository = SQLPluginRepository(calibrating)
            await _get_expectation_service(
                calibrating, engine, repository
            ).get_calibration_backlog(plugin_id, version, ExpectationSplit.TEST, actor)
            locked = await repository.get_version(plugin_id, version)
            assert locked.state is PluginVersionState.TESTED
            await referencing.execute(text("SET LOCAL lock_timeout = '1s'"))
            referenced = await referencing.scalar(
                text("SELECT id FROM plugin_version WHERE id = :id FOR KEY SHARE"),
                {"id": locked.id},
            )
            assert referenced == locked.id
            await referencing.rollback()
            await calibrating.rollback()


@pytest.mark.parametrize("attempt", range(3))
async def test_code_edit_races_calibration(attempt: int) -> None:
    """Score exactly the stored code whichever of an edit and a calibration wins."""
    _ = attempt
    async with _seed() as (factory, engine, actor, plugin_id):
        version = await _create_draft(factory, actor, plugin_id)
        barrier = asyncio.Barrier(2)
        scored: list[PackagePluginSource] = []

        async def edit() -> str:
            async with factory() as session:
                service = _get_plugin_service(
                    session, BarrierPluginRepository(session, barrier)
                )
                try:
                    await service.update_version(
                        plugin_id,
                        version,
                        PluginVersionUpdate(source=SOURCE_V2),
                        actor=actor,
                    )
                except InvalidPluginVersionState:
                    await session.rollback()
                    return "conflict"
                await session.commit()
                return "edited"

        async def calibrate() -> None:
            async with factory() as session:
                repository = BarrierPluginRepository(session, barrier)
                service = _get_expectation_service(session, engine, repository)
                await service.get_calibration_backlog(
                    plugin_id, version, ExpectationSplit.TEST, actor
                )
                locked = await repository.get_version(plugin_id, version)
                assert isinstance(locked.source, PackagePluginSource)
                scored.append(locked.source)
                await session.commit()

        outcome, _ = await asyncio.wait_for(
            asyncio.gather(edit(), calibrate()), timeout=10
        )

        async with factory() as session:
            stored = await SQLPluginRepository(session).get_version(plugin_id, version)
        assert stored.state is PluginVersionState.TESTED
        assert scored == [stored.source]
        assert stored.source == (SOURCE_V2 if outcome == "edited" else SOURCE_V1)


@pytest.mark.parametrize("rollback", [False, True])
async def test_concurrent_accepts_serialize(rollback: bool) -> None:
    """Leave the last committed accept current, without deadlocking."""
    async with _seed() as (factory, engine, actor, plugin_id):
        versions = [await _create_draft(factory, actor, plugin_id) for _ in range(2)]
        async with factory() as session:
            repository = SQLPluginRepository(session)
            calibration = _get_expectation_service(session, engine, repository)
            for version in versions:
                await calibration.get_calibration_backlog(
                    plugin_id, version, ExpectationSplit.TEST, actor
                )
            await session.commit()
        barrier = asyncio.Barrier(2)
        committed: list[int] = []

        async def accept(version: int) -> bool:
            async with factory() as session:
                service = _get_plugin_service(
                    session, BarrierPluginRepository(session, barrier)
                )
                try:
                    await service.accept_version(
                        plugin_id, version, actor=actor, rollback=rollback
                    )
                except UnconfirmedPluginVersionRollback:
                    await session.rollback()
                    return False
                await session.commit()
                committed.append(version)
                return True

        results = await asyncio.wait_for(
            asyncio.gather(*(accept(version) for version in versions)), timeout=10
        )

        async with factory() as session:
            plugin = await SQLPluginRepository(session).get(plugin_id)
        if rollback:
            assert all(results)
        else:
            # Both drafts start from version 1, so once one is accepted the
            # other no longer builds on the current version.
            assert sorted(results) == [False, True]
        assert len(committed) == sum(results)
        assert plugin.current_version == committed[-1]
