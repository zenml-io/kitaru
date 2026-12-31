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
"""Calibration root cause and evaluator version change use cases."""

import uuid

from kitaru.api_models.v1.evaluator_expectation import (
    ExpectationSource,
    ExpectationSplit,
)
from kitaru.server.application.interfaces.calibration_root_cause_repository import (
    CalibrationRootCauseRepository,
)
from kitaru.server.application.interfaces.calibration_run_repository import (
    CalibrationRunRepository,
)
from kitaru.server.application.interfaces.plugin_repository import PluginRepository
from kitaru.server.application.models.auth import AuthContext
from kitaru.server.application.models.calibration_root_cause import (
    CalibrationRootCauseAssign,
    CalibrationRootCauseFilter,
    CalibrationRootCauseUpdate,
    EvaluatorVersionChangeSet,
    RootCauseReference,
)
from kitaru.server.application.services.plugin_resolution import get_evaluator
from kitaru.server.domain.calibration_root_cause import (
    CalibrationAssignments,
    CalibrationRootCause,
    CalibrationRootCauseNotFound,
    CalibrationRootCauseTitleNotFound,
    EvaluatorVersionChange,
    RootCauseAssignment,
    RootCauseInUse,
    RunRootCauses,
    VersionChanges,
    check_assignable,
)
from kitaru.server.domain.calibration_run import CalibrationRun, CalibrationRunNotFound

SplitAssignments = dict[ExpectationSplit, list[RootCauseAssignment] | None]


async def load_calibration_assignments(
    repository: CalibrationRootCauseRepository,
    current: SplitAssignments,
    compared: SplitAssignments,
) -> CalibrationAssignments:
    """Collect the assignments a calibration reads with the root causes they name.

    Args:
        repository: Calibration root cause repository.
        current: Assignments of the calibrated version's run per set, None
            for a set without a run.
        compared: Assignments of the compared version's run per set, None
            for a set without a run.

    Returns:
        Assignments keyed by set and expectation id, with every named root
        cause.
    """
    ids = sorted(
        {
            assignment.root_cause_id
            for group in (*current.values(), *compared.values())
            if group is not None
            for assignment in group
        }
    )
    root_causes = await repository.get_many(ids) if ids else []
    return CalibrationAssignments(
        root_causes={item.id: item.to_ref() for item in root_causes},
        current={
            split: {item.expectation_id: item.root_cause_id for item in group}
            for split, group in current.items()
            if group is not None
        },
        compared={
            split: {item.expectation_id: item.root_cause_id for item in group}
            for split, group in compared.items()
            if group is not None
        },
    )


class CalibrationRootCauseService:
    """Calibration root cause and evaluator version change use cases."""

    def __init__(
        self,
        repository: CalibrationRootCauseRepository,
        run_repository: CalibrationRunRepository,
        plugin_repository: PluginRepository,
    ) -> None:
        """Initialize the service.

        Args:
            repository: Calibration root cause repository.
            run_repository: Calibration run repository, to check the
                disagreements a run scored.
            plugin_repository: Plugin repository, to resolve the evaluator
                and its versions.
        """
        self._repository = repository
        self._runs = run_repository
        self._plugins = plugin_repository

    async def _get_root_cause(
        self, evaluator_id: uuid.UUID, root_cause_id: uuid.UUID
    ) -> CalibrationRootCause:
        """Load a root cause of an evaluator.

        Args:
            evaluator_id: Id of the evaluator.
            root_cause_id: Id of the root cause.

        Raises:
            CalibrationRootCauseNotFound: The evaluator has no root cause
                with this id.

        Returns:
            Stored root cause.
        """
        root_cause = await self._repository.get(root_cause_id)
        if root_cause.evaluator_id != evaluator_id:
            raise CalibrationRootCauseNotFound(root_cause_id)
        return root_cause

    async def create_root_cause(
        self,
        evaluator_id: uuid.UUID,
        title: str,
        description: str | None,
        source: ExpectationSource,
        actor: AuthContext,
    ) -> CalibrationRootCause:
        """Create a root cause of an evaluator.

        Args:
            evaluator_id: Id of the evaluator.
            title: Short title, unique within the evaluator.
            description: Longer explanation.
            source: Who wrote the root cause.
            actor: Caller context.

        Raises:
            PluginNotFound: No evaluator has this id.
            DuplicateRootCauseTitle: The evaluator already has a root cause
                with this title.

        Returns:
            Created root cause.
        """
        await get_evaluator(self._plugins, evaluator_id)
        return await self._repository.create(
            CalibrationRootCause(
                owner_id=actor.account.id,
                evaluator_id=evaluator_id,
                title=title,
                description=description,
                source=source,
            )
        )

    async def get_root_cause(
        self, evaluator_id: uuid.UUID, root_cause_id: uuid.UUID, actor: AuthContext
    ) -> CalibrationRootCause:
        """Load a root cause of an evaluator.

        Args:
            evaluator_id: Id of the evaluator.
            root_cause_id: Id of the root cause.
            actor: Caller context.

        Raises:
            CalibrationRootCauseNotFound: The evaluator has no root cause
                with this id.

        Returns:
            Stored root cause.
        """
        _ = actor
        return await self._get_root_cause(evaluator_id, root_cause_id)

    async def list_root_causes(
        self, root_cause_filter: CalibrationRootCauseFilter, actor: AuthContext
    ) -> tuple[list[CalibrationRootCause], str | None]:
        """List the root causes of an evaluator.

        Args:
            root_cause_filter: Filter and pagination parameters.
            actor: Caller context.

        Raises:
            PluginNotFound: No evaluator has the filter's evaluator id.

        Returns:
            Page of root causes and the next cursor.
        """
        _ = actor
        await get_evaluator(self._plugins, root_cause_filter.evaluator_id)
        return await self._repository.query(root_cause_filter)

    async def update_root_cause(
        self,
        evaluator_id: uuid.UUID,
        root_cause_id: uuid.UUID,
        update: CalibrationRootCauseUpdate,
        actor: AuthContext,
    ) -> CalibrationRootCause:
        """Rename a root cause, change its description, or record who wrote it.

        Args:
            evaluator_id: Id of the evaluator.
            root_cause_id: Id of the root cause.
            update: Fields to change, an unset field is kept.
            actor: Caller context.

        Raises:
            CalibrationRootCauseNotFound: The evaluator has no root cause
                with this id.
            DuplicateRootCauseTitle: The evaluator already has a root cause
                with the new title.

        Returns:
            Updated root cause.
        """
        _ = actor
        root_cause = await self._get_root_cause(evaluator_id, root_cause_id)
        if update.title is not None:
            root_cause.title = update.title
        if "description" in update.model_fields_set:
            root_cause.description = update.description
        if update.source is not None:
            root_cause.source = update.source
        return await self._repository.update(root_cause)

    async def delete_root_cause(
        self, evaluator_id: uuid.UUID, root_cause_id: uuid.UUID, actor: AuthContext
    ) -> None:
        """Delete a root cause with its assignments and draft change lines.

        Args:
            evaluator_id: Id of the evaluator.
            root_cause_id: Id of the root cause.
            actor: Caller context.

        Raises:
            CalibrationRootCauseNotFound: The evaluator has no root cause
                with this id.
            RootCauseInUse: A version that has run names it in a change
                line, whose history would otherwise change.
        """
        _ = actor
        await self._get_root_cause(evaluator_id, root_cause_id)
        # Keep new change lines out until the delete commits: one written after
        # this read would name a version that is neither checked nor locked.
        await self._repository.lock_changes(evaluator_id)
        changes = await self._repository.list_root_cause_changes(root_cause_id)
        numbers = sorted(
            [
                (
                    await self._plugins.get_version_by_id(change.evaluator_version_id)
                ).version
                for change in changes
            ]
        )
        # Lock each version, in number order, so a concurrent calibration
        # cannot lock its code between the check and the cascading delete of
        # its change line.
        for number in numbers:
            version = await self._plugins.get_version(
                evaluator_id, number, exclusive=True
            )
            if not version.is_editable():
                raise RootCauseInUse(root_cause_id, version.version)
        await self._repository.delete(root_cause_id)

    async def _get_run(
        self, evaluator_id: uuid.UUID, run_id: uuid.UUID
    ) -> CalibrationRun:
        """Load a calibration run of an evaluator.

        Args:
            evaluator_id: Id of the evaluator.
            run_id: Id of the calibration run.

        Raises:
            CalibrationRunNotFound: The evaluator has no calibration run
                with this id.

        Returns:
            Stored calibration run.
        """
        run = await self._runs.get(run_id)
        if run.evaluator_id != evaluator_id:
            raise CalibrationRunNotFound(run_id)
        return run

    async def _resolve(
        self, evaluator_id: uuid.UUID, reference: RootCauseReference
    ) -> CalibrationRootCause | None:
        """Resolve a root cause named by id or title.

        Args:
            evaluator_id: Id of the evaluator.
            reference: Id or title of the root cause.

        Raises:
            CalibrationRootCauseNotFound: The evaluator has no root cause
                with the id.

        Returns:
            Stored root cause, None when the title names none.
        """
        if reference.root_cause_id is not None:
            return await self._get_root_cause(evaluator_id, reference.root_cause_id)
        assert reference.title is not None
        return await self._repository.get_by_title(evaluator_id, reference.title)

    async def _list_run_root_causes(self, run_id: uuid.UUID) -> RunRootCauses:
        """Collect a run's assignments with the root causes they name.

        Args:
            run_id: Id of the calibration run.

        Returns:
            Assignments in expectation id order and root causes in title
            order.
        """
        assignments = await self._repository.list_run_assignments(run_id)
        ids = sorted({item.root_cause_id for item in assignments})
        root_causes = await self._repository.get_many(ids) if ids else []
        return RunRootCauses(
            run_id=run_id,
            assignments=assignments,
            root_causes=sorted(root_causes, key=lambda item: item.title),
        )

    async def assign_root_causes(
        self,
        evaluator_id: uuid.UUID,
        run_id: uuid.UUID,
        command: CalibrationRootCauseAssign,
        actor: AuthContext,
    ) -> RunRootCauses:
        """Assign disagreements of a calibration run to root causes.

        A group naming a title the evaluator has no root cause for creates
        one. An expectation already assigned in the run moves to its new
        root cause.

        Args:
            evaluator_id: Id of the evaluator.
            run_id: Id of the calibration run.
            command: Groups to assign, expectations to unassign, and whether
                to drop the run's other assignments first.
            actor: Caller context.

        Raises:
            CalibrationRunNotFound: The evaluator has no calibration run
                with this id.
            CalibrationRootCauseNotFound: The evaluator has no root cause
                with a group's id.
            HeldOutRootCauseAssignment: The run scored the test set.
            ExpectationNotInRun: An expectation is not in the run's snapshot.
            NotADisagreement: The run's version agrees with an expectation
                or has not scored it.
            DuplicateRootCauseTitle: A concurrent request created a root
                cause with a group's title.

        Returns:
            The run's assignments after the change.
        """
        run = await self._get_run(evaluator_id, run_id)
        pairs = await self._runs.list_label_pairs(
            run, run.evaluator_version_id, run.finished_at
        )
        check_assignable(
            run,
            pairs,
            [item for group in command.groups for item in group.expectation_ids],
        )
        assignments = []
        for group in command.groups:
            root_cause = await self._resolve(evaluator_id, group)
            if root_cause is None:
                assert group.title is not None
                root_cause = await self._repository.create(
                    CalibrationRootCause(
                        owner_id=actor.account.id,
                        evaluator_id=evaluator_id,
                        title=group.title,
                        description=group.description,
                        source=command.source,
                    )
                )
            assignments.extend(
                RootCauseAssignment(
                    run_id=run.id,
                    expectation_id=expectation_id,
                    root_cause_id=root_cause.id,
                )
                for expectation_id in group.expectation_ids
            )
        if command.replace:
            await self._repository.delete_assignments(run.id, None)
        elif command.unassign_expectation_ids:
            await self._repository.delete_assignments(
                run.id, command.unassign_expectation_ids
            )
        await self._repository.save_assignments(assignments)
        return await self._list_run_root_causes(run.id)

    async def list_run_root_causes(
        self, evaluator_id: uuid.UUID, run_id: uuid.UUID, actor: AuthContext
    ) -> RunRootCauses:
        """List the assignments of a calibration run.

        Args:
            evaluator_id: Id of the evaluator.
            run_id: Id of the calibration run.
            actor: Caller context.

        Raises:
            CalibrationRunNotFound: The evaluator has no calibration run
                with this id.

        Returns:
            Assignments in expectation id order and the root causes they
            name in title order.
        """
        _ = actor
        run = await self._get_run(evaluator_id, run_id)
        return await self._list_run_root_causes(run.id)

    async def _list_version_changes(
        self,
        evaluator_id: uuid.UUID,
        version: int,
        editable: bool,
        version_id: uuid.UUID,
    ) -> VersionChanges:
        """Collect a version's change lines with the root causes they name.

        Args:
            evaluator_id: Id of the evaluator.
            version: Version number.
            editable: Whether the change lines may still change.
            version_id: Id of the evaluator version.

        Returns:
            Change lines in root cause title order.
        """
        changes = await self._repository.list_changes(version_id)
        root_causes = {
            item.id: item
            for item in await self._repository.get_many(
                [change.root_cause_id for change in changes]
            )
        }
        return VersionChanges(
            evaluator_id=evaluator_id,
            version=version,
            editable=editable,
            changes=sorted(
                changes, key=lambda change: root_causes[change.root_cause_id].title
            ),
            root_causes=root_causes,
        )

    async def list_version_changes(
        self, evaluator_id: uuid.UUID, version: int, actor: AuthContext
    ) -> VersionChanges:
        """List the change lines of an evaluator version.

        Args:
            evaluator_id: Id of the evaluator.
            version: Version number.
            actor: Caller context.

        Raises:
            PluginNotFound: No evaluator has this id.
            PluginVersionNotFound: The evaluator has no version with this
                number.

        Returns:
            Change lines in root cause title order.
        """
        _ = actor
        await get_evaluator(self._plugins, evaluator_id)
        evaluator_version = await self._plugins.get_version(evaluator_id, version)
        return await self._list_version_changes(
            evaluator_id, version, evaluator_version.is_editable(), evaluator_version.id
        )

    async def update_version_changes(
        self,
        evaluator_id: uuid.UUID,
        version: int,
        items: list[EvaluatorVersionChangeSet],
        actor: AuthContext,
    ) -> VersionChanges:
        """Set or clear an editable version's change line per root cause.

        Args:
            evaluator_id: Id of the evaluator.
            version: Version number.
            items: Change lines to set, or clear when they carry no change.
            actor: Caller context.

        Raises:
            PluginNotFound: No evaluator has this id.
            PluginVersionNotFound: The evaluator has no version with this
                number.
            InvalidPluginVersionState: The version has run or was decided
                on, which locks its change lines with its code.
            CalibrationRootCauseNotFound: The evaluator has no root cause
                with an item's id.
            CalibrationRootCauseTitleNotFound: The evaluator has no root
                cause with an item's title.

        Returns:
            Change lines of the version after the change.
        """
        _ = actor
        await get_evaluator(self._plugins, evaluator_id)
        # Taken before the version's lock, the order deleting a root cause
        # takes them in.
        await self._repository.lock_changes(evaluator_id)
        # Lock the version so a concurrent calibration cannot lock its code
        # between the check and the write.
        evaluator_version = await self._plugins.get_version(
            evaluator_id, version, exclusive=True
        )
        evaluator_version.check_editable()
        saved: dict[uuid.UUID, EvaluatorVersionChange] = {}
        cleared: list[uuid.UUID] = []
        for item in items:
            root_cause = await self._resolve(evaluator_id, item)
            if root_cause is None:
                assert item.title is not None
                raise CalibrationRootCauseTitleNotFound(item.title)
            if item.change is None:
                saved.pop(root_cause.id, None)
                cleared.append(root_cause.id)
                continue
            saved[root_cause.id] = EvaluatorVersionChange(
                evaluator_version_id=evaluator_version.id,
                root_cause_id=root_cause.id,
                change=item.change,
            )
        await self._repository.delete_changes(evaluator_version.id, cleared)
        await self._repository.save_changes(list(saved.values()))
        return await self._list_version_changes(
            evaluator_id, version, True, evaluator_version.id
        )
