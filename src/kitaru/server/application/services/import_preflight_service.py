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
"""Import preflight use cases."""

import uuid
from datetime import UTC, datetime, timedelta
from functools import partial

from kitaru.api_models.v1.import_preflight import ImportPreflightBudget
from kitaru.api_models.v1.job import JobKind
from kitaru.api_models.v1.task import TaskStatus
from kitaru.server.application.interfaces.agent_repository import AgentRepository
from kitaru.server.application.interfaces.connection_repository import (
    ConnectionRepository,
)
from kitaru.server.application.interfaces.job_repository import JobRepository
from kitaru.server.application.interfaces.plugin_repository import PluginRepository
from kitaru.server.application.interfaces.task_repository import TaskRepository
from kitaru.server.application.models.auth import AuthContext
from kitaru.server.application.models.import_preflight import ImportPreflightCreate
from kitaru.server.application.services.plugin_resolution import (
    get_plugin_task_labels,
    resolve_plugin_config,
)
from kitaru.server.application.services.task_transitions import TaskTransitions
from kitaru.server.domain.import_preflight import (
    UNCLAIMED_PREFLIGHT_ERROR,
    ImportPreflightNotFound,
)
from kitaru.server.domain.job import Job
from kitaru.server.domain.plugin import (
    DEFAULT_INSIGHTS_ANALYZER,
    PluginKind,
    get_analyzer_session_limits,
)
from kitaru.server.domain.task import ImportPreflightTask, Task, TaskNotFound


def _resolve_budget(budget: ImportPreflightBudget) -> ImportPreflightBudget:
    """Return the budget with an omitted session cap set to the analyzer's.

    Args:
        budget: Requested budget.

    Returns:
        Budget to store, keeping an explicit null cap as uncapped.
    """
    # Resolve here because a stored budget no longer tells an omitted cap
    # from an explicit null one.
    if "session_cap" in budget.model_fields_set:
        return budget
    return budget.model_copy(
        update={
            "session_cap": get_analyzer_session_limits(
                DEFAULT_INSIGHTS_ANALYZER
            ).max_sessions
        }
    )


class ImportPreflightService:
    """Import preflight use cases."""

    def __init__(
        self,
        job_repository: JobRepository,
        task_repository: TaskRepository,
        agent_repository: AgentRepository,
        plugin_repository: PluginRepository,
        connection_repository: ConnectionRepository,
        transitions: TaskTransitions,
        claim_timeout_seconds: int,
    ) -> None:
        """Initialize the service.

        Args:
            job_repository: Job repository.
            task_repository: Task repository.
            agent_repository: Agent repository, for the optional agent lookup.
            plugin_repository: Plugin repository, for importer resolution.
            connection_repository: Connection repository, for the named
                connection lookup.
            transitions: Task transition dispatch, for expiring an unclaimed
                preflight.
            claim_timeout_seconds: Seconds a preflight may wait for a worker
                before it fails.
        """
        self._jobs = job_repository
        self._tasks = task_repository
        self._agents = agent_repository
        self._plugins = plugin_repository
        self._connections = connection_repository
        self._transitions = transitions
        self._claim_timeout = timedelta(seconds=claim_timeout_seconds)

    async def create_preflight(
        self, command: ImportPreflightCreate, actor: AuthContext
    ) -> ImportPreflightTask:
        """Create an import preflight as a job holding one preflight task.

        Resolve the importer and connection with the same credential rules
        as an API import.

        Args:
            command: Fields for the preflight.
            actor: Caller context.

        Raises:
            PluginNotFound: No importer has this name.
            PluginVersionNotFound: The importer has no version with this
                number.
            IncompatiblePluginVersion: The importer is a built-in version
                this server cannot run.
            ConnectionNotFound: No connection has this id.
            AgentNotFound: No agent has this id.

        Returns:
            Created preflight task.
        """
        resolved = await resolve_plugin_config(
            command.importer,
            command.version,
            PluginKind.IMPORTER,
            command.connection_id,
            self._plugins,
            self._connections,
        )
        plugin = resolved.plugin
        if command.agent_id is not None:
            await self._agents.get(command.agent_id)
        job = await self._jobs.create(
            Job(owner_id=actor.account.id, kind=JobKind.IMPORT_PREFLIGHT)
        )
        # The job was just created in this call and cannot have settled yet, so
        # the task skips add_task's settled check.
        task = await self._tasks.create(
            ImportPreflightTask(
                job_id=job.id,
                plugin_version_id=resolved.plugin_version.id,
                connection_id=resolved.connection_id,
                agent_id=command.agent_id,
                query=command.query,
                params=command.params,
                budget=_resolve_budget(command.budget),
                windows=command.windows,
                labels=get_plugin_task_labels(
                    plugin.name, plugin.provider, resolved.requires_credentials
                ),
            )
        )
        assert isinstance(task, ImportPreflightTask)
        return task

    async def get_preflight(
        self, preflight_id: uuid.UUID, actor: AuthContext
    ) -> ImportPreflightTask:
        """Get an import preflight by id, failing it if no worker claimed it in time.

        Args:
            preflight_id: Id of the preflight, which is its task id.
            actor: Caller context.

        Raises:
            ImportPreflightNotFound: No import preflight has this id.

        Returns:
            Stored preflight task.
        """
        _ = actor
        try:
            task = await self._tasks.get(preflight_id)
        except TaskNotFound:
            raise ImportPreflightNotFound(preflight_id) from None
        if not isinstance(task, ImportPreflightTask):
            raise ImportPreflightNotFound(preflight_id)
        return await self._expire_if_unclaimed(task, datetime.now(UTC))

    async def _expire_if_unclaimed(
        self, task: ImportPreflightTask, now: datetime
    ) -> ImportPreflightTask:
        """Fail a preflight still pending past the claim timeout.

        Args:
            task: Preflight read without a lock.
            now: Current time.

        Returns:
            Preflight, timed out if no worker claimed it in time.
        """
        assert task.created is not None
        if task.status is not TaskStatus.PENDING or now - task.created < (
            self._claim_timeout
        ):
            return task
        # Lock the task row before the job row, the order a claim takes them
        # in. A claim holding the row makes this wait and then read it claimed;
        # a claim arriving later skips the locked row and then finds it timed out.
        locked = await self._tasks.get(task.id, exclusive=True)
        assert isinstance(locked, ImportPreflightTask)
        if locked.status is not TaskStatus.PENDING:
            return locked
        stored = await self._transitions.apply_status(
            locked, partial(_expire_unclaimed, now=now)
        )
        assert isinstance(stored, ImportPreflightTask)
        return stored


def _expire_unclaimed(task: Task, now: datetime) -> None:
    """Time out a pending preflight no worker claimed.

    Args:
        task: Preflight task.
        now: Current time.
    """
    assert isinstance(task, ImportPreflightTask)
    task.expire_unclaimed(error=UNCLAIMED_PREFLIGHT_ERROR, now=now)
