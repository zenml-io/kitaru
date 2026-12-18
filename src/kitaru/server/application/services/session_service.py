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
"""Session use cases."""

import uuid
from typing import Any

from kitaru.analytics.events import AnalyticsEvent
from kitaru.server.application.interfaces.agent_version_repository import (
    AgentVersionRepository,
)
from kitaru.server.application.interfaces.import_repository import ImportRepository
from kitaru.server.application.interfaces.replay_repository import ReplayRepository
from kitaru.server.application.interfaces.session_repository import (
    SessionRepository,
)
from kitaru.server.application.interfaces.task_repository import TaskRepository
from kitaru.server.application.models.auth import AuthContext, TaskPrincipal
from kitaru.server.application.models.session import (
    SessionCreate,
    SessionFilter,
    SessionUpdate,
)
from kitaru.server.application.payload_store import PayloadStore
from kitaru.server.application.services import analytics_events
from kitaru.server.application.services.agent_version_resolution import resolve_agent_id
from kitaru.server.application.services.resource_access import (
    check_task_attempt,
    check_task_session_read,
    check_task_session_write,
    scope_task_session_filter,
)
from kitaru.server.application.services.server_analytics import ServerAnalytics
from kitaru.server.domain.imports import Import
from kitaru.server.domain.payload import Payload
from kitaru.server.domain.session import (
    Session,
    SessionAgentMismatch,
    SessionAgentRequired,
    SessionAgentVersionMismatch,
    SessionBaselineNotFound,
    SessionBatchAgentMismatch,
    SessionReplayFinalizationInvalid,
    SessionStatus,
    SessionStatusCannotBeCleared,
    mastra_replay_stored_files,
)
from kitaru.server.domain.task import (
    AgentTask,
    ImportTask,
    Task,
    TaskResultSessionAlreadyLinked,
)


class SessionService:
    """Session use cases."""

    def __init__(
        self,
        repository: SessionRepository,
        task_repository: TaskRepository,
        agent_version_repository: AgentVersionRepository,
        replay_repository: ReplayRepository,
        import_repository: ImportRepository,
        payload_store: PayloadStore,
        analytics: ServerAnalytics | None = None,
    ) -> None:
        """Initialize the service.

        Args:
            repository: Session repository.
            task_repository: Task repository, for the create-time task link.
            agent_version_repository: Agent version repository, for the agent
                a version belongs to.
            replay_repository: Replay repository, for the baseline lookup.
            import_repository: Import repository, for the agent and agent
                version an import task creates sessions under.
            payload_store: Payload store, for inputs and outputs offload and
                resolve.
            analytics: Analytics tracker, None skips tracking.
        """
        self._repository = repository
        self._tasks = task_repository
        self._agent_versions = agent_version_repository
        self._replays = replay_repository
        self._imports = import_repository
        self._payload_store = payload_store
        self._analytics = analytics

    async def create_session(
        self, command: SessionCreate, actor: AuthContext
    ) -> Session:
        """Create a session owned by the caller.

        A task principal's session is linked to the principal's task, which
        must be running. An agent task links exactly one session, and its
        result session is found through that link. An import task links
        every session it creates, and the session also links the import. A
        replay owning the agent task's job stores the session as its result
        session. The task, or the import it runs, is the source of truth for
        the agent and the agent version. The session takes the next number of
        its agent, allocated in the request transaction.

        Args:
            command: Fields for the new session.
            actor: Caller context.

        Raises:
            TaskNotFound: No task has the principal's task id.
            TaskNotRunning: The principal's task is not running.
            TaskAttemptMismatch: The principal's token is fenced by an attempt
                the task has moved past.
            TaskResultSessionAlreadyLinked: The principal's agent task already
                links a session.
            ImportNotFound: The principal's import task names an unknown
                import.
            SessionAgentVersionMismatch: The command names a different agent
                version than the task runs.
            SessionAgentMismatch: The command names a different agent than the
                task creates sessions under.
            SessionAgentRequired: The command names no agent and no task to
                infer one from.
            AgentVersionNotFound: No agent version has the resolved id.
            AgentVersionAgentMismatch: The resolved agent version belongs to
                another agent.
            AgentNotFound: No agent has the resolved id.
            DuplicateSessionExternalId: The imported_from and external id pair is
                already registered.

        Returns:
            Created session.
        """
        task_id, task, import_ = await self._load_task_context(actor)
        agent_id, agent_version_id = await self._resolve_agent(command, task, import_)
        number = await self._repository.allocate_session_number(agent_id)
        session = self._build_session(
            command, actor, agent_id, agent_version_id, number, task_id, import_
        )
        await self._payload_store.offload(
            [p for p in (session.inputs, session.outputs) if p is not None],
            session.owner_id,
        )
        stored = await self._repository.create(session)
        if isinstance(task, AgentTask):
            replay = await self._replays.get_by_job_id(task.job_id)
            if replay is not None:
                replay.link_result_session(stored.id)
                await self._replays.update(replay)
        if self._analytics is not None and stored.status != SessionStatus.IN_PROGRESS:
            self._analytics.track(
                stored.owner_id,
                AnalyticsEvent.SESSION_COMPLETED,
                analytics_events.build_session_completed_properties(stored),
            )
        return stored

    async def _load_task_context(
        self, actor: AuthContext
    ) -> tuple[uuid.UUID | None, Task | None, Import | None]:
        """Load and check the task a task principal's sessions are created under.

        Args:
            actor: Caller context.

        Raises:
            TaskNotFound: No task has the principal's task id.
            TaskNotRunning: The principal's task is not running.
            TaskAttemptMismatch: The principal's token is fenced by an attempt
                the task has moved past.
            TaskResultSessionAlreadyLinked: The principal's agent task already
                links a session.
            ImportNotFound: The principal's import task names an unknown
                import.

        Returns:
            Task id, locked task, and import, each None when the caller has none.
        """
        task_id = None
        task = None
        import_ = None
        if isinstance(actor.principal, TaskPrincipal):
            task_id = actor.principal.task_id
            # An import task only needs a stale attempt fenced, so concurrent
            # requests of one import share the lock and a requeue waits for
            # them. Other tasks keep the exclusive lock that serializes the
            # result link.
            is_import = isinstance(await self._tasks.get(task_id), ImportTask)
            task = await self._tasks.get(
                task_id, exclusive=not is_import, shared=is_import
            )
            task.check_running()
            # Check the attempt on the locked task so a requeue cannot race
            # the result link.
            task.check_attempt(actor.principal.attempt)
            if (
                isinstance(task, AgentTask)
                and await self._repository.get_by_task_id(
                    task.id, include_payloads=False
                )
                is not None
            ):
                raise TaskResultSessionAlreadyLinked(task.id)
            if isinstance(task, ImportTask):
                import_ = await self._imports.get(task.import_id)
        return task_id, task, import_

    def _build_session(
        self,
        command: SessionCreate,
        actor: AuthContext,
        agent_id: uuid.UUID,
        agent_version_id: uuid.UUID | None,
        number: int,
        task_id: uuid.UUID | None,
        import_: Import | None,
    ) -> Session:
        """Build a new session from a create command.

        Args:
            command: Fields for the new session.
            actor: Caller context.
            agent_id: Resolved agent id.
            agent_version_id: Resolved agent version id.
            number: Session number allocated for the agent.
            task_id: Id of the producing task.
            import_: Import the producing task runs.

        Returns:
            New session.
        """
        return Session(
            owner_id=actor.account.id,
            agent_id=agent_id,
            number=number,
            agent_version_id=agent_version_id,
            task_id=task_id,
            import_id=import_.id if import_ is not None else None,
            origin=command.origin,
            status=command.status
            if command.status is not None
            else SessionStatus.IN_PROGRESS,
            name=command.name,
            input_text_selector=command.input_text_selector,
            output_text_selector=command.output_text_selector,
            inputs=Payload.from_json(command.inputs)
            if command.inputs is not None
            else None,
            outputs=Payload.from_json(command.outputs)
            if command.outputs is not None
            else None,
            error=command.error,
            started_at=command.started_at,
            ended_at=command.ended_at,
            external_id=command.external_id,
            metadata=command.metadata,
            imported_from=command.imported_from,
            framework=command.framework,
            adapter_version=command.adapter_version,
        )

    async def create_sessions(
        self, commands: list[SessionCreate], actor: AuthContext
    ) -> list[Session | None]:
        """Create several sessions owned by the caller in one bulk insert.

        The task context and the agent are resolved once for the whole
        batch, so every command resolves to the same agent. A caller whose
        agent task links one session is not supported.

        Args:
            commands: Fields for the new sessions.
            actor: Caller context.

        Raises:
            NotImplementedError: The caller is an agent task.
            SessionAgentRequired: A command names no agent and no task to
                infer one from.
            SessionBatchAgentMismatch: Commands resolve to different agents.

        Returns:
            Built sessions in command order, None for a session whose
            imported_from and external id pair is already registered.
        """
        task_id, task, import_ = await self._load_task_context(actor)
        if isinstance(task, AgentTask):
            raise NotImplementedError
        resolved_cache: dict[
            tuple[uuid.UUID | None, uuid.UUID | None],
            tuple[uuid.UUID, uuid.UUID | None],
        ] = {}
        resolved: list[tuple[uuid.UUID, uuid.UUID | None]] = []
        for command in commands:
            cache_key = (command.agent_id, command.agent_version_id)
            if cache_key not in resolved_cache:
                resolved_cache[cache_key] = await self._resolve_agent(
                    command, task, import_
                )
            resolved.append(resolved_cache[cache_key])
        agent_ids = {agent_id for agent_id, _ in resolved}
        if len(agent_ids) != 1:
            raise SessionBatchAgentMismatch()
        agent_id = next(iter(agent_ids))
        # Build and offload payloads before locking the agent counter row so
        # blob storage I/O does not hold the agent lock.
        sessions = [
            self._build_session(
                command, actor, agent_id, version_id, 1, task_id, import_
            )
            for command, (_, version_id) in zip(commands, resolved, strict=True)
        ]
        await self._payload_store.offload(
            [
                p
                for session in sessions
                for p in (session.inputs, session.outputs)
                if p is not None
            ],
            actor.account.id,
        )
        last = await self._repository.allocate_session_numbers(agent_id, len(commands))
        first = last - len(commands) + 1
        for index, session in enumerate(sessions):
            session.number = first + index
        created_ids = await self._repository.create_many(sessions)
        created: list[Session | None] = []
        for session in sessions:
            if session.id not in created_ids:
                created.append(None)
                continue
            if (
                self._analytics is not None
                and session.status != SessionStatus.IN_PROGRESS
            ):
                self._analytics.track(
                    session.owner_id,
                    AnalyticsEvent.SESSION_COMPLETED,
                    analytics_events.build_session_completed_properties(session),
                )
            created.append(session)
        return created

    async def _resolve_agent(
        self, command: SessionCreate, task: Task | None, import_: Import | None
    ) -> tuple[uuid.UUID, uuid.UUID | None]:
        """Resolve the agent and agent version a new session records.

        A session produced by an agent task takes the version from that task,
        and one produced by an import task takes both from the import the
        task runs. A command naming a different one is rejected. Without a
        task the command carries them, and the agent is inferred whenever a
        version is named.

        Args:
            command: Fields for the new session.
            task: Task the session was produced by, None when the caller
                has none.
            import_: Import the task runs, None unless the task is an import
                task.

        Raises:
            SessionAgentVersionMismatch: The command names a different agent
                version than the task runs.
            SessionAgentMismatch: The command names a different agent than the
                task creates sessions under.
            SessionAgentRequired: The command names no agent and no task to
                infer one from.
            AgentVersionNotFound: No agent version has the resolved id.
            AgentVersionAgentMismatch: The resolved agent version belongs to
                another agent.

        Returns:
            Agent id and agent version id for the session.
        """
        agent_id = command.agent_id
        agent_version_id = command.agent_version_id
        if isinstance(task, AgentTask):
            if (
                agent_version_id is not None
                and agent_version_id != task.agent_version_id
            ):
                raise SessionAgentVersionMismatch(
                    task.id, agent_version_id, task.agent_version_id
                )
            agent_version_id = task.agent_version_id
        elif isinstance(task, ImportTask):
            assert import_ is not None
            if (
                agent_version_id is not None
                and agent_version_id != import_.agent_version_id
            ):
                raise SessionAgentVersionMismatch(
                    task.id, agent_version_id, import_.agent_version_id
                )
            agent_version_id = import_.agent_version_id
            if agent_id is not None and agent_id != import_.agent_id:
                raise SessionAgentMismatch(task.id, agent_id, import_.agent_id)
            agent_id = import_.agent_id
        if agent_version_id is not None:
            agent_id = await resolve_agent_id(
                agent_version_id, agent_id, self._agent_versions
            )
        if agent_id is None:
            raise SessionAgentRequired()
        return agent_id, agent_version_id

    async def get_session(self, session_id: uuid.UUID, actor: AuthContext) -> Session:
        """Get a session by id.

        A task principal reads a session it owns or holds a grant covering.

        Args:
            session_id: Id of the session.
            actor: Caller context.

        Raises:
            SessionNotFound: No session has this id.
            SessionAccessDenied: A task principal neither owns the session nor
                holds a grant covering it.

        Returns:
            Stored session.
        """
        session = await self._repository.get(session_id, include_payloads=True)
        await check_task_session_read(session, actor, self._repository)
        await self._payload_store.resolve(
            [p for p in (session.inputs, session.outputs) if p is not None]
        )
        return session

    async def get_baseline_session(
        self, session_id: uuid.UUID, actor: AuthContext
    ) -> Session:
        """Get the baseline session a replayed session was produced from.

        The link runs from the replay holding the session as its result. A
        session no replay holds as its result has no baseline.

        Args:
            session_id: Id of the replayed session.
            actor: Caller context.

        Raises:
            SessionNotFound: No session has this id, or the baseline it
                resolves to is gone.
            SessionAccessDenied: A task principal neither owns the session nor
                holds a grant covering it.
            SessionBaselineNotFound: The session was not produced by a replay.

        Returns:
            Baseline session the replay ran against.
        """
        session = await self._repository.get(session_id, include_payloads=False)
        await check_task_session_read(session, actor, self._repository)
        replay = await self._replays.get_by_result_session_id(session_id)
        if replay is None:
            raise SessionBaselineNotFound(session_id)
        baseline = await self._repository.get(
            replay.baseline_session_id, include_payloads=True
        )
        await self._payload_store.resolve(
            [p for p in (baseline.inputs, baseline.outputs) if p is not None]
        )
        return baseline

    async def list_sessions(
        self,
        session_filter: SessionFilter,
        include_payloads: bool,
        actor: AuthContext,
    ) -> tuple[list[Session], str | None]:
        """List sessions matching a filter.

        A task principal's listing is restricted to the sessions it produced
        and those of the imports its token is granted.

        Args:
            session_filter: Filter and pagination parameters.
            include_payloads: Whether to read and resolve the inputs and
                outputs.
            actor: Caller context.

        Returns:
            Page of matching sessions and the next cursor.
        """
        session_filter = scope_task_session_filter(session_filter, actor)
        sessions, next_cursor = await self._repository.query(
            session_filter, include_payloads=include_payloads
        )
        if include_payloads:
            await self._payload_store.resolve(
                [
                    p
                    for session in sessions
                    for p in (session.inputs, session.outputs)
                    if p is not None
                ]
            )
        return sessions, next_cursor

    async def update_session(
        self, session_id: uuid.UUID, command: SessionUpdate, actor: AuthContext
    ) -> Session:
        """Partially update a session.

        ``outputs``, ``output_text_selector``, ``error``, and ``ended_at``
        only ever change together with a status transition, applied through
        ``Session.finish``. When the command sets none of them and no
        ``status``, the session's current status carries through as a no-op
        transition, which leaves those fields untouched. A task principal
        writes only a session it owns.

        Args:
            session_id: Id of the session.
            command: Fields to change, built from the request's set fields.
            actor: Caller context.

        Raises:
            SessionNotFound: No session has this id.
            SessionAccessDenied: A task principal does not own the session.
            SessionNotUpdatable: The session is not in progress.
            SessionStatusCannotBeCleared: The command clears the status with
                an explicit null.
            SessionReplayFinalizationInvalid: The command replaces inputs or
                publishes a replay state that the Mastra finalization rules
                do not allow.

        Returns:
            Updated session.
        """
        session = await self._repository.get(
            session_id, include_payloads=False, exclusive=True
        )
        check_task_session_write(session_id, session.task_id, actor)
        await check_task_attempt(actor, self._tasks)
        session.check_update()
        fields = command.model_fields_set
        target_status = session.status
        if "status" in fields:
            if command.status is None:
                raise SessionStatusCannotBeCleared(session_id)
            target_status = command.status
        next_metadata = session.resolve_replay_metadata(
            status=target_status,
            metadata=(command.metadata if command.metadata is not None else {})
            if "metadata" in fields
            else session.metadata,
            inputs=command.inputs,
            replacing_inputs="inputs" in fields,
        )
        if {"status", "outputs", "output_text_selector", "error", "ended_at"} & fields:
            session.finish(
                status=target_status,
                output_text_selector=command.output_text_selector
                if "output_text_selector" in fields
                else session.output_text_selector,
                error=command.error if "error" in fields else session.error,
                ended_at=command.ended_at if "ended_at" in fields else session.ended_at,
            )
            if "outputs" in fields:
                session.outputs = (
                    Payload.from_json(command.outputs)
                    if command.outputs is not None
                    else None
                )
                if session.outputs is not None:
                    await self._payload_store.offload(
                        [session.outputs], session.owner_id
                    )
            if (
                self._analytics is not None
                and session.status != SessionStatus.IN_PROGRESS
            ):
                self._analytics.track(
                    session.owner_id,
                    AnalyticsEvent.SESSION_COMPLETED,
                    analytics_events.build_session_completed_properties(session),
                )
        if (
            next_metadata.get("mastra_replay_state") == "eligible"
            and "inputs" in fields
        ):
            await self._check_mastra_stored_files(session.id, command.inputs)
        if "inputs" in fields:
            session.inputs = Payload.from_json(command.inputs)
            await self._payload_store.offload([session.inputs], session.owner_id)
        if "name" in fields:
            session.update_name(command.name)
        if "metadata" in fields or next_metadata != session.metadata:
            session.update_metadata(next_metadata)
        if "inputs" in fields:
            return await self._repository.finalize_replay_inputs(session)
        return await self._repository.update(session)

    async def _check_mastra_stored_files(
        self, session_id: uuid.UUID, inputs: Any
    ) -> None:
        """Require every blob a Mastra replay input names to hold its file.

        Args:
            session_id: Id of the session being finalized.
            inputs: Replacement inputs carrying the replay input.

        Raises:
            SessionReplayFinalizationInvalid: A named blob does not exist or
                does not hold the recorded content.
        """
        files = mastra_replay_stored_files(inputs)
        if not files:
            return
        blobs = await self._payload_store.get_blobs(
            list({file.blob_id for file in files})
        )
        if not all(file.is_held_by(blobs.get(file.blob_id)) for file in files):
            raise SessionReplayFinalizationInvalid(session_id)

    async def delete_session(self, session_id: uuid.UUID, actor: AuthContext) -> None:
        """Delete a session.

        Deleting a session cascades its nodes.

        Args:
            session_id: Id of the session.
            actor: Caller context.

        Raises:
            SessionNotFound: No session has this id.
            SessionInUse: The session is referenced by a cohort version,
                investigation, or replay and cannot be deleted.
        """
        _ = actor
        await self._repository.delete(session_id)
