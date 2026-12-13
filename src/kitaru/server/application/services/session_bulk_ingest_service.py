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
"""Bulk creation of imported sessions from prebuilt rows."""

import uuid
from datetime import UTC, datetime

from kitaru.analytics.events import AnalyticsEvent
from kitaru.api_models.v1.session import SessionStatus
from kitaru.api_models.v1.session_node import NodeType
from kitaru.server.application.interfaces.agent_version_repository import (
    AgentVersionRepository,
)
from kitaru.server.application.interfaces.import_repository import ImportRepository
from kitaru.server.application.interfaces.session_node_repository import (
    SessionNodeRepository,
)
from kitaru.server.application.interfaces.session_repository import (
    SessionRepository,
)
from kitaru.server.application.interfaces.task_repository import TaskRepository
from kitaru.server.application.models.auth import AuthContext, TaskPrincipal
from kitaru.server.application.models.session_ingest import SessionIngestResult
from kitaru.server.application.payload_store import PayloadStore
from kitaru.server.application.services import analytics_events
from kitaru.server.application.services.agent_version_resolution import resolve_agent_id
from kitaru.server.application.services.server_analytics import ServerAnalytics
from kitaru.server.application.session_bulk_rows import (
    NODE_COLUMNS,
    BulkParseContext,
    ParsedSession,
)
from kitaru.server.domain.session import SessionRollups, SessionUsage
from kitaru.server.domain.task import ImportTask

_NODE_TYPE_INDEX = NODE_COLUMNS.index("node_type")


class SessionBulkIngestService:
    """Bulk session ingestion use cases."""

    def __init__(
        self,
        repository: SessionRepository,
        node_repository: SessionNodeRepository,
        task_repository: TaskRepository,
        import_repository: ImportRepository,
        agent_version_repository: AgentVersionRepository,
        payload_store: PayloadStore,
        analytics: ServerAnalytics | None = None,
    ) -> None:
        """Initialize the service.

        Args:
            repository: Session repository.
            node_repository: Session node repository.
            task_repository: Task repository, for the import task lock.
            import_repository: Import repository, for the import the task runs.
            agent_version_repository: Agent version repository, for the agent
                of the import's version.
            payload_store: Payload store, for payload offload.
            analytics: Analytics tracker, None skips tracking.
        """
        self._repository = repository
        self._nodes = node_repository
        self._tasks = task_repository
        self._imports = import_repository
        self._agent_versions = agent_version_repository
        self._payload_store = payload_store
        self._analytics = analytics

    async def load_context(self, actor: AuthContext) -> BulkParseContext | None:
        """Lock the caller's import task and resolve what its sessions share.

        An import task only needs a stale attempt fenced, so the lock is
        shared with the concurrent requests of one import.

        Args:
            actor: Caller context.

        Raises:
            TaskNotFound: No task has the principal's task id.
            TaskNotRunning: The principal's task is not running.
            TaskAttemptMismatch: The principal's token is fenced by an attempt
                the task has moved past.
            ImportNotFound: The task names an unknown import.
            AgentVersionNotFound: No agent version has the import's version id.
            AgentVersionAgentMismatch: The import's version belongs to another
                agent.

        Returns:
            Shared values, None when the caller is not an import task.
        """
        principal = actor.principal
        if not isinstance(principal, TaskPrincipal):
            return None
        if not isinstance(await self._tasks.get(principal.task_id), ImportTask):
            return None
        task = await self._tasks.get(principal.task_id, shared=True)
        assert isinstance(task, ImportTask)
        task.check_running()
        task.check_attempt(principal.attempt)
        import_ = await self._imports.get(task.import_id)
        agent_id = import_.agent_id
        if import_.agent_version_id is not None:
            agent_id = await resolve_agent_id(
                import_.agent_version_id, import_.agent_id, self._agent_versions
            )
        return BulkParseContext(
            owner_id=actor.account.id,
            agent_id=agent_id,
            agent_version_id=import_.agent_version_id,
            task_id=task.id,
            import_id=import_.id,
            payload_threshold_bytes=self._payload_store.threshold_bytes,
            now=datetime.now(UTC),
        )

    async def create_sessions(
        self, parsed: list[ParsedSession], context: BulkParseContext
    ) -> list[SessionIngestResult]:
        """Create sessions and their initial nodes from prebuilt rows.

        Args:
            parsed: Rows of the sessions to create.
            context: Values the sessions share.

        Returns:
            Results in session order.
        """
        last = await self._repository.allocate_session_numbers(
            context.agent_id, len(parsed)
        )
        first = last - len(parsed) + 1
        for index, item in enumerate(parsed):
            item.session["number"] = first + index

        await self._offload_session_payloads(parsed, context.owner_id)
        created_ids = await self._repository.create_rows(
            [item.session for item in parsed]
        )
        created = [item for item in parsed if item.session["id"] in created_ids]

        node_offloads = [offload for item in created for offload in item.node_offloads]
        blob_ids = await self._payload_store.offload_json_texts(
            [text for _, _, text in node_offloads], context.owner_id
        )
        for (row, index, _), blob_id in zip(node_offloads, blob_ids, strict=True):
            row[index + 1] = blob_id
        await self._nodes.insert_rows(
            NODE_COLUMNS, [row for item in created for row in item.nodes]
        )

        await self._apply_rollups(created)
        self._track_created(created)
        return [
            SessionIngestResult(session_id=item.session["id"])
            if item.session["id"] in created_ids
            else SessionIngestResult(duplicate=True)
            for item in parsed
        ]

    async def _offload_session_payloads(
        self, parsed: list[ParsedSession], owner_id: uuid.UUID
    ) -> None:
        """Offload the over-threshold inputs and outputs of the sessions.

        Args:
            parsed: Rows of the sessions.
            owner_id: Owner stamped on newly created blob registry rows.
        """
        offloads = [
            (item.session, column, text)
            for item in parsed
            for column, text in item.session_offloads
        ]
        blob_ids = await self._payload_store.offload_json_texts(
            [text for _, _, text in offloads], owner_id
        )
        for (session, column, _), blob_id in zip(offloads, blob_ids, strict=True):
            session[f"{column}_blob_id"] = blob_id

    async def _apply_rollups(self, created: list[ParsedSession]) -> None:
        """Set the usage and call counts of sessions that have nodes.

        Args:
            created: Rows of the created sessions.
        """
        with_nodes = [item for item in created if item.nodes]
        usage_by_session = await self._nodes.get_usage_many(
            [item.session["id"] for item in with_nodes]
        )
        entries: list[tuple[uuid.UUID, SessionRollups, SessionUsage]] = []
        for item in with_nodes:
            session_id = item.session["id"]
            node_types = [row[_NODE_TYPE_INDEX] for row in item.nodes]
            entries.append(
                (
                    session_id,
                    SessionRollups(
                        llm_call_count=node_types.count(NodeType.LLM_CALL.value),
                        tool_call_count=node_types.count(NodeType.TOOL_CALL.value),
                    ),
                    usage_by_session[session_id],
                )
            )
        await self._repository.apply_rollups_many(entries)

    def _track_created(self, created: list[ParsedSession]) -> None:
        """Track the sessions created in a terminal status.

        Args:
            created: Rows of the created sessions.
        """
        if self._analytics is None:
            return
        for item in created:
            session = item.session
            if session["status"] == SessionStatus.IN_PROGRESS.value:
                continue
            self._analytics.track(
                session["owner_id"],
                AnalyticsEvent.SESSION_COMPLETED,
                analytics_events.build_session_completed_fields(
                    origin=session["origin"],
                    status=session["status"],
                    llm_call_count=0,
                    tool_call_count=0,
                    started_at=session["started_at"],
                    ended_at=session["ended_at"],
                    framework=session["framework"],
                    adapter_version=session["adapter_version"],
                ),
            )
