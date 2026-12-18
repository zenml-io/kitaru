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

import asyncio
import logging
import uuid
from collections.abc import Callable, Sequence
from datetime import UTC, datetime
from typing import Any

from kitaru.analytics.events import AnalyticsEvent
from kitaru.api_models.v1.session import SessionStatus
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
from kitaru.server.application.interfaces.transaction_scope import TransactionScope
from kitaru.server.application.models.auth import TaskAuthContext
from kitaru.server.application.models.session_ingest import (
    SessionIngest,
    SessionIngestResult,
)
from kitaru.server.application.payload_store import PayloadStore
from kitaru.server.application.services import analytics_events
from kitaru.server.application.services.agent_version_resolution import resolve_agent_id
from kitaru.server.application.services.server_analytics import ServerAnalytics
from kitaru.server.application.services.session_ingestion_service import (
    _BATCH_LEVEL_ERRORS,
    SessionIngestionService,
    _is_retryable_db_error,
)
from kitaru.server.application.session_bulk_lines import (
    MAX_COMPRESSED_BYTES,
    decode_bulk_lines,
)
from kitaru.server.application.session_bulk_rows import (
    NODE_COLUMNS,
    SESSION_ADAPTER_VERSION_INDEX,
    SESSION_COLUMNS,
    SESSION_ENDED_AT_INDEX,
    SESSION_EXTERNAL_ID_INDEX,
    SESSION_FRAMEWORK_INDEX,
    SESSION_ID_INDEX,
    SESSION_IMPORTED_FROM_INDEX,
    SESSION_NUMBER_INDEX,
    SESSION_ORIGIN_INDEX,
    SESSION_OWNER_ID_INDEX,
    SESSION_STARTED_AT_INDEX,
    SESSION_STATUS_INDEX,
    BulkParseContext,
    ParsedSession,
    PreparedOffload,
    parse_session_line,
)
from kitaru.server.domain.session import BulkIngestPayloadTooLarge
from kitaru.server.domain.task import ImportTask, TaskAccessDenied

logger = logging.getLogger(__name__)

SLOW_BATCH_MAX_NODES = 20_000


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
        ingestion: SessionIngestionService,
        transaction_scope: TransactionScope,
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
            ingestion: Ingestion service, for the lines the direct path does
                not handle.
            transaction_scope: Savepoints in the current transaction.
            analytics: Analytics tracker, None skips tracking.
        """
        self._repository = repository
        self._nodes = node_repository
        self._tasks = task_repository
        self._imports = import_repository
        self._agent_versions = agent_version_repository
        self._payload_store = payload_store
        self._ingestion = ingestion
        self._transaction_scope = transaction_scope
        self._analytics = analytics

    async def ingest_payload(
        self,
        data: bytes,
        *,
        gzipped: bool,
        decode: Callable[[bytes], SessionIngest],
        actor: TaskAuthContext,
    ) -> list[SessionIngestResult]:
        """Validate the caller, decode a bulk payload, and ingest its sessions.

        Enforces the compressed payload cap and validates the running import
        task before decompressing any bytes, then ingests the entire chunk in
        the caller's single request transaction.

        Args:
            data: Raw or gzipped NDJSON request body.
            gzipped: Whether ``data`` is gzip compressed.
            decode: Validating decoder of one line.
            actor: Caller context.

        Raises:
            BulkIngestPayloadTooLarge: Request exceeds compressed,
                decompressed, or line-count caps.
            InvalidBulkIngestPayload: Gzip stream is corrupt or truncated.

        Returns:
            Results in line order.
        """
        if len(data) > MAX_COMPRESSED_BYTES:
            raise BulkIngestPayloadTooLarge(
                f"exceeds {MAX_COMPRESSED_BYTES} compressed bytes"
            )
        context = await self._load_context(actor)
        lines, parsed = await asyncio.to_thread(
            _decode_and_parse, data, gzipped, context
        )
        if not lines:
            return []
        return await self._ingest_parsed(lines, parsed, context, decode, actor)

    async def ingest_lines(
        self,
        lines: Sequence[bytes],
        decode: Callable[[bytes], SessionIngest],
        actor: TaskAuthContext,
    ) -> list[SessionIngestResult]:
        """Create the sessions of normalized lines in the current transaction.

        Lines the direct path handles load from prebuilt rows. Every other
        line, and a run of lines whose bulk load fails, goes through the
        validating ingestion path, so one bad line only fails itself.

        Args:
            lines: Lines of a normalized bulk payload.
            decode: Validating decoder of one line.
            actor: Caller context.

        Returns:
            Results in line order.
        """
        context = await self._load_context(actor)
        if not lines:
            return []
        parsed = await asyncio.to_thread(_parse_lines, lines, context)
        return await self._ingest_parsed(lines, parsed, context, decode, actor)

    async def _ingest_parsed(
        self,
        lines: Sequence[bytes],
        parsed: Sequence[ParsedSession | None],
        context: BulkParseContext,
        decode: Callable[[bytes], SessionIngest],
        actor: TaskAuthContext,
    ) -> list[SessionIngestResult]:
        """Persist consecutive direct and validating runs in line order."""
        results: list[SessionIngestResult] = []
        start = 0
        while start < len(lines):
            # Consecutive lines of one kind load together, so session numbers
            # follow the line order.
            direct = parsed[start] is not None
            end = start
            while end < len(lines) and (parsed[end] is not None) == direct:
                end += 1
            run_results = None
            if direct:
                run_results = await self._ingest_direct(
                    [item for item in parsed[start:end] if item is not None], context
                )
            if run_results is None:
                run_results = await self._ingest_validated(
                    lines[start:end], decode, actor
                )
            results.extend(run_results)
            start = end
        return results

    async def _load_context(self, actor: TaskAuthContext) -> BulkParseContext:
        """Lock the caller's import task and resolve what its sessions share.

        An import task only needs a stale attempt fenced, so the lock is
        shared with the concurrent requests of one import.

        Args:
            actor: Caller context.

        Raises:
            TaskNotFound: No task has the principal's task id.
            TaskAccessDenied: The principal's task is not an import task.
            TaskNotRunning: The principal's task is not running.
            TaskAttemptMismatch: The principal's token is fenced by an attempt
                the task has moved past.
            ImportNotFound: The task names an unknown import.
            AgentVersionNotFound: No agent version has the import's version id.
            AgentVersionAgentMismatch: The import's version belongs to another
                agent.

        Returns:
            Shared values.
        """
        principal = actor.principal
        task = await self._tasks.get(principal.task_id, shared=True)
        if not isinstance(task, ImportTask):
            raise TaskAccessDenied(principal.task_id)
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

    async def _ingest_direct(
        self, parsed: list[ParsedSession], context: BulkParseContext
    ) -> list[SessionIngestResult] | None:
        """Create sessions from prebuilt rows under a savepoint.

        Args:
            parsed: Rows of the sessions.
            context: Values the sessions share.

        Returns:
            Results in session order, None when the bulk load failed and
            rolled back.
        """
        try:
            async with self._transaction_scope.savepoint():
                return await self.create_sessions(parsed, context)
        except _BATCH_LEVEL_ERRORS:
            raise
        except Exception as exc:
            if _is_retryable_db_error(exc):
                raise
            logger.warning(
                "Bulk row load failed, using the validating path", exc_info=True
            )
            return None

    async def _ingest_validated(
        self,
        lines: Sequence[bytes],
        decode: Callable[[bytes], SessionIngest],
        actor: TaskAuthContext,
    ) -> list[SessionIngestResult]:
        """Create sessions through the validating ingestion service.

        Args:
            lines: Lines of a normalized blob.
            decode: Validating decoder of one line.
            actor: Caller context.

        Returns:
            Results in line order.
        """
        decoded = await asyncio.to_thread(_decode_lines, lines, decode)
        results: list[SessionIngestResult | None] = [None] * len(decoded)
        batch: list[SessionIngest] = []
        batch_positions: list[int] = []
        batch_nodes = 0
        for position, entry in enumerate(decoded):
            if isinstance(entry, SessionIngestResult):
                results[position] = entry
                continue
            batch.append(entry)
            batch_positions.append(position)
            batch_nodes += len(entry.nodes)
            if batch_nodes >= SLOW_BATCH_MAX_NODES:
                await self._flush_batch(batch, batch_positions, results, actor)
                batch, batch_positions, batch_nodes = [], [], 0
        await self._flush_batch(batch, batch_positions, results, actor)
        return [result for result in results if result is not None]

    async def _flush_batch(
        self,
        batch: list[SessionIngest],
        positions: list[int],
        results: list[SessionIngestResult | None],
        actor: TaskAuthContext,
    ) -> None:
        """Ingest a batch of sessions and place the results by position.

        Args:
            batch: Sessions with their complete initial nodes.
            positions: Position of each session in the results.
            results: Results per line, updated in place.
            actor: Caller context.
        """
        if not batch:
            return
        batch_results = await self._ingestion.ingest_sessions(batch, actor=actor)
        for position, result in zip(positions, batch_results, strict=True):
            results[position] = result

    async def create_sessions(
        self, parsed: list[ParsedSession], context: BulkParseContext
    ) -> list[SessionIngestResult]:
        """Create sessions and their initial nodes from prebuilt rows.

        Acquires the agent counter lock first so deduplication, session-number
        assignment, and payload offload follow one lock order (`agent` then
        `blob`) with all other session writers, duplicates leave no
        session-number gaps or orphan blobs, and sessions copy straight into
        the table without a staging table.

        Args:
            parsed: Rows of the sessions to create.
            context: Values the sessions share.

        Returns:
            Results in session order.
        """
        # Acquire the agent counter row lock first so duplicate checks,
        # session-number assignment, and payload offload share one lock order
        # (agent -> blob) across all concurrent writers.
        current_number = await self._repository.allocate_session_numbers(
            context.agent_id, 0
        )
        source_pairs = [
            (imported_from, external_id)
            for item in parsed
            if (imported_from := item.session[SESSION_IMPORTED_FROM_INDEX]) is not None
            and (external_id := item.session[SESSION_EXTERNAL_ID_INDEX]) is not None
        ]
        existing = await self._repository.find_existing_source_ids(
            context.agent_id, source_pairs
        )
        seen: set[tuple[str, str]] = set()
        created: list[ParsedSession] = []
        created_ids: set[uuid.UUID] = set()
        for item in parsed:
            imported_from = item.session[SESSION_IMPORTED_FROM_INDEX]
            external_id = item.session[SESSION_EXTERNAL_ID_INDEX]
            if imported_from is not None and external_id is not None:
                pair = (imported_from, external_id)
                if pair in existing or pair in seen:
                    continue
                seen.add(pair)
            created.append(item)
            created_ids.add(item.session[SESSION_ID_INDEX])

        if created:
            last = await self._repository.allocate_session_numbers(
                context.agent_id, len(created)
            )
            first = last - len(created) + 1
            for index, item in enumerate(created):
                item.session[SESSION_NUMBER_INDEX] = first + index
            # Offload both session and node payloads for created sessions in
            # one round trip after acquiring the agent lock, avoiding both
            # agent/blob AB/BA deadlocks and orphan blobs for skipped duplicates.
            offloads: list[tuple[list[Any], int, PreparedOffload]] = [
                (item.session, index, offload)
                for item in created
                for index, offload in item.session_offloads
            ]
            offloads.extend(
                offload for item in created for offload in item.node_offloads
            )
            await self._offload(offloads, context.owner_id)
            await self._repository.copy_rows(
                SESSION_COLUMNS,
                [item.session for item in created],
                assume_unique=True,
            )
            await self._nodes.insert_rows(
                NODE_COLUMNS, [row for item in created for row in item.nodes]
            )
            self._track_created(created)
        _ = current_number
        return [
            SessionIngestResult(session_id=item.session[SESSION_ID_INDEX])
            if item.session[SESSION_ID_INDEX] in created_ids
            else SessionIngestResult(duplicate=True)
            for item in parsed
        ]

    async def _offload(
        self,
        offloads: list[tuple[list[Any], int, PreparedOffload]],
        owner_id: uuid.UUID,
    ) -> None:
        """Offload prepared JSON payloads and set the blob ref next to each.

        Args:
            offloads: Row, text column index, and prepared ``(bytes, sha256)``.
            owner_id: Owner stamped on newly created blob registry rows.
        """
        blob_ids = await self._payload_store.offload_prepared_json(
            [prepared for _, _, prepared in offloads], owner_id
        )
        for (row, index, _), blob_id in zip(offloads, blob_ids, strict=True):
            row[index + 1] = blob_id

    def _track_created(self, created: list[ParsedSession]) -> None:
        """Track the sessions created in a terminal status.

        Args:
            created: Rows of the created sessions.
        """
        if self._analytics is None:
            return
        for item in created:
            session = item.session
            if session[SESSION_STATUS_INDEX] == SessionStatus.IN_PROGRESS.value:
                continue
            # The event reports the counts the session had when it was
            # created, before the node rollups.
            self._analytics.track(
                session[SESSION_OWNER_ID_INDEX],
                AnalyticsEvent.SESSION_COMPLETED,
                analytics_events.build_session_completed_fields(
                    origin=session[SESSION_ORIGIN_INDEX],
                    status=session[SESSION_STATUS_INDEX],
                    llm_call_count=0,
                    tool_call_count=0,
                    started_at=session[SESSION_STARTED_AT_INDEX],
                    ended_at=session[SESSION_ENDED_AT_INDEX],
                    framework=session[SESSION_FRAMEWORK_INDEX],
                    adapter_version=session[SESSION_ADAPTER_VERSION_INDEX],
                ),
            )


def _decode_and_parse(
    data: bytes, gzipped: bool, context: BulkParseContext
) -> tuple[list[bytes], list[ParsedSession | None]]:
    """Decompress lines and parse direct-path rows in one thread hop."""
    lines = decode_bulk_lines(data, gzipped=gzipped)
    return lines, _parse_lines(lines, context)


def _parse_lines(
    lines: Sequence[bytes], context: BulkParseContext
) -> list[ParsedSession | None]:
    """Build the rows of lines, None for a line the direct path does not handle.

    Args:
        lines: Lines of a normalized bulk payload.
        context: Shared load values.

    Returns:
        Rows per line.
    """
    return [parse_session_line(line, context) for line in lines]


def _decode_lines(
    lines: Sequence[bytes], decode: Callable[[bytes], SessionIngest]
) -> list[SessionIngest | SessionIngestResult]:
    """Decode lines, a line that fails to decode becomes a failed result.

    Args:
        lines: Lines of a normalized bulk payload.
        decode: Validating decoder of one line.

    Returns:
        Command or failed result per line.
    """
    decoded: list[SessionIngest | SessionIngestResult] = []
    for line in lines:
        try:
            decoded.append(decode(line))
        except ValueError as exc:
            decoded.append(SessionIngestResult(error=str(exc)))
    return decoded
