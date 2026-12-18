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
"""SQL session node repository."""

import json
import uuid
from collections.abc import Sequence
from datetime import UTC, datetime
from typing import Any

import asyncpg
from sqlalchemy import ColumnElement, Select, case, func, select
from sqlalchemy.dialects.postgresql import JSONB
from sqlalchemy.exc import DBAPIError
from sqlalchemy.orm import defer

from kitaru.api_models.v1.session import SessionOrigin, TokenUsage
from kitaru.api_models.v1.session_node import NodeStatus, NodeType
from kitaru.server.adapters.db.filtering import compile_filter_expression
from kitaru.server.adapters.db.orm.cohort_version_session import (
    CohortVersionSessionORM,
)
from kitaru.server.adapters.db.orm.session import SessionORM
from kitaru.server.adapters.db.orm.session_node import (
    SESSION_NODE_SESSION_ID_FOREIGN_KEY,
    SessionNodeORM,
)
from kitaru.server.adapters.db.pagination import StartOrder, paginate
from kitaru.server.adapters.db.repositories.base import BaseSQLRepository
from kitaru.server.application.models.session_node import SessionNodeFilter
from kitaru.server.domain.session import SessionNotFound, SessionUsage
from kitaru.server.domain.session_node import SessionNode

RECORDED_HISTORY_ORIGINS = [SessionOrigin.RECORDED.value, SessionOrigin.IMPORTED.value]
FINISHED_NODE_STATUSES = [NodeStatus.COMPLETED.value, NodeStatus.FAILED.value]

PAYLOAD_COLUMNS = (
    SessionNodeORM.inputs,
    SessionNodeORM.outputs,
    SessionNodeORM.attributes,
)

# Tool lookups read result and fidelity attributes, but never arguments.
TOOL_LOOKUP_DEFERRED_COLUMNS = (SessionNodeORM.inputs,)
# Candidate scans for ignore_args rehash inputs and load the winner's result later.
TOOL_LOOKUP_CANDIDATE_DEFERRED_COLUMNS = (
    SessionNodeORM.outputs,
    SessionNodeORM.attributes,
)


class SQLSessionNodeRepository(BaseSQLRepository[SessionNodeORM]):
    """Session node repository backed by the application database."""

    orm_class = SessionNodeORM

    @staticmethod
    def _usage_columns() -> list[ColumnElement[Any]]:
        """Build the aggregate usage columns, incomplete measurements unknown.

        Returns:
            Labeled cost and per-field token aggregates.
        """
        unpriced_llm_calls = func.count().filter(
            SessionNodeORM.node_type == NodeType.LLM_CALL.value,
            SessionNodeORM.cost.is_(None),
        )
        return [
            case(
                (unpriced_llm_calls > 0, None), else_=func.sum(SessionNodeORM.cost)
            ).label("cost"),
            *(
                case(
                    (
                        func.count().filter(
                            SessionNodeORM.node_type == NodeType.LLM_CALL.value,
                            column.is_(None),
                        )
                        > 0,
                        None,
                    ),
                    else_=func.sum(column),
                ).label(column.key)
                for column in (
                    SessionNodeORM.input_tokens,
                    SessionNodeORM.output_tokens,
                    SessionNodeORM.cached_input_tokens,
                    SessionNodeORM.cache_write_input_tokens,
                    SessionNodeORM.reasoning_tokens,
                )
            ),
        ]

    @staticmethod
    def _to_usage(row: Any) -> SessionUsage:
        """Build session usage from an aggregate usage row.

        Args:
            row: Row carrying the aggregate usage columns.

        Returns:
            Session usage.
        """
        return SessionUsage(
            cost=row.cost,
            tokens=TokenUsage(
                input_tokens=row.input_tokens,
                output_tokens=row.output_tokens,
                cached_input_tokens=row.cached_input_tokens,
                cache_write_input_tokens=row.cache_write_input_tokens,
                reasoning_tokens=row.reasoning_tokens,
            ),
        )

    async def get_usage(self, session_id: uuid.UUID) -> SessionUsage:
        """Sum recorded usage, preserving incomplete LLM measurements.

        Args:
            session_id: Id of the owning session.

        Returns:
            Cost and per-field token totals, with incomplete measurements unknown.
        """
        statement = select(*self._usage_columns()).where(
            SessionNodeORM.session_id == session_id
        )
        row = (await self._session.execute(statement)).one()
        return self._to_usage(row)

    async def get_usage_many(
        self, session_ids: Sequence[uuid.UUID]
    ) -> dict[uuid.UUID, SessionUsage]:
        """Sum recorded usage of many sessions in one query.

        Args:
            session_ids: Ids of the owning sessions.

        Returns:
            Usage keyed by session id, a session without nodes is omitted.
        """
        if not session_ids:
            return {}
        statement = (
            select(SessionNodeORM.session_id, *self._usage_columns())
            .where(SessionNodeORM.session_id.in_(session_ids))
            .group_by(SessionNodeORM.session_id)
        )
        rows = (await self._session.execute(statement)).all()
        return {row.session_id: self._to_usage(row) for row in rows}

    async def insert_many(self, nodes: list[SessionNode]) -> None:
        """Insert nodes of new sessions in bulk.

        Args:
            nodes: Fully resolved nodes, none of them stored yet.

        Raises:
            SessionNotFound: No session has a node's session id.
        """
        if not nodes:
            return
        table_columns = SessionNodeORM.__table__.columns
        columns = [column.name for column in table_columns]
        json_columns = {
            column.name for column in table_columns if isinstance(column.type, JSONB)
        }
        now = datetime.now(UTC)
        records = []
        for node in nodes:
            values = SessionNodeORM.get_column_values(node)
            values.update(id=node.id, created=now, updated=now)
            records.append(
                tuple(
                    json.dumps(values[name])
                    if name in json_columns and values[name] is not None
                    else values[name]
                    for name in columns
                )
            )
        try:
            await self._copy_records(columns, records)
        except DBAPIError as exc:
            orig = exc.orig
            if isinstance(orig, asyncpg.exceptions.ForeignKeyViolationError):
                # The driver generates this attribute dynamically, invisible to ty.
                name = orig.constraint_name  # ty: ignore[missing-attribute]
                if name == SESSION_NODE_SESSION_ID_FOREIGN_KEY:
                    raise SessionNotFound(nodes[0].session_id) from exc
            raise

    async def insert_rows(
        self, columns: Sequence[str], rows: Sequence[Sequence[Any]]
    ) -> None:
        """Insert nodes of new sessions from column values in bulk.

        Args:
            columns: Column names, covering every column of the table.
            rows: Column values per node, in column order, JSON columns as
                serialized text.
        """
        if not rows:
            return
        await self._copy_records(columns, rows)

    async def _copy_records(
        self, columns: Sequence[str], records: Sequence[Sequence[Any]]
    ) -> None:
        """Copy records into the table over the driver connection.

        Args:
            columns: Column names the records carry values for.
            records: Column values per record.
        """
        connection = await self._session.connection()
        raw_connection = await connection.get_raw_connection()
        driver_connection = raw_connection.driver_connection
        if not isinstance(driver_connection, asyncpg.Connection):
            raise TypeError("Session node COPY requires an asyncpg connection")
        # Open a savepoint because a failed COPY aborts the enclosing
        # transaction otherwise.
        try:
            async with self._session.begin_nested():
                await driver_connection.copy_records_to_table(
                    SessionNodeORM.__tablename__, records=records, columns=list(columns)
                )
        except asyncpg.exceptions.PostgresError as exc:
            raise DBAPIError(
                f'COPY "{SessionNodeORM.__tablename__}"', None, exc
            ) from exc

    async def get_by_external_ids(
        self,
        session_id: uuid.UUID,
        external_ids: Sequence[str],
        include_payloads: bool,
    ) -> dict[str, SessionNode]:
        """Bulk-load the stored nodes of a session under the given external ids.

        Args:
            session_id: Id of the owning session.
            external_ids: External ids to load.
            include_payloads: Whether to read inputs, outputs, and attributes.

        Returns:
            Stored nodes keyed by external id, missing ids omitted.
        """
        if not external_ids:
            return {}
        deferred = () if include_payloads else PAYLOAD_COLUMNS
        statement = select(SessionNodeORM).where(
            SessionNodeORM.session_id == session_id,
            SessionNodeORM.external_id.in_(external_ids),
        )
        statement = statement.options(*(defer(column) for column in deferred))
        rows = (await self._session.scalars(statement)).all()
        exclude = {column.key for column in deferred}
        return {row.external_id: row.to_domain(exclude=exclude) for row in rows}

    async def upsert_batch(
        self, session_id: uuid.UUID, nodes: list[SessionNode]
    ) -> list[SessionNode]:
        """Insert or replace nodes upserted on (session, external id).

        The rows already stored under a batch's ids are found through one
        bulk id lookup, so an insert or a whole-row replace never issues a
        per-row get.

        Args:
            session_id: Id of the owning session.
            nodes: Fully resolved nodes to store, in batch order.

        Raises:
            SessionNotFound: No session has this id.

        Returns:
            Stored nodes in batch order, without payloads.
        """
        if not nodes:
            return []
        # Defer the payload columns because apply_domain replaces them below
        # without ever reading them, so the deferred load never fires.
        existing_by_id = await self._load_by_ids(
            [node.id for node in nodes], deferred_columns=PAYLOAD_COLUMNS
        )
        stored_rows: list[SessionNodeORM] = []
        for node in nodes:
            row = existing_by_id.get(node.id)
            if row is None:
                row = SessionNodeORM.from_domain(node)
                self._session.add(row)
            else:
                row.apply_domain(node)
            stored_rows.append(row)
        await self._flush(
            {SESSION_NODE_SESSION_ID_FOREIGN_KEY: lambda: SessionNotFound(session_id)}
        )
        exclude = {column.key for column in PAYLOAD_COLUMNS}
        return [row.to_domain(exclude=exclude) for row in stored_rows]

    async def query(
        self, session_node_filter: SessionNodeFilter
    ) -> tuple[list[SessionNode], str | None]:
        """Query the nodes of a session, ordered by position ascending.

        Args:
            session_node_filter: Filter and pagination parameters.

        Returns:
            Page of matching nodes and the next cursor.
        """
        deferred = () if session_node_filter.include_payloads else PAYLOAD_COLUMNS
        statement = select(SessionNodeORM).where(
            SessionNodeORM.session_id == session_node_filter.session_id
        )
        if session_node_filter.expression is not None:
            statement = statement.where(
                compile_filter_expression(
                    session_node_filter.expression,
                    {"node_type": SessionNodeORM.node_type},
                )
            )
        statement = statement.options(*(defer(column) for column in deferred))
        rows, next_cursor = await paginate(
            self._session,
            statement,
            session_node_filter,
            StartOrder(SessionNodeORM.started_at, SessionNodeORM.id),
        )
        exclude = {column.key for column in deferred}
        return [row.to_domain(exclude=exclude) for row in rows], next_cursor

    async def list_all(
        self, session_id: uuid.UUID, include_payloads: bool
    ) -> list[SessionNode]:
        """Read every node of a session, ordered by position ascending.

        Args:
            session_id: Id of the owning session.
            include_payloads: Whether to read inputs, outputs, and attributes.

        Returns:
            Every node of the session.
        """
        deferred = () if include_payloads else PAYLOAD_COLUMNS
        statement = (
            select(SessionNodeORM)
            .where(SessionNodeORM.session_id == session_id)
            .order_by(
                SessionNodeORM.started_at.asc().nulls_last(), SessionNodeORM.id.asc()
            )
            .options(*(defer(column) for column in deferred))
        )
        rows = (await self._session.scalars(statement)).all()
        exclude = {column.key for column in deferred}
        return [row.to_domain(exclude=exclude) for row in rows]

    async def exists_in_session(
        self, session_id: uuid.UUID, node_id: uuid.UUID
    ) -> bool:
        """Report whether a node belongs to a session.

        Args:
            session_id: Id of the owning session.
            node_id: Id of the node.

        Returns:
            Whether the node belongs to the session.
        """
        statement = select(
            select(SessionNodeORM.id)
            .where(
                SessionNodeORM.id == node_id,
                SessionNodeORM.session_id == session_id,
            )
            .exists()
        )
        return bool(await self._session.scalar(statement))

    async def _latest_match(
        self, statement: Select[SessionNodeORM]
    ) -> SessionNode | None:
        """Run a cache-key search statement and return its newest match.

        Args:
            statement: Filtered select, ordering and limit not yet applied.

        Returns:
            Last matching node in position order, or ``None`` on a miss.
        """
        # Reverse of the ascending position order, where a node without a
        # start time sorts last, so the nulls lead the descending scan.
        statement = (
            statement.options(
                *(defer(column) for column in TOOL_LOOKUP_DEFERRED_COLUMNS)
            )
            .order_by(
                SessionNodeORM.started_at.desc().nulls_first(),
                SessionNodeORM.id.desc(),
            )
            .limit(1)
        )
        row = (await self._session.scalars(statement)).one_or_none()
        exclude = {column.key for column in TOOL_LOOKUP_DEFERRED_COLUMNS}
        return row.to_domain(exclude=exclude) if row is not None else None

    async def find_latest_by_cache_key_in_session(
        self, session_id: uuid.UUID, cache_key: str
    ) -> SessionNode | None:
        """Find the newest completed node with a cache key within one session.

        Args:
            session_id: Id of the session to search.
            cache_key: Tool call cache key to match.

        Returns:
            Last matching node in position order, or ``None`` on a miss.
        """
        return await self._latest_match(
            select(SessionNodeORM).where(
                SessionNodeORM.session_id == session_id,
                SessionNodeORM.cache_key == cache_key,
                SessionNodeORM.status == NodeStatus.COMPLETED.value,
            )
        )

    async def find_nth_by_cache_key_in_session(
        self, session_id: uuid.UUID, cache_key: str, occurrence: int
    ) -> SessionNode | None:
        """Find the nth finished node of a session with a cache key, in position order.

        Only completed and failed tool calls are candidates, so the
        occurrence offset counts finished calls only.

        Args:
            session_id: Id of the session to search.
            cache_key: Tool call cache key to match.
            occurrence: Zero-based match position in position order.

        Returns:
            Matching node at the position, or ``None`` on a miss.
        """
        statement = (
            select(SessionNodeORM)
            .where(
                SessionNodeORM.session_id == session_id,
                SessionNodeORM.cache_key == cache_key,
                SessionNodeORM.status.in_(FINISHED_NODE_STATUSES),
            )
            .options(*(defer(column) for column in TOOL_LOOKUP_DEFERRED_COLUMNS))
            .order_by(
                SessionNodeORM.started_at.asc().nulls_last(), SessionNodeORM.id.asc()
            )
            .offset(occurrence)
            .limit(1)
        )
        row = (await self._session.scalars(statement)).one_or_none()
        exclude = {column.key for column in TOOL_LOOKUP_DEFERRED_COLUMNS}
        return row.to_domain(exclude=exclude) if row is not None else None

    async def list_finished_tool_calls_in_session(
        self,
        session_id: uuid.UUID,
        tool_name: str,
        *,
        offset: int = 0,
        limit: int = 100,
        completed_only: bool = False,
        newest_first: bool = False,
    ) -> list[SessionNode]:
        """Read a page of finished calls of one tool for input rehashing.

        Only completed (and failed, unless ``completed_only`` is set) calls
        with a cache key are returned. ``outputs`` and ``attributes`` payloads
        are deferred so candidate scanning reads inputs only.

        Args:
            session_id: Id of the session to search.
            tool_name: Tool whose calls to list.
            offset: Zero-based row offset within the ordered candidates.
            limit: Maximum number of candidate rows to return.
            completed_only: Whether to restrict results to completed calls.
            newest_first: Whether to order newest-first instead of position order.

        Returns:
            Candidate nodes with ``inputs`` populated and ``outputs`` /
            ``attributes`` omitted.
        """
        status_filter = (
            SessionNodeORM.status == NodeStatus.COMPLETED.value
            if completed_only
            else SessionNodeORM.status.in_(FINISHED_NODE_STATUSES)
        )
        ordering = (
            (
                SessionNodeORM.started_at.desc().nulls_first(),
                SessionNodeORM.id.desc(),
            )
            if newest_first
            else (
                SessionNodeORM.started_at.asc().nulls_last(),
                SessionNodeORM.id.asc(),
            )
        )
        statement = (
            select(SessionNodeORM)
            .where(
                SessionNodeORM.session_id == session_id,
                SessionNodeORM.tool_name == tool_name,
                SessionNodeORM.cache_key.is_not(None),
                status_filter,
            )
            .options(
                *(defer(column) for column in TOOL_LOOKUP_CANDIDATE_DEFERRED_COLUMNS)
            )
            .order_by(*ordering)
            .offset(offset)
            .limit(limit)
        )
        rows = (await self._session.scalars(statement)).all()
        exclude = {column.key for column in TOOL_LOOKUP_CANDIDATE_DEFERRED_COLUMNS}
        return [row.to_domain(exclude=exclude) for row in rows]

    async def get_tool_lookup_node(
        self, session_id: uuid.UUID, node_id: uuid.UUID
    ) -> SessionNode | None:
        """Load one matched tool-call node with its lookup payloads.

        Args:
            session_id: Id of the owning session.
            node_id: Id of the matched node.

        Returns:
            Matched node, or ``None`` if absent.
        """
        statement = (
            select(SessionNodeORM)
            .where(
                SessionNodeORM.session_id == session_id,
                SessionNodeORM.id == node_id,
            )
            .options(*(defer(column) for column in TOOL_LOOKUP_DEFERRED_COLUMNS))
        )
        row = (await self._session.scalars(statement)).one_or_none()
        exclude = {column.key for column in TOOL_LOOKUP_DEFERRED_COLUMNS}
        return row.to_domain(exclude=exclude) if row is not None else None

    async def find_latest_by_cache_key_in_agent(
        self, agent_id: uuid.UUID, cache_key: str
    ) -> SessionNode | None:
        """Find the newest completed node with a cache key in an agent's history.

        Only sessions with a recorded or imported origin are searched, so a
        replay's own result session is never a match.

        Args:
            agent_id: Id of the agent to search.
            cache_key: Tool call cache key to match.

        Returns:
            Last matching node in position order, or ``None`` on a miss.
        """
        return await self._latest_match(
            select(SessionNodeORM)
            .join(SessionORM, SessionORM.id == SessionNodeORM.session_id)
            .where(
                SessionORM.agent_id == agent_id,
                SessionORM.origin.in_(RECORDED_HISTORY_ORIGINS),
                SessionNodeORM.cache_key == cache_key,
                SessionNodeORM.status == NodeStatus.COMPLETED.value,
            )
        )

    async def find_latest_by_cache_key_in_cohort_version(
        self, cohort_version_id: uuid.UUID, cache_key: str
    ) -> SessionNode | None:
        """Find the newest completed node with a cache key in a cohort version.

        Args:
            cohort_version_id: Id of the cohort version to search.
            cache_key: Tool call cache key to match.

        Returns:
            Last matching node in position order, or ``None`` on a miss.
        """
        return await self._latest_match(
            select(SessionNodeORM)
            .join(
                CohortVersionSessionORM,
                CohortVersionSessionORM.session_id == SessionNodeORM.session_id,
            )
            .where(
                CohortVersionSessionORM.cohort_version_id == cohort_version_id,
                SessionNodeORM.cache_key == cache_key,
                SessionNodeORM.status == NodeStatus.COMPLETED.value,
            )
        )
