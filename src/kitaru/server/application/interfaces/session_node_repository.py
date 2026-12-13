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
"""Session node repository interface."""

import uuid
from collections.abc import Sequence
from typing import Any, Protocol

from kitaru.server.application.models.session_node import SessionNodeFilter
from kitaru.server.domain.session import SessionUsage
from kitaru.server.domain.session_node import SessionNode


class SessionNodeRepository(Protocol):
    """Session node persistence operations."""

    async def get_usage(self, session_id: uuid.UUID) -> SessionUsage:
        """Sum recorded usage, preserving incomplete LLM measurements.

        Args:
            session_id: Id of the owning session.

        Returns:
            Cost and per-field token totals. A total is unknown when any LLM
            call lacks that measurement or no node reports it. Missing tool
            and span measurements do not make LLM totals incomplete.
        """
        ...

    async def get_usage_many(
        self, session_ids: Sequence[uuid.UUID]
    ) -> dict[uuid.UUID, SessionUsage]:
        """Sum recorded usage of many sessions in one query.

        Args:
            session_ids: Ids of the owning sessions.

        Returns:
            Usage keyed by session id, a session without nodes is omitted.
        """
        ...

    async def insert_many(self, nodes: list[SessionNode]) -> None:
        """Insert nodes of new sessions in bulk.

        Args:
            nodes: Fully resolved nodes, none of them stored yet.

        Raises:
            SessionNotFound: No session has a node's session id.
        """
        ...

    async def insert_rows(
        self, columns: Sequence[str], rows: Sequence[Sequence[Any]]
    ) -> None:
        """Insert nodes of new sessions from column values in bulk.

        Args:
            columns: Column names, covering every column of the table.
            rows: Column values per node, in column order.
        """
        ...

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
            include_payloads: Whether to read the inputs, outputs, and
                attributes.

        Returns:
            Stored nodes keyed by external id, missing ids omitted.
        """
        ...

    async def upsert_batch(
        self, session_id: uuid.UUID, nodes: list[SessionNode]
    ) -> list[SessionNode]:
        """Insert or replace nodes upserted on (session, external id).

        Each node's id is inserted as given for a new external id and
        preserved as given for a replaced one, both resolved by the caller.

        Args:
            session_id: Id of the owning session.
            nodes: Fully resolved nodes to store, in batch order.

        Raises:
            SessionNotFound: No session has this id.

        Returns:
            Stored nodes in batch order, without payloads.
        """
        ...

    async def query(
        self, session_node_filter: SessionNodeFilter
    ) -> tuple[list[SessionNode], str | None]:
        """Query the nodes of a session, ordered by position ascending.

        Args:
            session_node_filter: Filter and pagination parameters.

        Returns:
            Page of matching nodes and the next cursor.
        """
        ...

    async def list_all(
        self, session_id: uuid.UUID, include_payloads: bool
    ) -> list[SessionNode]:
        """Read every node of a session, ordered by position ascending.

        Args:
            session_id: Id of the owning session.
            include_payloads: Whether to read the inputs, outputs, and
                attributes.

        Returns:
            Every node of the session.
        """
        ...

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
        ...

    async def find_latest_by_cache_key_in_session(
        self, session_id: uuid.UUID, cache_key: str
    ) -> SessionNode | None:
        """Find the newest completed node with a cache key within one session.

        Only the outputs and attributes payloads of the match are read.

        Args:
            session_id: Id of the session to search.
            cache_key: Tool call cache key to match.

        Returns:
            Last matching node in position order, or ``None`` on a miss.
        """
        ...

    async def find_nth_by_cache_key_in_session(
        self, session_id: uuid.UUID, cache_key: str, occurrence: int
    ) -> SessionNode | None:
        """Find the nth finished node of a session with a cache key, in position order.

        Only completed and failed tool calls are candidates, so the
        occurrence offset counts finished calls only. Only the outputs
        and attributes payloads of the match are read.

        Args:
            session_id: Id of the session to search.
            cache_key: Tool call cache key to match.
            occurrence: Zero-based match position in position order.

        Returns:
            Matching node at the position, or ``None`` on a miss.
        """
        ...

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
        ...

    async def get_tool_lookup_node(
        self, session_id: uuid.UUID, node_id: uuid.UUID
    ) -> SessionNode | None:
        """Load one matched tool-call node with its lookup payloads.

        Only ``outputs`` and ``attributes`` payloads are read; ``inputs`` is
        deferred.

        Args:
            session_id: Id of the owning session.
            node_id: Id of the matched node.

        Returns:
            Matched node, or ``None`` if absent.
        """
        ...

    async def find_latest_by_cache_key_in_agent(
        self, agent_id: uuid.UUID, cache_key: str
    ) -> SessionNode | None:
        """Find the newest completed node with a cache key in an agent's history.

        Only sessions with a recorded or imported origin are searched, so a
        replay's own result session is never a match. Only the outputs
        and attributes payloads of the match are read.

        Args:
            agent_id: Id of the agent to search.
            cache_key: Tool call cache key to match.

        Returns:
            Last matching node in position order, or ``None`` on a miss.
        """
        ...

    async def find_latest_by_cache_key_in_cohort_version(
        self, cohort_version_id: uuid.UUID, cache_key: str
    ) -> SessionNode | None:
        """Find the newest completed node with a cache key in a cohort version.

        Only the outputs and attributes payloads of the match are read.

        Args:
            cohort_version_id: Id of the cohort version to search.
            cache_key: Tool call cache key to match.

        Returns:
            Last matching node in position order, or ``None`` on a miss.
        """
        ...
