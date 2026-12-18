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
"""Session repository interface."""

import uuid
from collections.abc import Collection, Sequence
from typing import Any, Protocol

from kitaru.server.application.models.session import SessionFilter
from kitaru.server.domain.session import Session, SessionRollups, SessionUsage


class SessionRepository(Protocol):
    """Session persistence operations."""

    async def allocate_session_number(self, agent_id: uuid.UUID) -> int:
        """Bump the agent's session counter and return the new value.

        The bump runs in the current transaction, so the agent row lock is
        held until it commits and a rolled back create leaves no gap.

        Args:
            agent_id: Id of the agent to bump.

        Raises:
            AgentNotFound: No agent has this id.

        Returns:
            New session number.
        """
        ...

    async def create(self, session: Session) -> Session:
        """Persist a new session.

        Args:
            session: Session to store.

        Raises:
            DuplicateSessionExternalId: The imported_from and external id pair is
                already registered.
            AgentNotFound: No agent has the session's agent id.
            AgentVersionNotFound: No agent version has the session's agent
                version id.

        Returns:
            Stored session with timestamps set, without payloads.
        """
        ...

    async def get(
        self, session_id: uuid.UUID, include_payloads: bool, exclusive: bool = False
    ) -> Session:
        """Load a session by id.

        Args:
            session_id: Id of the session.
            include_payloads: Whether to read the inputs and outputs
                columns.
            exclusive: Whether to lock the row for the duration of the
                transaction.

        Raises:
            SessionNotFound: No session has this id.

        Returns:
            Stored session.
        """
        ...

    async def get_by_task_id(
        self, task_id: uuid.UUID, include_payloads: bool, exclusive: bool = False
    ) -> Session | None:
        """Load the session a task produced, if any.

        Args:
            task_id: Id of the producing task.
            include_payloads: Whether to read the inputs and outputs
                columns.
            exclusive: Lock the row for update.

        Returns:
            Stored session, or ``None`` when no session links the task.
        """
        ...

    async def query(
        self, session_filter: SessionFilter, include_payloads: bool
    ) -> tuple[list[Session], str | None]:
        """Query sessions matching a filter.

        ``has_evaluation`` filters on whether the session has at least one
        stored evaluation.

        Args:
            session_filter: Filter and pagination parameters.
            include_payloads: Whether to read the inputs and outputs
                columns.

        Returns:
            Page of matching sessions and the next cursor.
        """
        ...

    async def get_many(
        self, session_ids: Sequence[uuid.UUID], include_payloads: bool
    ) -> dict[uuid.UUID, Session]:
        """Bulk-load sessions by id, keyed by id, missing ids omitted.

        Args:
            session_ids: Ids of the sessions to load.
            include_payloads: Whether to read the inputs and outputs
                columns.

        Returns:
            Stored sessions keyed by id.
        """
        ...

    async def create_group(
        self, job_id: uuid.UUID, session_ids: Sequence[uuid.UUID]
    ) -> uuid.UUID:
        """Store a fixed group of sessions for the tasks of a job to read.

        The group is deleted with its job, and a session deleted later
        leaves the group.

        Args:
            job_id: Id of the job the group belongs to.
            session_ids: Ids of the member sessions.

        Raises:
            SessionNotFound: No session has one of the member session ids.

        Returns:
            Id of the stored group.
        """
        ...

    async def is_in_group(
        self, session_id: uuid.UUID, group_ids: Collection[uuid.UUID]
    ) -> bool:
        """Whether a session belongs to any of the given session groups.

        Args:
            session_id: Id of the session.
            group_ids: Ids of the session groups.

        Returns:
            Whether the session is a member of at least one group.
        """
        ...

    async def update(self, session: Session) -> Session:
        """Persist changes to an existing session.

        The inputs are not written by ordinary updates; the guarded
        ``finalize_replay_inputs`` operation is the sole exception. Outputs
        are written only when changed.

        Args:
            session: Session with modified fields.

        Raises:
            SessionNotFound: No session has this id.
            DuplicateSessionExternalId: The imported_from and external id pair is
                already registered.

        Returns:
            Stored session with the updated timestamp renewed, without
            payloads.
        """
        ...

    async def finalize_replay_inputs(self, session: Session) -> Session:
        """Persist guarded replay inputs and terminal session fields together.

        Args:
            session: Finalized pending Mastra session.

        Returns:
            Stored session without payloads.
        """
        ...

    async def delete(self, session_id: uuid.UUID) -> None:
        """Delete a session by id.

        Deleting a session cascades its nodes.

        Args:
            session_id: Id of the session.

        Raises:
            SessionNotFound: No session has this id.
            SessionInUse: The session is referenced by a cohort version,
                investigation, or replay and cannot be deleted.
        """
        ...

    async def apply_rollups(
        self, session_id: uuid.UUID, deltas: SessionRollups, usage: SessionUsage
    ) -> Session:
        """Set measured session totals and apply call-count deltas.

        The update is one atomic statement. Usage contains absolute totals;
        call-count deltas make identical retries idempotent.

        Args:
            session_id: Id of the session.
            deltas: Rollup deltas to add.
            usage: Measured totals, with incomplete fields left unknown.

        Raises:
            SessionNotFound: No session has this id.

        Returns:
            Updated session without payloads.
        """
        ...

    async def allocate_session_numbers(self, agent_id: uuid.UUID, count: int) -> int:
        """Bump the agent's session counter by a count and return the new value.

        The bump runs in the current transaction, so the agent row lock is
        held until it commits and a rolled back create leaves no gap.

        Args:
            agent_id: Id of the agent to bump.
            count: Number of session numbers to reserve.

        Raises:
            AgentNotFound: No agent has this id.

        Returns:
            Last reserved session number.
        """
        ...

    async def create_many(self, sessions: list[Session]) -> set[uuid.UUID]:
        """Persist new sessions in one statement, skipping duplicates.

        Args:
            sessions: Sessions to store.

        Raises:
            AgentNotFound: No agent has a session's agent id.
            AgentVersionNotFound: No agent version has a session's agent
                version id.

        Returns:
            Ids of the stored sessions, a session whose imported_from and
            external id pair is already registered is left out.
        """
        ...

    async def find_existing_source_ids(
        self, agent_id: uuid.UUID, pairs: Sequence[tuple[str, str]]
    ) -> set[tuple[str, str]]:
        """Return the ``(imported_from, external_id)`` pairs already stored.

        Args:
            agent_id: Agent whose sessions are checked.
            pairs: Non-null ``(imported_from, external_id)`` pairs to look up.

        Returns:
            Subset of ``pairs`` already present for ``agent_id``.
        """
        ...

    async def copy_rows(
        self,
        columns: Sequence[str],
        rows: Sequence[Sequence[Any]],
        *,
        assume_unique: bool = False,
    ) -> set[uuid.UUID]:
        """Persist new sessions from column values in bulk, skipping duplicates.

        Args:
            columns: Column names, covering every column of the table.
            rows: Column values per session, in column order, JSON columns as
                serialized text.
            assume_unique: Whether the caller already filtered out duplicate
                source identities under the agent counter lock.

        Returns:
            Ids of the stored sessions, a session whose imported_from and
            external id pair is already registered is left out.
        """
        ...

    async def apply_rollups_many(
        self, entries: list[tuple[uuid.UUID, SessionRollups, SessionUsage]]
    ) -> None:
        """Set measured totals and apply call-count deltas for many sessions.

        Args:
            entries: Session id, rollup deltas, and measured totals per session.
        """
        ...
