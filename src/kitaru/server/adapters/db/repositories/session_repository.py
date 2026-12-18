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
"""SQL session repository."""

import uuid
from collections.abc import Callable, Collection, Mapping, Sequence
from datetime import UTC, datetime
from typing import Any

import asyncpg
from sqlalchemy import (
    ColumnElement,
    bindparam,
    exists,
    inspect,
    select,
    update,
)
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.exc import DBAPIError, IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.orm import defer

from kitaru.api_models.v1.filter import FilterOp
from kitaru.api_models.v1.tag import TagResourceType
from kitaru.server.adapters.db.filtering import (
    FilterBinding,
    build_scope_condition_binding,
    build_tag_condition_binding,
    compile_filter_expression,
)
from kitaru.server.adapters.db.orm.agent import AgentORM
from kitaru.server.adapters.db.orm.cohort_version_session import (
    COHORT_VERSION_SESSION_SESSION_ID_FOREIGN_KEY,
    CohortVersionSessionORM,
)
from kitaru.server.adapters.db.orm.evaluation import EvaluationORM
from kitaru.server.adapters.db.orm.investigation_session import (
    INVESTIGATION_SESSION_SESSION_ID_FOREIGN_KEY,
)
from kitaru.server.adapters.db.orm.orm_utils import split_payload
from kitaru.server.adapters.db.orm.replay import (
    REPLAY_BASELINE_SESSION_ID_FOREIGN_KEY,
    REPLAY_RESULT_SESSION_ID_FOREIGN_KEY,
    ReplayORM,
)
from kitaru.server.adapters.db.orm.session import (
    SESSION_AGENT_ID_FOREIGN_KEY,
    SESSION_AGENT_VERSION_ID_FOREIGN_KEY,
    SESSION_IMPORTED_FROM_EXTERNAL_ID_AGENT_ID_UNIQUE_CONSTRAINT,
    SessionORM,
)
from kitaru.server.adapters.db.orm.session_group import (
    SESSION_GROUP_SESSION_SESSION_ID_FOREIGN_KEY,
    SessionGroupORM,
    SessionGroupSessionORM,
)
from kitaru.server.adapters.db.orm.tag import TagLinkORM, TagORM
from kitaru.server.adapters.db.pagination import (
    IdOrder,
    IntegerOrder,
    PageOrder,
    StartOrder,
    paginate,
)
from kitaru.server.adapters.db.repositories.base import BaseSQLRepository
from kitaru.server.application.models.session import SessionFilter
from kitaru.server.domain.agent import AgentNotFound
from kitaru.server.domain.agent_version import AgentVersionNotFound
from kitaru.server.domain.base import DomainError, NotFoundError
from kitaru.server.domain.session import (
    DuplicateSessionExternalId,
    Session,
    SessionInUse,
    SessionNotFound,
    SessionRollups,
    SessionUsage,
)
from kitaru.server.filtering import FilterCondition

# Matched through the replay's result session, so a run's baseline sessions
# stay out of the result set.
_scopes_to_experiment_run = build_scope_condition_binding(
    local_column=SessionORM.id,
    related_key=ReplayORM.result_session_id,
    scope_column=ReplayORM.experiment_run_id,
)


def _compile_cohort_version_condition(
    condition: FilterCondition,
) -> ColumnElement[bool]:
    """Compile a cohort version condition into an EXISTS predicate.

    Args:
        condition: Validated cohort version condition.

    Returns:
        SQL predicate.
    """
    ids = condition.value if condition.op is FilterOp.IN else (condition.value,)
    membership_exists = (
        select(CohortVersionSessionORM.session_id)
        .where(
            CohortVersionSessionORM.session_id == SessionORM.id,
            CohortVersionSessionORM.cohort_version_id.in_(ids),
        )
        .correlate(SessionORM)
    )
    return membership_exists.exists()


def _compile_has_evaluation_condition(
    condition: FilterCondition,
) -> ColumnElement[bool]:
    """Compile a has-evaluation condition into an EXISTS predicate.

    Args:
        condition: Validated has-evaluation condition.

    Returns:
        SQL predicate.
    """
    expected = condition.value if condition.op is FilterOp.EQ else not condition.value
    evaluation_exists = (
        select(EvaluationORM.id)
        .where(EvaluationORM.session_id == SessionORM.id)
        .correlate(SessionORM)
    )
    return evaluation_exists.exists() if expected else ~evaluation_exists.exists()


PAYLOAD_COLUMNS = (
    SessionORM.inputs,
    SessionORM.outputs,
)

SESSION_FILTER_BINDINGS: Mapping[str, FilterBinding] = {
    "id": SessionORM.id,
    "agent_id": SessionORM.agent_id,
    "agent_version_id": SessionORM.agent_version_id,
    "task_id": SessionORM.task_id,
    "import_id": SessionORM.import_id,
    "origin": SessionORM.origin,
    "status": SessionORM.status,
    "imported_from": SessionORM.imported_from,
    "framework": SessionORM.framework,
    "external_id": SessionORM.external_id,
    "name": SessionORM.name,
    "tag": build_tag_condition_binding(TagResourceType.SESSION, SessionORM.id),
    "cohort_version_id": _compile_cohort_version_condition,
    "session_group_id": build_scope_condition_binding(
        local_column=SessionORM.id,
        related_key=SessionGroupSessionORM.session_id,
        scope_column=SessionGroupSessionORM.session_group_id,
    ),
    "experiment_run_id": _scopes_to_experiment_run,
    "has_evaluation": _compile_has_evaluation_condition,
    "started_at": SessionORM.started_at,
    "ended_at": SessionORM.ended_at,
    "cost": SessionORM.cost,
    "llm_call_count": SessionORM.llm_call_count,
    "tool_call_count": SessionORM.tool_call_count,
    "created": SessionORM.created,
}


def _build_session_page_order(sort: str) -> PageOrder:
    """Build the SQL page order for a validated session sort.

    Args:
        sort: Validated session sort string.

    Returns:
        Keyset page order matching the requested sort field and direction.
    """
    field, _, _ = sort.partition(":")
    if field == "started_at":
        return StartOrder(SessionORM.started_at, SessionORM.id, sort)
    if field == "number":
        return IntegerOrder(SessionORM.number, SessionORM.id, sort)
    return IdOrder(SessionORM.id, sort)


class SQLSessionRepository(BaseSQLRepository[SessionORM]):
    """Session repository backed by the application database."""

    orm_class = SessionORM

    def __init__(self, session: AsyncSession) -> None:
        """Initialize the repository.

        Args:
            session: Database session for all operations.
        """
        super().__init__(session)

    def _not_found(self, entity_id: uuid.UUID) -> NotFoundError:
        """Build the not-found error for an id.

        Args:
            entity_id: Id of the missing row.

        Returns:
            Not-found error.
        """
        return SessionNotFound(entity_id)

    def _duplicate_external_id(self, session: Session) -> DuplicateSessionExternalId:
        """Build the conflict error for a duplicated imported_from and external id.

        Args:
            session: Session whose imported_from and external id collided.

        Returns:
            Conflict error.
        """
        return DuplicateSessionExternalId(session.imported_from, session.external_id)

    async def allocate_session_number(self, agent_id: uuid.UUID) -> int:
        """Bump the agent's session counter and return the new value.

        The bump runs in the request transaction, so the agent row lock is
        held until the request commits and a rolled back create leaves no gap.

        Args:
            agent_id: Id of the agent to bump.

        Raises:
            AgentNotFound: No agent has this id.

        Returns:
            New session number.
        """
        statement = (
            update(AgentORM)
            .where(AgentORM.id == agent_id, AgentORM.deleted_at.is_(None))
            .values(latest_session_number=AgentORM.latest_session_number + 1)
            .returning(AgentORM.latest_session_number)
        )
        result = await self._session.execute(
            statement, execution_options={"synchronize_session": False}
        )
        row = result.one_or_none()
        if row is None:
            raise AgentNotFound(agent_id)
        return row[0]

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
        row = SessionORM.from_domain(session)
        constraints: dict[str, Callable[[], DomainError]] = {
            SESSION_IMPORTED_FROM_EXTERNAL_ID_AGENT_ID_UNIQUE_CONSTRAINT: lambda: (
                self._duplicate_external_id(session)
            ),
            SESSION_AGENT_ID_FOREIGN_KEY: lambda: AgentNotFound(session.agent_id),
        }
        if (agent_version_id := session.agent_version_id) is not None:
            constraints[SESSION_AGENT_VERSION_ID_FOREIGN_KEY] = lambda: (
                AgentVersionNotFound(agent_version_id)
            )
        await self._add(row, constraints)
        return (
            await self._hydrate_tags(
                [row.to_domain(exclude={column.key for column in PAYLOAD_COLUMNS})]
            )
        )[0]

    async def allocate_session_numbers(self, agent_id: uuid.UUID, count: int) -> int:
        """Bump the agent's session counter by a count and return the new value.

        The bump runs in the request transaction, so the agent row lock is
        held until the request commits and a rolled back create leaves no gap.

        Args:
            agent_id: Id of the agent to bump.
            count: Number of session numbers to reserve.

        Raises:
            AgentNotFound: No agent has this id.

        Returns:
            Last reserved session number.
        """
        statement = (
            update(AgentORM)
            .where(AgentORM.id == agent_id, AgentORM.deleted_at.is_(None))
            .values(latest_session_number=AgentORM.latest_session_number + count)
            .returning(AgentORM.latest_session_number)
        )
        result = await self._session.execute(
            statement, execution_options={"synchronize_session": False}
        )
        row = result.one_or_none()
        if row is None:
            raise AgentNotFound(agent_id)
        return row[0]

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
        values = []
        for session in sessions:
            row = SessionORM.from_domain(session)
            state = inspect(row)
            values.append(
                {
                    key: value
                    for key, value in state.dict.items()
                    if key in state.mapper.column_attrs
                }
            )
        return await self._create_rows(values)

    async def _create_rows(self, rows: list[dict[str, Any]]) -> set[uuid.UUID]:
        """Persist new sessions from column values in one statement.

        Args:
            rows: Column values per session, all with the same keys.

        Raises:
            AgentNotFound: No agent has a session's agent id.
            AgentVersionNotFound: No agent version has a session's agent
                version id.

        Returns:
            Ids of the stored sessions, a session whose imported_from and
            external id pair is already registered is left out.
        """
        if not rows:
            return set()
        # Passing the rows as parameters lets SQLAlchemy page the multi-row
        # insert below the driver's bind parameter limit.
        statement = (
            pg_insert(SessionORM)
            .on_conflict_do_nothing(
                constraint=SESSION_IMPORTED_FROM_EXTERNAL_ID_AGENT_ID_UNIQUE_CONSTRAINT
            )
            .returning(SessionORM.id)
        )
        constraints: dict[str, Callable[[], DomainError]] = {
            SESSION_AGENT_ID_FOREIGN_KEY: lambda: AgentNotFound(rows[0]["agent_id"]),
        }
        version_id = next(
            (
                row["agent_version_id"]
                for row in rows
                if row.get("agent_version_id") is not None
            ),
            None,
        )
        if version_id is not None:
            constraints[SESSION_AGENT_VERSION_ID_FOREIGN_KEY] = lambda: (
                AgentVersionNotFound(version_id)
            )
        try:
            async with self._session.begin_nested():
                result = await self._session.execute(statement, rows)
        except IntegrityError as exc:
            self._raise_translated(exc, constraints)
        return set(result.scalars().all())

    async def find_existing_source_ids(
        self, agent_id: uuid.UUID, pairs: Sequence[tuple[str, str]]
    ) -> set[tuple[str, str]]:
        """Return ``(imported_from, external_id)`` pairs already stored for an agent.

        Args:
            agent_id: Agent whose sessions are checked.
            pairs: Non-null ``(imported_from, external_id)`` pairs to look up.

        Returns:
            Subset of ``pairs`` already present for ``agent_id``.
        """
        if not pairs:
            return set()
        by_source: dict[str, list[str]] = {}
        for imported_from, external_id in dict.fromkeys(pairs):
            by_source.setdefault(imported_from, []).append(external_id)
        found: set[tuple[str, str]] = set()
        chunk_size = 10_000
        for imported_from, external_ids in by_source.items():
            for start in range(0, len(external_ids), chunk_size):
                chunk = external_ids[start : start + chunk_size]
                statement = select(SessionORM.external_id).where(
                    SessionORM.agent_id == agent_id,
                    SessionORM.imported_from == imported_from,
                    SessionORM.external_id.in_(chunk),
                )
                rows = (await self._session.scalars(statement)).all()
                found.update(
                    (imported_from, ext_id) for ext_id in rows if ext_id is not None
                )
        return found

    async def copy_rows(
        self,
        columns: Sequence[str],
        rows: Sequence[Sequence[Any]],
        *,
        assume_unique: bool = False,
    ) -> set[uuid.UUID]:
        """Persist new sessions from column values directly via COPY.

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
        if not rows:
            return set()
        valid_columns = set(SessionORM.__table__.columns.keys())
        if not set(columns) <= valid_columns:
            raise ValueError("Unknown session columns in COPY")
        id_index = columns.index("id")
        to_insert: Sequence[Sequence[Any]]
        if assume_unique:
            to_insert = rows
        else:
            agent_index = columns.index("agent_id")
            number_index = columns.index("number")
            imported_from_index = columns.index("imported_from")
            external_id_index = columns.index("external_id")
            ordered = sorted(rows, key=lambda row: row[number_index])
            pairs_by_agent: dict[uuid.UUID, list[tuple[str, str]]] = {}
            for row in ordered:
                imported_from = row[imported_from_index]
                external_id = row[external_id_index]
                if imported_from is not None and external_id is not None:
                    pairs_by_agent.setdefault(row[agent_index], []).append(
                        (imported_from, external_id)
                    )
            existing_by_agent: dict[uuid.UUID, set[tuple[str, str]]] = {}
            for agent_id, pairs in pairs_by_agent.items():
                existing_by_agent[agent_id] = await self.find_existing_source_ids(
                    agent_id, pairs
                )
            seen: set[tuple[uuid.UUID, str, str]] = set()
            filtered: list[Sequence[Any]] = []
            for row in ordered:
                agent_id = row[agent_index]
                imported_from = row[imported_from_index]
                external_id = row[external_id_index]
                if imported_from is not None and external_id is not None:
                    pair = (imported_from, external_id)
                    full_key = (agent_id, imported_from, external_id)
                    if pair in existing_by_agent.get(agent_id, ()) or full_key in seen:
                        continue
                    seen.add(full_key)
                filtered.append(row)
            to_insert = filtered
        if not to_insert:
            return set()
        table = SessionORM.__tablename__
        connection = await self._session.connection()
        raw = await connection.get_raw_connection()
        driver_connection = raw.driver_connection
        if not isinstance(driver_connection, asyncpg.Connection):
            raise TypeError("Session COPY requires an asyncpg connection")
        try:
            await driver_connection.copy_records_to_table(
                table, records=to_insert, columns=list(columns)
            )
        except asyncpg.exceptions.PostgresError as exc:
            raise DBAPIError(f'COPY "{table}"', None, exc) from exc
        return {row[id_index] for row in to_insert}

    async def apply_rollups_many(
        self, entries: list[tuple[uuid.UUID, SessionRollups, SessionUsage]]
    ) -> None:
        """Set measured totals and apply call-count deltas for many sessions.

        Args:
            entries: Session id, rollup deltas, and measured totals per session.
        """
        if not entries:
            return
        statement = (
            update(SessionORM)
            .where(SessionORM.id == bindparam("b_id"))
            .values(
                cost=bindparam("b_cost"),
                input_tokens=bindparam("b_input_tokens"),
                output_tokens=bindparam("b_output_tokens"),
                cached_input_tokens=bindparam("b_cached_input_tokens"),
                cache_write_input_tokens=bindparam("b_cache_write_input_tokens"),
                reasoning_tokens=bindparam("b_reasoning_tokens"),
                llm_call_count=SessionORM.llm_call_count + bindparam("b_llm"),
                tool_call_count=SessionORM.tool_call_count + bindparam("b_tool"),
                updated=datetime.now(UTC),
            )
        )
        connection = await self._session.connection()
        await connection.execute(
            statement,
            [
                {
                    "b_id": session_id,
                    "b_cost": usage.cost,
                    "b_input_tokens": usage.tokens.input_tokens,
                    "b_output_tokens": usage.tokens.output_tokens,
                    "b_cached_input_tokens": usage.tokens.cached_input_tokens,
                    "b_cache_write_input_tokens": usage.tokens.cache_write_input_tokens,
                    "b_reasoning_tokens": usage.tokens.reasoning_tokens,
                    "b_llm": deltas.llm_call_count,
                    "b_tool": deltas.tool_call_count,
                }
                for session_id, deltas, usage in entries
            ],
        )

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
        deferred = () if include_payloads else PAYLOAD_COLUMNS
        row = await self._get_row(
            session_id, exclusive=exclusive, deferred_columns=deferred
        )
        return (
            await self._hydrate_tags(
                [row.to_domain(exclude={column.key for column in deferred})]
            )
        )[0]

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
        deferred = () if include_payloads else PAYLOAD_COLUMNS
        statement = select(SessionORM).where(SessionORM.task_id == task_id)
        statement = statement.options(*(defer(column) for column in deferred))
        if exclusive:
            statement = statement.with_for_update()
        row = (await self._session.scalars(statement)).one_or_none()
        exclude = {column.key for column in deferred}
        return (
            (await self._hydrate_tags([row.to_domain(exclude=exclude)]))[0]
            if row is not None
            else None
        )

    async def query(
        self, session_filter: SessionFilter, include_payloads: bool
    ) -> tuple[list[Session], str | None]:
        """Query sessions matching a filter.

        Args:
            session_filter: Filter and pagination parameters.
            include_payloads: Whether to read the inputs and outputs
                columns.

        Returns:
            Page of matching sessions and the next cursor.
        """
        deferred = () if include_payloads else PAYLOAD_COLUMNS
        statement = select(SessionORM)
        if session_filter.expression is not None:
            statement = statement.where(
                compile_filter_expression(
                    session_filter.expression, SESSION_FILTER_BINDINGS
                )
            )
        statement = statement.options(*(defer(column) for column in deferred))

        rows, next_cursor = await paginate(
            self._session,
            statement,
            session_filter,
            _build_session_page_order(session_filter.sort),
        )
        exclude = {column.key for column in deferred}
        return await self._hydrate_tags(
            [row.to_domain(exclude=exclude) for row in rows]
        ), next_cursor

    async def create_group(
        self, job_id: uuid.UUID, session_ids: Sequence[uuid.UUID]
    ) -> uuid.UUID:
        """Store a fixed group of sessions for the tasks of a job to read.

        Args:
            job_id: Id of the job the group belongs to.
            session_ids: Ids of the member sessions.

        Raises:
            SessionNotFound: No session has one of the member session ids.

        Returns:
            Id of the stored group.
        """
        group = SessionGroupORM(job_id=job_id)
        await self._add(group)
        links = [
            SessionGroupSessionORM(session_group_id=group.id, session_id=session_id)
            for session_id in session_ids
        ]
        # Add the links inside the savepoint: opening one flushes pending
        # rows first, so links added before it would fail outside it and
        # leave the surrounding transaction unusable.
        try:
            async with self._session.begin_nested():
                self._session.add_all(links)
                await self._session.flush()
        except IntegrityError as exc:
            # The caller reads the sessions before this insert, so a session
            # foreign key violation means one was deleted concurrently.
            self._raise_translated(
                exc,
                {
                    SESSION_GROUP_SESSION_SESSION_ID_FOREIGN_KEY: (
                        lambda: SessionNotFound()
                    )
                },
            )
        return group.id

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
        membership = select(
            exists().where(
                SessionGroupSessionORM.session_id == session_id,
                SessionGroupSessionORM.session_group_id.in_(group_ids),
            )
        )
        return bool(await self._session.scalar(membership))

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
        deferred = () if include_payloads else PAYLOAD_COLUMNS
        rows = await self._load_by_ids(list(session_ids), deferred_columns=deferred)
        exclude = {column.key for column in deferred}
        sessions = await self._hydrate_tags(
            [row.to_domain(exclude=exclude) for row in rows.values()]
        )
        return {session.id: session for session in sessions}

    async def _hydrate_tags(self, sessions: list[Session]) -> list[Session]:
        """Load current tags for a bounded set of sessions in one query.

        Args:
            sessions: Stored sessions to populate.

        Returns:
            Sessions with their current linked tags.
        """
        if not sessions:
            return sessions
        by_id = {session.id: session for session in sessions}
        statement = (
            select(TagLinkORM.session_id, TagORM)
            .join(TagORM, TagORM.id == TagLinkORM.tag_id)
            .where(TagLinkORM.session_id.in_(by_id))
            .order_by(TagORM.id)
        )
        for session_id, tag in (await self._session.execute(statement)).all():
            assert session_id is not None
            by_id[session_id].tags.append(tag.to_domain())
        return sessions

    async def update(self, session: Session) -> Session:
        """Persist changes to an existing session.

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
        # Defer the payload columns because apply_domain writes them without
        # ever reading them, so the deferred load never fires.
        row = await self._get_row(session.id, deferred_columns=PAYLOAD_COLUMNS)
        row.apply_domain(session)
        await self._flush(
            {
                SESSION_IMPORTED_FROM_EXTERNAL_ID_AGENT_ID_UNIQUE_CONSTRAINT: lambda: (
                    self._duplicate_external_id(session)
                )
            }
        )
        return (
            await self._hydrate_tags(
                [row.to_domain(exclude={column.key for column in PAYLOAD_COLUMNS})]
            )
        )[0]

    async def finalize_replay_inputs(self, session: Session) -> Session:
        """Persist final replay inputs with the terminal session transition.

        Args:
            session: Validated pending Mastra session.

        Returns:
            Stored session without payloads.
        """
        row = await self._get_row(session.id, deferred_columns=PAYLOAD_COLUMNS)
        row.apply_domain(session)
        row.inputs, row.inputs_blob_id = split_payload(session.inputs)
        await self._flush(
            {
                SESSION_IMPORTED_FROM_EXTERNAL_ID_AGENT_ID_UNIQUE_CONSTRAINT: lambda: (
                    self._duplicate_external_id(session)
                )
            }
        )
        return (
            await self._hydrate_tags(
                [row.to_domain(exclude={column.key for column in PAYLOAD_COLUMNS})]
            )
        )[0]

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
        await self._delete_row(
            session_id,
            {
                COHORT_VERSION_SESSION_SESSION_ID_FOREIGN_KEY: lambda: SessionInUse(
                    session_id, "a cohort version"
                ),
                INVESTIGATION_SESSION_SESSION_ID_FOREIGN_KEY: lambda: SessionInUse(
                    session_id, "an investigation"
                ),
                REPLAY_BASELINE_SESSION_ID_FOREIGN_KEY: lambda: SessionInUse(
                    session_id, "a replay (as baseline session)"
                ),
                REPLAY_RESULT_SESSION_ID_FOREIGN_KEY: lambda: SessionInUse(
                    session_id, "a replay (as result session)"
                ),
            },
        )

    async def apply_rollups(
        self, session_id: uuid.UUID, deltas: SessionRollups, usage: SessionUsage
    ) -> Session:
        """Set measured session totals and apply call-count deltas.

        This is a Core-level bulk statement rather than an ORM attribute
        mutation, so the ``updated`` timestamp needs to be stamped here
        explicitly, the ``onupdate`` client-side default never fires for it.

        Args:
            session_id: Id of the session.
            deltas: Rollup deltas to add.
            usage: Measured totals, with incomplete fields left unknown.

        Raises:
            SessionNotFound: No session has this id.

        Returns:
            Updated session without payloads.
        """
        statement = (
            update(SessionORM)
            .where(SessionORM.id == session_id)
            .values(
                cost=usage.cost,
                input_tokens=usage.tokens.input_tokens,
                output_tokens=usage.tokens.output_tokens,
                cached_input_tokens=usage.tokens.cached_input_tokens,
                cache_write_input_tokens=usage.tokens.cache_write_input_tokens,
                reasoning_tokens=usage.tokens.reasoning_tokens,
                llm_call_count=SessionORM.llm_call_count + deltas.llm_call_count,
                tool_call_count=SessionORM.tool_call_count + deltas.tool_call_count,
                updated=datetime.now(UTC),
            )
            .returning(SessionORM)
            .options(*(defer(column) for column in PAYLOAD_COLUMNS))
            .execution_options(populate_existing=True)
        )
        row = (await self._session.scalars(statement)).one_or_none()
        if row is None:
            raise SessionNotFound(session_id)
        return row.to_domain(exclude={column.key for column in PAYLOAD_COLUMNS})
