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
"""Session node use cases."""

import uuid

from kitaru.api_models.v1.session_node import NodeType
from kitaru.cache_keys import compute_tool_cache_key
from kitaru.server.application.interfaces.session_node_repository import (
    SessionNodeRepository,
)
from kitaru.server.application.interfaces.session_repository import (
    SessionRepository,
)
from kitaru.server.application.interfaces.task_repository import TaskRepository
from kitaru.server.application.models.auth import AuthContext, TaskPrincipal
from kitaru.server.application.models.session_node import (
    SessionNodeFilter,
    SessionNodeUpsert,
)
from kitaru.server.application.payload_store import PayloadStore
from kitaru.server.application.services.resource_access import (
    check_task_attempt,
    check_task_session_read,
    check_task_session_write,
)
from kitaru.server.domain.ids import uuid7
from kitaru.server.domain.payload import Payload
from kitaru.server.domain.session import Session, combine_rollups, rollup_delta
from kitaru.server.domain.session_node import (
    SessionNode,
    node_rollup_contribution,
)


def _get_node_payloads(nodes: list[SessionNode]) -> list[Payload]:
    """Gather the inputs, outputs, and attributes payloads of a batch.

    Args:
        nodes: Nodes to gather payloads from.

    Returns:
        Non-None payloads across the batch.
    """
    return [
        payload
        for node in nodes
        for payload in (node.inputs, node.outputs, node.attributes)
        if payload is not None
    ]


class SessionNodeService:
    """Session node use cases."""

    def __init__(
        self,
        repository: SessionNodeRepository,
        session_repository: SessionRepository,
        task_repository: TaskRepository,
        payload_store: PayloadStore,
    ) -> None:
        """Initialize the service.

        Args:
            repository: Session node repository.
            session_repository: Session repository, for the ingest gate and
                the rollup update.
            task_repository: Task repository, for the attempt fence.
            payload_store: Payload store, for node payload offload and
                resolve.
        """
        self._repository = repository
        self._sessions = session_repository
        self._tasks = task_repository
        self._payload_store = payload_store

    async def ingest_nodes(
        self,
        session_id: uuid.UUID,
        batch: list[SessionNodeUpsert],
        actor: AuthContext,
    ) -> list[SessionNode]:
        """Upsert a batch of nodes on (session, external id).

        An external id already stored is replaced whole, keeping the node
        id. ``parent_external_id`` and ``links`` are stored as sent and
        resolved by the reader, so a parent may land after its children.
        Session usage is recomputed from stored nodes so incomplete LLM
        measurements stay unknown. Call counts roll up by one atomic delta-based
        update covering the whole batch. A task principal ingests only into
        a session it owns.

        Args:
            session_id: Id of the session to ingest into.
            batch: Nodes to upsert, in any order.
            actor: Caller context.

        Raises:
            SessionNotFound: No session has this id.
            SessionAccessDenied: A task principal does not own the session.
            SessionNotIngestable: The session is not in progress, its origin
                is not imported, and it names no import source.

        Returns:
            Stored nodes in batch order, without payloads.
        """
        # Node ids are minted for external ids this read does not find, so
        # two concurrent batches for one external id would both insert and
        # collide on the (session, external id) key. The lock also
        # stabilizes the pre-image the rollup deltas are computed against.
        session = await self._sessions.get(
            session_id, include_payloads=False, exclusive=True
        )
        check_task_session_write(session_id, session.task_id, actor)
        await check_task_attempt(actor, self._tasks)
        session.check_node_ingest()
        if not batch:
            return []

        existing_by_external_id = await self._repository.get_by_external_ids(
            session_id,
            sorted({item.external_id for item in batch}),
            include_payloads=False,
        )

        resolved = [
            self._build_node(
                session_id,
                item,
                existing_by_external_id[item.external_id].id
                if item.external_id in existing_by_external_id
                else uuid7(),
            )
            for item in batch
        ]

        deltas = [
            rollup_delta(
                node_rollup_contribution(existing_by_external_id.get(node.external_id)),
                node_rollup_contribution(node),
            )
            for node in resolved
        ]
        await self._payload_store.offload(
            _get_node_payloads(resolved), session.owner_id
        )
        stored = await self._repository.upsert_batch(session_id, resolved)
        usage = await self._repository.get_usage(session_id)
        await self._sessions.apply_rollups(session_id, combine_rollups(deltas), usage)
        return stored

    def _build_node(
        self, session_id: uuid.UUID, item: SessionNodeUpsert, node_id: uuid.UUID
    ) -> SessionNode:
        """Build a node from an upsert command.

        Args:
            session_id: Id of the owning session.
            item: Node upsert command.
            node_id: Id of the node.

        Returns:
            Resolved node.
        """
        cache_key = None
        if item.node_type == NodeType.TOOL_CALL and item.tool_name is not None:
            cache_key = compute_tool_cache_key(item.tool_name, item.inputs)

        return SessionNode(
            id=node_id,
            session_id=session_id,
            external_id=item.external_id,
            parent_external_id=item.parent_external_id,
            links=item.links,
            trace_id=item.trace_id,
            node_type=item.node_type,
            name=item.name,
            status=item.status,
            error=item.error,
            started_at=item.started_at,
            ended_at=item.ended_at,
            input_text_selector=item.input_text_selector,
            output_text_selector=item.output_text_selector,
            system_prompt_selector=item.system_prompt_selector,
            reasoning_selectors=item.reasoning_selectors,
            inputs=Payload.from_json(item.inputs) if item.inputs is not None else None,
            outputs=Payload.from_json(item.outputs)
            if item.outputs is not None
            else None,
            requested_model=item.requested_model,
            model=item.model,
            model_provider=item.model_provider,
            tokens=item.tokens,
            cost=item.cost,
            model_params=item.model_params,
            tool_name=item.tool_name,
            cache_key=cache_key,
            subagent_id=item.subagent_id,
            attributes=Payload.from_json(item.attributes)
            if item.attributes is not None
            else None,
            metadata=item.metadata,
        )

    async def ingest_initial_nodes(
        self, session: Session, nodes: list[SessionNodeUpsert]
    ) -> Session:
        """Insert the initial nodes of a newly created session.

        The session is created in the current transaction, so no stored node
        exists and no session lock is needed.

        Args:
            session: Newly created session.
            nodes: Initial nodes, at least one.

        Raises:
            SessionNotFound: The session is gone.
            SessionNotIngestable: The session is not in progress, its origin is
                not imported, and it names no import source.

        Returns:
            Session with updated node rollups, without payloads.
        """
        (built,) = await self._insert_new_session_nodes([session], [nodes])
        usage = await self._repository.get_usage(session.id)
        return await self._sessions.apply_rollups(
            session.id,
            combine_rollups(node_rollup_contribution(node) for node in built),
            usage,
        )

    async def ingest_new_session_nodes(
        self, sessions: list[Session], nodes: list[list[SessionNodeUpsert]]
    ) -> None:
        """Insert the initial nodes of newly created sessions in bulk.

        The sessions are created in the current transaction, so no stored
        node exists and no session lock is needed. Session usage and call
        counts are set from the inserted nodes in one statement.

        Args:
            sessions: Newly created sessions.
            nodes: Initial nodes per session, in session order.

        Raises:
            SessionNotFound: A session is gone.
            SessionNotIngestable: A session is not in progress, its origin is
                not imported, and it names no import source.
        """
        built = await self._insert_new_session_nodes(sessions, nodes)
        usage_by_session = await self._repository.get_usage_many(
            [session.id for session in sessions]
        )
        await self._sessions.apply_rollups_many(
            [
                (
                    session.id,
                    combine_rollups(node_rollup_contribution(n) for n in session_built),
                    usage_by_session[session.id],
                )
                for session, session_built in zip(sessions, built, strict=True)
                if session.id in usage_by_session
            ]
        )

    async def _insert_new_session_nodes(
        self, sessions: list[Session], nodes: list[list[SessionNodeUpsert]]
    ) -> list[list[SessionNode]]:
        """Build, offload, and insert the initial nodes of new sessions.

        Args:
            sessions: Newly created sessions.
            nodes: Initial nodes per session, in session order.

        Raises:
            SessionNotFound: A session is gone.
            SessionNotIngestable: A session is not in progress, its origin is
                not imported, and it names no import source.

        Returns:
            Inserted nodes per session, in session order.
        """
        for session in sessions:
            session.check_node_ingest()
        built = [
            [self._build_node(session.id, item, uuid7()) for item in session_nodes]
            for session, session_nodes in zip(sessions, nodes, strict=True)
        ]
        resolved = [node for session_built in built for node in session_built]
        if resolved:
            await self._payload_store.offload(
                _get_node_payloads(resolved), sessions[0].owner_id
            )
            await self._repository.insert_many(resolved)
        return built

    async def list_nodes(
        self, session_node_filter: SessionNodeFilter, actor: AuthContext
    ) -> tuple[list[SessionNode], str | None]:
        """List the nodes of a session, ordered by position ascending.

        A task principal reads only a session it owns or holds a grant
        covering.

        Args:
            session_node_filter: Filter and pagination parameters.
            actor: Caller context.

        Raises:
            SessionNotFound: A task principal names a session that does not
                exist.
            SessionAccessDenied: A task principal neither owns the session nor
                holds a grant covering it.

        Returns:
            Page of matching nodes and the next cursor.
        """
        if isinstance(actor.principal, TaskPrincipal):
            session = await self._sessions.get(
                session_node_filter.session_id, include_payloads=False
            )
            await check_task_session_read(session, actor, self._sessions)
        nodes, next_cursor = await self._repository.query(session_node_filter)
        if session_node_filter.include_payloads:
            await self._resolve_payloads(nodes)
        return nodes, next_cursor

    async def list_all_nodes(
        self, session_id: uuid.UUID, include_payloads: bool, actor: AuthContext
    ) -> list[SessionNode]:
        """Read every node of a session, ordered by position ascending.

        A task principal reads only a session it owns or holds a grant
        covering.

        Args:
            session_id: Id of the session whose nodes to read.
            include_payloads: Whether to read the inputs, outputs, and
                attributes.
            actor: Caller context.

        Raises:
            SessionNotFound: A task principal names a session that does not
                exist.
            SessionAccessDenied: A task principal neither owns the session nor
                holds a grant covering it.

        Returns:
            Every node of the session.
        """
        if isinstance(actor.principal, TaskPrincipal):
            session = await self._sessions.get(session_id, include_payloads=False)
            await check_task_session_read(session, actor, self._sessions)
        nodes = await self._repository.list_all(session_id, include_payloads)
        if include_payloads:
            await self._resolve_payloads(nodes)
        return nodes

    async def _resolve_payloads(self, nodes: list[SessionNode]) -> None:
        """Resolve inputs, outputs, and attributes refs across nodes.

        Args:
            nodes: Nodes to resolve, mutated in place.
        """
        await self._payload_store.resolve(_get_node_payloads(nodes))
