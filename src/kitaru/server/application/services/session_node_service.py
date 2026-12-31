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
from kitaru.server.domain.session import (
    Session,
    SessionRollups,
    combine_rollups,
    rollup_delta,
)
from kitaru.server.domain.session_node import (
    SessionNode,
    node_rollup_contribution,
)

_NODE_BATCH_SIZE = 200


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

        resolved = self._build_nodes(session_id, batch, existing_by_external_id)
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

    async def create_initial_nodes(
        self, session: Session, nodes: list[SessionNodeUpsert], actor: AuthContext
    ) -> None:
        """Insert a new session's nodes and compute its rollups once.

        Args:
            session: Session just created in this transaction, with the
                producing task's running state and attempt already checked.
            nodes: Complete initial nodes with distinct external ids.
            actor: Caller context.
        """
        check_task_session_write(session.id, session.task_id, actor)
        session.check_node_ingest()
        # Keep payloads and SQL parameters bounded. No other request can
        # see the new session or have written any of its nodes yet.
        counts: list[SessionRollups] = []
        for start in range(0, len(nodes), _NODE_BATCH_SIZE):
            batch = self._build_nodes(
                session.id, nodes[start : start + _NODE_BATCH_SIZE], {}
            )
            await self._payload_store.offload(
                _get_node_payloads(batch), session.owner_id
            )
            await self._repository.create_batch(session.id, batch)
            counts.append(
                combine_rollups(node_rollup_contribution(node) for node in batch)
            )

        usage = await self._repository.get_usage(session.id)
        await self._sessions.apply_rollups(session.id, combine_rollups(counts), usage)

    @staticmethod
    def _build_nodes(
        session_id: uuid.UUID,
        batch: list[SessionNodeUpsert],
        existing_by_external_id: dict[str, SessionNode],
    ) -> list[SessionNode]:
        """Build nodes, preserving the ids of any existing external ids.

        Args:
            session_id: Id of the owning session.
            batch: Nodes to store.
            existing_by_external_id: Existing nodes keyed by their external id.

        Returns:
            Resolved nodes in batch order.
        """
        resolved: list[SessionNode] = []
        for item in batch:
            existing_node = existing_by_external_id.get(item.external_id)
            cache_key = None
            if item.node_type == NodeType.TOOL_CALL and item.tool_name is not None:
                cache_key = compute_tool_cache_key(item.tool_name, item.inputs)

            node = SessionNode(
                id=existing_node.id if existing_node is not None else uuid7(),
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
                inputs=Payload.from_json(item.inputs)
                if item.inputs is not None
                else None,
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
            resolved.append(node)

        return resolved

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
