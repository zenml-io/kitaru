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
"""Atomic creation of sessions and their initial nodes."""

import logging

from kitaru.server.application.interfaces.transaction_scope import TransactionScope
from kitaru.server.application.models.auth import AuthContext
from kitaru.server.application.models.session import SessionCreate
from kitaru.server.application.models.session_ingest import (
    SessionIngest,
    SessionIngestResult,
)
from kitaru.server.application.models.session_node import SessionNodeUpsert
from kitaru.server.application.services.session_node_service import SessionNodeService
from kitaru.server.application.services.session_service import SessionService
from kitaru.server.domain.base import DomainError
from kitaru.server.domain.session import DuplicateSessionExternalId, Session

logger = logging.getLogger(__name__)

_NODE_BATCH_SIZE = 200


class SessionIngestionService:
    """Session ingestion use cases."""

    def __init__(
        self,
        sessions: SessionService,
        nodes: SessionNodeService,
        transaction_scope: TransactionScope,
    ) -> None:
        """Initialize the service.

        Args:
            sessions: Session service sharing the current transaction.
            nodes: Node service sharing the current transaction.
            transaction_scope: Savepoints in the current transaction.
        """
        self._sessions = sessions
        self._nodes = nodes
        self._transaction_scope = transaction_scope

    async def ingest_session(
        self,
        command: SessionCreate,
        nodes: list[SessionNodeUpsert],
        actor: AuthContext,
    ) -> Session:
        """Create a session and its initial nodes in the current transaction.

        Args:
            command: Session to create.
            nodes: Complete initial nodes.
            actor: Caller context.

        Returns:
            Created session with updated node rollups.
        """
        session = await self._sessions.create_session(command, actor=actor)
        # Bound SQL parameter counts while retaining one request transaction.
        for start in range(0, len(nodes), _NODE_BATCH_SIZE):
            await self._nodes.ingest_nodes(
                session.id, nodes[start : start + _NODE_BATCH_SIZE], actor=actor
            )
        return await self._sessions.get_session(session.id, actor=actor)

    async def ingest_sessions(
        self, items: list[SessionIngest], actor: AuthContext, bulk: bool = True
    ) -> list[SessionIngestResult]:
        """Create sessions and their initial nodes, isolating failures per session.

        The bulk path inserts every session and node of the batch with a few
        multi-row statements inside one savepoint. When any statement of it
        fails, the savepoint rolls back and every session is ingested again
        under a savepoint of its own, so one bad session only fails itself.

        Args:
            items: Sessions with their complete initial nodes.
            actor: Caller context.
            bulk: Whether to try the bulk path before the per-session path.

        Returns:
            Results in item order.
        """
        if bulk:
            try:
                async with self._transaction_scope.savepoint():
                    return await self._ingest_bulk(items, actor)
            except Exception:
                logger.info("Bulk session ingest failed, retrying per session")
        return [await self._ingest_isolated(item, actor) for item in items]

    async def _ingest_bulk(
        self, items: list[SessionIngest], actor: AuthContext
    ) -> list[SessionIngestResult]:
        """Create all sessions and nodes of a batch with multi-row statements.

        Args:
            items: Sessions with their complete initial nodes.
            actor: Caller context.

        Returns:
            Results in item order.
        """
        built = await self._sessions.create_sessions(
            [item.session for item in items], actor=actor
        )
        created = [
            (session, item.nodes)
            for session, item in zip(built, items, strict=True)
            if session is not None
        ]
        await self._nodes.ingest_new_session_nodes(
            [session for session, _ in created], [nodes for _, nodes in created]
        )
        return [
            SessionIngestResult(duplicate=True)
            if session is None
            else SessionIngestResult(session_id=session.id)
            for session in built
        ]

    async def _ingest_isolated(
        self, item: SessionIngest, actor: AuthContext
    ) -> SessionIngestResult:
        """Ingest one session under a savepoint, reporting a failure as a result.

        Args:
            item: Session with its complete initial nodes.
            actor: Caller context.

        Returns:
            Result of the session.
        """
        try:
            async with self._transaction_scope.savepoint():
                session = await self.ingest_session(item.session, item.nodes, actor)
        except DuplicateSessionExternalId:
            return SessionIngestResult(duplicate=True)
        except DomainError as exc:
            return SessionIngestResult(error=str(exc))
        except Exception as exc:
            logger.exception("Session ingest failed")
            return SessionIngestResult(error=f"Internal error: {type(exc).__name__}")
        return SessionIngestResult(session_id=session.id)
