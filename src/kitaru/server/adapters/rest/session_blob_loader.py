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
"""Bulk loading of normalized session blobs."""

import asyncio
import contextlib
import uuid

from fastapi import FastAPI, Request

from kitaru.api_models.v1.session_node import (
    SessionIngestResult as SessionIngestResultResponse,
)
from kitaru.server.adapters.rest.dependencies import (
    get_blob_data_stores,
    get_payload_store,
    get_server_analytics,
    get_session_bulk_ingest_service,
    get_session_ingestion_service,
    get_session_node_service,
    get_session_service,
    get_transaction_scope,
)
from kitaru.server.adapters.rest.mapping.session_nodes import (
    session_ingest_blob_line_to_command,
    session_ingest_result_to_response,
)
from kitaru.server.application.models.auth import TaskAuthContext
from kitaru.server.application.models.session_ingest import SessionIngestResult
from kitaru.server.application.services.blob_service import BlobService
from kitaru.server.application.session_blob_lines import (
    GZIP_MEDIA_TYPE,
    iter_lines,
    pull_sub_chunk,
)
from kitaru.server.domain.blob import BlobInUse, BlobNotFound


async def load_session_blob(
    request: Request,
    blob_service: BlobService,
    blob_id: uuid.UUID,
    actor: TaskAuthContext,
) -> list[SessionIngestResultResponse]:
    """Load a normalized session blob in sub-chunks, then delete the blob.

    Each sub-chunk commits in a transaction of its own, so a failure leaves
    the sub-chunks before it stored.

    Args:
        request: Incoming request.
        blob_service: Blob service reading and deleting the blob.
        blob_id: Id of the blob.
        actor: Caller context.

    Returns:
        Result per line of the blob, in line order.
    """
    blob, data = await blob_service.read_own_blob(blob_id, actor=actor)
    lines = iter_lines(data, gzipped=blob.media_type == GZIP_MEDIA_TYPE)
    results: list[SessionIngestResult] = []
    while True:
        sub_chunk = await asyncio.to_thread(pull_sub_chunk, lines)
        if not sub_chunk:
            break
        results.extend(await _load_sub_chunk(request, sub_chunk, actor))
    # A concurrent load of identical content may have removed or referenced
    # the blob by now.
    with contextlib.suppress(BlobNotFound, BlobInUse):
        await blob_service.delete_blob(blob_id, actor=actor)
    return [session_ingest_result_to_response(result) for result in results]


async def _load_sub_chunk(
    request: Request, lines: list[bytes | None], actor: TaskAuthContext
) -> list[SessionIngestResult]:
    """Ingest lines in a transaction of their own.

    Args:
        request: Incoming request.
        lines: Lines of the blob.
        actor: Caller context.

    Returns:
        Result per line, in line order.
    """
    app: FastAPI = request.app
    database = app.state.database
    async for session in database.get_async_session():
        try:
            settings = app.state.settings
            data_stores = get_blob_data_stores(request, session, settings)
            payload_store = get_payload_store(session, settings, data_stores)
            analytics = get_server_analytics(session, app.state.analytics)
            sessions = get_session_service(
                session, database.engine, payload_store, analytics
            )
            nodes = get_session_node_service(session, database.engine, payload_store)
            scope = get_transaction_scope(session)
            ingestion = get_session_ingestion_service(sessions, nodes, scope)
            bulk = get_session_bulk_ingest_service(
                session, payload_store, ingestion, scope, analytics
            )
            results = await bulk.ingest_lines(
                lines, session_ingest_blob_line_to_command, actor=actor
            )
            await session.commit()
            return results
        except Exception:
            await session.rollback()
            raise
    raise RuntimeError("Database service yielded no session.")
