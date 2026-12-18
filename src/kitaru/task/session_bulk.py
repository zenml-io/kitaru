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
"""Direct compressed bulk ingestion of normalized sessions."""

import gzip
import uuid
from collections.abc import Iterator

import httpx

from kitaru.api_models.v1.session_node import (
    SessionIngestBatchRequest,
    SessionIngestBulkItem,
    SessionIngestOutcome,
    SessionIngestRequest,
    SessionIngestResult,
    SessionNodeBatchRequest,
    SessionNodeCreateRequest,
)
from kitaru.client.api_client import KitaruAPIClient
from kitaru.client.exceptions import APIError

SESSION_BATCH_SIZE = 25
SESSION_BATCH_MAX_NODES = 2000
NODE_BATCH_SIZE = 200
BULK_CHUNK_MAX_SESSIONS = 1_000
BULK_CHUNK_MAX_NODES = 20_000
BULK_CHUNK_MAX_BYTES = 8 * 1024 * 1024
BULK_MAX_SINGLE_SESSION_BYTES = 30 * 1024 * 1024
GZIP_COMPRESSION_LEVEL = 1


def serialize_bulk_line(line: int, request: SessionIngestRequest) -> str:
    """Serialize one session ingest entry to a bulk NDJSON line.

    Args:
        line: Source line number of the session.
        request: Session and its flattened initial nodes.

    Returns:
        Compact JSON text for one NDJSON line.
    """
    return SessionIngestBulkItem.model_construct(
        line=line, session=request.session, nodes=request.nodes
    ).model_dump_json(exclude_unset=True)


def compress_bulk_lines(lines: list[str]) -> bytes:
    """Join and gzip-compress serialized NDJSON lines.

    Args:
        lines: Compact JSON lines without trailing newlines.

    Returns:
        Gzip-compressed UTF-8 NDJSON bytes.
    """
    return gzip.compress(
        ("\n".join(lines) + "\n").encode("utf-8"),
        compresslevel=GZIP_COMPRESSION_LEVEL,
    )


def serialize_bulk_chunk(
    entries: list[tuple[int, SessionIngestRequest]],
) -> bytes:
    """Serialize normalized session entries into a gzipped NDJSON chunk.

    Args:
        entries: Source line and ingest request per session.

    Returns:
        Gzip-compressed UTF-8 NDJSON bytes.
    """
    return compress_bulk_lines(
        [serialize_bulk_line(line, request) for line, request in entries]
    )


async def send_bulk_chunk(
    client: KitaruAPIClient, compressed: bytes
) -> list[SessionIngestResult] | None:
    """Send a pre-compressed NDJSON chunk to the bulk ingest endpoint.

    Args:
        client: API client.
        compressed: Gzip-compressed NDJSON payload.

    Raises:
        APIError: The request failed for a reason other than the server not
            exposing the bulk ingest endpoint.

    Returns:
        Result per session in entry order, or None when the server lacks the
        bulk ingest endpoint.
    """
    try:
        response = await client.sessions.ingest_bulk(compressed, compressed=True)
    except APIError as exc:
        if exc.status_code == httpx.codes.METHOD_NOT_ALLOWED or (
            exc.status_code == httpx.codes.NOT_FOUND and exc.detail == "Not Found"
        ):
            return None
        raise
    return response.results


async def ingest_session_bulk(
    client: KitaruAPIClient, entries: list[tuple[int, SessionIngestRequest]]
) -> list[SessionIngestResult] | None:
    """Serialize, compress, and send sessions to the bulk ingest endpoint.

    Args:
        client: API client.
        entries: Source line and ingest request per session.

    Raises:
        APIError: The request failed for a reason other than the server not
            exposing the bulk ingest endpoint.

    Returns:
        Result per session in entry order, or None when the server lacks the
        bulk ingest endpoint.
    """
    return await send_bulk_chunk(client, serialize_bulk_chunk(entries))


async def ingest_session_batch(
    client: KitaruAPIClient, requests: list[SessionIngestRequest]
) -> list[SessionIngestResult] | None:
    """Create several sessions and all their initial nodes in one request.

    Args:
        client: API client.
        requests: Sessions with their complete initial nodes.

    Raises:
        APIError: The request failed for a reason other than a server without
            the batch endpoint.

    Returns:
        Result per session in request order, None when the server has no
        batch endpoint.
    """
    try:
        response = await client.sessions.ingest_batch(
            SessionIngestBatchRequest(sessions=requests)
        )
    except APIError as exc:
        if exc.status_code == httpx.codes.METHOD_NOT_ALLOWED or (
            exc.status_code == httpx.codes.NOT_FOUND and exc.detail == "Not Found"
        ):
            return None
        raise
    return response.results


def split_session_batches(
    requests: list[SessionIngestRequest],
) -> Iterator[list[SessionIngestRequest]]:
    """Split sessions into groups bounded by session and node count.

    Args:
        requests: Sessions with their complete initial nodes.

    Yields:
        Requests that fit one batch endpoint call.
    """
    batch: list[SessionIngestRequest] = []
    nodes = 0
    for request in requests:
        batch.append(request)
        nodes += len(request.nodes)
        if len(batch) >= SESSION_BATCH_SIZE or nodes >= SESSION_BATCH_MAX_NODES:
            yield batch
            batch = []
            nodes = 0
    if batch:
        yield batch


async def ingest_sessions_individually(
    client: KitaruAPIClient, requests: list[SessionIngestRequest]
) -> list[SessionIngestResult]:
    """Create sessions one request each, reporting failures as results.

    Args:
        client: API client.
        requests: Sessions with their complete initial nodes.

    Returns:
        Per-session results in request order.
    """
    results: list[SessionIngestResult] = []
    for request in requests:
        try:
            session = await client.sessions.ingest(request)
        except APIError as exc:
            if exc.status_code == httpx.codes.CONFLICT:
                legacy_detail = (
                    f"Session with imported_from '{request.session.imported_from}' and "
                    f"external_id '{request.session.external_id}' is already registered"
                )
                if exc.code == "duplicate_session_external_id" or (
                    exc.code is None and exc.detail == legacy_detail
                ):
                    results.append(
                        SessionIngestResult(outcome=SessionIngestOutcome.DUPLICATE)
                    )
                    continue
            results.append(
                SessionIngestResult(outcome=SessionIngestOutcome.FAILED, error=str(exc))
            )
            continue
        results.append(
            SessionIngestResult(
                outcome=SessionIngestOutcome.CREATED, session_id=session.id
            )
        )
    return results


async def ingest_node_batches(
    client: KitaruAPIClient,
    session_id: uuid.UUID,
    requests: list[SessionNodeCreateRequest],
) -> None:
    """Ingest flattened node requests into an existing session in batches.

    Args:
        client: API client.
        session_id: Existing session id.
        requests: Flattened node create requests.
    """
    for start in range(0, len(requests), NODE_BATCH_SIZE):
        batch = requests[start : start + NODE_BATCH_SIZE]
        await client.sessions.ingest_nodes(
            session_id,
            SessionNodeBatchRequest(nodes=batch),
        )
