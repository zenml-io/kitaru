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
import logging
import os
import resource
import time
import uuid
import zlib
from collections import defaultdict
from collections.abc import Awaitable, Callable, Iterator
from pathlib import Path
from typing import Any

from fastapi import FastAPI
from pydantic import ValidationError

from kitaru.api_models.v1.session_node import (
    SessionIngestBlobItem,
    SessionIngestOutcome,
)
from kitaru.api_models.v1.session_node import (
    SessionIngestResult as SessionIngestResultResponse,
)
from kitaru.server.adapters.db.blob_data_store import DatabaseBlobDataStore
from kitaru.server.adapters.rest.dependencies.request import get_server_analytics
from kitaru.server.adapters.rest.dependencies.services import (
    get_payload_store,
    get_session_bulk_ingest_service,
    get_session_ingestion_service,
    get_session_node_service,
    get_session_service,
    get_transaction_scope,
)
from kitaru.server.adapters.rest.mapping.session_nodes import (
    session_ingest_result_to_response,
    session_ingest_to_command,
)
from kitaru.server.application.interfaces.blob_data_store import (
    BlobDataStore,
    BlobDataStores,
)
from kitaru.server.application.interfaces.transaction_scope import TransactionScope
from kitaru.server.application.models.auth import AuthContext
from kitaru.server.application.models.session_ingest import SessionIngest
from kitaru.server.application.services.blob_service import BlobService
from kitaru.server.application.services.session_bulk_ingest_service import (
    SessionBulkIngestService,
)
from kitaru.server.application.services.session_ingestion_service import (
    SessionIngestionService,
)
from kitaru.server.application.session_bulk_rows import (
    BulkParseContext,
    ParsedSession,
    parse_session_line,
)
from kitaru.server.domain.blob import BlobStorageBackend

logger = logging.getLogger(__name__)

GZIP_MEDIA_TYPE = "application/gzip"
LOAD_CHUNK_MAX_SESSIONS = int(os.environ.get("KITARU_LOAD_CHUNK_SESSIONS", "1000"))
LOAD_CHUNK_MAX_NODES = int(os.environ.get("KITARU_LOAD_CHUNK_NODES", "20000"))
LOAD_CHUNK_MAX_BYTES = int(
    os.environ.get("KITARU_LOAD_CHUNK_BYTES", str(2 * 1024 * 1024))
)
READ_PIECE_BYTES = 64 * 1024
DECOMPRESS_PIECE_BYTES = 1024 * 1024
PROFILE = bool(os.environ.get("KITARU_LOAD_PROFILE"))

# Strong references to background loads, so the event loop does not drop them.
_background_loads: set[asyncio.Task[None]] = set()
_timings: defaultdict[str, float] = defaultdict(float)


def _timed(owner: Any, name: str, label: str) -> None:
    """Wrap an async method so its wall time accumulates under a label."""
    original = getattr(owner, name)

    async def wrapper(*args: Any, **kwargs: Any) -> Any:
        started = time.perf_counter()
        try:
            return await original(*args, **kwargs)
        finally:
            _timings[label] += time.perf_counter() - started

    setattr(owner, name, wrapper)


def _install_profile() -> None:
    """Instrument the ingest path with wall-time accumulators."""
    from kitaru.server.adapters.db.repositories.session_node_repository import (
        SQLSessionNodeRepository,
    )
    from kitaru.server.adapters.db.repositories.session_repository import (
        SQLSessionRepository,
    )
    from kitaru.server.application.payload_store import PayloadStore
    from kitaru.server.application.services.session_node_service import (
        SessionNodeService,
    )
    from kitaru.server.application.services.session_service import SessionService

    _timed(SessionService, "_load_task_context", "task_context")
    _timed(SQLSessionRepository, "allocate_session_numbers", "session_numbers")
    _timed(PayloadStore, "offload", "payload_offload")
    _timed(PayloadStore, "offload_json_texts", "payload_offload")
    _timed(SQLSessionRepository, "create_rows", "session_insert")
    _timed(SQLSessionRepository, "copy_rows", "session_insert")
    _timed(SQLSessionNodeRepository, "insert_many", "node_insert")
    _timed(SQLSessionNodeRepository, "insert_rows", "node_insert")
    _timed(SessionBulkIngestService, "load_context", "task_context")
    _timed(SessionBulkIngestService, "create_sessions", "fast_create")
    _timed(SQLSessionNodeRepository, "get_usage_many", "usage_aggregate")
    _timed(SQLSessionRepository, "apply_rollups_many", "rollup_update")
    _timed(SessionNodeService, "_insert_new_session_nodes", "node_build_insert")


if PROFILE:
    _install_profile()


def _peak_rss_mb() -> float:
    """Return the peak resident set size of this process in MB."""
    peak = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
    # macOS reports bytes and Linux kilobytes.
    return peak / 1e6 if os.uname().sysname == "Darwin" else peak / 1e3


def _current_rss_mb() -> float:
    """Return the current resident set size of this process in MB."""
    import subprocess

    out = subprocess.run(
        ["ps", "-o", "rss=", "-p", str(os.getpid())], capture_output=True, text=True
    ).stdout
    return int(out.strip()) / 1024


def _build_data_stores(app: FastAPI, session: Any) -> BlobDataStores:
    """Build the blob content stores the way a request does."""
    stores: dict[BlobStorageBackend, BlobDataStore] = {
        BlobStorageBackend.DATABASE: DatabaseBlobDataStore(session)
    }
    s3_store: BlobDataStore | None = app.state.s3_blob_data_store
    if s3_store is not None:
        stores[BlobStorageBackend.S3] = s3_store
    return BlobDataStores(stores, app.state.settings.BLOB_STORAGE.backend)


def _iter_lines(data: bytes, gzipped: bool) -> Iterator[bytes]:
    """Yield the non-empty lines of a blob, decompressing it incrementally.

    Args:
        data: Stored blob content.
        gzipped: Whether the content is gzip compressed.

    Yields:
        Non-empty lines without their newline.
    """
    tail = b""
    if not gzipped:
        pieces: Iterator[bytes] = iter((data,))
    else:
        pieces = _iter_decompressed(data)
    for piece in pieces:
        parts = (tail + piece).split(b"\n")
        tail = parts.pop()
        for part in parts:
            if part:
                yield part
    if tail:
        yield tail


def _iter_decompressed(data: bytes) -> Iterator[bytes]:
    """Yield bounded pieces of the decompressed content of a gzip blob.

    Args:
        data: Gzip compressed content, possibly several members.

    Yields:
        Decompressed pieces.
    """
    view = memoryview(data)
    decompressor = zlib.decompressobj(zlib.MAX_WBITS | 16)
    in_member = False
    for offset in range(0, len(view), READ_PIECE_BYTES):
        pending = bytes(view[offset : offset + READ_PIECE_BYTES])
        while pending:
            in_member = True
            piece = decompressor.decompress(pending, DECOMPRESS_PIECE_BYTES)
            if piece:
                yield piece
            if decompressor.eof:
                pending = decompressor.unused_data
                decompressor = zlib.decompressobj(zlib.MAX_WBITS | 16)
                in_member = False
            else:
                pending = decompressor.unconsumed_tail
    if in_member:
        raise EOFError("Compressed blob ended before the end-of-stream marker")


def _decode(
    lines: list[bytes],
) -> list[SessionIngest | SessionIngestResultResponse]:
    """Decode newline-delimited ingest items, a bad line becomes a failure."""
    decoded: list[SessionIngest | SessionIngestResultResponse] = []
    for raw in lines:
        try:
            item = SessionIngestBlobItem.model_validate_json(raw)
            decoded.append(session_ingest_to_command(item))
        except (ValidationError, ValueError) as exc:
            decoded.append(
                SessionIngestResultResponse(
                    outcome=SessionIngestOutcome.FAILED, error=str(exc)
                )
            )
    return decoded


def _parse_lines(
    lines: list[bytes], context: BulkParseContext
) -> list[ParsedSession | None]:
    """Build the rows of lines, None for a line the direct path does not handle.

    Args:
        lines: Lines of the blob.
        context: Shared load values.

    Returns:
        Rows per line.
    """
    return [parse_session_line(line, context) for line in lines]


def _pull_chunk(iterator: Iterator[bytes]) -> list[bytes]:
    """Read the next sub-chunk of lines, bounded by count and size.

    Args:
        iterator: Lines of the blob.

    Returns:
        Lines of the sub-chunk, empty at the end of the blob.
    """
    lines: list[bytes] = []
    size = 0
    for line in iterator:
        lines.append(line)
        size += len(line)
        if len(lines) >= LOAD_CHUNK_MAX_SESSIONS or size >= LOAD_CHUNK_MAX_BYTES:
            break
    return lines


async def _ingest_slow(
    service: SessionIngestionService, lines: list[bytes], actor: AuthContext
) -> list[SessionIngestResultResponse]:
    """Validate and ingest lines through the commands of the ingestion service.

    Args:
        service: Ingestion service sharing the current transaction.
        lines: Lines of the blob.
        actor: Caller context.

    Returns:
        Result per line, in line order.
    """
    started = time.perf_counter()
    decoded = await asyncio.to_thread(_decode, lines)
    _timings["decode_validate"] += time.perf_counter() - started
    results: list[SessionIngestResultResponse | None] = [None] * len(decoded)
    chunk: list[SessionIngest] = []
    chunk_positions: list[int] = []
    chunk_nodes = 0

    async def _flush() -> None:
        nonlocal chunk, chunk_positions, chunk_nodes
        if not chunk:
            return
        chunk_results = await service.ingest_sessions(chunk, actor=actor)
        for position, result in zip(chunk_positions, chunk_results, strict=True):
            results[position] = session_ingest_result_to_response(result)
        chunk, chunk_positions, chunk_nodes = [], [], 0

    for position, entry in enumerate(decoded):
        if isinstance(entry, SessionIngestResultResponse):
            results[position] = entry
            continue
        chunk.append(entry)
        chunk_positions.append(position)
        chunk_nodes += len(entry.nodes)
        if len(chunk) >= LOAD_CHUNK_MAX_SESSIONS or chunk_nodes >= LOAD_CHUNK_MAX_NODES:
            await _flush()
    await _flush()
    final = [result for result in results if result is not None]
    assert len(final) == len(results)
    return final


async def _ingest_fast(
    bulk: SessionBulkIngestService,
    scope: TransactionScope,
    parsed: list[ParsedSession],
    context: BulkParseContext,
) -> list[SessionIngestResultResponse] | None:
    """Create sessions from prebuilt rows under a savepoint.

    Args:
        bulk: Bulk ingest service sharing the current transaction.
        scope: Transaction scope of the current transaction.
        parsed: Rows of the sessions.
        context: Values the sessions share.

    Returns:
        Result per session, None when the bulk load failed and rolled back.
    """
    try:
        async with scope.savepoint():
            results = await bulk.create_sessions(parsed, context)
    except Exception:
        logger.warning("Bulk row load failed, using the validating path", exc_info=True)
        return None
    _timings["fast_sessions"] += len(parsed)
    return [session_ingest_result_to_response(result) for result in results]


async def _ingest_lines(
    bulk: SessionBulkIngestService,
    ingestion: SessionIngestionService,
    scope: TransactionScope,
    lines: list[bytes],
    actor: AuthContext,
) -> list[SessionIngestResultResponse]:
    """Ingest lines in order, the direct path where it applies.

    Args:
        bulk: Bulk ingest service sharing the current transaction.
        ingestion: Ingestion service sharing the current transaction.
        scope: Transaction scope of the current transaction.
        lines: Lines of the blob.
        actor: Caller context.

    Returns:
        Result per line, in line order.
    """
    context: BulkParseContext | None = None
    try:
        async with scope.savepoint():
            context = await bulk.load_context(actor)
    except Exception:
        logger.debug("Bulk context unavailable, using the validating path")
    started = time.perf_counter()
    parsed: list[ParsedSession | None] = (
        await asyncio.to_thread(_parse_lines, lines, context)
        if context is not None
        else [None] * len(lines)
    )
    _timings["parse"] += time.perf_counter() - started
    results: list[SessionIngestResultResponse] = []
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
            assert context is not None
            run_results = await _ingest_fast(
                bulk,
                scope,
                [item for item in parsed[start:end] if item is not None],
                context,
            )
        if run_results is None:
            _timings["slow_sessions"] += end - start
            run_results = await _ingest_slow(ingestion, lines[start:end], actor)
        results.extend(run_results)
        start = end
    return results


async def _load_lines(
    app: FastAPI, lines: list[bytes], actor: AuthContext
) -> list[SessionIngestResultResponse]:
    """Ingest lines in a transaction of their own.

    Args:
        app: Application the transaction opens its session against.
        lines: Lines of the blob.
        actor: Caller context.

    Returns:
        Result per line, in line order.
    """
    database = app.state.database
    async for session in database.get_async_session():
        try:
            settings = app.state.settings
            data_stores = _build_data_stores(app, session)
            payload_store = get_payload_store(session, settings, data_stores)
            analytics = get_server_analytics(session, app.state.analytics)
            sessions = get_session_service(
                session, database.engine, payload_store, analytics
            )
            nodes = get_session_node_service(session, database.engine, payload_store)
            scope = get_transaction_scope(session)
            ingestion = get_session_ingestion_service(sessions, nodes, scope)
            bulk = get_session_bulk_ingest_service(session, payload_store, analytics)
            results = await _ingest_lines(bulk, ingestion, scope, lines, actor)
            started = time.perf_counter()
            await session.commit()
            _timings["commit"] += time.perf_counter() - started
        except Exception:
            await session.rollback()
            raise
        return results
    raise RuntimeError("Database service yielded no session.")


async def _load_session_blob(
    app: FastAPI,
    blob_service: BlobService,
    blob_id: uuid.UUID,
    actor: AuthContext,
    on_progress: Callable[[int, int], Awaitable[None]] | None = None,
) -> list[SessionIngestResultResponse]:
    """Load a normalized session blob in chunks, one transaction per chunk.

    Args:
        app: Application the chunk transactions open sessions against.
        blob_service: Blob service reading the blob.
        blob_id: Id of the blob.
        actor: Caller context.
        on_progress: Called with processed and total item counts per chunk.

    Returns:
        Result per line of the blob, in line order.
    """
    wall = time.perf_counter()
    cpu = time.process_time()
    _timings.clear()
    maxrss_before = _peak_rss_mb() if PROFILE else 0.0
    start_ts = time.time()
    rss_start = _current_rss_mb() if PROFILE else 0.0

    started = time.perf_counter()
    blob, data = await blob_service.read_own_blob(blob_id, actor=actor)
    _timings["blob_read"] = time.perf_counter() - started
    raw_size = len(data)

    results: list[SessionIngestResultResponse] = []
    iterator = _iter_lines(data, blob.media_type == GZIP_MEDIA_TYPE)
    while True:
        started = time.perf_counter()
        lines = await asyncio.to_thread(_pull_chunk, iterator)
        _timings["decompress"] += time.perf_counter() - started
        if not lines:
            break
        results.extend(await _load_lines(app, lines, actor))
        if on_progress is not None:
            await on_progress(len(results), len(results))
    del data

    final = results
    if PROFILE:
        total = time.perf_counter() - wall
        logger.warning(
            "BLOBLOAD items=%d blob_bytes=%d wall_s=%.3f cpu_s=%.3f "
            "maxrss_before_mb=%.0f maxrss_after_mb=%.0f start_ts=%.3f end_ts=%.3f "
            "rss_start_mb=%.1f timings=%s",
            len(final),
            raw_size,
            total,
            time.process_time() - cpu,
            maxrss_before,
            _peak_rss_mb(),
            start_ts,
            time.time(),
            rss_start,
            {key: round(value, 3) for key, value in sorted(_timings.items())},
        )
    return final


async def load_session_blob(
    app: FastAPI,
    blob_service: BlobService,
    blob_id: uuid.UUID,
    actor: AuthContext,
    on_progress: Callable[[int, int], Awaitable[None]] | None = None,
) -> list[SessionIngestResultResponse]:
    """Load a normalized session blob, optionally under cProfile.

    Args:
        app: Application the chunk transactions open sessions against.
        blob_service: Blob service reading the blob.
        blob_id: Id of the blob.
        actor: Caller context.
        on_progress: Called with processed and total item counts per chunk.

    Returns:
        Result per line of the blob, in line order.
    """
    if not os.environ.get("KITARU_LOAD_CPROFILE"):
        return await _load_session_blob(app, blob_service, blob_id, actor, on_progress)
    import cProfile
    import io
    import pstats

    profiler = cProfile.Profile()
    profiler.enable()
    try:
        return await _load_session_blob(app, blob_service, blob_id, actor, on_progress)
    finally:
        profiler.disable()
        out = io.StringIO()
        pstats.Stats(profiler, stream=out).sort_stats("tottime").print_stats(30)
        await asyncio.to_thread(
            Path(os.environ["KITARU_LOAD_CPROFILE"]).write_text, out.getvalue()
        )
