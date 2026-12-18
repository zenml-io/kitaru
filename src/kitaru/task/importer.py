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
"""Importer plugin contract and the import flow."""

import asyncio
import uuid
from collections import deque
from collections.abc import (
    AsyncGenerator,
    AsyncIterator,
    Awaitable,
    Callable,
    Generator,
    Iterable,
    Iterator,
)
from contextlib import aclosing
from decimal import Decimal
from pathlib import Path
from typing import Any, Protocol, TypeVar, runtime_checkable

import httpx
from pydantic import AwareDatetime, BaseModel, ConfigDict, Field, ValidationError

from kitaru.api_models.v1.imports import MAX_IMPORT_FAILURES, ImportFailure, ImportStats
from kitaru.api_models.v1.session import (
    SessionCreateRequest,
    SessionOrigin,
    SessionResponse,
    SessionStatus,
    TokenUsage,
)
from kitaru.api_models.v1.session_node import (
    NodeLink,
    NodeStatus,
    NodeType,
    SessionIngestOutcome,
    SessionIngestRequest,
    SessionIngestResult,
    SessionNodeCreateRequest,
)
from kitaru.api_models.v1.task import (
    ApiImportSourceSpec,
    BlobImportSourceSpec,
    ImportTaskDetails,
    ScriptPluginSpec,
)
from kitaru.client.api_client import KitaruAPIClient
from kitaru.client.exceptions import APIError
from kitaru.task.plugins import PluginLoadError, load_plugin_entrypoint, load_source_ref
from kitaru.task.session_bulk import (
    BULK_CHUNK_MAX_BYTES,
    BULK_CHUNK_MAX_NODES,
    BULK_CHUNK_MAX_SESSIONS,
    BULK_MAX_SINGLE_SESSION_BYTES,
    NODE_BATCH_SIZE,
    SESSION_BATCH_MAX_NODES,
    SESSION_BATCH_SIZE,
    compress_bulk_lines,
    ingest_node_batches,
    ingest_session_batch,
    ingest_sessions_individually,
    send_bulk_chunk,
    serialize_bulk_line,
    split_session_batches,
)
from kitaru.task.task_io import get_required_env, write_task_result

__all__ = [
    "MAX_IMPORT_FAILURES",
    "NODE_BATCH_SIZE",
    "Fetcher",
    "FetchingImporter",
    "ImportFailure",
    "ImportStats",
    "ImportedItem",
    "ImportedNode",
    "ImportedSession",
    "Importer",
    "Parser",
    "SessionImportError",
    "call_fetcher",
    "call_parser",
    "flatten_nodes",
    "gather_bounded",
    "ingest_session",
    "retry_rate_limited",
    "run",
    "session_request",
    "stream_bounded",
]

MAX_RATE_LIMIT_RETRIES = 10

T = TypeVar("T")

_LABEL = "Importer"
_FALLBACK_STATUS_CODES = frozenset(
    {
        httpx.codes.BAD_REQUEST,
        httpx.codes.REQUEST_ENTITY_TOO_LARGE,
        httpx.codes.UNPROCESSABLE_ENTITY,
    }
)


class SessionImportError(Exception):
    """Raised when a parser fails while starting or advancing."""


class ImportedNode(BaseModel):
    """Provider data normalized for node ingestion."""

    model_config = ConfigDict(extra="forbid")

    external_id: str
    parent_external_id: str | None = None
    links: list[NodeLink] = Field(default_factory=list)
    trace_id: str | None = None
    node_type: NodeType
    name: str
    status: NodeStatus
    error: str | None = None
    started_at: AwareDatetime | None = None
    ended_at: AwareDatetime | None = None
    input_text_selector: str | None = None
    output_text_selector: str | None = None
    system_prompt_selector: str | None = None
    reasoning_selectors: list[str] = Field(default_factory=list)
    inputs: Any
    outputs: Any
    requested_model: str | None = None
    model: str | None = None
    model_provider: str | None = None
    tokens: TokenUsage | None = None
    cost: Decimal | None = None
    model_params: dict[str, Any] | None = None
    tool_name: str | None = None
    subagent_id: str | None = None
    attributes: Any
    metadata: dict[str, Any] = Field(default_factory=dict)
    children: list["ImportedNode"] = Field(default_factory=list)


ImportedNode.model_rebuild()


class ImportedSession(BaseModel):
    """Provider data normalized for session ingestion."""

    model_config = ConfigDict(extra="forbid")

    status: SessionStatus
    name: str | None = None
    input_text_selector: str | None = None
    output_text_selector: str | None = None
    inputs: Any
    outputs: Any
    error: str | None = None
    started_at: AwareDatetime | None = None
    ended_at: AwareDatetime | None = None
    external_id: str
    metadata: dict[str, Any] = Field(default_factory=dict)
    framework: str | None = None
    nodes: list[ImportedNode]


ImportedItem = ImportedSession | ImportFailure

Parser = Callable[
    [bytes, dict[str, Any]], Iterator[ImportedItem] | AsyncIterator[ImportedItem]
]

Fetcher = Callable[[dict[str, Any]], Iterator[bytes] | AsyncIterator[bytes]]


@runtime_checkable
class Importer(Protocol):
    """Importer object."""

    def parse(
        self, payload: bytes, params: dict[str, Any]
    ) -> Iterator[ImportedItem] | AsyncIterator[ImportedItem]:
        """Parse one payload into imported items, sync or async."""
        ...


@runtime_checkable
class FetchingImporter(Importer, Protocol):
    """Importer object that also fetches payloads from a provider API."""

    def fetch(self, query: dict[str, Any]) -> Iterator[bytes] | AsyncIterator[bytes]:
        """Fetch payloads matching a query, sync or async."""
        ...


# TODO: Move gather_bounded and retry_rate_limited into a module importer
# implementations import, separate from the runtime in this module that calls
# them.
async def gather_bounded(
    awaitables: Iterable[Awaitable[T]], concurrency: int
) -> list[T]:
    """Await every awaitable with at most concurrency in flight, in input order.

    Args:
        awaitables: Awaitables to run.
        concurrency: Maximum number in flight at once.

    Returns:
        Results in input order.
    """
    semaphore = asyncio.Semaphore(concurrency)

    async def _run(awaitable: Awaitable[T]) -> T:
        async with semaphore:
            return await awaitable

    return list(await asyncio.gather(*(_run(item) for item in awaitables)))


async def stream_bounded(
    awaitables: Iterable[Awaitable[T]], concurrency: int
) -> AsyncGenerator[T, None]:
    """Yield each result in input order, starting at most concurrency ahead.

    Args:
        awaitables: Awaitables to run, consumed lazily.
        concurrency: Maximum number started ahead of the one being yielded.

    Yields:
        Results in input order.
    """
    iterator = iter(awaitables)
    pending: deque[asyncio.Task[T]] = deque()
    try:
        while True:
            while len(pending) < concurrency:
                try:
                    awaitable = next(iterator)
                except StopIteration:
                    break
                pending.append(asyncio.ensure_future(awaitable))
            if not pending:
                return
            yield await pending.popleft()
    finally:
        # Cancel whatever was started ahead when the consumer stops early or
        # an earlier awaitable fails, and wait for the cancellations to land.
        for task in pending:
            task.cancel()
        await asyncio.gather(*pending, return_exceptions=True)


async def retry_rate_limited(
    call: Callable[[], Awaitable[T]],
    get_retry_after: Callable[[Exception], float | None],
    max_retries: int = MAX_RATE_LIMIT_RETRIES,
) -> T:
    """Await a call, sleeping and retrying while it reports a rate limit.

    Args:
        call: Factory of the awaitable to run.
        get_retry_after: Seconds to wait when the exception is a rate limit,
            None when it is not.
        max_retries: Retries before the rate limit error propagates.

    Returns:
        Result of the call.
    """
    retries = 0
    while True:
        try:
            return await call()
        except Exception as exc:
            retry_after = get_retry_after(exc)
            if retry_after is None or retries >= max_retries:
                raise
            retries += 1
            await asyncio.sleep(retry_after)


async def _advance(iterator: Iterator[T] | AsyncIterator[T]) -> T:
    """Advance a sync or async iterator by one item.

    Raises:
        StopAsyncIteration: The iterator is exhausted.

    Returns:
        The next item.
    """
    if isinstance(iterator, AsyncIterator):
        return await anext(iterator)
    try:
        return next(iterator)
    except StopIteration:
        raise StopAsyncIteration from None


async def _close(iterator: Iterator[T] | AsyncIterator[T]) -> None:
    """Close a sync or async generator without waiting for garbage collection."""
    if isinstance(iterator, AsyncGenerator):
        await iterator.aclose()
    elif isinstance(iterator, Generator):
        iterator.close()


async def call_parser(
    parser: Parser, payload: bytes, params: dict[str, Any]
) -> AsyncGenerator[ImportedItem, None]:
    """Advance a parser one item at a time, wrapping any failure.

    Wrapping only the parser call would protect nothing, since a generator
    function runs no code until iterated. This wraps every step of the
    iteration instead.

    Args:
        parser: Parser callable, sync or async.
        payload: Raw payload bytes.
        params: Parameters passed to the parser.

    Raises:
        SessionImportError: The parser raised while starting or advancing, or
            yielded an item that is not an ImportedSession or ImportFailure.

    Yields:
        Imported items.
    """
    try:
        result = parser(payload, params)
        iterator = result if isinstance(result, AsyncIterator) else iter(result)
    except Exception as exc:
        raise SessionImportError(
            f"Parser raised an error: {type(exc).__name__}: {exc}"
        ) from exc
    try:
        while True:
            try:
                item = await _advance(iterator)
            except StopAsyncIteration:
                return
            except Exception as exc:
                raise SessionImportError(
                    f"Parser raised an error: {type(exc).__name__}: {exc}"
                ) from exc
            if not isinstance(item, ImportedSession | ImportFailure):
                raise SessionImportError(
                    f"Parser yielded an item that is not an ImportedSession or "
                    f"ImportFailure: {item!r}"
                )
            yield item
    finally:
        await _close(iterator)


async def call_fetcher(
    fetcher: Fetcher, query: dict[str, Any]
) -> AsyncGenerator[bytes, None]:
    """Advance a fetcher one payload at a time, wrapping any failure.

    Wrapping only the fetcher call would protect nothing, since a generator
    function runs no code until iterated. This wraps every step of the
    iteration instead.

    Args:
        fetcher: Fetcher callable, sync or async.
        query: Importer-defined selection of what to fetch.

    Raises:
        SessionImportError: The fetcher raised while starting or advancing,
            or yielded an item that is not bytes.

    Yields:
        Fetched payloads.
    """
    try:
        result = fetcher(query)
        iterator = result if isinstance(result, AsyncIterator) else iter(result)
    except Exception as exc:
        raise SessionImportError(
            f"Fetcher raised an error: {type(exc).__name__}: {exc}"
        ) from exc
    try:
        while True:
            try:
                payload = await _advance(iterator)
            except StopAsyncIteration:
                return
            except Exception as exc:
                raise SessionImportError(
                    f"Fetcher raised an error: {type(exc).__name__}: {exc}"
                ) from exc
            if not isinstance(payload, bytes):
                raise SessionImportError(
                    f"Fetcher yielded an item that is not bytes: {payload!r}"
                )
            yield payload
    finally:
        await _close(iterator)


def session_request(
    parsed: ImportedSession,
    agent_id: uuid.UUID | None,
    provider: str | None,
    origin: SessionOrigin = SessionOrigin.IMPORTED,
) -> SessionCreateRequest:
    """Build a session create request for one parsed import item.

    Args:
        parsed: Imported session.
        agent_id: Agent the session is created under, None resolves it from
            the task.
        provider: Source system named on the import.
        origin: Session origin.

    Returns:
        Session create request.
    """
    return SessionCreateRequest(
        agent_id=agent_id,
        origin=origin,
        status=parsed.status,
        name=parsed.name,
        input_text_selector=parsed.input_text_selector,
        output_text_selector=parsed.output_text_selector,
        inputs=parsed.inputs,
        outputs=parsed.outputs,
        error=parsed.error,
        started_at=parsed.started_at,
        ended_at=parsed.ended_at,
        external_id=parsed.external_id,
        metadata=parsed.metadata,
        imported_from=provider,
        framework=parsed.framework,
    )


def _node_request(
    node: ImportedNode, parent_external_id: str | None
) -> SessionNodeCreateRequest:
    """Convert an imported node to an ingest request."""
    return SessionNodeCreateRequest(
        external_id=node.external_id,
        parent_external_id=parent_external_id,
        links=node.links,
        trace_id=node.trace_id,
        node_type=node.node_type,
        name=node.name,
        status=node.status,
        error=node.error,
        started_at=node.started_at,
        ended_at=node.ended_at,
        input_text_selector=node.input_text_selector,
        output_text_selector=node.output_text_selector,
        system_prompt_selector=node.system_prompt_selector,
        reasoning_selectors=node.reasoning_selectors,
        inputs=node.inputs,
        outputs=node.outputs,
        requested_model=node.requested_model,
        model=node.model,
        model_provider=node.model_provider,
        tokens=node.tokens,
        cost=node.cost,
        model_params=node.model_params,
        tool_name=node.tool_name,
        subagent_id=node.subagent_id,
        attributes=node.attributes,
        metadata=node.metadata,
    )


def _reject_duplicate_external_ids(external_ids: Iterable[str]) -> None:
    """Raise SessionImportError when an external id repeats within a session."""
    seen: set[str] = set()
    for external_id in external_ids:
        if external_id in seen:
            raise SessionImportError(
                f"Imported node external id '{external_id}' is not unique "
                "within the session"
            )
        seen.add(external_id)


def flatten_nodes(nodes: list[ImportedNode]) -> list[SessionNodeCreateRequest]:
    """Flatten imported nodes into ingest requests, depth-first.

    A top-level node names its parent by ``parent_external_id`` and a nested
    node's parent is the node it nests under.

    Args:
        nodes: Top-level imported nodes.

    Raises:
        SessionImportError: The node tree contains a cycle, a nested node
            names a parent, or an external id repeats within the session.

    Returns:
        Flat session node create requests in depth-first order.
    """
    flattened: list[SessionNodeCreateRequest] = []

    active: set[int] = set()
    stack: list[tuple[ImportedNode, str | None, bool]] = [
        (node, node.parent_external_id, False) for node in reversed(nodes)
    ]
    while stack:
        node, parent_external_id, exiting = stack.pop()
        if exiting:
            active.remove(id(node))
            continue
        if id(node) in active:
            raise SessionImportError("Imported node tree contains a cycle")
        active.add(id(node))
        flattened.append(_node_request(node, parent_external_id))
        stack.append((node, parent_external_id, True))
        for child in reversed(node.children):
            if child.parent_external_id is not None:
                raise SessionImportError(
                    "Imported node nested under a parent cannot name another parent"
                )
            stack.append((child, node.external_id, False))
    _reject_duplicate_external_ids(request.external_id for request in flattened)
    return flattened


async def ingest_session(
    client: KitaruAPIClient,
    parsed: ImportedSession,
    agent_id: uuid.UUID | None,
    provider: str | None,
    origin: SessionOrigin = SessionOrigin.IMPORTED,
) -> SessionResponse | None:
    """Create a session and all its initial nodes atomically.

    Args:
        client: API client.
        parsed: Imported session.
        agent_id: Agent the session is created under, None resolves it from
            the task.
        provider: Source system named on the import. Required when initial
            nodes accompany a terminal session whose origin is not IMPORTED.
        origin: Session origin.

    Raises:
        APIError: Session creation or node ingestion failed.
        SessionImportError: The imported node tree is invalid.

    Returns:
        Created session, None only when the same agent already has a session
        with the requested source provider and external id.
    """
    request = SessionIngestRequest(
        session=session_request(parsed, agent_id, provider, origin),
        nodes=flatten_nodes(parsed.nodes),
    )
    return await _post_ingest(client, request)


async def _post_ingest(
    client: KitaruAPIClient, request: SessionIngestRequest
) -> SessionResponse | None:
    """Post one session ingest request, mapping a duplicate to None."""
    try:
        return await client.sessions.ingest(request)
    except APIError as exc:
        if exc.status_code == httpx.codes.CONFLICT:
            legacy_detail = (
                f"Session with imported_from '{request.session.imported_from}' "
                f"and external_id '{request.session.external_id}' "
                "is already registered"
            )
            if exc.code == "duplicate_session_external_id" or (
                exc.code is None and exc.detail == legacy_detail
            ):
                return None
        raise


async def _ingest_nodes(
    client: KitaruAPIClient, session_id: uuid.UUID, nodes: list[ImportedNode]
) -> None:
    """Flatten imported nodes and ingest them into a session in batches."""
    await ingest_node_batches(client, session_id, flatten_nodes(nodes))


def _resolve_importer(details: ImportTaskDetails) -> tuple[Parser, Fetcher | None]:
    """Load the parser and optional fetcher named by a task's plugin spec.

    The entrypoint is either a parse callable or an importer object exposing
    parse and, when it supports API imports, fetch.

    Args:
        details: Import task details.

    Raises:
        SessionImportError: The plugin file or module fails to import, the
            entrypoint is missing, or it is neither callable nor an importer.

    Returns:
        Parser and fetcher, None when the importer only parses uploads.
    """
    try:
        if isinstance(details.plugin, ScriptPluginSpec):
            path = Path(get_required_env("KITARU_TASK_PLUGIN_PATH"))
            entrypoint = load_plugin_entrypoint(path, details.plugin.entrypoint, _LABEL)
        else:
            entrypoint = load_source_ref(details.plugin.entrypoint, _LABEL)
    except PluginLoadError as exc:
        raise SessionImportError(str(exc)) from exc
    if isinstance(entrypoint, FetchingImporter):
        return entrypoint.parse, entrypoint.fetch
    if isinstance(entrypoint, Importer):
        return entrypoint.parse, None
    if callable(entrypoint):
        return entrypoint, None
    raise SessionImportError(
        f"{_LABEL} entrypoint '{details.plugin.entrypoint}' is neither callable "
        "nor an importer"
    )


async def _iter_payloads(
    details: ImportTaskDetails, fetcher: Fetcher | None
) -> AsyncGenerator[bytes, None]:
    """Yield the payloads to parse for a blob or API import source.

    Args:
        details: Import task details.
        fetcher: Importer fetcher, None when it only parses uploads.

    Raises:
        SessionImportError: The source is an API but the importer has no
            fetcher, or the fetcher raised while starting or advancing, or
            yielded an item that is not bytes.

    Yields:
        Raw payload bytes.
    """
    if isinstance(details.source, BlobImportSourceSpec):
        yield Path(get_required_env("KITARU_TASK_PAYLOAD_PATH")).read_bytes()
        return
    assert isinstance(details.source, ApiImportSourceSpec)
    if fetcher is None:
        raise SessionImportError(
            f"{_LABEL} entrypoint '{details.plugin.entrypoint}' does not fetch "
            "from an API"
        )
    query = details.source.query.model_dump(mode="json")
    async with aclosing(call_fetcher(fetcher, query)) as payloads:
        async for payload in payloads:
            yield payload


async def run(client: KitaruAPIClient, task_id: str) -> None:
    """Run the import flow: fetch, parse, and ingest sessions and nodes.

    Args:
        client: API client.
        task_id: Id of the importer task.

    Raises:
        SessionImportError: The task is not an importer task, the plugin
            fails to load, or the fetcher or parser crashes mid-stream.
    """
    task_uuid = uuid.UUID(task_id)
    spec = await client.tasks.get_spec(task_uuid)
    details = spec.details
    if not isinstance(details, ImportTaskDetails):
        raise SessionImportError(f"Task {task_id} is not an importer task")
    parser, fetcher = _resolve_importer(details)

    created = 0
    skipped = 0
    session_ids: dict[str, uuid.UUID] = {}
    failed = 0
    limit_reached = False
    failures: list[ImportFailure] = []
    line = 0
    # Entries keep the line order of failures; a parse failure carries no request.
    pending: list[
        tuple[int, ImportedItem, SessionIngestRequest | None, str | None]
    ] = []
    pending_ids: set[str] = set()
    pending_nodes = 0
    pending_bytes = 0
    bulk_supported = True
    bulk_probed = False
    batch_supported = True
    # At most one bulk HTTP request runs in flight while the worker parses and
    # compresses the next chunk, preserving session order and avoiding agent
    # lock contention.
    in_flight: (
        tuple[
            list[tuple[int, ImportedItem, SessionIngestRequest | None, str | None]],
            set[str],
            asyncio.Task[tuple[list[SessionIngestResult] | None, bool]],
        ]
        | None
    ) = None

    def _record_failure(failure: ImportFailure) -> None:
        nonlocal failed
        failed += 1
        if len(failures) < MAX_IMPORT_FAILURES:
            failures.append(failure)

    def _stats() -> ImportStats:
        return ImportStats(
            created=created,
            skipped=skipped,
            failed=failed,
            failures=failures,
            limit_reached=limit_reached,
        )

    def _is_chunk_full() -> bool:
        if bulk_supported:
            return (
                len(pending) >= BULK_CHUNK_MAX_SESSIONS
                or pending_nodes >= BULK_CHUNK_MAX_NODES
                or pending_bytes >= BULK_CHUNK_MAX_BYTES
            )
        return (
            len(pending) >= SESSION_BATCH_SIZE
            or pending_nodes >= SESSION_BATCH_MAX_NODES
        )

    async def _ingest_in_batches(
        requests: list[SessionIngestRequest],
    ) -> list[SessionIngestResult]:
        nonlocal batch_supported
        results: list[SessionIngestResult] = []
        for batch in split_session_batches(requests):
            batch_results: list[SessionIngestResult] | None = None
            if batch_supported:
                try:
                    batch_results = await ingest_session_batch(client, batch)
                except APIError as exc:
                    if exc.status_code not in _FALLBACK_STATUS_CODES:
                        raise
                    # Pre-commit payload/validation rejections retry one session
                    # at a time so each session reports on its own without
                    # re-posting committed chunks on 5xx or amplifying fatal
                    # task/auth errors.
                    batch_results = None
                else:
                    batch_supported = batch_results is not None
            if batch_results is None:
                batch_results = await ingest_sessions_individually(client, batch)
            results.extend(batch_results)
        return results

    def _apply_results(
        entries: list[
            tuple[int, ImportedItem, SessionIngestRequest | None, str | None]
        ],
        results: list[SessionIngestResult],
    ) -> None:
        nonlocal created, skipped
        result_iterator = iter(results)
        for entry_line, entry, request, _ in entries:
            if request is None:
                assert isinstance(entry, ImportFailure)
                _record_failure(entry)
                continue
            assert isinstance(entry, ImportedSession)
            result = next(result_iterator)
            if result.outcome == SessionIngestOutcome.FAILED:
                _record_failure(
                    ImportFailure(
                        line=entry_line,
                        external_id=entry.external_id,
                        error=result.error or "",
                    )
                )
            elif result.outcome == SessionIngestOutcome.DUPLICATE:
                skipped += 1
            else:
                assert result.session_id is not None
                created += 1
                session_ids[entry.external_id] = result.session_id

    async def _send_bulk_task(
        compressed: bytes,
    ) -> tuple[list[SessionIngestResult] | None, bool]:
        try:
            results = await send_bulk_chunk(client, compressed)
        except APIError as exc:
            if exc.status_code not in _FALLBACK_STATUS_CODES:
                raise
            return None, True
        return results, results is not None

    async def _drain_in_flight() -> None:
        nonlocal in_flight, bulk_supported, bulk_probed
        if in_flight is None:
            return
        entries, _, task = in_flight
        in_flight = None
        results, still_supported = await task
        if not still_supported:
            bulk_supported = False
        elif results is not None:
            bulk_probed = True
        if results is None:
            requests = [request for _, _, request, _ in entries if request is not None]
            results = await _ingest_in_batches(requests)
        _apply_results(entries, results)

    async def _flush(*, overlap: bool = False) -> None:
        nonlocal in_flight, pending_nodes, pending_bytes
        if not pending:
            if not overlap:
                await _drain_in_flight()
            return
        entries = list(pending)
        entry_ids = set(pending_ids)
        pending.clear()
        pending_ids.clear()
        pending_nodes = 0
        pending_bytes = 0
        requests = [request for _, _, request, _ in entries if request is not None]
        if not requests:
            await _drain_in_flight()
            _apply_results(entries, [])
            return
        if bulk_supported:
            bulk_lines = [
                serialized
                if serialized is not None
                else serialize_bulk_line(entry_line, request)
                for entry_line, _, request, serialized in entries
                if request is not None
            ]
            # Compress in a worker thread while any previous chunk runs on the
            # server, then wait for that chunk before launching this one.
            compressed = await asyncio.to_thread(compress_bulk_lines, bulk_lines)
            await _drain_in_flight()
            if bulk_supported:
                task = asyncio.create_task(_send_bulk_task(compressed))
                in_flight = (entries, entry_ids, task)
                if overlap and bulk_probed:
                    await asyncio.sleep(0)
                else:
                    await _drain_in_flight()
                return
        await _drain_in_flight()
        results = await _ingest_in_batches(requests)
        _apply_results(entries, results)

    try:
        # Close the generators explicitly on an early stop so a fetcher
        # cancels its in-flight requests before the result is written.
        async with aclosing(_iter_payloads(details, fetcher)) as payloads:
            async for payload in payloads:
                async with aclosing(
                    call_parser(parser, payload, details.params)
                ) as items:
                    async for item in items:
                        line += 1
                        if in_flight is not None and line % 64 == 0:
                            await asyncio.sleep(0)
                        if isinstance(item, ImportFailure):
                            pending.append((line, item, None, None))
                            if _is_chunk_full():
                                await _flush(overlap=True)
                            continue
                        # A session this run already created takes the
                        # nodes of a repeated item instead of being created
                        # again; check this before max_sessions so follow-up
                        # lines for the last allowed session are not dropped.
                        if in_flight is not None and item.external_id in in_flight[1]:
                            await _drain_in_flight()
                        if item.external_id in pending_ids:
                            await _flush(overlap=False)
                        session_id = session_ids.get(item.external_id)
                        if session_id is not None:
                            await _flush(overlap=False)
                            try:
                                await _ingest_nodes(client, session_id, item.nodes)
                            except APIError as exc:
                                _record_failure(
                                    ImportFailure(
                                        line=line,
                                        external_id=item.external_id,
                                        error=str(exc),
                                    )
                                )
                                continue
                            skipped += 1
                            continue
                        # Pending and in-flight sessions may still turn out to
                        # be duplicates or failures, so the limit is only
                        # judged on stored ones.
                        if details.max_sessions is not None:
                            in_flight_count = (
                                len(in_flight[1]) if in_flight is not None else 0
                            )
                            if (
                                created + in_flight_count + len(pending_ids)
                                >= details.max_sessions
                            ):
                                await _drain_in_flight()
                                if created >= details.max_sessions:
                                    limit_reached = True
                                    break
                                if created + len(pending_ids) >= details.max_sessions:
                                    await _flush(overlap=False)
                                    if created >= details.max_sessions:
                                        limit_reached = True
                                        break
                        try:
                            request = SessionIngestRequest(
                                session=session_request(
                                    item, details.agent_id, details.provider
                                ),
                                nodes=flatten_nodes(item.nodes),
                            )
                        except (ValidationError, SessionImportError, ValueError) as exc:
                            pending.append(
                                (
                                    line,
                                    ImportFailure(
                                        line=line,
                                        external_id=item.external_id,
                                        error=str(exc),
                                    ),
                                    None,
                                    None,
                                )
                            )
                            if _is_chunk_full():
                                await _flush(overlap=True)
                            continue
                        serialized_line: str | None = None
                        if bulk_supported:
                            serialized_line = serialize_bulk_line(line, request)
                            line_bytes = len(serialized_line.encode("utf-8"))
                            if line_bytes > BULK_MAX_SINGLE_SESSION_BYTES:
                                # Route a single oversized session directly so
                                # valid large traces do not hit the bulk cap.
                                await _flush(overlap=False)
                                single_results = await ingest_sessions_individually(
                                    client, [request]
                                )
                                _apply_results(
                                    [(line, item, request, None)], single_results
                                )
                                continue
                            if (
                                pending
                                and pending_bytes + line_bytes + 1
                                > BULK_CHUNK_MAX_BYTES
                            ):
                                await _flush(overlap=True)
                            pending_bytes += line_bytes + 1
                        pending.append((line, item, request, serialized_line))
                        pending_ids.add(item.external_id)
                        pending_nodes += len(request.nodes)
                        if _is_chunk_full():
                            await _flush(overlap=True)
                if limit_reached:
                    break
        await _flush(overlap=False)
    except SessionImportError as exc:
        await _flush(overlap=False)
        _record_failure(ImportFailure(line=line + 1, external_id=None, error=str(exc)))
        write_task_result(_stats())
        raise
    finally:
        if in_flight is not None:
            _, _, task = in_flight
            in_flight = None
            if not task.done():
                task.cancel()
            await asyncio.gather(task, return_exceptions=True)

    write_task_result(_stats())
