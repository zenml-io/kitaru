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
import math
import os
import time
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
from contextvars import ContextVar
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
    MAX_INITIAL_NODES,
    NodeLink,
    NodeStatus,
    NodeType,
    SessionIngestRequest,
    SessionNodeBatchRequest,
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

NODE_BATCH_SIZE = 200
# A single import should not fill the default five-connection pool.
# Allocating a session number briefly requires a second connection.
_MAX_CONCURRENT_INGESTS = 4
MAX_RATE_LIMIT_RETRIES = 10
# Time kept free before the worker kills the process, for canceling running
# requests and writing the result.
RATE_LIMIT_TIMEOUT_MARGIN_SECONDS = 15
_FALLBACK_RETRY_AFTER_SECONDS = 60.0

T = TypeVar("T")

_RATE_LIMIT_DEADLINE: ContextVar[float | None] = ContextVar(
    "kitaru_importer_rate_limit_deadline", default=None
)

_LABEL = "Importer"


class SessionImportError(Exception):
    """Raised when a parser fails while starting or advancing."""


class _SessionTooLarge(SessionImportError):
    """A single trace exceeds the atomic ingest limit."""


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

    An error is raised when its turn comes. After the rate-limit deadline has
    passed, the error of any later awaitable that failed is raised while the
    next one in order is still running. Results stay in input order, and when
    nothing has failed the next result is still awaited. With no deadline set,
    every error waits for its turn.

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
            head = pending[0]
            # Skip asyncio.wait when there is nothing to wait for. It yields
            # to the event loop, which would start a newly queued task before
            # an already known error is raised.
            if not head.done():
                deadline = _RATE_LIMIT_DEADLINE.get()
                timeout = (
                    None
                    if deadline is None
                    else max(deadline - asyncio.get_running_loop().time(), 0)
                )
                # Hold later errors until the deadline, since the head can
                # still finish and its result can be saved before then.
                if timeout is None or timeout > 0:
                    await asyncio.wait({head}, timeout=timeout)
                while not head.done():
                    for task in pending:
                        if task.done():
                            task.result()
                    await asyncio.wait(
                        [task for task in pending if not task.done()],
                        return_when=asyncio.FIRST_COMPLETED,
                    )
            pending.popleft()
            yield head.result()
    finally:
        # Cancel whatever is still pending when the consumer stops early or
        # an awaitable fails, and wait for the cancellations to land.
        for task in pending:
            task.cancel()
        await asyncio.gather(*pending, return_exceptions=True)


async def retry_rate_limited(
    call: Callable[[], Awaitable[T]],
    get_retry_after: Callable[[Exception], float | None],
    max_retries: int = MAX_RATE_LIMIT_RETRIES,
) -> T:
    """Await a call, sleeping and retrying while it reports a rate limit.

    The first call is never given a deadline. When a rate-limit deadline is
    set, a wait that would pass it re-raises the rate-limit error without
    sleeping, and a later attempt is cancelled at the deadline so that same
    error is raised instead of a timeout. A TimeoutError raised by the call
    itself still propagates. With no deadline set, retries continue until
    max_retries is exhausted.

    Args:
        call: Factory of the awaitable to run.
        get_retry_after: Seconds to wait when the exception is a rate limit,
            None when it is not. A NaN, infinite, or negative wait is replaced
            by 60 seconds.
        max_retries: Retries before the rate limit error propagates.

    Returns:
        Result of the call.
    """
    retries = 0
    last_error: Exception | None = None
    while True:
        # Only a retry is cut off, so a slow first call keeps running.
        scope = asyncio.timeout_at(_RATE_LIMIT_DEADLINE.get() if last_error else None)
        try:
            async with scope:
                return await call()
        except Exception as exc:
            if last_error and scope.expired() and isinstance(exc, TimeoutError):
                raise last_error from None
            retry_after = get_retry_after(exc)
            if retry_after is None or retries >= max_retries:
                raise
            if not math.isfinite(retry_after) or retry_after < 0:
                retry_after = _FALLBACK_RETRY_AFTER_SECONDS
            deadline = _RATE_LIMIT_DEADLINE.get()
            now = asyncio.get_running_loop().time()
            if deadline is not None and now + retry_after > deadline:
                raise
            last_error = exc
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
            or yielded an item that is not bytes. A SessionImportError raised
            by the fetcher is re-raised unchanged so user-facing messages stay
            intact.

    Yields:
        Fetched payloads.
    """
    try:
        result = fetcher(query)
        iterator = result if isinstance(result, AsyncIterator) else iter(result)
    except SessionImportError:
        raise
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
            except SessionImportError:
                raise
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


def _check_node_ids(nodes: list[SessionNodeCreateRequest]) -> None:
    """Reject self-references and duplicate IDs before writing any batches."""
    seen: set[str] = set()
    for node in nodes:
        external_id = node.external_id
        if node.parent_external_id == external_id or any(
            link.external_id == external_id for link in node.links
        ):
            raise SessionImportError("An imported node cannot reference itself")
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
    _check_node_ids(flattened)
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
    return await _create_session(
        client,
        session_request(parsed, agent_id, provider, origin),
        flatten_nodes(parsed.nodes),
    )


async def _create_session(
    client: KitaruAPIClient,
    session: SessionCreateRequest,
    nodes: list[SessionNodeCreateRequest],
) -> SessionResponse | None:
    """Write a validated tree atomically, skipping existing external ids."""
    if len(nodes) > MAX_INITIAL_NODES:
        raise _SessionTooLarge(
            f"An imported session can have at most {MAX_INITIAL_NODES} initial nodes"
        )
    request = SessionIngestRequest(session=session, nodes=nodes)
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
    client: KitaruAPIClient,
    session_id: uuid.UUID,
    requests: list[SessionNodeCreateRequest],
) -> None:
    """Append validated nodes to a session in batches."""
    for start in range(0, len(requests), NODE_BATCH_SIZE):
        batch = requests[start : start + NODE_BATCH_SIZE]
        await client.sessions.ingest_nodes(
            session_id, SessionNodeBatchRequest(nodes=batch)
        )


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


def _get_seconds_left(timeout_seconds: float) -> float:
    """Return the seconds until the worker kills the task process.

    Args:
        timeout_seconds: Fallback when KITARU_TASK_DEADLINE is missing or is
            not a finite number.

    Returns:
        Seconds left, negative when the deadline has already passed.
    """
    try:
        deadline = float(os.environ.get("KITARU_TASK_DEADLINE", ""))
    except ValueError:
        return timeout_seconds
    if not math.isfinite(deadline):
        return timeout_seconds
    return deadline - time.time()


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
    seconds_left = _get_seconds_left(spec.timeout_seconds)
    loop = asyncio.get_running_loop()
    _RATE_LIMIT_DEADLINE.set(
        loop.time() + seconds_left - RATE_LIMIT_TIMEOUT_MARGIN_SECONDS
    )
    details = spec.details
    if not isinstance(details, ImportTaskDetails):
        raise SessionImportError(f"Task {task_id} is not an importer task")
    parser, fetcher = _resolve_importer(details)

    session_ids: dict[str, uuid.UUID] = {}
    pending: dict[asyncio.Task[None], str] = {}
    skipped = 0
    failed = 0
    limit_reached = False
    failures: dict[int, ImportFailure] = {}
    line = 0

    def _record_failure(index: int, failure: ImportFailure) -> None:
        nonlocal failed
        failed += 1
        # Uploads can finish out of order. Sample the earliest items, even
        # when a parser supplies its own line numbers within each payload.
        failures[index] = failure
        if len(failures) > MAX_IMPORT_FAILURES:
            del failures[max(failures)]

    def _stats(fatal_error: str | None = None) -> ImportStats:
        return ImportStats(
            created=len(session_ids),
            skipped=skipped,
            failed=failed,
            failures=[failures[i] for i in sorted(failures)],
            limit_reached=limit_reached,
            fatal_error=fatal_error,
        )

    async def _ingest(
        key: str,
        request: SessionCreateRequest | None,
        nodes: list[SessionNodeCreateRequest],
        index: int,
        previous: asyncio.Task[None] | None,
    ) -> None:
        nonlocal skipped
        if previous is not None:
            await previous
        try:
            # A repeated item appends to this run's session only after its
            # preceding write finishes. A failed create leaves it free to retry.
            session_id = session_ids.get(key)
            if session_id is not None:
                await _ingest_nodes(client, session_id, nodes)
                skipped += 1
                return
            assert request is not None
            session = await _create_session(client, request, nodes)
        except (APIError, _SessionTooLarge) as exc:
            _record_failure(
                index,
                ImportFailure(line=index, external_id=key, error=str(exc)),
            )
            return
        if session is None:
            skipped += 1
        else:
            session_ids[key] = session.id

    def _at_capacity() -> bool:
        if len(pending) >= _MAX_CONCURRENT_INGESTS:
            return True
        if details.max_sessions is None:
            return False
        # Each distinct id can create at most one session, even when a
        # later item retries a failed write. Updates need no reservation.
        creating = {key for key in pending.values() if key not in session_ids}
        return len(session_ids) + len(creating) >= details.max_sessions

    async def _wait_for_upload() -> None:
        done, _ = await asyncio.wait(pending, return_when=asyncio.FIRST_COMPLETED)
        for task in done:
            del pending[task]
            task.result()

    async def _submit_items(uploads: asyncio.TaskGroup) -> None:
        nonlocal line, limit_reached
        limit = details.max_sessions
        async with aclosing(_iter_payloads(details, fetcher)) as payloads:
            async for payload in payloads:
                async with aclosing(
                    call_parser(parser, payload, details.params)
                ) as items:
                    async for item in items:
                        line += 1
                        if isinstance(item, ImportFailure):
                            _record_failure(line, item)
                            continue
                        if limit is not None and len(session_ids) >= limit:
                            limit_reached = True
                            return
                        # Validate before dispatch so a malformed tree stops the
                        # source without cancelling earlier uploads.
                        key = item.external_id
                        try:
                            nodes = flatten_nodes(item.nodes)
                            request = (
                                None
                                if key in session_ids
                                else session_request(
                                    item, details.agent_id, details.provider
                                )
                            )
                        except ValidationError as exc:
                            # Do not expose the trace contents in the failure sample.
                            reason = exc.errors(include_input=False)[0]["msg"]
                            raise SessionImportError(
                                f"Invalid imported session: {reason}"
                            ) from exc
                        # Chain only colliding ids within the bounded window.
                        previous = next(
                            (t for t in reversed(pending) if pending[t] == key), None
                        )
                        task = uploads.create_task(
                            _ingest(key, request, nodes, line, previous)
                        )
                        pending[task] = key
                        while pending and _at_capacity():
                            await _wait_for_upload()

    fatal: SessionImportError | None = None
    try:
        async with asyncio.TaskGroup() as uploads:
            try:
                await _submit_items(uploads)
            except SessionImportError as exc:
                # Let earlier uploads finish before writing the partial result.
                fatal = exc
            # TaskGroup alone treats cancelled children as successful exits.
            while pending:
                await _wait_for_upload()
    except ExceptionGroup as errors:
        # The task process reports str(exc). Preserve the upload error rather
        # than replacing it with the task group's generic message.
        raise errors.exceptions[0] from errors

    if fatal is not None:
        _record_failure(line + 1, ImportFailure(line=line + 1, error=str(fatal)))
        write_task_result(_stats(fatal_error=str(fatal)))
        raise fatal

    write_task_result(_stats())
