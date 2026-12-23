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
"""Langfuse API read layer."""

import asyncio
import json
from collections import deque
from collections.abc import AsyncGenerator, Awaitable, Callable, Iterable, Mapping
from contextlib import aclosing
from dataclasses import dataclass, field
from datetime import datetime
from functools import partial
from typing import Any, TypeVar

import httpx
from langfuse import get_client
from langfuse.api import NotFoundError, ObservationV2
from langfuse.api.core import ApiError, RequestOptions
from pydantic import BaseModel, ConfigDict

from kitaru.api_models.v1.imports import ImportFailure, ImportQuery
from kitaru.task.import_context import get_import_context
from kitaru.task.import_progress import waits_out_rate_limits
from kitaru.task.importer import retry_rate_limited, stream_bounded

from .importer import InvalidImport, get_source_instance

__all__ = [
    "OBSERVATION_LIMIT",
    "TRACES_PER_READ",
    "CursorLoopError",
    "FetchedTrace",
    "LangfuseAuthError",
    "LangfuseReadError",
    "fetch",
    "fetch_trace",
    "fetch_traces",
    "serialize_trace",
    "wait_for_trace",
]

T = TypeVar("T")

_POLL_INTERVAL = 2.0
# The SDK would retry a 429 twice after the wait it asks for, hidden from
# import progress and the preflight, so `_call_with_retries` owns every retry.
_REQUEST_OPTIONS: RequestOptions = {"timeout_in_seconds": 60, "max_retries": 0}
_FAIL_FAST_OPTIONS: RequestOptions = {"timeout_in_seconds": 10, "max_retries": 0}
_DEFAULT_RETRY_AFTER = 60.0
_OBSERVATION_FIELDS = "core,basic,time,io,metadata,model,usage,prompt,trace_context"
OBSERVATION_LIMIT = 500
_JOIN_PARAMS = ("join_on", "join_key", "join_path")
_EXPAND_METADATA = {"attributes", "resourceAttributes"}
# Traces a batched window read requests at once.
TRACES_PER_READ = 50
# Characters of trace ids and expanded metadata keys a batched read may
# carry, so its query string stays well under common URL length limits.
_MAX_READ_QUERY_LENGTH = 3000
_TRANSIENT_RETRIES = 3
# Matches the attempts the SDK's own retries used to add, since a discovery
# read that runs out of rate-limit retries fails the whole import.
_RATE_LIMIT_RETRIES = 30
# Request timeouts and lock conflicts, which the SDK used to retry.
_TRANSIENT_STATUS_CODES = frozenset({408, 409})
_TRANSIENT_BACKOFF_SECONDS = 1.0
_AUTH_STATUS_CODES = frozenset({401, 403})


class LangfuseAuthError(Exception):
    """Raised when Langfuse rejects the API credentials."""


class CursorLoopError(Exception):
    """Raised when observation pagination returns a cursor it already returned."""


class LangfuseReadError(Exception):
    """Raised when a Langfuse read fails in a way no retry or skip can recover."""


def _describe_error(exc: Exception) -> str:
    """Summarize a failed read without the provider response or request details.

    Args:
        exc: Exception a Langfuse read raised.

    Returns:
        Short reason, such as an HTTP status or the exception type.
    """
    if not isinstance(exc, ApiError):
        return type(exc).__name__
    if exc.status_code == 429:
        return f"HTTP {exc.status_code} (rate limit retries exhausted)"
    return f"HTTP {exc.status_code}"


def _is_auth_error(exc: BaseException) -> bool:
    """Tell whether an exception is Langfuse rejecting the credentials."""
    return isinstance(exc, ApiError) and exc.status_code in _AUTH_STATUS_CODES


def _is_transient(exc: Exception) -> bool:
    """Tell whether a failed read may succeed when repeated."""
    if isinstance(exc, ApiError):
        return exc.status_code is not None and (
            exc.status_code >= 500 or exc.status_code in _TRANSIENT_STATUS_CODES
        )
    return isinstance(exc, httpx.TransportError)


def _get_request_options() -> RequestOptions:
    """Return the SDK request options for reads in the current context."""
    return _REQUEST_OPTIONS if waits_out_rate_limits() else _FAIL_FAST_OPTIONS


async def _call_with_retries(call: Callable[[], Awaitable[T]]) -> T:
    """Await a read, waiting out rate limits and retrying transient failures.

    Args:
        call: Factory of the awaitable to run.

    Returns:
        Result of the call.
    """
    attempt = 0
    while True:
        try:
            return await retry_rate_limited(
                call,
                get_retry_after,
                max_retries=_RATE_LIMIT_RETRIES,
                # Retried below together with the SDK's own error types.
                max_transient_retries=0,
            )
        except Exception as exc:
            if not _is_transient(exc) or attempt >= _TRANSIENT_RETRIES:
                raise
        await asyncio.sleep(_TRANSIENT_BACKOFF_SECONDS * 2**attempt)
        attempt += 1


def get_retry_after(exc: Exception) -> float | None:
    """Return the rate-limit wait in seconds, or None for other errors."""
    if not isinstance(exc, ApiError) or exc.status_code != 429:
        return None
    body = exc.body if isinstance(exc.body, dict) else {}
    details = body.get("details")
    retry_after = (
        details.get("retryAfterSeconds") if isinstance(details, dict) else None
    )
    if retry_after is None:
        retry_after = (exc.headers or {}).get("retry-after")
    try:
        delay = float(retry_after) if retry_after is not None else _DEFAULT_RETRY_AFTER
        return delay if 0 <= delay < float("inf") else _DEFAULT_RETRY_AFTER
    except (TypeError, ValueError):
        return _DEFAULT_RETRY_AFTER


def _is_root(observation: ObservationV2) -> bool:
    """Identify application roots without mistaking missing parents for roots."""
    return observation.is_root_observation is True or (
        observation.is_root_observation is None
        and observation.parent_observation_id is None
    )


def _decode_io(value: Any) -> Any:
    """Prepare v2 raw I/O for one JSON decode by the parser."""
    if isinstance(value, str):
        try:
            decoded = json.loads(value)
        except ValueError:
            pass
        else:
            # The parser decodes quoted strings itself. Decoding them here
            # too would turn JSON-looking source text into an object or list.
            return value if isinstance(decoded, str) else decoded
    return value


class FetchedTrace(BaseModel):
    """A trace reconstructed from all pages of the observations API."""

    id: str
    observations: list[ObservationV2]

    @property
    def session_id(self) -> str | None:
        """Return the session id supplied by the trace's observations."""
        return next(
            (row.session_id for row in self.observations if row.session_id), None
        )

    @property
    def started_at(self) -> datetime | None:
        """Return the earliest available observation start time."""
        return min((row.start_time for row in self.observations), default=None)

    def to_payload(self) -> dict[str, Any]:
        """Build a parser trace record, using only actual roots for trace I/O."""
        roots = [row for row in self.observations if row.is_root_observation is True]
        roots = roots or [row for row in self.observations if _is_root(row)]
        root = roots[0] if len(roots) == 1 else None
        rows = []
        for observation in self.observations:
            row = observation.model_dump(mode="json", by_alias=True)
            row["input"] = _decode_io(row.get("input"))
            row["output"] = _decode_io(row.get("output"))
            row["traceTags"] = row.get("tags")
            row["traceRelease"] = row.get("release")
            rows.append(row)
        return {
            "id": self.id,
            "sessionId": self.session_id,
            "input": _decode_io(root.input) if root else None,
            "output": _decode_io(root.output) if root else None,
            "observations": rows,
        }


async def _iter_observation_pages(
    *,
    fields: str = _OBSERVATION_FIELDS,
    expand_metadata: set[str] | None = None,
    **filters: Any,
) -> AsyncGenerator[list[ObservationV2], None]:
    """Yield every cursor page matching the observation filters, in API order.

    Args:
        fields: Observation field groups to read.
        expand_metadata: Metadata keys whose values are returned untruncated.
        **filters: Observation filters passed to the API.

    Raises:
        CursorLoopError: Langfuse returned a cursor it already returned.

    Yields:
        Observations of one page.
    """
    api = get_client().async_api
    cursor: str | None = None
    seen_cursors: set[str] = set()
    while True:
        response = await _call_with_retries(
            partial(
                api.observations.get_many,
                fields=fields,
                expand_metadata=",".join(sorted(expand_metadata or _EXPAND_METADATA)),
                limit=OBSERVATION_LIMIT,
                cursor=cursor,
                request_options=_get_request_options(),
                **filters,
            )
        )
        yield response.data
        cursor = response.meta.cursor
        if cursor is None:
            return
        if cursor in seen_cursors:
            raise CursorLoopError("Langfuse returned the same observation cursor twice")
        seen_cursors.add(cursor)


async def _list_observations(
    *,
    fields: str = _OBSERVATION_FIELDS,
    expand_metadata: set[str] | None = None,
    **filters: Any,
) -> list[ObservationV2]:
    """Read every cursor page matching the observation filters, oldest first."""
    observations: dict[tuple[str | None, str], ObservationV2] = {}
    async with aclosing(
        _iter_observation_pages(
            fields=fields, expand_metadata=expand_metadata, **filters
        )
    ) as pages:
        async for page in pages:
            observations.update(((row.trace_id, row.id), row) for row in page)
    return sorted(observations.values(), key=lambda row: (row.start_time, row.id))


@dataclass
class _WindowScan:
    """Per-trace grouping context of every observation listed in a window.

    Attributes:
        first_seen: Start time and id of each trace's earliest observation.
        sessions: Key and session id of each trace's earliest observation
            naming one.
        projects: Project ids the observations name.
        metadata_keys: Custom metadata keys of each trace that has some.
    """

    first_seen: dict[str, tuple[datetime, str]] = field(default_factory=dict)
    sessions: dict[str, tuple[tuple[datetime, str], str]] = field(default_factory=dict)
    projects: set[str] = field(default_factory=set)
    metadata_keys: dict[str, set[str]] = field(default_factory=dict)

    def add(self, row: ObservationV2) -> None:
        """Record one listed observation.

        Args:
            row: Observation listed in the window.
        """
        if not row.trace_id:
            return
        if row.project_id:
            self.projects.add(row.project_id)
        key = (row.start_time, row.id)
        current = self.first_seen.get(row.trace_id)
        if current is None or key < current:
            self.first_seen[row.trace_id] = key
        if row.session_id:
            named = self.sessions.get(row.trace_id)
            if named is None or key < named[0]:
                self.sessions[row.trace_id] = (key, row.session_id)
        custom = (row.metadata or {}).keys() - _EXPAND_METADATA
        if custom:
            self.metadata_keys.setdefault(row.trace_id, set()).update(custom)

    def get_trace_ids(self) -> list[str]:
        """Return the trace ids ordered by their earliest listed observation."""
        return sorted(self.first_seen, key=self.first_seen.__getitem__)

    def get_groups(self) -> dict[str, str]:
        """Return the session id the listing names for each trace naming one."""
        return {trace_id: named[1] for trace_id, named in self.sessions.items()}

    def get_metadata_keys(self, trace_ids: list[str]) -> set[str]:
        """Return the custom metadata keys the listing shows for some traces."""
        return set().union(*(self.metadata_keys.get(item, ()) for item in trace_ids))


async def _scan_window(since: datetime, until: datetime) -> _WindowScan:
    """List the traces with an observation starting in a window.

    Keeps only per-trace context, so memory grows with the number of traces
    rather than with their observations. Metadata is listed truncated, only
    to learn which keys the trace reads must expand.

    Args:
        since: Start of the window.
        until: End of the window.

    Returns:
        The scan.
    """
    scan = _WindowScan()
    async with aclosing(
        _iter_observation_pages(
            fields="core,basic,metadata", from_start_time=since, to_start_time=until
        )
    ) as pages:
        async for page in pages:
            for row in page:
                scan.add(row)
    return scan


def _split_reads(
    groups: Iterable[list[str]], metadata_keys: Mapping[str, set[str]]
) -> list[list[str]]:
    """Cut trace ids into batched reads, keeping each group in one read if it fits.

    A read holds at most TRACES_PER_READ traces, and its trace ids and
    expanded metadata keys stay within _MAX_READ_QUERY_LENGTH characters.

    Args:
        groups: Trace ids in read order, those of one session together.
        metadata_keys: Custom metadata keys of each trace that has some.

    Returns:
        Trace ids of each read, in read order.
    """
    reads: list[list[str]] = []
    current: list[str] = []
    keys: set[str] = set()
    length = 0
    for group in groups:
        if current and len(current) + len(group) > TRACES_PER_READ:
            reads.append(current)
            current, keys, length = [], set(), 0
        for trace_id in group:
            added = metadata_keys.get(trace_id, set()) - keys
            size = len(json.dumps(trace_id)) + sum(len(key) + 1 for key in added)
            if current and (
                len(current) >= TRACES_PER_READ
                or length + size > _MAX_READ_QUERY_LENGTH
            ):
                reads.append(current)
                current, keys, length = [], set(), 0
                added = metadata_keys.get(trace_id, set())
                size = len(json.dumps(trace_id)) + sum(len(key) + 1 for key in added)
            current.append(trace_id)
            keys |= added
            length += size
    if current:
        reads.append(current)
    return reads


async def _list_trace_observations(
    trace_ids: list[str], **options: Any
) -> dict[str, list[ObservationV2]]:
    """Read every observation of several exact traces, oldest first.

    Args:
        trace_ids: Langfuse trace ids.
        **options: Field and metadata options of the read.

    Returns:
        Observations of each trace, none for a trace without observations.
    """
    trace_filter = json.dumps(
        [
            {
                "type": "stringOptions",
                "column": "traceId",
                "operator": "any of",
                "value": trace_ids,
            }
        ]
    )
    grouped: dict[str, list[ObservationV2]] = {trace_id: [] for trace_id in trace_ids}
    for row in await _list_observations(filter=trace_filter, **options):
        if row.trace_id in grouped:
            grouped[row.trace_id].append(row)
    return grouped


async def fetch_traces(
    trace_ids: list[str], metadata_keys: set[str]
) -> list[FetchedTrace]:
    """Fetch every observation of several exact traces with batched requests.

    Reads exactly what fetch_trace reads for each trace, with requests that
    scale with the observations rather than with the traces.

    Args:
        trace_ids: Langfuse trace ids.
        metadata_keys: Custom metadata keys the traces are expected to have.

    Returns:
        Reconstructed traces in the given order, empty while no observations
        are available.
    """
    expanded = _EXPAND_METADATA | metadata_keys
    observations = await _list_trace_observations(trace_ids, expand_metadata=expanded)
    found = _get_metadata_keys([row for rows in observations.values() for row in rows])
    if not found <= expanded:
        # v2 truncates values of unexpanded keys, and observations outside
        # the window may carry keys the window listing did not show.
        observations = await _list_trace_observations(
            trace_ids, expand_metadata=expanded | found
        )
    return [
        FetchedTrace(id=trace_id, observations=observations[trace_id])
        for trace_id in trace_ids
    ]


async def _fetch_identities(trace_ids: list[str]) -> list[FetchedTrace]:
    """Read complete grouping context of several traces without I/O or metadata."""
    observations = await _list_trace_observations(trace_ids, fields="core,basic")
    return [
        FetchedTrace(id=trace_id, observations=observations[trace_id])
        for trace_id in trace_ids
    ]


def _order_newest_session_first(
    trace_ids: list[str], groups: dict[str, str]
) -> list[str]:
    """Order traces by session, the most recently started session first.

    Reading a session's traces back to back lets it complete early, and an
    import that stops at its session cap keeps the newest sessions.

    Args:
        trace_ids: Trace ids ordered by their earliest observation.
        groups: Session key of every trace.

    Returns:
        The trace ids, each session's together and in their original order.
    """
    sessions: dict[str, list[str]] = {}
    for trace_id in trace_ids:
        sessions.setdefault(groups[trace_id], []).append(trace_id)
    return [trace_id for ids in reversed(sessions.values()) for trace_id in ids]


async def _drop_imported_sessions(
    trace_ids: list[str], groups: dict[str, str], projects: set[str]
) -> list[str]:
    """Drop the traces of sessions an earlier import already stored.

    Reading those traces in full would only produce sessions ingestion skips
    as duplicates, so a rerun after a crash reads only what is missing.

    Args:
        trace_ids: Discovered trace ids.
        groups: Session key of every discovered trace.
        projects: Project ids the discovered observations name.

    Returns:
        Trace ids whose session is not stored yet, in their original order.
    """
    context = get_import_context()
    if context is None or not trace_ids:
        return trace_ids
    # A custom join groups traces by values discovery does not read, so the
    # session keys below would not match the external ids the parser builds.
    if any(context.params.get(name) is not None for name in _JOIN_PARAMS):
        return trace_ids
    try:
        # The parser derives session external ids the same way. Several
        # projects without an explicit identity leave it ambiguous.
        source_instance = get_source_instance(
            projects if len(projects) == 1 else set(), dict(context.params)
        )
    except InvalidImport:
        return trace_ids
    external_ids = {
        trace_id: f"{source_instance}:{groups[trace_id]}" for trace_id in trace_ids
    }
    existing = await context.find_existing(list(dict.fromkeys(external_ids.values())))
    return [
        trace_id for trace_id in trace_ids if external_ids[trace_id] not in existing
    ]


async def fetch_trace(trace_id: str) -> FetchedTrace:
    """Fetch every observation of one exact trace, including all cursor pages.

    Args:
        trace_id: Langfuse trace id.

    Returns:
        Reconstructed trace, empty while no observations are available.
    """
    # An exact id has no known start/end bounds. Restrict by traceId instead
    # of imposing an arbitrary lookback that would silently truncate traces.
    observations = await _list_observations(trace_id=trace_id)
    if _has_custom_metadata(observations):
        # v2 truncates values of unexpanded keys. Discover custom keys before
        # rereading so joins and selected provider metadata keep their values.
        observations = await _list_observations(
            trace_id=trace_id, expand_metadata=_get_metadata_keys(observations)
        )
    return FetchedTrace(id=trace_id, observations=observations)


def _get_metadata_keys(observations: list[ObservationV2]) -> set[str]:
    """Collect the metadata keys to expand when reading these observations."""
    return _EXPAND_METADATA | {
        key for row in observations for key in (row.metadata or {})
    }


def _has_custom_metadata(observations: list[ObservationV2]) -> bool:
    """Tell whether observations carry metadata keys that need a second read.

    Args:
        observations: Observations of one trace.

    Returns:
        Whether a key beyond the default expanded ones is present.
    """
    return _get_metadata_keys(observations) != _EXPAND_METADATA


async def wait_for_trace(trace_id: str) -> FetchedTrace:
    """Poll until real roots have ended and two complete snapshots agree.

    Args:
        trace_id: Langfuse trace id.

    Returns:
        Reconstructed finished trace.
    """
    previous: FetchedTrace | None = None
    while True:
        try:
            trace = await fetch_trace(trace_id)
        except NotFoundError:
            previous = None
        else:
            roots = [row for row in trace.observations if _is_root(row)]
            if roots and all(row.end_time is not None for row in roots):
                if trace == previous:
                    return trace
                previous = trace
            else:
                previous = None
        await asyncio.sleep(_POLL_INTERVAL)


def serialize_trace(trace: FetchedTrace) -> bytes:
    """Serialize a reconstructed trace for the SDK-independent parser.

    Args:
        trace: Fetched trace.

    Returns:
        Trace payload bytes.
    """
    return json.dumps(trace.to_payload()).encode("utf-8")


class LangfuseImportQuery(ImportQuery):
    """Langfuse import query."""

    model_config = ConfigDict(extra="forbid")


class _TraceReadFailure(BaseModel):
    """A trace whose observations could not be read."""

    trace_id: str
    error: str


async def _read_or_fail(
    trace_id: str, read: Callable[[str], Awaitable[FetchedTrace]]
) -> FetchedTrace | _TraceReadFailure:
    """Read a trace, returning its failure instead of raising unless auth failed.

    Args:
        trace_id: Langfuse trace id.
        read: Trace read to run.

    Raises:
        Exception: Langfuse rejected the credentials, which no other trace
            read can get past either.

    Returns:
        Fetched trace, or the reason it could not be read.
    """
    try:
        return await read(trace_id)
    except (ApiError, httpx.TransportError, CursorLoopError) as exc:
        if _is_auth_error(exc):
            raise
        return _TraceReadFailure(trace_id=trace_id, error=_describe_error(exc))


async def _read_batch_or_fail(
    trace_ids: list[str],
    read: Callable[[list[str]], Awaitable[list[FetchedTrace]]],
) -> list[FetchedTrace | _TraceReadFailure]:
    """Read several traces, failing each of them instead of raising unless auth failed.

    Args:
        trace_ids: Langfuse trace ids.
        read: Batched trace read to run.

    Raises:
        Exception: Langfuse rejected the credentials, which no other read can
            get past either.

    Returns:
        Fetched traces in the given order, or the reason none could be read.
    """
    try:
        return list(await read(trace_ids))
    except (ApiError, httpx.TransportError, CursorLoopError) as exc:
        if _is_auth_error(exc):
            raise
        error = _describe_error(exc)
        return [_TraceReadFailure(trace_id=item, error=error) for item in trace_ids]


def _build_session_item(
    key: str,
    traces: list[FetchedTrace | _TraceReadFailure],
    window: tuple[datetime, datetime],
) -> bytes | ImportFailure | None:
    """Build the payload of one window session, or its failure.

    Args:
        key: Session key.
        traces: Read traces of the session, in chronological order.
        window: Window start and end.

    Returns:
        The failure when a trace could not be read, else the payload of the
        traces starting in the window, None when no trace does.
    """
    failures = [item for item in traces if isinstance(item, _TraceReadFailure)]
    if failures:
        return _build_failure(key, failures)
    payloads = [
        trace.to_payload()
        for trace in traces
        if isinstance(trace, FetchedTrace)
        and trace.observations
        and trace.started_at is not None
        and window[0] <= trace.started_at < window[1]
    ]
    return json.dumps(payloads).encode("utf-8") if payloads else None


def _build_failure(key: str, failures: list[_TraceReadFailure]) -> ImportFailure:
    """Describe an external session dropped because some of its traces failed.

    Args:
        key: Langfuse session id, or the trace id of a standalone trace.
        failures: Failed reads of the session's traces.

    Returns:
        Import failure naming the session and its unreadable traces.
    """
    reasons = "; ".join(
        f"trace '{item.trace_id}': {item.error}" for item in failures[:5]
    )
    if len(failures) == 1 and failures[0].trace_id == key:
        error = f"Langfuse trace '{key}' could not be read: {failures[0].error}"
    else:
        error = (
            f"Langfuse session '{key}' was not imported because some of its "
            f"traces could not be read: {reasons}"
        )
    # The runtime stamps the line of a fetched failure with its position.
    return ImportFailure(line=0, external_id=key, error=error)


async def fetch(
    query: dict[str, Any],
) -> AsyncGenerator[bytes | ImportFailure, None]:
    """Fetch complete traces and emit each selected session together once.

    A window scan lists the traces with an observation starting in it and
    their grouping context, without I/O. The traces are then ordered by
    session, the most recently started session first, and read in batches
    of exact trace ids, each read returning every observation of its traces
    whatever their start time, so requests scale with the observations
    rather than the traces. A session is emitted once all its traces are
    read, so an import that stops at its session cap keeps the newest
    sessions and stops reading there. Complete trace reads retain children
    beyond until; the earliest available start determines window
    membership. Exact-id sessions wait for every requested trace, since
    their session membership is unknown before fetching.

    A trace that cannot be read after rate-limit waits and transient retries
    becomes an ImportFailure instead of ending the fetch. In a window, the
    whole session it belongs to becomes one failure rather than a partial
    session, because a later rerun skips a stored session as a duplicate and
    could never complete it. A failed batched read fails the sessions of all
    its traces. Exact ids carry no session membership before their
    read, so a failed exact id is reported alone. Scan failures and rejected
    credentials still end the fetch.

    Args:
        query: Exact trace ids or a since/until window, and concurrency.

    Raises:
        LangfuseAuthError: Langfuse rejected the API credentials.
        LangfuseReadError: The scan failed after rate-limit waits and
            transient retries, so no session could be selected.

    Yields:
        Parser trace-list payloads, each containing one complete session, and
        failures of sessions or traces that could not be read.
    """
    parsed = LangfuseImportQuery.model_validate(query)
    try:
        async with aclosing(_fetch_parsed(parsed)) as items:
            async for item in items:
                yield item
    except ApiError as exc:
        if not _is_auth_error(exc):
            raise
        raise LangfuseAuthError(
            f"Langfuse rejected the API credentials (HTTP {exc.status_code}). "
            "Check the connection's public key, secret key, and host."
        ) from exc


async def _fetch_parsed(
    parsed: LangfuseImportQuery,
) -> AsyncGenerator[bytes | ImportFailure, None]:
    """Fetch the sessions a validated query selects, as documented on fetch.

    Args:
        parsed: Validated query.

    Yields:
        Session payloads and failures.
    """
    items = _fetch_window(parsed) if parsed.trace_ids is None else _fetch_exact(parsed)
    async with aclosing(items) as results:
        async for item in results:
            yield item


async def _fetch_exact(
    parsed: LangfuseImportQuery,
) -> AsyncGenerator[bytes | ImportFailure, None]:
    """Fetch the requested traces, each session once all its traces arrived.

    Args:
        parsed: Validated query with exact trace ids.

    Yields:
        Session payloads and failures.
    """
    held: dict[str, list[dict[str, Any]]] = {}
    async with aclosing(
        stream_bounded(
            (
                _read_or_fail(trace_id, fetch_trace)
                for trace_id in dict.fromkeys(parsed.trace_ids or ())
            ),
            parsed.concurrency,
        )
    ) as traces:
        async for trace in traces:
            if isinstance(trace, _TraceReadFailure):
                yield _build_failure(trace.trace_id, [trace])
            elif trace.observations:
                key = trace.session_id or trace.id
                held.setdefault(key, []).append(trace.to_payload())
                if not trace.session_id:
                    yield json.dumps(held.pop(key)).encode("utf-8")
    for payloads in held.values():
        yield json.dumps(payloads).encode("utf-8")


async def _fetch_window(
    parsed: LangfuseImportQuery,
) -> AsyncGenerator[bytes | ImportFailure, None]:
    """Fetch the sessions of a window, the newest first.

    Args:
        parsed: Validated query with a window.

    Raises:
        LangfuseReadError: The scan failed.

    Yields:
        Session payloads and failures.
    """
    window = parsed.get_window()
    try:
        scan = await _scan_window(*window)
    except (ApiError, httpx.TransportError, CursorLoopError) as exc:
        if _is_auth_error(exc):
            raise
        # SDK exception text carries the provider response and headers.
        raise LangfuseReadError(
            f"Langfuse observation discovery failed: {_describe_error(exc)}"
        ) from exc
    trace_ids = scan.get_trace_ids()
    groups = scan.get_groups()
    # The whole scan must be read before releasing any session, so a later
    # turn cannot split the same external session across payloads. Missing
    # window context does not prove a trace is standalone: a later child
    # outside until may supply its session id. Resolve those identities
    # before any complete-session payload can be released.
    unresolved = [[trace_id] for trace_id in trace_ids if trace_id not in groups]
    unidentified: list[_TraceReadFailure] = []
    async with aclosing(
        stream_bounded(
            (
                _read_batch_or_fail(ids, _fetch_identities)
                for ids in _split_reads(unresolved, {})
            ),
            parsed.concurrency,
        )
    ) as identities:
        async for batch in identities:
            for trace in batch:
                if isinstance(trace, _TraceReadFailure):
                    # No in-window row named a session, so the trace is
                    # reported on its own rather than guessed into one.
                    unidentified.append(trace)
                else:
                    groups[trace.id] = trace.session_id or trace.id
    skipped = {item.trace_id for item in unidentified}
    trace_ids = [trace_id for trace_id in trace_ids if trace_id not in skipped]
    for item in unidentified:
        yield _build_failure(item.trace_id, [item])
    sessions: dict[str, list[str]] = {}
    for trace_id in _order_newest_session_first(
        await _drop_imported_sessions(trace_ids, groups, scan.projects), groups
    ):
        sessions.setdefault(groups[trace_id], []).append(trace_id)
    pending = deque(sessions)
    read: dict[str, FetchedTrace | _TraceReadFailure] = {}
    async with aclosing(
        stream_bounded(
            (
                _read_batch_or_fail(
                    ids,
                    partial(fetch_traces, metadata_keys=scan.get_metadata_keys(ids)),
                )
                for ids in _split_reads(sessions.values(), scan.metadata_keys)
            ),
            parsed.concurrency,
        )
    ) as batches:
        async for batch in batches:
            read.update(
                (item.id if isinstance(item, FetchedTrace) else item.trace_id, item)
                for item in batch
            )
            # Reads follow session order, so sessions complete in order.
            while pending and all(item in read for item in sessions[pending[0]]):
                key = pending.popleft()
                item = _build_session_item(
                    key, [read.pop(trace_id) for trace_id in sessions[key]], window
                )
                if item is not None:
                    yield item
