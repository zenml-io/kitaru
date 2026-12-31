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
import os
import ssl
import sys
from collections.abc import AsyncGenerator
from contextlib import aclosing
from datetime import datetime
from functools import partial
from typing import Any

import httpx
from langfuse import get_client
from langfuse.api import NotFoundError, ObservationV2
from langfuse.api.core import ApiError, RequestOptions
from pydantic import BaseModel, ConfigDict

from kitaru.api_models.v1.imports import ImportQuery
from kitaru.task.importer import SessionImportError, retry_rate_limited, stream_bounded

__all__ = ["FetchedTrace", "fetch", "fetch_trace", "serialize_trace", "wait_for_trace"]

_POLL_INTERVAL = 2.0
_REQUEST_OPTIONS: RequestOptions = {"timeout_in_seconds": 60}
_DEFAULT_RETRY_AFTER = 60.0
_OBSERVATION_FIELDS = "core,basic,time,io,metadata,model,usage,prompt,trace_context"
_OBSERVATION_LIMIT = 500
_EXPAND_METADATA = {"attributes", "resourceAttributes"}
_METADATA_TRUNCATION_LENGTH = 200
_DEFAULT_HOST = "https://cloud.langfuse.com"
_AUTH_HELP = (
    "Check that the public and secret key come from the same project, and that "
    "the host matches where that project lives (EU: https://cloud.langfuse.com, "
    "US: https://us.cloud.langfuse.com)."
)


def _get_retry_after(exc: Exception) -> float | None:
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
        return float(retry_after) if retry_after is not None else _DEFAULT_RETRY_AFTER
    except (TypeError, ValueError):
        return _DEFAULT_RETRY_AFTER


def _get_configured_host() -> str:
    """Return the Langfuse host from the connection env, without credentials."""
    raw = next(
        (
            value.strip()
            for value in (
                os.environ.get("LANGFUSE_BASE_URL", ""),
                os.environ.get("LANGFUSE_HOST", ""),
                _DEFAULT_HOST,
            )
            if value.strip()
        ),
        _DEFAULT_HOST,
    )
    try:
        url = httpx.URL(raw)
    except httpx.InvalidURL:
        return "the configured host"
    if url.scheme not in {"http", "https"} or not url.host:
        return "the configured host"
    return str(url.copy_with(username=None, password=None, query=None, fragment=None))


def _iter_exception_chain(exc: BaseException) -> list[BaseException]:
    """Return the exception, its causes, and its contexts without cycling."""
    seen: set[int] = set()
    pending = [exc]
    chain: list[BaseException] = []
    while pending:
        current = pending.pop()
        if id(current) in seen:
            continue
        seen.add(id(current))
        chain.append(current)
        if current.__cause__ is not None:
            pending.append(current.__cause__)
        if current.__context__ is not None:
            pending.append(current.__context__)
    return chain


def _chain_has(exc: BaseException, types: tuple[type[BaseException], ...]) -> bool:
    """Return whether the exception chain contains any of the given types."""
    return any(isinstance(item, types) for item in _iter_exception_chain(exc))


def _translate_langfuse_error(exc: Exception) -> Exception:
    """Map known Langfuse failures to short SessionImportError messages.

    Unmapped exceptions are returned unchanged.
    """
    if isinstance(exc, SessionImportError):
        return exc
    host = _get_configured_host()
    if isinstance(exc, ApiError) and exc.status_code == 401:
        return SessionImportError(
            f"Langfuse rejected the API keys for {host}. {_AUTH_HELP}"
        )
    if _chain_has(exc, (ssl.SSLCertVerificationError,)):
        return SessionImportError(
            f"Langfuse at {host} presented a TLS certificate that could not be "
            f"verified. Check the host's TLS certificate."
        )
    if _chain_has(
        exc,
        (
            httpx.ReadError,
            httpx.WriteError,
            httpx.CloseError,
            httpx.RemoteProtocolError,
        ),
    ):
        return SessionImportError(
            f"The connection to Langfuse at {host} was interrupted. Try again."
        )
    if _chain_has(exc, (ssl.SSLError,)):
        return SessionImportError(
            f"Couldn't make a secure connection to Langfuse at {host}. Check "
            f"whether the host URL should start with https:// or http://."
        )
    if _chain_has(exc, (httpx.ConnectError, httpx.ConnectTimeout, httpx.ProxyError)):
        return SessionImportError(
            f"Couldn't reach Langfuse at {host}. Check the host URL in the connection."
        )
    if _chain_has(exc, (httpx.TimeoutException,)):
        return SessionImportError(
            f"Langfuse at {host} took too long to respond. Try again, or import "
            f"a shorter time window."
        )
    if _chain_has(exc, (httpx.UnsupportedProtocol, httpx.InvalidURL)):
        return SessionImportError(
            "The Langfuse host URL isn't valid. It must start with https:// or http://."
        )
    if isinstance(exc, ApiError):
        if exc.status_code == 403:
            return SessionImportError(
                f"Langfuse refused access at {host} (403). Check that the keys "
                f"belong to the project you want to import."
            )
        if exc.status_code == 404:
            return SessionImportError(
                f"Langfuse at {host} returned 404. Use the base URL only, e.g. "
                f"https://cloud.langfuse.com, without /api or a project path. "
                f"Self-hosted Langfuse must be 4.59.0 or later."
            )
        if exc.status_code == 429:
            return SessionImportError(
                f"Langfuse kept rate-limiting the import from {host}. Try again "
                f"in a few minutes, or import a shorter time window."
            )
        if exc.status_code is not None and exc.status_code >= 500:
            return SessionImportError(
                f"Langfuse at {host} had a server error ({exc.status_code}). "
                f"Try again in a few minutes."
            )
        status = "unknown" if exc.status_code is None else str(exc.status_code)
        return SessionImportError(f"Langfuse at {host} returned an error ({status}).")
    return exc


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


class _MetadataChanged(SessionImportError):
    """Observations changed between the initial read and metadata expansion."""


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


async def _list_observations(
    *,
    fields: str = _OBSERVATION_FIELDS,
    expand_metadata: set[str] | None = None,
    **filters: Any,
) -> list[ObservationV2]:
    """Read every cursor page matching the observation filters."""
    api = get_client().async_api
    observations: dict[tuple[str | None, str], ObservationV2] = {}
    cursor: str | None = None
    while True:
        response = await retry_rate_limited(
            partial(
                api.observations.get_many,
                fields=fields,
                expand_metadata=",".join(sorted(expand_metadata or _EXPAND_METADATA)),
                limit=_OBSERVATION_LIMIT,
                cursor=cursor,
                request_options=_REQUEST_OPTIONS,
                **filters,
            ),
            _get_retry_after,
        )
        observations.update(((row.trace_id, row.id), row) for row in response.data)
        cursor = response.meta.cursor
        if cursor is None:
            return sorted(
                observations.values(), key=lambda row: (row.start_time, row.id)
            )


def _needs_expansion(value: Any) -> bool:
    """Check a metadata value for a potentially truncated string or join key."""
    if isinstance(value, dict):
        return any(_needs_expansion(item) for item in value.values())
    if isinstance(value, list):
        return any(_needs_expansion(item) for item in value)
    return isinstance(value, str) and len(value) >= _METADATA_TRUNCATION_LENGTH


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
    # V2 cuts unexpanded values at 200 characters. A value exactly that
    # long is indistinguishable from a truncated join key.
    needed: dict[int, set[str]] = {}
    for index, row in enumerate(observations):
        keys = {
            key
            for key, value in (row.metadata or {}).items()
            if key not in _EXPAND_METADATA and _needs_expansion(value)
        }
        if keys:
            needed[index] = keys
    if needed:
        # Pages can shift between reads. Match metadata by observation identity
        # and keep the I/O and other fields from the original snapshot.
        expanded = await _list_observations(
            trace_id=trace_id,
            fields="core,metadata",
            expand_metadata=set().union(*needed.values()),
        )
        by_id = {(row.trace_id, row.id): row.metadata or {} for row in expanded}
        for index, keys in needed.items():
            row = observations[index]
            values = by_id.get((row.trace_id, row.id), {})
            if not keys.issubset(values):
                raise _MetadataChanged(
                    "Langfuse observations changed during metadata expansion. "
                    "Try the import again."
                )
            metadata = (row.metadata or {}) | {key: values[key] for key in keys}
            observations[index] = row.model_copy(update={"metadata": metadata})
    return FetchedTrace(id=trace_id, observations=observations)


async def _fetch_import_trace(trace_id: str) -> FetchedTrace:
    """Retry once if a live trace changes between metadata reads."""
    try:
        return await fetch_trace(trace_id)
    except _MetadataChanged:
        return await fetch_trace(trace_id)


async def _fetch_trace_identity(trace_id: str) -> FetchedTrace:
    """Read complete grouping context without fetching I/O or metadata."""
    return FetchedTrace(
        id=trace_id,
        observations=await _list_observations(fields="core,basic", trace_id=trace_id),
    )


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
        except (NotFoundError, _MetadataChanged):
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


async def fetch(query: dict[str, Any]) -> AsyncGenerator[bytes, None]:
    """Fetch complete traces and emit each selected session together once.

    Window discovery reads bounded observation pages, then restores oldest
    first order because v2 always lists newest first. Complete trace reads
    retain children beyond until; the earliest available start determines
    window membership. A known session is emitted when all its candidate
    traces have arrived. Exact-id sessions wait for every requested trace,
    since their session membership is unknown before fetching.

    Args:
        query: Exact trace ids or a since/until window, and concurrency.

    Yields:
        Parser trace-list payloads, each containing one complete session.

    Raises:
        SessionImportError: A known Langfuse auth, reachability, or API failure.
    """
    parsed = LangfuseImportQuery.model_validate(query)
    try:
        async with aclosing(_fetch_sessions(parsed)) as payloads:
            async for payload in payloads:
                yield payload
    except Exception as exc:
        mapped = _translate_langfuse_error(exc)
        if mapped is exc:
            raise
        original = str(exc).replace("\x00", "")
        print(f"{type(exc).__name__}: {original}", file=sys.stderr)
        raise mapped from exc


async def _fetch_sessions(parsed: LangfuseImportQuery) -> AsyncGenerator[bytes, None]:
    """Emit selected session payloads for a validated import query."""
    remaining: dict[str, int] = {}
    groups: dict[str, str] = {}
    window: tuple[datetime, datetime] | None = None
    if parsed.trace_ids is not None:
        trace_ids = list(dict.fromkeys(parsed.trace_ids))
    else:
        window = parsed.get_window()
        rows = await _list_observations(
            fields="core,basic", from_start_time=window[0], to_start_time=window[1]
        )
        # All discovery pages must be read before releasing any session, so
        # a later turn cannot split the same external session across payloads.
        trace_ids = list(dict.fromkeys(row.trace_id for row in rows if row.trace_id))
        for row in rows:
            if row.trace_id and row.session_id:
                groups.setdefault(row.trace_id, row.session_id)
        # Missing window context does not prove a trace is standalone: a
        # later child outside until may supply its session id. Resolve those
        # identities before any complete-session payload can be released.
        unresolved = (trace_id for trace_id in trace_ids if trace_id not in groups)
        async with aclosing(
            stream_bounded(
                (_fetch_trace_identity(trace_id) for trace_id in unresolved),
                parsed.concurrency,
            )
        ) as identities:
            async for trace in identities:
                groups[trace.id] = trace.session_id or trace.id
        for key in groups.values():
            remaining[key] = remaining.get(key, 0) + 1

    held: dict[str, list[dict[str, Any]]] = {}
    async with aclosing(
        stream_bounded(
            (_fetch_import_trace(trace_id) for trace_id in trace_ids),
            parsed.concurrency,
        )
    ) as traces:
        async for trace in traces:
            selected = bool(trace.observations) and (
                window is None
                or (
                    trace.started_at is not None
                    and window[0] <= trace.started_at < window[1]
                )
            )
            key = groups.get(trace.id, trace.session_id or trace.id)
            if selected:
                held.setdefault(key, []).append(trace.to_payload())
            if window is not None:
                remaining[key] -= 1
                if remaining[key] == 0 and key in held:
                    yield json.dumps(held.pop(key)).encode("utf-8")
            elif selected and not trace.session_id:
                yield json.dumps(held.pop(key)).encode("utf-8")
    for payloads in held.values():
        yield json.dumps(payloads).encode("utf-8")
