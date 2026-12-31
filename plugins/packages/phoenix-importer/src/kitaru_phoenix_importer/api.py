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
"""Arize Phoenix API read layer."""

import asyncio
import functools
import json
import sys
from collections.abc import AsyncGenerator
from contextlib import aclosing
from datetime import UTC, datetime
from email.utils import parsedate_to_datetime
from typing import Any

import httpx
from phoenix.client import AsyncClient
from phoenix.client.utils.config import get_env_project_name
from pydantic import ConfigDict

from kitaru.api_models.v1.imports import ImportQuery
from kitaru.task.importer import retry_rate_limited, stream_bounded

__all__ = ["fetch", "fetch_spans", "serialize_spans", "wait_for_spans"]

_POLL_INTERVAL = 2.0
# The SDK pages in batches of at most 100, but limit caps the total returned.
# Use the largest representable list size so its cursor pagination runs to the end.
_SPAN_LIMIT = sys.maxsize
# get_spans places trace_ids on the query string with no documented cap, so
# this only bounds request URL size and per-batch result volume.
_TRACES_PER_BATCH = 25


def _parse_retry_after(value: str | None) -> float:
    """Parse a Retry-After header value into a wait in seconds.

    Args:
        value: Retry-After header value, or None when absent.

    Returns:
        Seconds to wait, 60 when value is absent or not a delta-seconds
        integer or an HTTP date.
    """
    if value is None:
        return 60.0
    try:
        return float(int(value))
    except ValueError:
        pass
    try:
        when = parsedate_to_datetime(value)
    except (TypeError, ValueError):
        return 60.0
    if when.tzinfo is None:
        when = when.replace(tzinfo=UTC)
    return max((when - datetime.now(UTC)).total_seconds(), 0.0)


def _get_retry_after(exc: Exception) -> float | None:
    """Return the Phoenix rate limit wait in seconds, or None otherwise.

    Args:
        exc: Exception raised while calling the Phoenix span API.

    Returns:
        Seconds to wait before retrying, or None when exc is not a
        Phoenix rate limit error.
    """
    if not isinstance(exc, httpx.HTTPStatusError) or exc.response.status_code != 429:
        return None
    return _parse_retry_after(exc.response.headers.get("Retry-After"))


def _has_root(spans: list[Any]) -> bool:
    """Return whether a root span is among the fetched spans."""
    ids = {span["context"]["span_id"] for span in spans}
    return any(
        span.get("parent_id") is None or span["parent_id"] not in ids for span in spans
    )


async def wait_for_spans(trace_id: str, *, project: str | None = None) -> list[Any]:
    """Poll the Phoenix span API until the trace is complete.

    Args:
        trace_id: Phoenix trace id.
        project: Phoenix project identifier, the environment project when None.

    Returns:
        Fetched spans.
    """
    project = (project or get_env_project_name()).strip()
    client = AsyncClient()
    # The trace is complete when it has spans, a root span is present,
    # and the span count is stable across two consecutive polls.
    previous_count: int | None = None
    while True:
        try:
            spans = await client.spans.get_spans(
                project_identifier=project,
                trace_ids=[trace_id],
                limit=_SPAN_LIMIT,
            )
        except httpx.HTTPStatusError as exc:
            # The project only exists once its first spans land, so a
            # missing project is a trace without spans.
            if exc.response.status_code != httpx.codes.NOT_FOUND:
                raise
            previous_count = None
        else:
            if len(spans) == previous_count and _has_root(spans):
                return spans
            previous_count = len(spans)
        await asyncio.sleep(_POLL_INTERVAL)


async def fetch_spans(
    trace_id: str,
    project: str | None = None,
    client: AsyncClient | None = None,
) -> list[Any]:
    """Fetch the spans of a trace once from the Phoenix span API.

    Args:
        trace_id: Phoenix trace id.
        project: Phoenix project identifier, the environment project when None.
        client: Phoenix client, a new one when None.

    Returns:
        Fetched spans.
    """
    resolved_client = client or AsyncClient()
    return await retry_rate_limited(
        functools.partial(
            resolved_client.spans.get_spans,
            project_identifier=project or get_env_project_name(),
            trace_ids=[trace_id],
            limit=_SPAN_LIMIT,
        ),
        _get_retry_after,
    )


def serialize_spans(spans: list[Any], *, project: str | None = None) -> bytes:
    """Serialize fetched spans into the payload the parser accepts.

    Args:
        spans: Fetched spans.
        project: Selected project identifier to retain in trace envelopes.

    Returns:
        Trace payload bytes.
    """
    if project is None:
        return json.dumps(spans).encode("utf-8")
    traces: dict[str, list[Any]] = {}
    for span in spans:
        traces.setdefault(span["context"]["trace_id"], []).append(span)
    return json.dumps(
        [
            {"traceId": trace_id, "project": project, "spans": rows}
            for trace_id, rows in traces.items()
        ]
    ).encode("utf-8")


class PhoenixImportQuery(ImportQuery):
    """Phoenix import query."""

    model_config = ConfigDict(extra="forbid")

    project: str | None = None


def _parse_span_time(value: Any) -> datetime | None:
    """Parse a span timestamp, or return None when absent or unparsable."""
    if not isinstance(value, str) or not value.strip():
        return None
    try:
        parsed = datetime.fromisoformat(value.strip())
    except ValueError:
        return None
    return parsed if parsed.tzinfo else parsed.replace(tzinfo=UTC)


def _can_reuse_spans(spans: list[Any], until: datetime) -> bool:
    """Check that the visible spans have their parents and end within the window."""
    ids = {span["context"]["span_id"] for span in spans}
    for span in spans:
        parent = span.get("parent_id")
        if parent is not None and parent not in ids:
            return False
        # A child can outlive the root and have descendants starting at until.
        end = _parse_span_time(span.get("end_time"))
        if end is None or end >= until:
            return False
    return True


async def _list_window_traces(
    client: AsyncClient, project: str, since: datetime, until: datetime
) -> tuple[list[str], dict[str, list[Any]]]:
    """List traces rooted in a time window and retain reusable spans.

    Args:
        client: Phoenix client.
        project: Phoenix project identifier.
        since: Lower bound of span start time.
        until: Upper bound of span start time.

    Returns:
        Trace ids ordered by root start time and spans for traces with
        no missing parents or observed spans reaching the upper bound.
    """
    # get_spans has no ordering parameter, so sort the root spans here
    # before collecting trace ids.
    starts: dict[str, datetime] = {}
    by_trace: dict[str, list[Any]] = {}
    spans = await retry_rate_limited(
        functools.partial(
            client.spans.get_spans,
            project_identifier=project,
            start_time=since,
            end_time=until,
            limit=_SPAN_LIMIT,
        ),
        _get_retry_after,
    )
    for span in spans:
        trace_id = span["context"]["trace_id"]
        by_trace.setdefault(trace_id, []).append(span)
        if span.get("parent_id") is None:
            starts.setdefault(
                trace_id,
                _parse_span_time(span.get("start_time"))
                or datetime.min.replace(tzinfo=UTC),
            )
    trace_ids = sorted(starts, key=lambda trace_id: (starts[trace_id], trace_id))
    return trace_ids, {
        key: by_trace[key]
        for key in trace_ids
        if _can_reuse_spans(by_trace[key], until)
    }


def _chunk_trace_ids(trace_ids: list[str]) -> list[list[str]]:
    """Split trace ids into ordered batches of at most _TRACES_PER_BATCH.

    Args:
        trace_ids: Trace ids in listing order.

    Returns:
        Batches in listing order.
    """
    return [
        trace_ids[index : index + _TRACES_PER_BATCH]
        for index in range(0, len(trace_ids), _TRACES_PER_BATCH)
    ]


async def _fetch_batch_spans(
    batch: list[str], project: str, client: AsyncClient
) -> list[Any]:
    """Fetch the spans of a batch of traces once from the Phoenix span API.

    Args:
        batch: Batch of Phoenix trace ids.
        project: Phoenix project identifier.
        client: Phoenix client.

    Returns:
        Fetched spans of every batch trace.
    """
    return await retry_rate_limited(
        functools.partial(
            client.spans.get_spans,
            project_identifier=project,
            trace_ids=batch,
            limit=_SPAN_LIMIT,
        ),
        _get_retry_after,
    )


async def _fetch_batch_payload(
    batch: list[str],
    project: str,
    client: AsyncClient,
    window_spans: dict[str, list[Any]],
) -> bytes | None:
    """Fetch one batch of traces and serialize them into a parser payload.

    Args:
        batch: Batch of Phoenix trace ids, in listing order.
        project: Phoenix project identifier.
        client: Phoenix client.
        window_spans: Reusable spans remaining from the window listing.

    Returns:
        Trace payload bytes covering every batch trace with spans, ordered
        to match the batch, or None when no batch trace has spans.
    """
    # Window batches are disjoint, so release each batch's spans as we go.
    by_trace = {key: window_spans.pop(key) for key in batch if key in window_spans}
    missing = [key for key in batch if key not in by_trace]
    if missing:
        for span in await _fetch_batch_spans(missing, project, client):
            by_trace.setdefault(span["context"]["trace_id"], []).append(span)
    # Reorder to the batch's listing order, since get_spans does not
    # guarantee the returned spans follow the requested trace id order.
    ordered = [span for trace_id in batch for span in by_trace.get(trace_id, [])]
    return serialize_spans(ordered, project=project) if ordered else None


async def fetch(query: dict[str, Any]) -> AsyncGenerator[bytes, None]:
    """Fetch one parser payload per batch of matching traces, oldest first.

    Reuse spans from the window listing unless a parent is missing or a
    span reaches its end. Exact ids always fetch the full trace. Batches
    of at most _TRACES_PER_BATCH are fetched concurrently,
    up to the query's concurrency, and yielded back in listing order, each
    payload holding every fetched trace of its batch so the parser still
    sees one session per trace. A request that hits the Phoenix rate limit
    waits out the reported delay and retries instead of failing the fetch.

    Args:
        query: Fetch query with `project`, `trace_ids`, `since`, and `until`
            keys.

    Raises:
        ValueError: The query is invalid.

    Yields:
        One payload per fetched batch, oldest first, skipping a batch whose
        traces have no spans.
    """
    parsed = PhoenixImportQuery.model_validate(query)
    client = AsyncClient()
    project = (parsed.project or "").strip() or get_env_project_name().strip()
    if not project:
        raise ValueError("Phoenix project must be a non-empty string")

    window_spans: dict[str, list[Any]] = {}
    if parsed.trace_ids is not None:
        trace_ids = parsed.trace_ids
    else:
        since, until = parsed.get_window()
        trace_ids, window_spans = await _list_window_traces(
            client, project, since, until
        )

    batches = _chunk_trace_ids(trace_ids)

    # Close the stream explicitly so an early stop cancels in-flight fetches.
    async with aclosing(
        stream_bounded(
            (
                _fetch_batch_payload(batch, project, client, window_spans)
                for batch in batches
            ),
            parsed.concurrency,
        )
    ) as payloads:
        async for payload in payloads:
            if payload is not None:
                yield payload
