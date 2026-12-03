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
"""LangSmith API read layer."""

import asyncio
import json
from collections.abc import AsyncGenerator
from contextlib import aclosing
from datetime import UTC, datetime, timedelta
from email.utils import parsedate_to_datetime
from typing import Any, NamedTuple

from langsmith import Client, RateLimitError
from langsmith.resources.runs import AsyncRunsResource
from langsmith.types.run import Run
from langsmith.types.run_select_field import RunSelectField
from langsmith.utils import (
    LangSmithNotFoundError,
    LangSmithRateLimitError,
    get_tracer_project,
)
from pydantic import ConfigDict

from kitaru.api_models.v1.imports import ImportQuery
from kitaru.task.importer import retry_rate_limited, stream_bounded

from .importer import get_default_join_value

__all__ = ["fetch", "fetch_runs", "serialize_runs", "wait_for_runs"]

_POLL_INTERVAL = 2.0
_RATE_LIMIT_RETRY_AFTER = 60.0
# Listed root runs whose start times span one range request.
_TRACES_PER_BATCH = 25
# Added past the latest root run end so the last batch's exclusive upper
# bound still covers runs starting at that end.
_BATCH_END_MARGIN = timedelta(seconds=1)
# Subtracted from a project's creation time when querying by trace id so
# minor clock skew between client tracing and project creation never hides runs.
_PROJECT_START_MARGIN = timedelta(days=1)

_ROOT_SELECTS: list[RunSelectField] = [
    "ID",
    "TRACE_ID",
    "START_TIME",
    "END_TIME",
    "EXTRA",
    "METADATA",
    "THREAD_ID",
]
_RUN_SELECTS: list[RunSelectField] = [
    "ID",
    "TRACE_ID",
    "IS_ROOT",
    "PARENT_RUN_IDS",
    "PROJECT_ID",
    "NAME",
    "RUN_TYPE",
    "STATUS",
    "ERROR",
    "START_TIME",
    "END_TIME",
    "DOTTED_ORDER",
    "INPUTS",
    "OUTPUTS",
    "EXTRA",
    "METADATA",
    "THREAD_ID",
    "TAGS",
    "PROMPT_TOKENS",
    "COMPLETION_TOKENS",
    "TOTAL_TOKENS",
    "PROMPT_COST",
    "COMPLETION_COST",
    "TOTAL_COST",
    "REFERENCE_EXAMPLE_ID",
]


def _parse_retry_after(value: str | None) -> float:
    """Parse a Retry-After header value into a wait in seconds.

    Args:
        value: Retry-After header value, or None when absent.

    Returns:
        Seconds to wait, defaulting to 60 when value is absent or invalid.
    """
    if value is None:
        return _RATE_LIMIT_RETRY_AFTER
    try:
        return max(float(int(value)), 0.0)
    except ValueError:
        pass
    try:
        when = parsedate_to_datetime(value)
    except (TypeError, ValueError):
        return _RATE_LIMIT_RETRY_AFTER
    if when.tzinfo is None:
        when = when.replace(tzinfo=UTC)
    return max((when - datetime.now(UTC)).total_seconds(), 0.0)


def _get_retry_after(exc: Exception) -> float | None:
    """Return the LangSmith rate limit wait in seconds, or None otherwise.

    Args:
        exc: Exception raised while calling the LangSmith API.

    Returns:
        Seconds to wait when exc is a LangSmith rate limit error, using the
        Retry-After header when available and falling back to 60 seconds.
        None otherwise.
    """
    if isinstance(exc, RateLimitError):
        return _parse_retry_after(exc.response.headers.get("Retry-After"))
    if isinstance(exc, LangSmithRateLimitError):
        return _RATE_LIMIT_RETRY_AFTER
    return None


class _ResolvedProject(NamedTuple):
    """Resolved LangSmith project identity and trace query lower bound."""

    id: str
    min_start_time: datetime


def _normalize_utc(value: datetime) -> datetime:
    """Attach UTC to a naive timestamp without altering aware timestamps."""
    return value.replace(tzinfo=UTC) if value.tzinfo is None else value


async def _resolve_project(
    client: Client, project_name: str | None
) -> _ResolvedProject:
    """Resolve a LangSmith project name to its UUID and earliest start bound.

    Args:
        client: LangSmith client.
        project_name: LangSmith project name, or None for the tracer project.

    Returns:
        The project UUID and a start-time lower bound covering the project.
    """
    resolved_name = project_name or get_tracer_project()
    project = await retry_rate_limited(
        lambda: client.aread_project(project_name=resolved_name),
        _get_retry_after,
    )
    return _ResolvedProject(
        id=str(project.id),
        min_start_time=_normalize_utc(project.start_time) - _PROJECT_START_MARGIN,
    )


async def _get_runs_resource(client: Client) -> AsyncRunsResource:
    """Initialize and return the client's async runs resource off the event loop."""
    # Accessing client.runs performs a synchronous GET /info on first use.
    return await asyncio.to_thread(lambda: client.runs)


async def _query_runs(
    runs_resource: AsyncRunsResource,
    *,
    project_id: str,
    selects: list[RunSelectField],
    trace_id: str | None = None,
    is_root: bool | None = None,
    min_start_time: datetime | None = None,
    max_start_time: datetime | None = None,
    filter_expr: str | None = None,
) -> list[Run]:
    """Drain one paginated LangSmith v2 runs query.

    Args:
        runs_resource: LangSmith async runs resource.
        project_id: Tracing project UUID.
        selects: Run fields to request.
        trace_id: Optional trace UUID filter.
        is_root: Optional root-run filter.
        min_start_time: Optional inclusive lower bound for run start time.
        max_start_time: Optional upper bound for run start time.
        filter_expr: Optional LangSmith filter expression.

    Returns:
        All runs yielded by the paginated query.
    """
    kwargs: dict[str, Any] = {
        "project_ids": [project_id],
        "selects": selects,
    }
    if trace_id is not None:
        kwargs["trace_id"] = trace_id
    if is_root is not None:
        kwargs["is_root"] = is_root
    if min_start_time is not None:
        kwargs["min_start_time"] = min_start_time
    if max_start_time is not None:
        kwargs["max_start_time"] = max_start_time
    if filter_expr is not None:
        kwargs["filter"] = filter_expr
    return [run async for run in runs_resource.query(**kwargs)]


def _trace_has_ended(runs: list[Run], trace_id: str) -> bool:
    """Return whether the root run is present and every run has an end time."""
    has_root = any(run.id is not None and str(run.id) == trace_id for run in runs)
    return has_root and all(run.end_time is not None for run in runs)


async def wait_for_runs(
    client: Client,
    trace_id: str,
    *,
    project_id: str | None = None,
    project_name: str | None = None,
    min_start_time: datetime | None = None,
) -> list[Run]:
    """Poll the LangSmith API until the trace is complete.

    Args:
        client: LangSmith client.
        trace_id: LangSmith trace id.
        project_id: Optional LangSmith project UUID. Resolved from
            project_name or the tracer project when omitted.
        project_name: Optional LangSmith project name used when project_id is
            omitted.
        min_start_time: Optional lower bound for run start time.

    Returns:
        Fetched trace runs.
    """
    runs_resource = await _get_runs_resource(client)
    # The trace is complete when the root run is present, every run has
    # an end time, and the run count is stable across two consecutive
    # polls.
    previous_count: int | None = None
    while True:
        if project_id is None:
            try:
                project = await _resolve_project(client, project_name)
            except LangSmithNotFoundError:
                # A newly created project may not be visible immediately after
                # flushing its first trace.
                await asyncio.sleep(_POLL_INTERVAL)
                continue
            project_id = project.id
            if min_start_time is None:
                min_start_time = project.min_start_time
        runs = await _query_runs(
            runs_resource,
            project_id=project_id,
            selects=_RUN_SELECTS,
            trace_id=trace_id,
            min_start_time=min_start_time,
        )
        if len(runs) == previous_count and _trace_has_ended(runs, trace_id):
            return runs
        previous_count = len(runs)
        await asyncio.sleep(_POLL_INTERVAL)


async def fetch_runs(
    client: Client,
    trace_id: str,
    *,
    project_id: str | None = None,
    project_name: str | None = None,
    min_start_time: datetime | None = None,
) -> list[Run]:
    """Fetch the runs of a trace once from the LangSmith API.

    Args:
        client: LangSmith client.
        trace_id: LangSmith trace id.
        project_id: Optional LangSmith project UUID. Resolved from
            project_name or the tracer project when omitted.
        project_name: Optional LangSmith project name used when project_id is
            omitted.
        min_start_time: Optional lower bound for run start time.

    Returns:
        Fetched trace runs.
    """
    if project_id is None:
        project = await _resolve_project(client, project_name)
        project_id = project.id
        if min_start_time is None:
            min_start_time = project.min_start_time
    runs_resource = await _get_runs_resource(client)
    return await retry_rate_limited(
        lambda: _query_runs(
            runs_resource,
            project_id=project_id,
            selects=_RUN_SELECTS,
            trace_id=trace_id,
            min_start_time=min_start_time,
        ),
        _get_retry_after,
    )


def serialize_runs(runs: list[Run]) -> bytes:
    """Serialize fetched runs into the payload the parser accepts.

    Args:
        runs: Fetched trace runs.

    Returns:
        Trace payload bytes.
    """
    # Serialize with the snake_case run field names the importer parser
    # expects.
    return "\n".join(
        json.dumps(run.model_dump(mode="json", exclude_none=True)) for run in runs
    ).encode("utf-8")


class LangSmithImportQuery(ImportQuery):
    """LangSmith import query."""

    model_config = ConfigDict(extra="forbid")

    project_name: str | None = None


def _get_run_trace_id(run: Run) -> str:
    """Return a run's trace identifier, falling back to its run id."""
    return str(run.trace_id or run.id or "")


def _get_root_start(run: Run, fallback: datetime) -> datetime:
    """Return a root run's start time, or fallback when absent."""
    return run.start_time if run.start_time is not None else fallback


def _get_root_end(run: Run, fallback: datetime) -> datetime:
    """Return a root run's end time, its start time when it has none."""
    if run.end_time is not None:
        return run.end_time
    return _get_root_start(run, fallback)


async def _query_root_runs(
    runs_resource: AsyncRunsResource,
    project_id: str,
    since: datetime,
    until: datetime,
) -> list[Run]:
    """List root runs started in a time window, oldest first.

    Args:
        runs_resource: LangSmith async runs resource.
        project_id: Tracing project UUID.
        since: Lower bound of trace start time.
        until: Upper bound of trace end time.

    Returns:
        Distinct root runs ordered by ascending start time.
    """
    queried = await _query_runs(
        runs_resource,
        project_id=project_id,
        selects=_ROOT_SELECTS,
        is_root=True,
        min_start_time=since,
        max_start_time=until,
        filter_expr=f'lt(end_time, "{until.isoformat()}")',
    )
    # runs.query does not guarantee oldest-first order, so sort before
    # deduplicating.
    runs = sorted(
        queried,
        key=lambda run: (_get_root_start(run, since), _get_run_trace_id(run)),
    )
    roots: list[Run] = []
    seen: set[str] = set()
    for run in runs:
        trace_id = _get_run_trace_id(run)
        if not trace_id or trace_id in seen:
            continue
        seen.add(trace_id)
        roots.append(run)
    return roots


class _Batch(NamedTuple):
    """Run start time range, inclusive start and exclusive end."""

    start: datetime
    end: datetime


def _split_batches(roots: list[Run], since: datetime) -> list[_Batch]:
    """Cut the listed root runs into contiguous start time ranges.

    Args:
        roots: Listed root runs, oldest first.
        since: Lower bound of the listing window.

    Returns:
        Batches in listing order. Each one starts where the previous ended,
        the first at since, and the last reaches past every root end.
    """
    starts = [
        _get_root_start(roots[index], since)
        for index in range(0, len(roots), _TRACES_PER_BATCH)
    ]
    final_end = max(_get_root_end(run, since) for run in roots) + _BATCH_END_MARGIN
    batches: list[_Batch] = []
    start = since
    for end in [*starts[1:], final_end]:
        end = max(start, end)
        batches.append(_Batch(start, end))
        start = end
    return batches


async def _fetch_batch(
    runs_resource: AsyncRunsResource, project_id: str, batch: _Batch
) -> tuple[_Batch, list[Run]]:
    """Fetch every run starting within one batch's time range.

    Args:
        runs_resource: LangSmith async runs resource.
        project_id: Tracing project UUID.
        batch: Run start time range.

    Returns:
        The batch and its runs, none for an empty range.
    """
    if batch.end <= batch.start:
        return batch, []
    runs = await retry_rate_limited(
        lambda: _query_runs(
            runs_resource,
            project_id=project_id,
            selects=_RUN_SELECTS,
            min_start_time=batch.start,
            max_start_time=batch.end,
            filter_expr=f'lt(start_time, "{batch.end.isoformat()}")',
        ),
        _get_retry_after,
    )
    return batch, runs


class _WindowAssembler:
    """Collect batch runs and release traces whose groups have all ended."""

    def __init__(self, roots: list[Run], since: datetime) -> None:
        self._ends = {
            _get_run_trace_id(run): _get_root_end(run, since) for run in roots
        }
        self._runs: dict[str, list[Run]] = {_get_run_trace_id(run): [] for run in roots}
        self._groups: dict[str, list[str]] = {}
        for run in roots:
            trace_id = _get_run_trace_id(run)
            key = (
                get_default_join_value(run.model_dump(mode="json", exclude_none=True))
                or trace_id
            )
            self._groups.setdefault(key, []).append(trace_id)
        self._pending = list(self._groups)

    def add(self, runs: list[Run]) -> None:
        """Bucket runs by trace, dropping those of unlisted traces.

        Args:
            runs: Runs from one batch.
        """
        # A batch range also catches runs of traces that started before the
        # window, which the root listing did not select.
        for run in runs:
            bucket = self._runs.get(_get_run_trace_id(run))
            if bucket is not None:
                bucket.append(run)

    def release(self, fetched_until: datetime) -> list[Run]:
        """Remove and return the runs of every group complete up to a time.

        Args:
            fetched_until: Exclusive upper bound of run start times fetched
                so far.

        Returns:
            Released runs, in listing order per trace.
        """
        released: list[Run] = []
        pending: list[str] = []
        for key in self._pending:
            trace_ids = self._groups[key]
            # Every run starts no later than its trace ends, so a trace is
            # complete once the fetched range passes its end.
            if all(self._ends[trace_id] < fetched_until for trace_id in trace_ids):
                for trace_id in trace_ids:
                    released.extend(self._runs.pop(trace_id))
            else:
                pending.append(key)
        self._pending = pending
        return released


async def _fetch_trace(
    runs_resource: AsyncRunsResource,
    trace_id: str,
    *,
    project_id: str,
    min_start_time: datetime,
) -> tuple[str, list[Run]]:
    """Fetch one trace's runs, paired with its trace id.

    Args:
        runs_resource: LangSmith async runs resource.
        trace_id: LangSmith trace id.
        project_id: Tracing project UUID.
        min_start_time: Lower bound for run start time.

    Returns:
        The trace id and its fetched runs.
    """
    runs = await retry_rate_limited(
        lambda: _query_runs(
            runs_resource,
            project_id=project_id,
            selects=_RUN_SELECTS,
            trace_id=trace_id,
            min_start_time=min_start_time,
        ),
        _get_retry_after,
    )
    return trace_id, runs


async def fetch(query: dict[str, Any]) -> AsyncGenerator[bytes, None]:
    """Fetch parser payloads matching a query.

    A time-window query lists root runs oldest first, then reads runs in
    contiguous start time ranges, each spanning the starts of a run of
    listed roots, so one paginated request covers many traces. A trace is
    complete once the fetched ranges pass its end, known from its root
    run's start and end time, and a thread or session group is released as
    soon as every trace sharing its key is complete, so the parser sees all
    of a group in one payload. Runs of traces the root listing did not
    select are dropped. A trace_ids query fetches each trace's runs, yields
    a trace without a resolved thread or session key as soon as it is in,
    and yields traces sharing a key together once every requested trace is
    in. Requests run concurrently up to the query's concurrency. A request
    that hits the LangSmith rate limit waits out the Retry-After delay (or
    a fixed 60-second fallback) and retries instead of failing the fetch.

    Args:
        query: Fetch query with trace_ids, since, until, and project_name.

    Raises:
        ValueError: The query is invalid.

    Yields:
        One payload per batch that completes at least one group, in
        listing order, in the time window case, or one payload per
        standalone requested trace and per shared-key group in the
        trace_ids case. Nothing when no trace matches the query.
    """
    parsed = LangSmithImportQuery.model_validate(query)
    client = Client()

    if parsed.trace_ids is not None:
        if not parsed.trace_ids:
            return
        project = await _resolve_project(client, parsed.project_name)
        runs_resource = await _get_runs_resource(client)
        trace_awaitables = (
            _fetch_trace(
                runs_resource,
                trace_id,
                project_id=project.id,
                min_start_time=project.min_start_time,
            )
            for trace_id in parsed.trace_ids
        )
        # A trace's group key is only known once its root run is back, so
        # traces sharing a key wait until every requested trace is in.
        held: dict[str, list[Run]] = {}
        async with aclosing(
            stream_bounded(trace_awaitables, parsed.concurrency)
        ) as traces:
            async for trace_id, runs in traces:
                root = next(
                    (
                        run
                        for run in runs
                        if run.id is not None and str(run.id) == trace_id
                    ),
                    None,
                )
                key = (
                    get_default_join_value(
                        root.model_dump(mode="json", exclude_none=True)
                    )
                    if root
                    else None
                )
                if key:
                    held.setdefault(key, []).extend(runs)
                else:
                    yield serialize_runs(runs)
        for group_runs in held.values():
            yield serialize_runs(group_runs)
        return

    since, until = parsed.get_window()
    project = await _resolve_project(client, parsed.project_name)
    runs_resource = await _get_runs_resource(client)
    roots = await retry_rate_limited(
        lambda: _query_root_runs(runs_resource, project.id, since, until),
        _get_retry_after,
    )
    if not roots:
        return

    assembler = _WindowAssembler(roots, since)
    batch_awaitables = (
        _fetch_batch(runs_resource, project.id, batch)
        for batch in _split_batches(roots, since)
    )
    # Close the stream explicitly so an early stop cancels in-flight fetches.
    async with aclosing(
        stream_bounded(batch_awaitables, parsed.concurrency)
    ) as results:
        async for batch, runs in results:
            assembler.add(runs)
            released = assembler.release(batch.end)
            if released:
                yield serialize_runs(released)
