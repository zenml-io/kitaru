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
import os
import re
from collections.abc import AsyncGenerator, Awaitable, Callable
from contextlib import aclosing
from datetime import UTC, datetime, timedelta
from email.utils import parsedate_to_datetime
from typing import Any, NamedTuple, TypeVar

from langsmith import APIConnectionError, APIStatusError, Client, RateLimitError
from langsmith.resources.runs import AsyncRunsResource
from langsmith.types.run import Run
from langsmith.types.run_query_v2_params import RunSelectField
from langsmith.utils import LangSmithRateLimitError, LangSmithRetry, get_tracer_project
from pydantic import ConfigDict

from kitaru.api_models.v1.imports import ImportQuery
from kitaru.task.import_progress import waits_out_rate_limits
from kitaru.task.importer import retry_rate_limited, stream_bounded

from .importer import get_default_join_value

__all__ = [
    "TRACES_PER_BATCH",
    "RateLimitAwareClient",
    "fetch",
    "fetch_runs",
    "get_retry_after",
    "resolve_project_id",
    "serialize_runs",
    "wait_for_runs",
]

T = TypeVar("T")

_POLL_INTERVAL = 2.0
# LangSmith limits requests per 10 seconds, and its 429 responses for run
# queries name no wait.
_RATE_LIMIT_RETRY_AFTER = 10.0
# Matches the attempts the SDK's own retries used to add, since listing the
# window's root runs fails the whole import once retries run out.
_RATE_LIMIT_RETRIES = 30
_TRANSIENT_RETRIES = 3
_TRANSIENT_BACKOFF_SECONDS = 1.0
# Request timeouts and lock conflicts, which the SDK used to retry.
_TRANSIENT_STATUS_CODES = frozenset({408, 409})
# Listed root runs whose start times span one range request.
TRACES_PER_BATCH = 25
# LangSmith Cloud's web app, whose URL is easily copied from the browser. It
# rejects API requests with a 403 that looks like a bad key. A region is one
# label, as in eu.smith.langchain.com, and its API lives on eu.api.smith.
_WEB_APP_URL = re.compile(
    r"(?:https?://)?(?P<region>(?!api\.)[a-z0-9-]+\.)?smith\.langchain\.com(?:[/?#]|$)",
    re.IGNORECASE,
)
# Added past the latest root run end so the last batch's exclusive upper
# bound still covers runs starting at that end.
_BATCH_END_MARGIN = timedelta(seconds=1)
# Earliest start time used when fetching arbitrary trace ids without a
# caller-supplied `since` bound, since /api/v2/runs/query defaults
# min_start_time to 1 day ago.
_EPOCH = datetime(1970, 1, 1, tzinfo=UTC)

_ROOT_RUN_SELECTS: tuple[RunSelectField, ...] = (
    "ID",
    "TRACE_ID",
    "START_TIME",
    "END_TIME",
    "EXTRA",
    "METADATA",
    "THREAD_ID",
    "PROJECT_ID",
)

_RUN_SELECTS: tuple[RunSelectField, ...] = (
    "ID",
    "TRACE_ID",
    "PARENT_RUN_IDS",
    "IS_ROOT",
    "PROJECT_ID",
    "NAME",
    "RUN_TYPE",
    "STATUS",
    "START_TIME",
    "END_TIME",
    "DOTTED_ORDER",
    "ERROR",
    "INPUTS",
    "OUTPUTS",
    "EXTRA",
    "METADATA",
    "THREAD_ID",
    "TAGS",
    "REFERENCE_EXAMPLE_ID",
    "PROMPT_TOKENS",
    "COMPLETION_TOKENS",
    "TOTAL_TOKENS",
    "TOTAL_COST",
    "PROMPT_TOKEN_DETAILS",
    "COMPLETION_TOKEN_DETAILS",
)


def _parse_retry_after(value: str | None) -> float:
    """Parse a Retry-After header value into a wait in seconds.

    Args:
        value: Retry-After header value, or None when absent.

    Returns:
        Seconds to wait, falling back to the fixed default when absent or
        unparsable.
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


def get_retry_after(exc: Exception) -> float | None:
    """Return the LangSmith rate limit wait in seconds, or None otherwise.

    Args:
        exc: Exception raised while calling the LangSmith API.

    Returns:
        Seconds to wait before retrying on a LangSmith rate limit error,
        or None for any other exception.
    """
    if isinstance(exc, RateLimitError):
        return _parse_retry_after(exc.response.headers.get("Retry-After"))
    if isinstance(exc, LangSmithRateLimitError):
        return _RATE_LIMIT_RETRY_AFTER
    return None


def _get_api_url() -> str | None:
    """Return the API URL to use in place of a LangSmith web app endpoint.

    Returns:
        The API URL of the web app's region, None when the configured endpoint
        is unset or not the web app, which leaves it to the SDK.
    """
    endpoint = os.environ.get("LANGSMITH_ENDPOINT") or os.environ.get(
        "LANGCHAIN_ENDPOINT", ""
    )
    match = _WEB_APP_URL.match(endpoint.strip())
    return f"https://{match['region'] or ''}api.smith.langchain.com" if match else None


class RateLimitAwareClient(Client):
    """LangSmith client that leaves rate limits to the caller's retries.

    The SDK would wait out a 429 itself, hidden from import progress and the
    preflight, so its request retries skip 429 and the v2 runs resource does
    not retry at all.
    """

    def __init__(
        self,
        *,
        retry_config: LangSmithRetry | None = None,
        timeout_ms: int | None = None,
    ) -> None:
        """Create the client without background tracing.

        Args:
            retry_config: Request retries, the SDK's defaults without 429
                when None.
            timeout_ms: Request timeout, the SDK's default when None.
        """
        super().__init__(
            api_url=_get_api_url(),
            retry_config=retry_config or _get_retry_config(),
            timeout_ms=timeout_ms,
            auto_batch_tracing=False,
        )

    @property
    def runs(self) -> AsyncRunsResource:
        """Return the v2 runs resource without SDK retries.

        Returns:
            The runs resource.
        """
        # The parent property checks the backend version before the resource
        # is used, and the SDK offers no public way to drop its retries.
        _ = super().runs
        return AsyncRunsResource(self._get_langsmith_api().with_options(max_retries=0))


def _get_retry_config() -> LangSmithRetry:
    """Return the SDK's default request retries without retrying 429."""
    return LangSmithRetry(
        total=3,
        status_forcelist=[500, 502, 503, 504, 408, 425],
        backoff_factor=0.5,
        raise_on_redirect=False,
        raise_on_status=False,
        respect_retry_after_header=True,
        allowed_methods=None,
    )


def _is_transient(exc: Exception) -> bool:
    """Tell whether a failed v2 read may succeed when repeated."""
    if isinstance(exc, APIStatusError):
        return exc.status_code >= 500 or exc.status_code in _TRANSIENT_STATUS_CODES
    return isinstance(exc, APIConnectionError)


async def _call_with_retries(call: Callable[[], Awaitable[T]]) -> T:
    """Await a read, waiting out rate limits and retrying transient failures.

    Outside an import, rate limits and transient failures fail at once.

    Args:
        call: Factory of the awaitable to run.

    Returns:
        Result of the call.
    """
    attempt = 0
    while True:
        try:
            return await retry_rate_limited(
                call, get_retry_after, max_retries=_RATE_LIMIT_RETRIES
            )
        except Exception as exc:
            if (
                not _is_transient(exc)
                or attempt >= _TRANSIENT_RETRIES
                or not waits_out_rate_limits()
            ):
                raise
        await asyncio.sleep(_TRANSIENT_BACKOFF_SECONDS * 2**attempt)
        attempt += 1


async def resolve_project_id(client: Client, project_name: str | None) -> str:
    """Resolve a LangSmith project name to its project UUID string.

    Args:
        client: LangSmith client.
        project_name: LangSmith project name, or the SDK tracer project when None.

    Returns:
        Resolved project UUID string.
    """
    resolved_name = project_name or get_tracer_project()
    project = await _call_with_retries(
        lambda: client.aread_project(project_name=resolved_name)
    )
    return str(project.id)


async def _query_trace_runs(
    client: Client,
    trace_id: str,
    *,
    project_id: str,
    min_start_time: datetime,
) -> list[Run]:
    """Fetch all runs of one trace via the LangSmith v2 runs query API.

    Args:
        client: LangSmith client.
        trace_id: LangSmith trace id.
        project_id: LangSmith project UUID.
        min_start_time: Lower bound on run start times.

    Returns:
        Trace runs.
    """
    return [
        run
        async for run in client.runs.query(
            project_ids=[project_id],
            trace_id=trace_id,
            min_start_time=min_start_time,
            selects=list(_RUN_SELECTS),
        )
    ]


def _trace_has_ended(runs: list[Run], trace_id: str) -> bool:
    """Return whether the root run is present and every run has an end time."""
    has_root = any(str(run.id) == trace_id for run in runs)
    return has_root and all(run.end_time is not None for run in runs)


async def wait_for_runs(
    client: Client,
    trace_id: str,
    *,
    project_id: str | None = None,
    min_start_time: datetime | None = None,
) -> list[Run]:
    """Poll the LangSmith API until the trace is complete.

    Args:
        client: LangSmith client.
        trace_id: LangSmith trace id.
        project_id: Optional LangSmith project UUID; resolved from the
            active tracer project when omitted.
        min_start_time: Optional lower bound on run start times.

    Returns:
        Fetched trace runs.
    """
    resolved_project_id = project_id or await resolve_project_id(client, None)
    effective_min_start = min_start_time or _EPOCH
    # The trace is complete when the root run is present, every run has
    # an end time, and the run count is stable across two consecutive
    # polls.
    previous_count: int | None = None
    while True:
        runs = await _query_trace_runs(
            client,
            trace_id,
            project_id=resolved_project_id,
            min_start_time=effective_min_start,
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
    min_start_time: datetime | None = None,
) -> list[Run]:
    """Fetch the runs of a trace once from the LangSmith API.

    Args:
        client: LangSmith client.
        trace_id: LangSmith trace id.
        project_id: Optional LangSmith project UUID; resolved from the
            active tracer project when omitted.
        min_start_time: Optional lower bound on run start times.

    Returns:
        Fetched trace runs.
    """
    resolved_project_id = project_id or await resolve_project_id(client, None)
    effective_min_start = min_start_time or _EPOCH
    return await _call_with_retries(
        lambda: _query_trace_runs(
            client,
            trace_id,
            project_id=resolved_project_id,
            min_start_time=effective_min_start,
        )
    )


def _serialize_run(run: Run) -> dict[str, Any]:
    """Normalize a LangSmith v2 run model into a parser-ready dictionary."""
    payload = run.model_dump(mode="json")
    parent_run_ids = payload.get("parent_run_ids")
    if (
        payload.get("parent_run_id") in (None, "")
        and isinstance(parent_run_ids, list)
        and parent_run_ids
    ):
        payload["parent_run_id"] = parent_run_ids[-1]
    run_type = payload.get("run_type")
    if isinstance(run_type, str):
        payload["run_type"] = run_type.lower()
    status = payload.get("status")
    if isinstance(status, str):
        payload["status"] = status.lower()
    return payload


def serialize_runs(runs: list[Run]) -> bytes:
    """Serialize fetched runs into the payload the parser accepts.

    Args:
        runs: Fetched trace runs.

    Returns:
        Trace payload bytes.
    """
    # Serialize with the snake_case run field names the importer parser
    # expects.
    return "\n".join(json.dumps(_serialize_run(run)) for run in runs).encode("utf-8")


class LangSmithImportQuery(ImportQuery):
    """LangSmith import query."""

    model_config = ConfigDict(extra="forbid")

    project_name: str | None = None


def _get_run_start(run: Run) -> datetime:
    """Return a run's start time, falling back to epoch when absent."""
    return run.start_time or _EPOCH


def _get_root_end(run: Run) -> datetime:
    """Return a root run's end time, its start time when it has none."""
    return run.end_time or _get_run_start(run)


async def _list_root_runs(
    client: Client,
    project_id: str,
    since: datetime,
    until: datetime,
) -> list[Run]:
    """List root runs started in a time window, oldest first.

    Args:
        client: LangSmith client.
        project_id: LangSmith project UUID.
        since: Lower bound of trace start time.
        until: Upper bound of trace end time.

    Returns:
        Distinct root runs, ordered by ascending start time.
    """
    # Client.runs.query has no ordering parameter, so sort the root runs
    # here before deduplicating them.
    queried = [
        run
        async for run in client.runs.query(
            project_ids=[project_id],
            is_root=True,
            min_start_time=since,
            max_start_time=until,
            filter=f'lt(end_time, "{until.isoformat()}")',
            selects=list(_ROOT_RUN_SELECTS),
        )
    ]
    runs = sorted(queried, key=lambda run: (_get_run_start(run), str(run.trace_id)))
    roots: list[Run] = []
    seen: set[str] = set()
    for run in runs:
        trace_id = str(run.trace_id)
        if trace_id in seen:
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
        _get_run_start(roots[index]) for index in range(0, len(roots), TRACES_PER_BATCH)
    ]
    final_end = max(_get_root_end(run) for run in roots) + _BATCH_END_MARGIN
    batches: list[_Batch] = []
    start = since
    for end in [*starts[1:], final_end]:
        end = max(start, end)
        batches.append(_Batch(start, end))
        start = end
    return batches


async def _list_batch_runs(client: Client, project_id: str, batch: _Batch) -> list[Run]:
    """Fetch every run starting within one batch's time range via the LangSmith API.

    Args:
        client: LangSmith client.
        project_id: Resolved LangSmith project UUID.
        batch: Run start time range.

    Returns:
        Fetched runs.
    """
    return [
        run
        async for run in client.runs.query(
            project_ids=[project_id],
            min_start_time=batch.start,
            max_start_time=batch.end,
            filter=f'lt(start_time, "{batch.end.isoformat()}")',
            selects=list(_RUN_SELECTS),
        )
    ]


async def _fetch_batch(
    client: Client, project_id: str, batch: _Batch
) -> tuple[_Batch, list[Run]]:
    """Fetch every run starting within one batch's time range.

    Args:
        client: LangSmith client.
        project_id: Resolved LangSmith project UUID.
        batch: Run start time range.

    Returns:
        The batch and its runs, none for an empty range.
    """
    if batch.end <= batch.start:
        return batch, []
    runs = await _call_with_retries(lambda: _list_batch_runs(client, project_id, batch))
    return batch, runs


class _WindowAssembler:
    """Collect batch runs and release groups whose traces are fully fetched.

    Batches are fetched newest first, so a group is released once the
    fetched range reaches back to its earliest trace, and groups come out
    the most recently started first.
    """

    def __init__(self, roots: list[Run]) -> None:
        self._starts = {str(run.trace_id): _get_run_start(run) for run in roots}
        self._runs: dict[str, list[Run]] = {str(run.trace_id): [] for run in roots}
        self._groups: dict[str, list[str]] = {}
        for run in roots:
            trace_id = str(run.trace_id)
            key = get_default_join_value(_serialize_run(run)) or trace_id
            self._groups.setdefault(key, []).append(trace_id)
        self._pending = list(reversed(self._groups))

    def add(self, runs: list[Run]) -> None:
        """Bucket runs by trace, dropping those of unlisted traces.

        Args:
            runs: Runs from one batch.
        """
        # A batch range also catches runs of traces that started before the
        # window, which the root listing did not select.
        for run in runs:
            bucket = self._runs.get(str(run.trace_id))
            if bucket is not None:
                bucket.append(run)

    def release(self, fetched_from: datetime) -> list[Run]:
        """Remove and return the runs of every group complete back to a time.

        Args:
            fetched_from: Inclusive lower bound of run start times fetched
                so far, every later start up to past the last root end
                being fetched too.

        Returns:
            Released runs, in listing order per trace.
        """
        released: list[Run] = []
        pending: list[str] = []
        for key in self._pending:
            trace_ids = self._groups[key]
            # Every run starts no earlier than its root run and no later than
            # its trace ends, so a trace is complete once the fetched range
            # reaches back to its root's start.
            if all(self._starts[trace_id] >= fetched_from for trace_id in trace_ids):
                for trace_id in trace_ids:
                    released.extend(self._runs.pop(trace_id))
            else:
                pending.append(key)
        self._pending = pending
        return released


async def _fetch_trace(
    client: Client,
    trace_id: str,
    *,
    project_id: str,
    min_start_time: datetime,
) -> tuple[str, list[Run]]:
    """Fetch one trace's runs, paired with its trace id.

    Args:
        client: LangSmith client.
        trace_id: LangSmith trace id.
        project_id: Resolved LangSmith project UUID.
        min_start_time: Lower bound on run start times.

    Returns:
        The trace id and its fetched runs.
    """
    return trace_id, await fetch_runs(
        client, trace_id, project_id=project_id, min_start_time=min_start_time
    )


async def fetch(query: dict[str, Any]) -> AsyncGenerator[bytes, None]:
    """Fetch parser payloads matching a query.

    A time-window query lists root runs oldest first, then reads runs in
    contiguous start time ranges, newest range first, each spanning the
    starts of a run of listed roots, so one paginated request covers many
    traces. A trace is complete once the fetched ranges reach back to its
    root run's start, and a thread or session group is released as soon as
    every trace sharing its key is complete, so the parser sees all of a
    group in one payload. Groups come out the most recently started first,
    so an import that stops at its session cap keeps the newest sessions.
    Runs of traces the root listing did not select are dropped. A trace_ids
    query fetches each trace's runs, yields a trace without a resolved thread
    or session key as soon as it is in, and yields traces sharing a key
    together once every requested trace is in. Requests run concurrently up
    to the query's concurrency. A request that hits the LangSmith rate limit
    waits out the reported delay (or a fixed fallback) and retries instead
    of failing the fetch.

    Args:
        query: Fetch query with trace_ids, since, until, and project_name.

    Raises:
        ValueError: The query is invalid.

    Yields:
        One payload per batch that completes at least one group, newest
        first, in the time window case, or one payload per
        standalone requested trace and per shared-key group in the
        trace_ids case. Nothing when no trace matches the query.
    """
    parsed = LangSmithImportQuery.model_validate(query)
    client = RateLimitAwareClient()
    project_id = await resolve_project_id(client, parsed.project_name)

    if parsed.trace_ids is not None:
        min_start_time = parsed.since or _EPOCH
        trace_awaitables = (
            _fetch_trace(
                client,
                trace_id,
                project_id=project_id,
                min_start_time=min_start_time,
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
                root = next((run for run in runs if str(run.id) == trace_id), None)
                key = (
                    get_default_join_value(_serialize_run(root))
                    if root is not None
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
    roots = await _call_with_retries(
        lambda: _list_root_runs(client, project_id, since, until)
    )
    if not roots:
        return

    assembler = _WindowAssembler(roots)
    batch_awaitables = (
        _fetch_batch(client, project_id, batch)
        for batch in reversed(_split_batches(roots, since))
    )
    # Close the stream explicitly so an early stop cancels in-flight fetches.
    async with aclosing(
        stream_bounded(batch_awaitables, parsed.concurrency)
    ) as results:
        async for batch, runs in results:
            assembler.add(runs)
            released = assembler.release(batch.start)
            if released:
                yield serialize_runs(released)
