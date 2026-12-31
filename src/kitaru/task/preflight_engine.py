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
"""Provider-neutral import preflight that checks access and counts windows."""

import asyncio
import math
import time
from collections.abc import Awaitable, Callable, Mapping
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from typing import TypeVar

from kitaru.api_models.v1.import_preflight import (
    CountStatus,
    CredentialCheck,
    CredentialStatus,
    ImportPreflightBudget,
    ImportPreflightResult,
    ImportPreflightSuggestion,
    WindowEstimate,
)
from kitaru.api_models.v1.imports import ImportQuery
from kitaru.task.count_cache import MINUTE
from kitaru.task.import_progress import fail_on_rate_limits
from kitaru.task.preflight import format_duration
from kitaru.task.preflight_adapter import (
    PreflightAdapter,
    RecordPage,
    SampledReads,
    WarmedUpReads,
    WindowCounts,
)
from kitaru.task.preflight_windows import (
    TIME_SHARE,
    NewestBuckets,
    PageShape,
    RequestPace,
    estimate_window,
    find_bucket,
    fits_time,
    get_import_seconds,
    mark_suggested,
    requested_windows,
    take_newest_buckets,
)

__all__ = ["PREFLIGHT_TIMEOUT_SECONDS", "run_preflight"]

PREFLIGHT_TIMEOUT_SECONDS = 30.0
# Extra counts a suggestion may take to split buckets too large to import
# whole, since count APIs can have tight quotas.
_MAX_SPLITS = 3
# Wait assumed when a provider rate-limits without naming one, matching the
# per-minute windows providers limit requests in.
_DEFAULT_RETRY_AFTER_SECONDS = 60.0
# Pause before repeating a request that could not reach the provider.
_UNREACHABLE_RETRY_SECONDS = 1.0
# Widest bucket that places the oldest kept session well enough, since clients
# show its start as a day.
_START_PRECISION = timedelta(days=1)

T = TypeVar("T")


class _RateLimitedError(Exception):
    """The provider rate-limited a preflight request."""

    def __init__(self, retry_after: float | None) -> None:
        super().__init__("The provider rate-limited the preflight")
        self.retry_after = retry_after


class _CountFailedError(Exception):
    """The provider answered a count request with an error."""


async def run_preflight(
    adapter: PreflightAdapter,
    query: ImportQuery,
    budget: ImportPreflightBudget,
    *,
    timeout_seconds: float = PREFLIGHT_TIMEOUT_SECONDS,
    plans: Mapping[str, int] | None = None,
) -> ImportPreflightResult:
    """Check read access with one listing and estimate windows from counts.

    Rate limits fail the requests that hit them instead of being waited out,
    and the result names when the provider allows requests again.

    Args:
        adapter: Provider reads.
        query: Provider selection.
        budget: Session cap and import task time limit.
        timeout_seconds: Seconds the check may take.
        plans: Per-minute request limit by plan, for a provider whose plan
            sets its limit, so each window also estimates the import time
            under every plan.

    Returns:
        Access status with per-window estimates, or only the status when
        access failed.

    Raises:
        Exception: A request raised an error the adapter does not classify.
    """
    access = _AccessCheck()
    try:
        with fail_on_rate_limits():
            async with asyncio.timeout(timeout_seconds):
                return await _estimate(adapter, query, budget, plans, access)
    except TimeoutError:
        if access.confirmed:
            # The provider answered, so only the counting ran out of time.
            return ImportPreflightResult(
                supported=True,
                access_check=CredentialCheck(status=CredentialStatus.OK),
                count_status=CountStatus.FAILED,
            )
        return _get_failure(CredentialStatus.UNREACHABLE)
    except Exception as exc:
        error = adapter.classify_error(exc)
        if error is None:
            raise
        return _get_failure(error.status, error.retry_after)


@dataclass
class _AccessCheck:
    """Whether the provider has answered the access check."""

    confirmed: bool = False


def _get_retry_time(retry_after: float | None) -> datetime:
    """Return when a rate-limited provider allows requests again."""
    wait = _DEFAULT_RETRY_AFTER_SECONDS if retry_after is None else retry_after
    return datetime.now(UTC) + timedelta(seconds=wait)


def _get_failure(
    status: CredentialStatus, retry_after: float | None = None
) -> ImportPreflightResult:
    """Report safe diagnostics without provider bodies or request headers."""
    return ImportPreflightResult(
        supported=True,
        access_check=CredentialCheck(status=status),
        rate_limited_until=_get_retry_time(retry_after)
        if status == CredentialStatus.RATE_LIMITED
        else None,
    )


async def _retry_unreachable(
    adapter: PreflightAdapter, request: Callable[[], Awaitable[T]]
) -> T:
    """Run a request, repeating it once when it cannot reach the provider.

    Raises:
        Exception: The request failed with another error, or failed twice.
    """
    try:
        return await request()
    except Exception as exc:
        error = adapter.classify_error(exc)
        if error is None or error.status != CredentialStatus.UNREACHABLE:
            raise
    await asyncio.sleep(_UNREACHABLE_RETRY_SECONDS)
    return await request()


async def _count(
    adapter: PreflightAdapter, since: datetime, until: datetime
) -> WindowCounts | None:
    """Ask the provider for exact counts of a range.

    Raises:
        _RateLimitedError: The provider rate-limited the count.
        _CountFailedError: The provider answered with another error.
    """
    try:
        return await _retry_unreachable(
            adapter, lambda: adapter.count_window(since, until)
        )
    except Exception as exc:
        error = adapter.classify_error(exc)
        if error is None:
            raise
        if error.status == CredentialStatus.RATE_LIMITED:
            raise _RateLimitedError(error.retry_after) from exc
        raise _CountFailedError from exc


def _get_count_status(
    outcomes: list[WindowCounts | BaseException | None],
) -> CountStatus:
    """Summarize the count outcomes, a rate limit before a failure."""
    if all(isinstance(outcome, WindowCounts) for outcome in outcomes):
        return CountStatus.COUNTED
    if any(isinstance(outcome, _RateLimitedError) for outcome in outcomes):
        return CountStatus.RATE_LIMITED
    if any(isinstance(outcome, _CountFailedError) for outcome in outcomes):
        return CountStatus.FAILED
    return CountStatus.UNSUPPORTED


def _get_windows(query: ImportQuery) -> list[tuple[int, datetime, datetime]]:
    """Return the look-back seconds, start, and end of each window to check.

    Without requested windows, the selection's own range is the one window.
    """
    windows = list(dict.fromkeys(requested_windows.get()))
    if not windows:
        since, until = query.get_window()
        seconds = max(1, math.ceil((until - since).total_seconds()))
        return [(seconds, since, until)]
    until = datetime.now(UTC)
    return [(seconds, until - timedelta(seconds=seconds), until) for seconds in windows]


async def _time_read(
    adapter: PreflightAdapter, page: RecordPage, since: datetime
) -> float | None:
    """Measure one request of a trace read on the newest listed traces.

    Returns:
        Seconds per request, None when the adapter offers no sample, the page
        lists no traces, or the read failed.
    """
    trace_ids = list(dict.fromkeys(record.trace_id for record in page.records))
    if not isinstance(adapter, SampledReads) or not trace_ids:
        return None
    started = time.perf_counter()
    try:
        await adapter.read_sample(trace_ids[: adapter.traces_per_read], since)
    except Exception as exc:
        if adapter.classify_error(exc) is None:
            raise
        return None
    return (time.perf_counter() - started) / adapter.requests_per_trace


async def _refine_start(
    adapter: PreflightAdapter, counts: WindowCounts | None, estimate: WindowEstimate
) -> WindowEstimate:
    """Place the oldest kept session within a day by splitting its bucket.

    A failed count keeps the start found so far.
    """
    sessions, kept = estimate.sessions, estimate.imported_sessions
    if counts is None or not sessions or kept is None or kept >= sessions:
        return estimate
    records = kept * counts.records / sessions
    bucket = find_bucket(counts, records)
    if bucket is None or bucket[1] - bucket[0] <= _START_PRECISION:
        return estimate
    try:
        finer = await _count(adapter, bucket[0], bucket[1])
    except (_RateLimitedError, _CountFailedError):
        return estimate
    newer = sum(segment[2] for segment in counts.segments if segment[0] >= bucket[1])
    found = None if finer is None else find_bucket(finer, records - newer)
    if found is None:
        return estimate
    return estimate.model_copy(update={"imported_since": found[0]})


async def _estimate(
    adapter: PreflightAdapter,
    query: ImportQuery,
    budget: ImportPreflightBudget,
    plans: Mapping[str, int] | None,
    access: _AccessCheck,
) -> ImportPreflightResult:
    """List the newest page to check access, then count each window."""
    ok = CredentialCheck(status=CredentialStatus.OK)
    if query.trace_ids is not None:
        ids = list(dict.fromkeys(query.trace_ids))
        if not ids:
            return _get_failure(CredentialStatus.UNKNOWN)
        await _retry_unreachable(adapter, lambda: adapter.list_trace(ids[0]))
        return ImportPreflightResult(supported=True, access_check=ok)
    windows = _get_windows(query)
    longest = max(windows, key=lambda window: window[0])
    if isinstance(adapter, WarmedUpReads):
        await _retry_unreachable(adapter, adapter.warm_up)

    async def list_timed() -> tuple[RecordPage, float]:
        """List the longest window and return the page with its latency."""
        started = time.perf_counter()
        page = await adapter.list_window(longest[1], longest[2])
        return page, time.perf_counter() - started

    # Time only the listing, since a count can come from a cache or take
    # several requests, so its wall time is not that of one import request.
    page, latency = await _retry_unreachable(adapter, list_timed)
    access.confirmed = True
    limits = [plan.requests_per_minute for plan in adapter.get_plan_limits()]
    pace = RequestPace(
        seconds_per_request=latency,
        concurrency=query.concurrency,
        # A provider hiding its limit is held to its slowest published plan.
        requests_per_minute=page.request_limit or min(limits, default=None),
        seconds_per_read=await _time_read(adapter, page, longest[1]),
    )
    shape = PageShape.from_records(page.records)
    # Start with the longest window, so an adapter that caches counts reads
    # them once for all the shorter windows inside it.
    ordered = sorted(windows, key=lambda window: window[0], reverse=True)
    counted = await asyncio.gather(
        *(_count(adapter, since, until) for _, since, until in ordered),
        return_exceptions=True,
    )
    by_window = dict(zip(ordered, counted, strict=True))
    outcomes = [by_window[window] for window in windows]
    waits: list[float | None] = []
    estimates = []
    for (seconds, since, _), outcome in zip(windows, outcomes, strict=True):
        if isinstance(outcome, _RateLimitedError):
            waits.append(outcome.retry_after)
        elif isinstance(outcome, BaseException) and not isinstance(
            outcome, _CountFailedError
        ):
            raise outcome
        counts = outcome if isinstance(outcome, WindowCounts) else None
        estimate = estimate_window(
            adapter,
            (seconds, since),
            counts,
            shape,
            pace,
            session_cap=budget.session_cap,
            plans=plans,
        )
        estimates.append(await _refine_start(adapter, counts, estimate))
    estimates = mark_suggested(estimates, budget)
    longest_counts = outcomes[windows.index(longest)]
    return ImportPreflightResult(
        supported=True,
        access_check=ok,
        count_status=_get_count_status(list(outcomes)),
        windows=estimates,
        suggestion=await _suggest(
            _CheckedRange(
                estimate=estimates[windows.index(longest)],
                counts=longest_counts
                if isinstance(longest_counts, WindowCounts)
                else None,
                until=longest[2],
            ),
            estimates,
            adapter,
            pace,
            budget,
        ),
        rate_limited_until=_get_retry_time(
            max((wait for wait in waits if wait is not None), default=None)
        )
        if waits
        else None,
    )


@dataclass(frozen=True)
class _CheckedRange:
    """Estimate and counts of the whole checked range."""

    estimate: WindowEstimate
    counts: WindowCounts | None
    until: datetime


async def _find_newest_buckets(
    adapter: PreflightAdapter,
    counts: WindowCounts,
    fits: Callable[[float], bool],
) -> NewestBuckets:
    """Take the newest buckets that fit, splitting the one that does not.

    Counting a single bucket's range returns finer buckets, so a burst that
    fills one bucket can still be cut. A failed count keeps the buckets
    found so far.
    """
    segments = counts.segments
    newest = take_newest_buckets(segments, fits)
    for _ in range(_MAX_SPLITS):
        rejected = newest.rejected
        if rejected is None or rejected[1] - rejected[0] <= MINUTE:
            break
        try:
            finer = await _count(adapter, rejected[0], rejected[1])
        except (_RateLimitedError, _CountFailedError):
            break
        if finer is None or not finer.segments:
            break
        segments = [
            *(segment for segment in segments if segment != rejected),
            *finer.segments,
        ]
        newest = take_newest_buckets(segments, fits)
    return newest


async def _suggest(
    checked: _CheckedRange,
    windows: list[WindowEstimate],
    adapter: PreflightAdapter,
    pace: RequestPace,
    budget: ImportPreflightBudget,
) -> ImportPreflightSuggestion | None:
    """Suggest the newest-first range whose import fits the time limit.

    The start is the edge of a counted time bucket holding records, so the
    range is never empty. Without such buckets it is the start of the largest
    non-empty window that fits.

    Args:
        checked: Estimate, counts, and end of the whole checked range.
        windows: Window estimates.
        adapter: Provider reads with the importer's page and read sizes.
        pace: Measured request latency, concurrency, and request limit.
        budget: Session cap and import task time limit.

    Returns:
        The suggestion, None when importing the checked range's kept sessions
        fits the time limit, the range was not counted, or nothing non-empty
        fits.
    """
    estimate, counts = checked.estimate, checked.counts
    if (
        counts is None
        or not counts.records
        or not estimate.sessions
        or fits_time(estimate, budget)
    ):
        return None
    sessions_per_record = estimate.sessions / counts.records
    traces_per_record = (estimate.traces or 0) / counts.records
    limit = math.inf if budget.max_seconds is None else budget.max_seconds * TIME_SHARE
    cap = math.inf if budget.session_cap is None else budget.session_cap

    def fits(records: float) -> bool:
        """Return whether importing the newest records fits cap and time."""
        sessions = round(records * sessions_per_record)
        traces = round(records * traces_per_record)
        part = WindowCounts(records=round(records), traces=traces)
        seconds = get_import_seconds(adapter, part, sessions, traces, pace)
        return sessions <= cap and seconds <= limit

    newest = await _find_newest_buckets(adapter, counts, fits)
    since = newest.since
    sessions = max(1, round(newest.records * sessions_per_record))
    if since is None:
        fitting = [
            (window.sessions, window.since)
            for window in windows
            if window.sessions and window.sessions <= cap and fits_time(window, budget)
        ]
        if not fitting:
            return None
        sessions, since = max(fitting)
    return ImportPreflightSuggestion(
        since=since,
        until=checked.until,
        sessions=sessions,
        reason=f"Importing about {estimate.imported_sessions or 0:,} sessions "
        f"would take about {format_duration(estimate.duration_seconds or 0)}, "
        f"more than the {format_duration((budget.max_seconds or 0) * TIME_SHARE)} "
        f"that fits safely in the {format_duration(budget.max_seconds or 0)} an "
        f"import task may run. The suggested window holds about {sessions:,} sessions, "
        "newest first.",
    )
