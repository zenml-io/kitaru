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
"""Per-window session and duration estimates and the suggested window."""

import math
from collections.abc import Callable, Iterable, Mapping
from contextvars import ContextVar
from dataclasses import dataclass, replace
from datetime import datetime

from kitaru.api_models.v1.import_preflight import ImportPreflightBudget, WindowEstimate
from kitaru.task.preflight_adapter import (
    ListedRecord,
    PagedTraceReads,
    PreflightAdapter,
    TraceListing,
    WindowCounts,
)

__all__ = [
    "ESTIMATED_SESSIONS_STORED_PER_SECOND",
    "NewestBuckets",
    "PageShape",
    "RequestPace",
    "estimate_window",
    "find_bucket",
    "fits_time",
    "get_import_seconds",
    "get_kept_sessions",
    "get_window_sessions",
    "mark_suggested",
    "requested_windows",
    "take_newest_buckets",
]

# Sessions an import task stores per second, measured with one worker against
# a local server and Postgres. Batched ingest raises it substantially.
ESTIMATED_SESSIONS_STORED_PER_SECOND = 100.0

# Importer estimate hooks take only the query and budget, so the worker hands
# the requested look-back windows to the engine through the task's context.
requested_windows: ContextVar[tuple[int, ...]] = ContextVar(
    "requested_windows", default=()
)


@dataclass(frozen=True)
class PageShape:
    """Ratios read off one listing page.

    Attributes:
        traces_per_record: Distinct traces per listed record.
        sessions_per_trace: Distinct sessions per distinct trace.
    """

    traces_per_record: float = 1.0
    sessions_per_trace: float = 1.0

    @classmethod
    def from_records(cls, records: list[ListedRecord]) -> "PageShape":
        """Read the ratios of a page, a trace being its own session unless named.

        A trace is in the session any of its records names, since a listing
        can name it on the root record only.

        Args:
            records: Records of the page.

        Returns:
            The ratios, 1 each for an empty page.
        """
        sessions: dict[str, str | None] = {}
        for record in records:
            if record.trace_id:
                sessions[record.trace_id] = record.session_key or sessions.get(
                    record.trace_id
                )
        if not sessions:
            return cls()
        distinct = {key or trace_id for trace_id, key in sessions.items()}
        return cls(
            traces_per_record=len(sessions) / len(records),
            sessions_per_trace=len(distinct) / len(sessions),
        )


@dataclass(frozen=True)
class RequestPace:
    """How fast the provider answers the requests of an import.

    Attributes:
        seconds_per_request: Measured wall time of one listing request.
        concurrency: Trace reads the import runs at once.
        requests_per_minute: Provider request limit, None when unknown.
        seconds_per_read: Measured wall time of one trace read request, None
            to assume that of a listing request.
    """

    seconds_per_request: float
    concurrency: int = 1
    requests_per_minute: int | None = None
    seconds_per_read: float | None = None


def get_import_seconds(
    adapter: PreflightAdapter,
    counts: WindowCounts,
    sessions: int,
    traces: int,
    pace: RequestPace,
) -> float:
    """Estimate the wall time of importing a counted window.

    Listing pages run one after another, since each needs the cursor of the
    one before, while trace reads run at the import's concurrency. A batched
    read that pages through its traces' records takes a request per page of
    the records its traces hold on average. Reading
    takes at least the time a known request limit allows for all of them.
    Storing takes a fixed rate per session.

    Args:
        adapter: Provider reads with the importer's page and read sizes.
        counts: Provider counts of the window.
        sessions: Estimated sessions.
        traces: Estimated traces.
        pace: Measured request latency, concurrency, and request limit.

    Returns:
        Estimated seconds.
    """
    lists_traces = isinstance(adapter, TraceListing) and adapter.lists_traces
    # A provider that cannot tell traces apart still reports records.
    listed = (counts.traces if lists_traces else 0) or counts.records
    pages = math.ceil(listed / adapter.page_size)
    requests_per_read = adapter.requests_per_trace
    if isinstance(adapter, PagedTraceReads) and counts.traces:
        records_per_read = adapter.traces_per_read * counts.records / counts.traces
        requests_per_read = max(
            requests_per_read, math.ceil(records_per_read / adapter.read_page_size)
        )
    trace_requests = math.ceil(traces / adapter.traces_per_read) * requests_per_read
    seconds_per_read = (
        pace.seconds_per_request
        if pace.seconds_per_read is None
        else pace.seconds_per_read
    )
    reading = (
        pages * pace.seconds_per_request
        + trace_requests * seconds_per_read / max(1, pace.concurrency)
    )
    if pace.requests_per_minute is not None:
        reading = max(reading, (pages + trace_requests) * 60 / pace.requests_per_minute)
    return reading + sessions / ESTIMATED_SESSIONS_STORED_PER_SECOND


def get_window_sessions(counts: WindowCounts, shape: PageShape) -> tuple[int, int]:
    """Estimate the sessions and traces of a counted window.

    Args:
        counts: Provider counts of the window.
        shape: Ratios of the newest listing page.

    Returns:
        Estimated sessions and traces.
    """
    # A provider without semantic roots still reports records.
    traces = counts.traces or round(counts.records * shape.traces_per_record)
    if counts.records:
        # Rounding must not turn a window holding records into an empty one.
        traces = max(1, traces)
        return max(1, round(traces * shape.sessions_per_trace)), traces
    return 0, 0


def get_kept_sessions(sessions: int, session_cap: int | None) -> int:
    """Return the sessions an import keeps, the newest up to the cap.

    Args:
        sessions: Sessions in the window.
        session_cap: Sessions an import keeps, None when unbounded.

    Returns:
        Kept sessions.
    """
    return sessions if session_cap is None else min(sessions, session_cap)


def estimate_window(
    adapter: PreflightAdapter,
    window: tuple[int, datetime],
    counts: WindowCounts | None,
    shape: PageShape,
    pace: RequestPace,
    *,
    session_cap: int | None = None,
    plans: Mapping[str, int] | None = None,
) -> WindowEstimate:
    """Estimate the sessions and import time of one look-back window.

    The import lists the whole window but reads and stores only the sessions
    it keeps, so its time counts every listing page and the kept share of
    the traces.

    Args:
        adapter: Provider reads with the importer's page and read sizes.
        window: Look-back seconds and window start.
        counts: Provider counts of the window, None when not counted.
        shape: Ratios of the newest listing page.
        pace: Measured request latency, concurrency, and request limit.
        session_cap: Sessions an import keeps, the newest first, None when
            unbounded.
        plans: Per-minute request limit by plan, to also estimate the import
            time under each plan.

    Returns:
        The estimate, without numbers when the window was not counted.
    """
    seconds, since = window
    if counts is None:
        return WindowEstimate(seconds=seconds, since=since, suggested=False)
    sessions, traces = get_window_sessions(counts, shape)
    kept = get_kept_sessions(sessions, session_cap)
    kept_traces = round(traces * kept / sessions) if sessions else traces
    return WindowEstimate(
        seconds=seconds,
        since=since,
        sessions=sessions,
        imported_sessions=kept,
        imported_since=since
        if kept == sessions
        else _get_start(find_bucket(counts, kept * counts.records / sessions)),
        traces=traces,
        duration_seconds=get_import_seconds(adapter, counts, kept, kept_traces, pace),
        plan_durations={
            plan: get_import_seconds(
                adapter,
                counts,
                kept,
                kept_traces,
                replace(pace, requests_per_minute=requests_per_minute),
            )
            for plan, requests_per_minute in plans.items()
        }
        if plans
        else None,
        suggested=False,
    )


def _sort_newest_first(
    segments: Iterable[tuple[datetime, datetime, float]],
) -> list[tuple[datetime, datetime, float]]:
    """Return the buckets that hold records, the newest first."""
    return sorted(
        (segment for segment in segments if segment[2] > 0),
        key=lambda segment: segment[1],
        reverse=True,
    )


def _get_start(
    bucket: tuple[datetime, datetime, float] | None,
) -> datetime | None:
    """Return a bucket's start, the only time sure to precede its records."""
    return None if bucket is None else bucket[0]


def find_bucket(
    counts: WindowCounts, records: float
) -> tuple[datetime, datetime, float] | None:
    """Find the bucket where the newest counts reach some records.

    Args:
        counts: Provider counts with their time buckets.
        records: Records to reach, counting back from the newest.

    Returns:
        The bucket, None when the buckets hold fewer records.
    """
    remaining = records
    for bucket in _sort_newest_first(counts.segments):
        if bucket[2] >= remaining:
            return bucket
        remaining -= bucket[2]
    return None


@dataclass(frozen=True)
class NewestBuckets:
    """The newest whole buckets of a range that pass a limit.

    Attributes:
        since: Start of the oldest bucket taken, None when none passes.
        records: Records in the buckets taken.
        rejected: The next older bucket, which passes only in part or not at
            all, None when every bucket was taken.
    """

    since: datetime | None
    records: float
    rejected: tuple[datetime, datetime, float] | None


def take_newest_buckets(
    segments: Iterable[tuple[datetime, datetime, float]],
    fits: Callable[[float], bool],
) -> NewestBuckets:
    """Take whole buckets from the newest back while their records fit.

    Args:
        segments: Records per time bucket, as start, end, and count.
        fits: Whether an import of a number of records fits the limits.

    Returns:
        The buckets taken and the first one that did not fit.
    """
    since, records = None, 0.0
    for segment in _sort_newest_first(segments):
        if not fits(records + segment[2]):
            return NewestBuckets(since, records, segment)
        since, records = segment[0], records + segment[2]
    return NewestBuckets(since, records, None)


def fits_time(
    window: WindowEstimate, budget: ImportPreflightBudget, time_share: float
) -> bool:
    """Return whether importing a counted window's kept sessions fits the time limit.

    The kept sessions never exceed the session cap, so the time limit is the
    only one a window can miss.

    Args:
        window: Window estimate.
        budget: Preflight budget with the import task time limit.
        time_share: Share of the time limit a suggested window may fill.

    Returns:
        Whether the window fits, False without counts.
    """
    if window.imported_sessions is None:
        return False
    return (
        budget.max_seconds is None
        or window.duration_seconds is None
        or window.duration_seconds <= budget.max_seconds * time_share
    )


def mark_suggested(
    windows: list[WindowEstimate], budget: ImportPreflightBudget, time_share: float
) -> list[WindowEstimate]:
    """Mark the largest non-empty window whose kept sessions fit the time limit.

    An empty window is never suggested, since importing it brings nothing.

    Args:
        windows: Window estimates in request order.
        budget: Preflight budget with the import task time limit.
        time_share: Share of the time limit a suggested window may fill.

    Returns:
        The estimates with at most one marked suggested, none when no
        non-empty window fits.
    """
    fitting = [
        index
        for index, window in enumerate(windows)
        if window.sessions and fits_time(window, budget, time_share)
    ]
    pick = max(fitting, key=lambda index: windows[index].seconds, default=None)
    return [
        window.model_copy(update={"suggested": index == pick})
        for index, window in enumerate(windows)
    ]
