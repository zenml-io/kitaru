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
"""Provider-neutral preflight engine behavior over a fake adapter."""

import asyncio
import itertools
import math
from collections.abc import Sequence
from datetime import UTC, datetime, timedelta
from types import SimpleNamespace

import pytest

from kitaru.api_models.v1.import_preflight import (
    CountStatus,
    CredentialStatus,
    ImportPreflightBudget,
    ImportPreflightResult,
)
from kitaru.api_models.v1.imports import ImportQuery
from kitaru.task import preflight_engine
from kitaru.task.count_cache import HourlyCounts
from kitaru.task.import_progress import waits_out_rate_limits
from kitaru.task.preflight_adapter import (
    ListedRecord,
    PlanLimit,
    ProviderError,
    RecordPage,
    WindowCounts,
)
from kitaru.task.preflight_engine import run_preflight
from kitaru.task.preflight_windows import (
    ESTIMATED_SESSIONS_STORED_PER_SECOND,
    PageShape,
    RequestPace,
    get_import_seconds,
    requested_windows,
)

HOUR = timedelta(hours=1)
DAY = 24 * 3600
WEEK = 7 * DAY
# Latency the clock stub makes the access-check listing take.
LISTING_SECONDS = 0.4


@pytest.fixture(autouse=True)
def fixed_listing_latency(monkeypatch: pytest.MonkeyPatch) -> None:
    """Make every timed listing take LISTING_SECONDS."""
    ticks = itertools.count(step=LISTING_SECONDS)
    monkeypatch.setattr(
        preflight_engine, "time", SimpleNamespace(perf_counter=lambda: next(ticks))
    )


class FakeProviderError(Exception):
    """HTTP-like provider error."""

    def __init__(self, status_code: int, retry_after: float | None = None) -> None:
        super().__init__(f"HTTP {status_code}")
        self.status_code = status_code
        self.retry_after = retry_after


class FakeAdapter:
    """In-memory provider that counts every window as the same traffic rate.

    Each hour holds `per_hour` traces of two records each, and every two
    traces share a session.
    """

    provider = "Fake"
    page_size = 100
    requests_per_trace = 1.0
    traces_per_read = 1

    def __init__(self, per_hour: int = 60) -> None:
        self.per_hour = per_hour
        self.can_count = True
        self.count_error: Exception | None = None
        self.list_error: Exception | None = None
        self.list_delay = 0.0
        self.count_delay = 0.0
        self.request_limit: int | None = None
        self.plan_limits: list[PlanLimit] = []
        self.listed: list[tuple[datetime, datetime]] = []
        self.counted: list[tuple[datetime, datetime]] = []
        self.traced: list[str] = []
        self.waited_out_rate_limits: list[bool] = []

    async def list_window(self, since: datetime, until: datetime) -> RecordPage:
        self.listed.append((since, until))
        self.waited_out_rate_limits.append(waits_out_rate_limits())
        if self.list_error is not None:
            raise self.list_error
        await asyncio.sleep(self.list_delay)
        records = [
            ListedRecord(f"t{index}", f"s{index // 2}")
            for index in range(4)
            for _ in ("root", "child")
        ]
        return RecordPage(records, self.request_limit)

    async def list_trace(self, trace_id: str) -> RecordPage:
        self.traced.append(trace_id)
        if self.list_error is not None:
            raise self.list_error
        return RecordPage([])

    async def count_window(
        self, since: datetime, until: datetime
    ) -> WindowCounts | None:
        self.counted.append((since, until))
        await asyncio.sleep(self.count_delay)
        self.waited_out_rate_limits.append(waits_out_rate_limits())
        if self.count_error is not None:
            raise self.count_error
        if not self.can_count:
            return None
        hours = round((until - since) / HOUR)
        width = HOUR if hours > 1 else timedelta(minutes=1)
        per_bucket = 2.0 * self.per_hour * (width / HOUR)
        return WindowCounts(
            records=2 * self.per_hour * hours,
            traces=self.per_hour * hours,
            segments=[
                (until - (index + 1) * width, until - index * width, per_bucket)
                for index in range(round((until - since) / width))
            ],
        )

    def classify_error(self, exc: Exception) -> ProviderError | None:
        if not isinstance(exc, FakeProviderError):
            return None
        status = {
            401: CredentialStatus.INVALID_CREDENTIALS,
            429: CredentialStatus.RATE_LIMITED,
            503: CredentialStatus.UNREACHABLE,
        }.get(exc.status_code, CredentialStatus.ERROR)
        return ProviderError(status=status, retry_after=exc.retry_after)

    def get_plan_limits(self) -> list[PlanLimit]:
        return self.plan_limits


async def _check(
    adapter: FakeAdapter,
    windows: tuple[int, ...] = (DAY, WEEK),
    budget: ImportPreflightBudget | None = None,
    query: ImportQuery | None = None,
) -> ImportPreflightResult:
    token = requested_windows.set(windows)
    try:
        return await run_preflight(
            adapter,
            query or ImportQuery(since=datetime.now(UTC) - timedelta(days=1)),
            budget or ImportPreflightBudget(),
        )
    finally:
        requested_windows.reset(token)


async def test_counted_windows_estimate_sessions_and_duration() -> None:
    adapter = FakeAdapter(per_hour=20)
    result = await _check(adapter)
    assert result.access_check.status == CredentialStatus.OK
    assert result.count_status == CountStatus.COUNTED
    assert result.rate_limited_until is None
    day, week = result.windows
    assert (day.seconds, day.traces, day.sessions) == (DAY, 480, 240)
    assert (week.traces, week.sessions) == (7 * 480, 7 * 240)
    # 10 listing pages one after another and 480 trace reads four at a time,
    # each taking as long as the access-check listing.
    assert day.duration_seconds == pytest.approx(
        10 * LISTING_SECONDS
        + 480 * LISTING_SECONDS / 4
        + 240 / ESTIMATED_SESSIONS_STORED_PER_SECOND
    )
    assert week.since < day.since
    assert week.suggested and not day.suggested
    assert result.suggestion is None
    # The newest page of the longest window checks access, once.
    assert adapter.listed == [(week.since, adapter.listed[0][1])]
    assert not any(adapter.waited_out_rate_limits)


async def test_trace_reads_run_at_the_import_concurrency() -> None:
    adapter = FakeAdapter(per_hour=20)
    since = datetime.now(UTC) - timedelta(days=1)
    (serial,) = (
        await _check(adapter, (DAY,), query=ImportQuery(since=since, concurrency=1))
    ).windows
    (wide,) = (
        await _check(adapter, (DAY,), query=ImportQuery(since=since, concurrency=8))
    ).windows
    assert serial.duration_seconds is not None and wide.duration_seconds is not None
    assert serial.duration_seconds - wide.duration_seconds == pytest.approx(
        480 * LISTING_SECONDS * (1 - 1 / 8)
    )


async def test_a_known_request_limit_bounds_reading() -> None:
    adapter = FakeAdapter()
    adapter.request_limit = 60
    (day,) = (await _check(adapter, (DAY,))).windows
    # 29 listing pages and 1440 trace reads at one request a second.
    assert day.duration_seconds == pytest.approx(
        (29 + 1440) + 720 / ESTIMATED_SESSIONS_STORED_PER_SECOND
    )


async def test_a_hidden_limit_uses_the_slowest_plan() -> None:
    adapter = FakeAdapter()
    adapter.plan_limits = [PlanLimit("Pro", 1000), PlanLimit("Hobby", 30)]
    (day,) = (await _check(adapter, (DAY,))).windows
    assert day.duration_seconds == pytest.approx(
        (29 + 1440) * 2 + 720 / ESTIMATED_SESSIONS_STORED_PER_SECOND
    )


async def test_windows_over_the_time_limit_get_a_counted_suggestion() -> None:
    adapter = FakeAdapter()
    result = await _check(adapter, budget=ImportPreflightBudget(max_seconds=600))
    day, week = result.windows
    # A day imports in about 163 seconds, a week in about 1139, so only the
    # day fits 80% of the limit.
    assert day.suggested and not week.suggested
    suggestion = result.suggestion
    assert suggestion is not None
    assert suggestion.since is not None and suggestion.until is not None
    assert week.duration_seconds is not None
    assert suggestion.until == adapter.listed[0][1]
    assert "more than the 8 minutes that fits safely" in suggestion.reason
    assert "in the 10 minutes" in suggestion.reason
    # Whole minutes of one trace each, so within a session of what fits.
    assert suggestion.sessions == pytest.approx(
        math.floor(5040 * 480 / week.duration_seconds), abs=1
    )
    # One extra count splits the hour that fits only in part.
    assert len(adapter.counted) == 3
    # About 0.8 * 600 / 1139 of the week's sessions fit, newest first.
    fitting = (suggestion.until - suggestion.since) / (WEEK * timedelta(seconds=1))
    assert fitting == pytest.approx(480 / week.duration_seconds, rel=0.01)


async def test_windows_over_the_session_cap_import_the_newest() -> None:
    adapter = FakeAdapter()
    result = await _check(adapter, budget=ImportPreflightBudget(session_cap=1000))
    day, week = result.windows
    assert (day.sessions, day.imported_sessions) == (720, 720)
    assert day.imported_since == day.since
    assert (week.sessions, week.imported_sessions) == (5040, 1000)
    # 1000 sessions are 2000 traces, which reach into the 34th newest hour.
    assert week.imported_since == adapter.listed[0][1] - 34 * HOUR
    # The import lists the whole week but reads and stores only the newest 1000.
    assert week.duration_seconds == pytest.approx(
        202 * LISTING_SECONDS
        + 2000 * LISTING_SECONDS / 4
        + 1000 / ESTIMATED_SESSIONS_STORED_PER_SECOND
    )
    # Without a time limit both windows fit, and the cap alone never suggests.
    assert week.suggested and not day.suggested
    assert result.suggestion is None


async def test_an_uncapped_budget_imports_every_session() -> None:
    adapter = FakeAdapter()
    budget = ImportPreflightBudget(session_cap=None, max_seconds=600)
    result = await _check(adapter, budget=budget)
    _, week = result.windows
    assert (week.sessions, week.imported_sessions) == (5040, 5040)
    assert not week.suggested
    assert result.suggestion is not None
    assert result.suggestion.sessions is not None
    assert result.suggestion.sessions > 1000


async def test_the_cap_can_bring_a_window_within_the_time_limit() -> None:
    adapter = FakeAdapter()
    budget = ImportPreflightBudget(session_cap=1000, max_seconds=600)
    result = await _check(adapter, budget=budget)
    _, week = result.windows
    # About 291 seconds for the newest 1000 of the week fit 80% of 600.
    assert week.suggested
    assert result.suggestion is None


async def test_a_capped_import_over_the_time_limit_gets_a_suggestion() -> None:
    adapter = FakeAdapter()
    budget = ImportPreflightBudget(session_cap=1000, max_seconds=300)
    result = await _check(adapter, budget=budget)
    day, week = result.windows
    assert day.suggested and not week.suggested
    suggestion = result.suggestion
    assert suggestion is not None
    assert suggestion.since is not None and suggestion.until is not None
    # A narrower window lists fewer pages, so the time limit allows about
    # 1061 of the week's sessions and the cap keeps the suggestion at 1000.
    assert suggestion.sessions == 1000
    assert suggestion.until - suggestion.since == pytest.approx(
        timedelta(minutes=2000), abs=timedelta(minutes=1)
    )
    assert "more than the 4 minutes that fits safely" in suggestion.reason
    assert "in the 5 minutes" in suggestion.reason


class BurstAdapter(FakeAdapter):
    """Fake provider holding single-record traces at given times."""

    def __init__(self, bursts: dict[datetime, int]) -> None:
        super().__init__()
        self.bursts = bursts
        self.hours = HourlyCounts(None)
        self.fetched: list[timedelta] = []

    async def _fetch(
        self, since: datetime, until: datetime, width: timedelta
    ) -> dict[datetime, tuple[int, int]]:
        self.fetched.append(width)
        buckets: dict[datetime, tuple[int, int]] = {}
        for moment, traces in self.bursts.items():
            start = moment.replace(second=0, microsecond=0)
            if width == HOUR:
                start = start.replace(minute=0)
            if since <= moment < until:
                count = buckets.get(start, (0, 0))[0] + traces
                buckets[start] = (count, count)
        return buckets

    async def count_window(self, since: datetime, until: datetime) -> WindowCounts:
        return await self.hours.count(since, until, self._fetch)


def _get_burst_hour() -> datetime:
    """Return the start of an hour four days ago."""
    now = datetime.now(UTC).replace(minute=0, second=0, microsecond=0)
    return now - timedelta(days=4)


async def test_a_suggestion_inside_a_burst_holds_sessions() -> None:
    hour = _get_burst_hour()
    # The hour's 200 traces all fall in its 5th to 9th minutes.
    adapter = BurstAdapter({hour + timedelta(minutes=5 + i): 40 for i in range(5)})
    budget = ImportPreflightBudget(max_seconds=15)
    result = await _check(adapter, budget=budget)
    suggestion = result.suggestion
    assert suggestion is not None
    # 12 seconds fit 80 traces, the newest two minutes of the burst.
    assert suggestion.since == hour + timedelta(minutes=8)
    assert suggestion.sessions == 40
    # Only the burst's hour is read per minute.
    assert adapter.fetched.count(timedelta(minutes=1)) == 1
    # Checking the suggested range finds its sessions within the time limit.
    query = ImportQuery(since=suggestion.since, until=suggestion.until)
    again = await _check(adapter, (), budget, query)
    assert again.windows[0].sessions == suggestion.sessions
    assert again.windows[0].suggested
    assert again.suggestion is None


async def test_a_burst_that_cannot_be_cut_gets_no_suggestion() -> None:
    adapter = BurstAdapter({_get_burst_hour() + timedelta(minutes=5): 200})
    result = await _check(adapter, budget=ImportPreflightBudget(max_seconds=15))
    assert not any(window.suggested for window in result.windows)
    assert result.suggestion is None


async def test_kept_sessions_of_a_burst_start_no_later_than_its_hour() -> None:
    hour = _get_burst_hour()
    adapter = BurstAdapter({hour + timedelta(minutes=5): 200})
    result = await _check(adapter, budget=ImportPreflightBudget(session_cap=10))
    assert result.windows[1].imported_sessions == 10
    assert result.windows[1].imported_since == hour


async def test_empty_windows_are_never_suggested() -> None:
    result = await _check(FakeAdapter(per_hour=0))
    assert [window.sessions for window in result.windows] == [0, 0]
    assert not any(window.suggested for window in result.windows)
    assert result.suggestion is None


async def test_providers_without_counts_report_no_numbers() -> None:
    adapter = FakeAdapter()
    adapter.can_count = False
    result = await _check(adapter)
    assert result.access_check.status == CredentialStatus.OK
    assert result.count_status == CountStatus.UNSUPPORTED
    for window in result.windows:
        assert window.sessions is None
        assert window.traces is None
        assert window.duration_seconds is None
        assert not window.suggested
    assert result.suggestion is None


@pytest.mark.parametrize(
    ("error", "status", "wait"),
    [
        (FakeProviderError(429, retry_after=30), CountStatus.RATE_LIMITED, 30),
        (FakeProviderError(429), CountStatus.RATE_LIMITED, 60),
        (FakeProviderError(500), CountStatus.FAILED, None),
    ],
)
async def test_count_errors_keep_the_access_check(
    error: Exception, status: CountStatus, wait: float | None
) -> None:
    adapter = FakeAdapter()
    adapter.count_error = error
    started = datetime.now(UTC)
    result = await _check(adapter)
    assert result.access_check.status == CredentialStatus.OK
    assert result.count_status == status
    assert all(window.sessions is None for window in result.windows)
    if wait is None:
        assert result.rate_limited_until is None
    else:
        assert result.rate_limited_until is not None
        assert result.rate_limited_until - started >= timedelta(seconds=wait)
        assert result.rate_limited_until - started < timedelta(seconds=wait + 5)


@pytest.mark.parametrize(
    ("error", "status"),
    [
        (FakeProviderError(401), CredentialStatus.INVALID_CREDENTIALS),
        (FakeProviderError(429, retry_after=12), CredentialStatus.RATE_LIMITED),
    ],
)
async def test_listing_errors_fail_access_without_counting(
    error: Exception, status: CredentialStatus
) -> None:
    adapter = FakeAdapter()
    adapter.list_error = error
    result = await _check(adapter)
    assert result.access_check.status == status
    assert result.windows == []
    assert result.count_status is None
    assert adapter.counted == []
    assert (result.rate_limited_until is not None) == (
        status == CredentialStatus.RATE_LIMITED
    )


class SampledAdapter(FakeAdapter):
    """Provider whose trace reads are timed on their own."""

    traces_per_read = 3

    def __init__(self, error: Exception | None = None) -> None:
        super().__init__()
        self.error = error
        self.sampled: list[list[str]] = []

    async def read_sample(self, trace_ids: Sequence[str], since: datetime) -> None:
        self.sampled.append(list(trace_ids))
        if self.error is not None:
            raise self.error


async def test_a_trace_read_is_timed_on_one_sample(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # The listing takes 8 seconds and the sampled read 1.
    ticks = iter([0.0, 8.0, 10.0, 11.0])
    monkeypatch.setattr(
        preflight_engine, "time", SimpleNamespace(perf_counter=lambda: next(ticks))
    )
    adapter = SampledAdapter()
    result = await _check(adapter, windows=(DAY,))
    assert adapter.sampled == [["t0", "t1", "t2"]]
    # 1,440 traces: 29 pages one by one, 480 reads four at a time, 720 sessions.
    assert result.windows[0].duration_seconds == pytest.approx(
        29 * 8 + 480 * 1 / 4 + 720 / 100
    )


async def test_a_failed_sample_assumes_the_listing_latency() -> None:
    adapter = SampledAdapter(FakeProviderError(429))
    result = await _check(adapter, windows=(DAY,))
    assert result.access_check.status == CredentialStatus.OK
    assert result.windows[0].duration_seconds == pytest.approx(
        29 * LISTING_SECONDS + 480 * LISTING_SECONDS / 4 + 720 / 100
    )


class CoarseAdapter(FakeAdapter):
    """Provider that splits every range into eight equal buckets."""

    def __init__(self, traces: dict[datetime, int]) -> None:
        super().__init__()
        self.traces = traces

    async def count_window(self, since: datetime, until: datetime) -> WindowCounts:
        self.counted.append((since, until))
        step = (until - since) / 8
        segments = []
        for index in range(8):
            start = since + index * step
            end = start + step
            count = sum(n for at, n in self.traces.items() if start <= at < end)
            segments.append((start, end, float(count)))
        total = sum(count for at, count in self.traces.items() if since <= at < until)
        return WindowCounts(records=total, traces=total, segments=segments)


async def test_the_oldest_kept_session_is_placed_within_a_day() -> None:
    now = datetime.now(UTC)
    adapter = CoarseAdapter(
        {now - timedelta(days=day, hours=1): 100 for day in range(3)}
    )
    budget = ImportPreflightBudget(session_cap=60)
    result = await _check(adapter, windows=(30 * DAY,), budget=budget)
    [window] = result.windows
    # The newest 60 of 150 sessions fall in the last 1.2 days of traces.
    assert window.imported_since is not None
    oldest = now - timedelta(days=1, hours=1)
    assert oldest - timedelta(days=1) < window.imported_since <= oldest
    assert len(adapter.counted) == 2


class FlakyAdapter(FakeAdapter):
    """Provider whose listing and counts cannot be reached at first."""

    def __init__(self, failures: int) -> None:
        super().__init__()
        self.list_failures = failures
        self.count_failures = failures

    async def list_window(self, since: datetime, until: datetime) -> RecordPage:
        page = await super().list_window(since, until)
        if self.list_failures:
            self.list_failures -= 1
            raise FakeProviderError(503)
        return page

    async def count_window(
        self, since: datetime, until: datetime
    ) -> WindowCounts | None:
        counts = await super().count_window(since, until)
        if self.count_failures:
            self.count_failures -= 1
            raise FakeProviderError(503)
        return counts


async def test_a_brief_network_failure_is_retried(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(preflight_engine, "_UNREACHABLE_RETRY_SECONDS", 0.0)
    adapter = FlakyAdapter(failures=1)
    result = await _check(adapter, windows=(DAY,))
    assert result.access_check.status == CredentialStatus.OK
    assert result.count_status == CountStatus.COUNTED
    assert len(adapter.listed) == len(adapter.counted) == 2


async def test_a_lasting_network_failure_is_unreachable(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(preflight_engine, "_UNREACHABLE_RETRY_SECONDS", 0.0)
    adapter = FlakyAdapter(failures=2)
    result = await _check(adapter, windows=(DAY,))
    assert result.access_check.status == CredentialStatus.UNREACHABLE
    assert len(adapter.listed) == 2


async def test_unclassified_errors_raise() -> None:
    adapter = FakeAdapter()
    adapter.list_error = RuntimeError("bug")
    with pytest.raises(RuntimeError, match="bug"):
        await _check(adapter)


async def test_slow_providers_are_unreachable() -> None:
    adapter = FakeAdapter()
    adapter.list_delay = 1.0
    token = requested_windows.set((DAY,))
    try:
        result = await run_preflight(
            adapter,
            ImportQuery(since=datetime.now(UTC) - timedelta(days=1)),
            ImportPreflightBudget(),
            timeout_seconds=0.01,
        )
    finally:
        requested_windows.reset(token)
    assert result.access_check.status == CredentialStatus.UNREACHABLE


async def test_slow_counts_keep_the_confirmed_access() -> None:
    adapter = FakeAdapter()
    adapter.count_delay = 1.0
    token = requested_windows.set((DAY,))
    try:
        result = await run_preflight(
            adapter,
            ImportQuery(since=datetime.now(UTC) - timedelta(days=1)),
            ImportPreflightBudget(),
            timeout_seconds=0.1,
        )
    finally:
        requested_windows.reset(token)
    assert result.access_check.status == CredentialStatus.OK
    assert result.count_status == CountStatus.FAILED


async def test_without_windows_the_selection_is_the_window() -> None:
    adapter = FakeAdapter()
    until = datetime(2026, 7, 24, tzinfo=UTC)
    query = ImportQuery(since=until - timedelta(hours=6), until=until)
    result = await _check(adapter, (), query=query)
    (window,) = result.windows
    assert (window.seconds, window.since, window.traces) == (
        6 * 3600,
        query.since,
        360,
    )
    assert adapter.counted == [(query.since, until)]


async def test_trace_ids_check_access_only() -> None:
    adapter = FakeAdapter()
    result = await _check(adapter, query=ImportQuery(trace_ids=["a", "b", "a"]))
    assert result.access_check.status == CredentialStatus.OK
    assert result.windows == []
    assert result.count_status is None
    assert adapter.traced == ["a"]
    assert adapter.counted == []


def test_a_session_named_on_one_record_covers_its_trace() -> None:
    shape = PageShape.from_records(
        [
            ListedRecord("t1", "s1"),
            ListedRecord("t1"),
            ListedRecord("t2"),
            ListedRecord("t2", "s1"),
            ListedRecord("t3"),
        ]
    )
    assert shape.sessions_per_trace == pytest.approx(2 / 3)
    assert shape.traces_per_record == pytest.approx(3 / 5)
    assert PageShape.from_records([]) == PageShape()


class PagedFakeAdapter(FakeAdapter):
    """Fake provider whose batched trace reads page through their records."""

    traces_per_read = 10
    read_page_size = 50


def test_paged_batched_reads_take_a_request_per_page_of_records() -> None:
    counts = WindowCounts(records=2000, traces=100)
    pace = RequestPace(seconds_per_request=1.0)
    # 20 listing pages, and 10 reads of 200 records, 4 pages each.
    assert get_import_seconds(
        PagedFakeAdapter(), counts, 100, 100, pace
    ) == pytest.approx(20 + 10 * 4 + 100 / ESTIMATED_SESSIONS_STORED_PER_SECOND)
    # Reads that do not page take their fixed requests.
    assert get_import_seconds(FakeAdapter(), counts, 100, 100, pace) == pytest.approx(
        20 + 100 + 100 / ESTIMATED_SESSIONS_STORED_PER_SECOND
    )


class TraceListingFakeAdapter(FakeAdapter):
    """Fake provider whose imports discover a window from root records."""

    lists_traces = True


def test_a_trace_listing_takes_a_page_per_page_of_traces() -> None:
    pace = RequestPace(seconds_per_request=1.0)
    stored = 200 / ESTIMATED_SESSIONS_STORED_PER_SECOND
    adapter = TraceListingFakeAdapter()
    counts = WindowCounts(records=2000, traces=200)
    assert get_import_seconds(adapter, counts, 200, 200, pace) == pytest.approx(
        2 + 200 + stored
    )
    # Without a trace count the records bound the listing.
    counts = WindowCounts(records=2000, traces=0)
    assert get_import_seconds(adapter, counts, 200, 200, pace) == pytest.approx(
        20 + 200 + stored
    )


class ColdFakeAdapter(FakeAdapter):
    """Fake provider whose first request sets up the connection."""

    listed_before_warm_up: int | None = None

    async def warm_up(self) -> None:
        self.listed_before_warm_up = len(self.listed)


async def test_the_timed_listing_follows_the_warm_up() -> None:
    adapter = ColdFakeAdapter()
    result = await _check(adapter, (DAY,))
    assert result.access_check.status == CredentialStatus.OK
    assert adapter.listed_before_warm_up == 0
    assert len(adapter.listed) == 1


async def test_the_longest_window_is_counted_first() -> None:
    adapter = FakeAdapter()
    result = await _check(adapter, (DAY, WEEK))
    spans = [until - since for since, until in adapter.counted[:2]]
    assert spans == [timedelta(seconds=WEEK), timedelta(seconds=DAY)]
    assert [window.seconds for window in result.windows] == [DAY, WEEK]
