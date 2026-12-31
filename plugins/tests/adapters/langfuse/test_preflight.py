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
"""Credential-first Langfuse preflights from one listing and metrics counts."""

from datetime import UTC, datetime, timedelta
from typing import Any
from unittest.mock import AsyncMock

import pytest
from langfuse.api.core import ApiError

from kitaru.api_models.v1.import_preflight import ImportPreflightBudget
from kitaru.api_models.v1.imports import ImportQuery
from kitaru_langfuse_importer.importer import importer
from kitaru_langfuse_importer.preflight import LangfusePreflightAdapter

from .fixtures import seed_default_observations

WINDOW = ImportQuery.model_validate(
    {"since": "2026-07-24T00:00:00Z", "until": "2026-07-24T12:00:00Z"}
)
# Two buckets of the twelve-hour window: 300 traces at 02:00, 100 at 11:00.
METRICS_ROWS: list[dict[str, Any]] = [
    {
        "time_dimension": "2026-07-24T02:00:00.000Z",
        "isRootObservation": True,
        "count_count": "300",
    },
    {
        "time_dimension": "2026-07-24T02:00:00.000Z",
        "isRootObservation": False,
        "count_count": "300",
    },
    {
        "time_dimension": "2026-07-24T11:00:00.000Z",
        "isRootObservation": "true",
        "count_count": 100,
    },
    {
        "time_dimension": "2026-07-24T11:00:00.000Z",
        "isRootObservation": "false",
        "count_count": 100,
    },
]


@pytest.mark.parametrize(
    ("code", "status"),
    [
        (401, "invalid_credentials"),
        (403, "forbidden"),
        (429, "rate_limited"),
        (500, "error"),
    ],
)
async def test_access_failure_stops_after_first_call(fake_langfuse, code, status):
    probe = AsyncMock(
        side_effect=ApiError(
            status_code=code, headers={"retry-after": "8"}, body={"detail": "sensitive"}
        )
    )
    fake_langfuse.async_api.observations.with_raw_response.get_many = probe
    started = datetime.now(UTC)
    result = await importer.estimate(WINDOW, ImportPreflightBudget())
    assert result.access_check.status == status
    assert result.windows == []
    assert probe.await_count == 1
    assert fake_langfuse.metrics_queries == []
    assert "sensitive" not in result.model_dump_json()
    if code == 429:
        assert result.rate_limited_until is not None
        assert result.rate_limited_until - started >= timedelta(seconds=8)
    else:
        assert result.rate_limited_until is None


async def test_one_listing_page_checks_access_without_sdk_retries(fake_langfuse):
    seed_default_observations(fake_langfuse, ["a", "b", "c"])
    fake_langfuse.observation_page_size = 4
    result = await importer.estimate(WINDOW, ImportPreflightBudget())
    assert result.access_check.status == "ok"
    # A server without metrics leaves the counts unsupported.
    assert result.count_status == "unsupported"
    (window,) = result.windows
    assert window.sessions is None and window.duration_seconds is None
    (call,) = fake_langfuse.observation_calls
    assert call["fields"] == "core,basic"
    assert call["request_options"]["max_retries"] == 0


async def test_metrics_counts_estimate_the_newest_sessions_under_the_cap(
    fake_langfuse, listing_seconds
):
    seed_default_observations(fake_langfuse, ["a", "b"])
    fake_langfuse.metrics_rows = METRICS_ROWS
    result = await importer.estimate(WINDOW, ImportPreflightBudget(session_cap=200))
    assert result.count_status == "counted"
    (window,) = result.windows
    # Every listed trace is its own session, and the import keeps the newest 200.
    assert (window.traces, window.sessions) == (400, 400)
    assert window.imported_sessions == 200
    # 2 listing pages of the whole window and 4 batched reads of the 200
    # kept traces, one page each, four at a time.
    assert window.duration_seconds == pytest.approx(
        2 * listing_seconds + 4 * listing_seconds / 4 + 200 / 100
    )
    # The newest bucket holds 100 sessions, so the rest come from the older one.
    assert window.imported_since is not None
    assert window.imported_since < datetime.fromisoformat("2026-07-24T11:00:00Z")
    # Without a time limit the capped window fits.
    assert window.suggested
    assert result.suggestion is None
    query = fake_langfuse.metrics_queries[0]
    assert query["view"] == "observations"
    assert query["fromTimestamp"].startswith("2026-07-24T00:00:00")


async def test_unexpected_metrics_leave_counts_unsupported(fake_langfuse):
    seed_default_observations(fake_langfuse, ["a", "b"])
    fake_langfuse.metrics_rows = [{"unexpected": "shape"}]
    result = await importer.estimate(WINDOW, ImportPreflightBudget())
    assert result.count_status == "unsupported"


async def test_rate_limited_metrics_report_when_to_retry(fake_langfuse):
    seed_default_observations(fake_langfuse, ["a", "b"])
    fake_langfuse.metrics_rows = []
    fake_langfuse.metrics_error = ApiError(
        status_code=429, headers={"retry-after": "73742"}, body={}
    )
    started = datetime.now(UTC)
    result = await importer.estimate(WINDOW, ImportPreflightBudget())
    assert result.access_check.status == "ok"
    assert result.count_status == "rate_limited"
    assert result.windows[0].sessions is None
    assert result.rate_limited_until is not None
    assert result.rate_limited_until - started >= timedelta(seconds=73742)


def _get_duration(result: Any) -> float:
    (window,) = result.windows
    assert window.duration_seconds is not None
    return window.duration_seconds


# 400 traces take 2 listing pages of 800 observations and 8 batched reads
# of 100 observations each.
_REQUESTS = 2 + 8


async def test_reported_limit_bounds_the_duration(fake_langfuse):
    seed_default_observations(fake_langfuse, ["a"])
    fake_langfuse.metrics_rows = METRICS_ROWS
    fake_langfuse.response_headers = {"x-ratelimit-limit": "30"}
    result = await importer.estimate(WINDOW, ImportPreflightBudget())
    assert _get_duration(result) == pytest.approx(_REQUESTS * 2 + 4)


@pytest.mark.parametrize(
    ("plan", "limit"), [(None, 30), ("core", 100), (" Hobby ", 30), ("other", 30)]
)
async def test_langfuse_cloud_uses_the_plan_or_the_slowest_one(
    fake_langfuse, monkeypatch, plan, limit
):
    monkeypatch.setenv("LANGFUSE_BASE_URL", "https://us.cloud.langfuse.com")
    if plan is not None:
        monkeypatch.setenv("LANGFUSE_PLAN", plan)
    seed_default_observations(fake_langfuse, ["a"])
    fake_langfuse.metrics_rows = METRICS_ROWS
    result = await importer.estimate(WINDOW, ImportPreflightBudget())
    assert _get_duration(result) == pytest.approx(_REQUESTS * 60 / limit + 4)
    # Every plan's duration comes with the check, so switching plans needs
    # no new one.
    (window,) = result.windows
    assert window.plan_durations is not None
    assert window.plan_durations["hobby"] == pytest.approx(_REQUESTS * 60 / 30 + 4)
    assert window.plan_durations["core"] == pytest.approx(_REQUESTS * 60 / 100 + 4)
    # Pro allows more requests than the measured latency does.
    assert window.plan_durations["pro"] < window.plan_durations["core"]


async def test_self_hosted_langfuse_ignores_the_plan(
    fake_langfuse, monkeypatch, listing_seconds
):
    monkeypatch.setenv("LANGFUSE_BASE_URL", "https://langfuse.example.com")
    monkeypatch.setenv("LANGFUSE_PLAN", "hobby")
    assert LangfusePreflightAdapter().get_plan_limits() == ()
    seed_default_observations(fake_langfuse, ["a"])
    fake_langfuse.metrics_rows = METRICS_ROWS
    result = await importer.estimate(WINDOW, ImportPreflightBudget())
    assert _get_duration(result) == pytest.approx(
        2 * listing_seconds + 8 * listing_seconds / 4 + 4
    )
    assert result.windows[0].plan_durations is None


async def test_batched_reads_take_a_request_per_page_of_observations(
    fake_langfuse, monkeypatch
):
    monkeypatch.setenv("LANGFUSE_BASE_URL", "https://cloud.langfuse.com")
    seed_default_observations(fake_langfuse, ["a"])
    # 100 traces of 25 observations: 5 listing pages, and 2 batched reads of
    # 1250 observations, 3 pages each.
    fake_langfuse.metrics_rows = [
        {
            "time_dimension": "2026-07-24T02:00:00.000Z",
            "isRootObservation": root,
            "count_count": count,
        }
        for root, count in ((True, 100), (False, 2400))
    ]
    result = await importer.estimate(WINDOW, ImportPreflightBudget())
    assert _get_duration(result) == pytest.approx((5 + 2 * 3) * 60 / 30 + 1)


async def test_trace_ids_check_access_with_one_listing(fake_langfuse):
    seed_default_observations(fake_langfuse, ["a", "b"])
    result = await importer.estimate(
        ImportQuery(trace_ids=["a", "a", "b"]), ImportPreflightBudget()
    )
    assert result.access_check.status == "ok"
    assert result.windows == []
    (call,) = fake_langfuse.observation_calls
    assert call["trace_id"] == "a"


@pytest.mark.parametrize(
    ("host", "cloud"),
    [
        ("https://cloud.langfuse.com", True),
        ("https://us.cloud.langfuse.com", True),
        ("https://jp.cloud.langfuse.com/", True),
        ("https://HIPAA.cloud.langfuse.com", True),
        ("https://langfuse.example.com", False),
        ("https://mycloud.langfuse.com", False),
        ("https://cloud.langfuse.com.example.com", False),
        ("http://localhost:3000", False),
    ],
)
def test_plan_limits_apply_only_to_langfuse_cloud(monkeypatch, host, cloud):
    monkeypatch.setenv("LANGFUSE_BASE_URL", host)
    limits = LangfusePreflightAdapter().get_plan_limits()
    assert bool(limits) is cloud


def _hourly_rows(since: datetime, hours: int) -> list[dict[str, object]]:
    return [
        {
            "time_dimension": (since + timedelta(hours=hour)).isoformat(),
            "isRootObservation": root,
            "count_count": 2 if root else 1,
        }
        for hour in range(hours)
        for root in (True, False)
    ]


async def test_counts_come_from_one_cached_hourly_series(
    fake_langfuse, monkeypatch, tmp_path
):
    monkeypatch.setenv("KITARU_TASK_COUNT_CACHE_PATH", str(tmp_path))
    # The cache keeps only recent hours, so the series ends a day ago.
    now = datetime.now(UTC).replace(minute=0, second=0, microsecond=0)
    since = now - timedelta(days=31)
    fake_langfuse.metrics_rows = _hourly_rows(since, 30 * 24)
    month = await LangfusePreflightAdapter().count_window(
        since, since + timedelta(days=30)
    )
    assert month is not None
    assert (month.records, month.traces) == (30 * 24 * 3, 30 * 24 * 2)
    assert len(month.segments) == 30 * 24
    assert [
        query["timeDimension"]["granularity"] for query in fake_langfuse.metrics_queries
    ] == ["hour", "hour"]
    # A later check of a range inside the series reads the cache file.
    day = await LangfusePreflightAdapter().count_window(
        since + timedelta(days=3), since + timedelta(days=4, minutes=30)
    )
    assert day is not None
    # The last hour's records start in its first minute, inside the range,
    # which its per-minute series shows.
    assert day.records == 25 * 3
    assert [
        query["timeDimension"]["granularity"] for query in fake_langfuse.metrics_queries
    ] == ["hour", "hour", "minute"]


async def test_hourly_series_splits_a_full_response(fake_langfuse):
    since = datetime(2026, 6, 1, tzinfo=UTC)
    rows = _hourly_rows(since, 400)
    # More rows than hours, such as from an extra dimension value, fill the
    # row limit, so the range is read again in halves.
    fake_langfuse.metrics_rows = rows + [
        {**row, "isRootObservation": None} for row in rows
    ]
    counts = await LangfusePreflightAdapter().count_window(
        since, since + timedelta(hours=400)
    )
    assert counts is not None
    assert counts.records == 400 * 3 * 2
    assert len(fake_langfuse.metrics_queries) == 3


async def test_part_of_an_hour_counts_per_minute(fake_langfuse):
    since = datetime(2026, 6, 1, 10, tzinfo=UTC)
    fake_langfuse.metrics_rows = [
        {
            "time_dimension": (since + timedelta(minutes=minute)).isoformat(),
            "isRootObservation": True,
            "count_count": 1,
        }
        for minute in range(60)
    ]
    counts = await LangfusePreflightAdapter().count_window(
        since, since + timedelta(minutes=30)
    )
    assert counts is not None
    assert counts.records == counts.traces == 30
    assert len(counts.segments) == 30
    assert [
        query["timeDimension"]["granularity"] for query in fake_langfuse.metrics_queries
    ] == ["hour", "minute"]


async def test_range_starting_after_a_burst_counts_none_of_it(fake_langfuse):
    # 500 traces all start in the first minutes of 11:00, and the range starts
    # at 11:33, so pro-rating the hour would count 27/60 of them.
    burst = datetime(2026, 6, 1, 11, tzinfo=UTC)
    fake_langfuse.metrics_rows = [
        {
            "time_dimension": (burst + timedelta(minutes=minute)).isoformat(),
            "isRootObservation": root,
            "count_count": 100,
        }
        for minute in range(5)
        for root in (True, False)
    ]
    adapter = LangfusePreflightAdapter()
    late = await adapter.count_window(
        burst + timedelta(minutes=33), burst + timedelta(days=3, minutes=79)
    )
    assert late is not None
    assert (late.records, late.traces) == (0, 0)
    early = await adapter.count_window(
        burst + timedelta(minutes=3), burst + timedelta(days=3)
    )
    assert early is not None
    assert (early.records, early.traces) == (400, 200)
    # The second range reuses the cached hours and minutes.
    assert len(fake_langfuse.metrics_queries) == 2
