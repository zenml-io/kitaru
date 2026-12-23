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
"""Hourly provider counts cached between preflights."""

from datetime import UTC, datetime, timedelta, timezone
from pathlib import Path

import pytest

from kitaru.task.count_cache import (
    HOUR,
    MINUTE,
    HourlyCounts,
    get_count_cache_path,
)

NOW = datetime.now(UTC).replace(minute=30, second=0, microsecond=0)
MONTH_AGO = NOW.replace(minute=0) - timedelta(days=30)


class Provider:
    """Fake provider with three records and two traces in every hour.

    The records of an hour all fall in its first minute.
    """

    def __init__(self) -> None:
        self.fetched: list[tuple[datetime, datetime]] = []
        self.minutes: list[datetime] = []

    async def fetch(
        self, since: datetime, until: datetime, width: timedelta
    ) -> dict[datetime, tuple[int, int]]:
        if width == MINUTE:
            self.minutes.append(since)
            return {since: (3, 2)}
        self.fetched.append((since, until))
        hours = {}
        start = since
        while start < until:
            hours[start] = (3, 2)
            start += HOUR
        return hours


class UtcProvider(Provider):
    """Fake provider whose buckets start on UTC hours, as real ones do."""

    async def fetch(
        self, since: datetime, until: datetime, width: timedelta
    ) -> dict[datetime, tuple[int, int]]:
        hours = await super().fetch(since, until, width)
        return {
            start.astimezone(UTC).replace(minute=0): counts
            for start, counts in hours.items()
        }


async def test_half_hour_offsets_count_the_utc_hours() -> None:
    provider = UtcProvider()
    india = timezone(timedelta(hours=5, minutes=30))
    since = MONTH_AGO.astimezone(india)
    until = (MONTH_AGO + timedelta(days=1)).astimezone(india)
    day = await HourlyCounts(None).count(since, until, provider.fetch, now=NOW)
    assert (day.records, day.traces) == (72, 48)


async def test_hours_are_reused_only_for_a_few_minutes() -> None:
    provider = Provider()
    cache = HourlyCounts(None)
    month = await cache.count(MONTH_AGO, NOW, provider.fetch, now=NOW)
    # The current hour counts only its first half, up to the fetch.
    assert month.records == 30 * 24 * 3 + 3
    assert provider.fetched == [(MONTH_AGO, NOW)]
    week = (NOW.replace(minute=0) - timedelta(days=7), NOW)
    await cache.count(*week, provider.fetch, now=NOW + timedelta(minutes=4))
    assert len(provider.fetched) == 1
    later = NOW + timedelta(minutes=6)
    await cache.count(*week, provider.fetch, now=later)
    # One call covers the whole range again.
    assert provider.fetched[1:] == [(week[0], later)]


async def test_records_added_to_a_past_hour_are_counted(tmp_path: Path) -> None:
    path = tmp_path / "scope.json"
    hour, minute = MONTH_AGO, MONTH_AGO + 40 * MINUTE
    records = 0

    async def fetch(
        since: datetime, until: datetime, width: timedelta
    ) -> dict[datetime, tuple[int, int]]:
        return {minute if width == MINUTE else hour: (records, records)}

    async def count(now: datetime) -> int:
        # The range leaves out half of the hour, so it reads its minutes too.
        since, until = hour + 30 * MINUTE, hour + 2 * HOUR
        return (await HourlyCounts(path).count(since, until, fetch, now=now)).records

    assert await count(NOW) == 0
    records = 5
    # An empty count is never repeated to the next check.
    assert await count(NOW + MINUTE) == 5
    records = 9
    assert await count(NOW + 2 * MINUTE) == 5
    assert await count(NOW + 10 * MINUTE) == 9


async def test_unchanged_past_hours_keep_their_minutes() -> None:
    provider = Provider()
    cache = HourlyCounts(None)
    since = MONTH_AGO + timedelta(minutes=30)
    for minutes in (0, 10, 20):
        now = NOW + timedelta(minutes=minutes)
        await cache.count(since, since + HOUR, provider.fetch, now=now)
    assert len(provider.fetched) == 3
    assert provider.minutes == [MONTH_AGO, MONTH_AGO + HOUR]


async def test_part_of_an_hour_counts_from_its_minutes() -> None:
    provider = Provider()
    cache = HourlyCounts(None)
    since = MONTH_AGO + timedelta(minutes=30)
    counts = await cache.count(since, since + 2 * HOUR, provider.fetch, now=NOW)
    # The edge hours hold their records in the first minute, so the range
    # takes only the middle hour's and the last hour's.
    assert (counts.records, counts.traces) == (6, 4)
    assert provider.minutes == [MONTH_AGO, MONTH_AGO + 2 * HOUR]
    assert counts.segments[0] == (MONTH_AGO + HOUR, MONTH_AGO + 2 * HOUR, 3)
    later = await cache.count(
        MONTH_AGO + timedelta(minutes=1), since, provider.fetch, now=NOW
    )
    assert later.records == 0
    assert len(provider.minutes) == 2


async def test_minute_edges_count_in_proportion(tmp_path: Path) -> None:
    provider = Provider()
    path = tmp_path / "scope.json"
    since = MONTH_AGO + timedelta(seconds=30)
    until = MONTH_AGO + 2 * MINUTE
    await HourlyCounts(path).count(since, until, provider.fetch, now=NOW)
    # A second check reads the minutes from the cache file.
    counts = await HourlyCounts(path).count(since, until, provider.fetch, now=NOW)
    assert counts.segments == [(since, MONTH_AGO + MINUTE, 1.5)]
    assert len(provider.minutes) == 1


async def test_cache_file_is_shared_between_checks(tmp_path: Path) -> None:
    provider = Provider()
    path = tmp_path / "counts" / "scope.json"
    await HourlyCounts(path).count(MONTH_AGO, NOW, provider.fetch, now=NOW)
    later = HourlyCounts(path)
    day = await later.count(
        MONTH_AGO + timedelta(days=3),
        MONTH_AGO + timedelta(days=4),
        provider.fetch,
        now=NOW + timedelta(minutes=1),
    )
    assert day.records == 24 * 3
    assert len(provider.fetched) == 1


async def test_saving_keeps_the_newest_fetch_of_each_hour(tmp_path: Path) -> None:
    path = tmp_path / "scope.json"
    stale = HourlyCounts(path)
    fresh = HourlyCounts(path)
    hour = NOW.replace(minute=0) - HOUR

    async def fetch_newer(
        since: datetime, until: datetime, width: timedelta
    ) -> dict[datetime, tuple[int, int]]:
        return {hour: (9, 9)}

    await fresh.count(hour, hour + HOUR, fetch_newer, now=NOW)
    await stale.count(hour, hour + HOUR, Provider().fetch, now=NOW - HOUR)
    counts = await HourlyCounts(path).count(
        hour, hour + HOUR, Provider().fetch, now=NOW
    )
    assert counts.records == 9


async def test_unreadable_cache_file_counts_as_empty(tmp_path: Path) -> None:
    path = tmp_path / "scope.json"
    path.write_text("not json")
    provider = Provider()
    counts = await HourlyCounts(path).count(
        MONTH_AGO, MONTH_AGO + HOUR, provider.fetch, now=NOW
    )
    assert counts.records == 3
    assert len(provider.fetched) == 1


def test_cache_path_needs_a_root(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("KITARU_TASK_COUNT_CACHE_PATH", raising=False)
    assert get_count_cache_path("scope") is None
    monkeypatch.setenv("KITARU_TASK_COUNT_CACHE_PATH", "/cache")
    assert get_count_cache_path("scope") == Path("/cache/scope.json")
