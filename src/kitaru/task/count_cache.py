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
"""Hourly provider counts kept on disk between import preflights.

Provider count APIs can have tight quotas, so a preflight reads counts as one
hourly series and reuses it for a few minutes. No hour is reused for longer,
since records can be added to a past hour at any time, such as by a backfill,
and refetching a whole range usually takes the same single call as refetching
its recent hours. A range counted as empty is fetched again right away. An hour
a range covers only in part is counted from its per-minute series, since
records can cluster in a few minutes of an hour. The series costs a call per
hour, so that of a closed hour is reused while the hour's total stays the same.
A range of an hour or less is counted per minute too.
"""

import asyncio
import json
import os
import tempfile
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from pathlib import Path

from kitaru.task.preflight_adapter import WindowCounts

__all__ = ["COUNT_CACHE_ENV", "HOUR", "MINUTE", "HourlyCounts", "get_count_cache_path"]

COUNT_CACHE_ENV = "KITARU_TASK_COUNT_CACHE_PATH"
HOUR = timedelta(hours=1)
MINUTE = timedelta(minutes=1)
# Providers can ingest late, so an hour is settled only this long after it
# closed.
_SETTLE = timedelta(hours=2)
# Hours are reused this long before they are fetched again.
_FRESH = timedelta(minutes=5)
# Long enough for the windows of one preflight to share a fetch that found
# nothing, but not for the next preflight to repeat it.
_FRESH_EMPTY = timedelta(seconds=30)
# Hours older than this are dropped from the file to bound its size.
_KEEP = timedelta(days=62)

# Records and traces by bucket start, for the buckets of a width in a range.
FetchBuckets = Callable[
    [datetime, datetime, timedelta], Awaitable[dict[datetime, tuple[int, int]]]
]


def _get_covered_end(start: datetime, fetched_at: datetime) -> datetime:
    """Return where the counts of an hour fetched at a time end."""
    return min(start + HOUR, max(fetched_at, start))


@dataclass(frozen=True)
class _Hour:
    """Counts of one hour and when they were fetched."""

    records: int
    traces: int
    fetched_at: datetime


@dataclass(frozen=True)
class _Minutes:
    """Per-minute counts of one hour and when they were fetched."""

    buckets: dict[datetime, tuple[int, int]]
    fetched_at: datetime


def _is_series_usable(
    start: datetime, series: _Minutes, hour: _Hour, now: datetime
) -> bool:
    """Return whether an hour's per-minute series still describes the hour."""
    if now - series.fetched_at < _FRESH:
        return True
    settled = start + HOUR + _SETTLE <= series.fetched_at
    records = sum(count for count, _ in series.buckets.values())
    return settled and records == hour.records


def get_count_cache_path(key: str) -> Path | None:
    """Return the cache file for a provider scope, None without a cache root.

    Args:
        key: Provider scope, such as a hash of the host and project key.

    Returns:
        The file path.
    """
    root = os.environ.get(COUNT_CACHE_ENV)
    return Path(root) / f"{key}.json" if root else None


def _floor_hour(moment: datetime) -> datetime:
    """Return the start of the hour holding a moment."""
    return moment.replace(minute=0, second=0, microsecond=0)


class HourlyCounts:
    """Hourly counts of one provider scope, cached in memory and on disk."""

    def __init__(self, path: Path | None) -> None:
        """Load the cached hours.

        Args:
            path: Cache file, None to cache only in memory.
        """
        self._path = path
        self._hours, self._minutes = self._load()
        self._lock = asyncio.Lock()
        self.fetches = 0

    def _load(self) -> tuple[dict[datetime, _Hour], dict[datetime, _Minutes]]:
        """Read the cache file, treating a missing or unreadable one as empty."""
        if self._path is None:
            return {}, {}
        try:
            raw = json.loads(self._path.read_text())
            hours = {
                datetime.fromisoformat(start): _Hour(
                    records, traces, datetime.fromisoformat(fetched_at)
                )
                for start, (records, traces, fetched_at) in raw["hours"].items()
            }
            minutes = {
                datetime.fromisoformat(start): _Minutes(
                    {
                        datetime.fromisoformat(minute): (records, traces)
                        for minute, (records, traces) in buckets.items()
                    },
                    datetime.fromisoformat(fetched_at),
                )
                for start, (buckets, fetched_at) in raw.get("minutes", {}).items()
            }
        except (OSError, ValueError, KeyError, TypeError, AttributeError):
            return {}, {}
        return hours, minutes

    def _save(self, now: datetime) -> None:
        """Merge the counts into the cache file, keeping each hour's newest fetch."""
        if self._path is None:
            return
        hours, minutes = self._load()
        for start, hour in self._hours.items():
            stored = hours.get(start)
            if stored is None or stored.fetched_at <= hour.fetched_at:
                hours[start] = hour
        for start, series in self._minutes.items():
            kept = minutes.get(start)
            if kept is None or kept.fetched_at <= series.fetched_at:
                minutes[start] = series
        cutoff = now - _KEEP
        payload = {
            "hours": {
                start.isoformat(): [
                    hour.records,
                    hour.traces,
                    hour.fetched_at.isoformat(),
                ]
                for start, hour in sorted(hours.items())
                if start >= cutoff
            },
            "minutes": {
                start.isoformat(): [
                    {
                        minute.isoformat(): list(counts)
                        for minute, counts in sorted(series.buckets.items())
                    },
                    series.fetched_at.isoformat(),
                ]
                for start, series in sorted(minutes.items())
                if start >= cutoff
            },
        }
        try:
            self._path.parent.mkdir(parents=True, exist_ok=True)
            with tempfile.NamedTemporaryFile(
                "w", dir=self._path.parent, delete=False, suffix=".tmp"
            ) as file:
                json.dump(payload, file)
            os.replace(file.name, self._path)
        except OSError:
            # The cache only saves requests, so a read-only disk is no error.
            return

    async def count(
        self,
        since: datetime,
        until: datetime,
        fetch: FetchBuckets,
        now: datetime | None = None,
    ) -> WindowCounts:
        """Count a range from recently cached hours, fetching the others.

        An hour holding records that the range leaves out at least a minute
        of is counted from its per-minute series, and so is every hour of a
        range no longer than an hour. The current hour covers
        only up to its fetch, and the minute at a range edge counts in
        proportion to the part covered.

        Args:
            since: Range start.
            until: Range end.
            fetch: Provider read of the hourly or per-minute buckets in a
                range.
            now: Current time, the clock when None.

        Returns:
            Records, traces, and the counted hours or minutes as segments.
        """
        async with self._lock:
            now = now or datetime.now(UTC)
            # Provider buckets start on UTC hours, so an offset such as +05:30
            # would floor to instants that match no bucket.
            since, until = since.astimezone(UTC), until.astimezone(UTC)
            starts = []
            start = _floor_hour(since)
            while start < until:
                starts.append(start)
                start += HOUR
            missing = [
                start
                for start in starts
                if start not in self._hours
                or now - self._hours[start].fetched_at >= _FRESH
            ]
            if not missing and not any(self._hours[start].records for start in starts):
                missing = [
                    start
                    for start in starts
                    if now - self._hours[start].fetched_at >= _FRESH_EMPTY
                ]
            fetches = self.fetches
            if missing:
                fetched = await fetch(missing[0], min(missing[-1] + HOUR, now), HOUR)
                self.fetches += 1
                start = missing[0]
                while start <= missing[-1]:
                    records, traces = fetched.get(start, (0, 0))
                    self._hours[start] = _Hour(records, traces, now)
                    start += HOUR
            split = [
                start
                for start in starts
                if self._hours[start].records
                and (
                    until - since <= HOUR
                    or self._get_left_out(start, since, until) >= MINUTE
                )
            ]
            for start in split:
                series = self._minutes.get(start)
                if series is None or not _is_series_usable(
                    start, series, self._hours[start], now
                ):
                    buckets = await fetch(start, min(start + HOUR, now), MINUTE)
                    self.fetches += 1
                    self._minutes[start] = _Minutes(buckets, now)
            if self.fetches > fetches:
                self._save(now)
            return self._slice(starts, set(split), since, until)

    def _get_left_out(
        self, start: datetime, since: datetime, until: datetime
    ) -> timedelta:
        """Return how much of an hour's counted time a range leaves out."""
        end = _get_covered_end(start, self._hours[start].fetched_at)
        return max(since, start) - start + max(end - max(until, start), timedelta())

    def _slice(
        self,
        starts: list[datetime],
        split: set[datetime],
        since: datetime,
        until: datetime,
    ) -> WindowCounts:
        """Sum the hours, or the minutes of split hours, over a range."""
        records = traces = 0.0
        segments = []
        buckets: list[tuple[datetime, datetime, int, int]] = []
        for start in starts:
            if start in split:
                series = self._minutes[start]
                end = _get_covered_end(start, series.fetched_at)
                buckets.extend(
                    (minute, min(minute + MINUTE, end), *counts)
                    for minute, counts in sorted(series.buckets.items())
                )
            else:
                hour = self._hours[start]
                end = _get_covered_end(start, hour.fetched_at)
                buckets.append((start, end, hour.records, hour.traces))
        for start, end, bucket_records, bucket_traces in buckets:
            covered = (min(end, until) - max(start, since)).total_seconds()
            span = (end - start).total_seconds()
            if covered <= 0 or span <= 0:
                continue
            share = covered / span
            records += bucket_records * share
            traces += bucket_traces * share
            if bucket_records:
                segments.append(
                    (max(start, since), min(end, until), bucket_records * share)
                )
        return WindowCounts(
            records=round(records), traces=round(traces), segments=segments
        )
