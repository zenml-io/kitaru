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
"""Langfuse reads for the shared import preflight engine."""

import asyncio
import hashlib
import json
import os
from collections.abc import Mapping, Sequence
from datetime import UTC, datetime, timedelta
from typing import Any
from urllib.parse import urlsplit

import httpx
from langfuse.api import ObservationV2
from langfuse.api.core import ApiError, RequestOptions

from kitaru.api_models.v1.import_preflight import (
    CredentialStatus,
    ImportPreflightBudget,
    ImportPreflightResult,
)
from kitaru.api_models.v1.imports import ImportQuery
from kitaru.task.count_cache import HOUR, MINUTE, HourlyCounts, get_count_cache_path
from kitaru.task.preflight_adapter import (
    ListedRecord,
    PlanLimit,
    ProviderError,
    RecordPage,
    WindowCounts,
    get_http_credential_status,
)
from kitaru.task.preflight_engine import run_preflight

from . import api

__all__ = ["LangfusePreflightAdapter", "estimate"]

_PAGE_SIZE = 500
# Rows a metrics query returns at most.
_ROW_LIMIT = 1000
# Each hour takes a row per isRootObservation value, and a response that
# fills the row limit may be cut short, so a query asks for fewer hours.
_HOURS_PER_QUERY = _ROW_LIMIT // 2 - 1
_PROBE_OPTIONS: RequestOptions = {"timeout_in_seconds": 5, "max_retries": 0}
# Langfuse Cloud general API limits per plan, per minute, by the value the
# connection's LANGFUSE_PLAN names. Successful responses carry no limit
# header, so without that value a preflight that is never rate-limited
# cannot tell the plan apart.
_CLOUD_PLANS = {
    "hobby": PlanLimit("Hobby", 30),
    "core": PlanLimit("Core", 100),
    "pro": PlanLimit("Pro and Enterprise", 1000),
}
_PLAN_ENV = "LANGFUSE_PLAN"
# Langfuse Cloud regions: EU, US, Japan, and HIPAA. Any other host is a
# self-hosted server without plan limits.
_CLOUD_HOSTS = frozenset(
    {
        "cloud.langfuse.com",
        "us.cloud.langfuse.com",
        "jp.cloud.langfuse.com",
        "hipaa.cloud.langfuse.com",
    }
)
_DEFAULT_HOST = "https://cloud.langfuse.com"
_METRIC_DIMENSIONS = frozenset({"isRootObservation", "time_dimension"})
_ROOT_VALUES = (True, "true", "1")


async def estimate(
    query: ImportQuery, budget: ImportPreflightBudget
) -> ImportPreflightResult:
    """Check observation read access and estimate the selection.

    Args:
        query: Provider selection.
        budget: Session target and import task time limit.

    Returns:
        Access status with per-window sessions and duration, and on Langfuse
        Cloud the duration under each plan.
    """
    parsed = api.LangfuseImportQuery.model_validate(query.model_dump())
    plans = (
        {key: plan.requests_per_minute for key, plan in _CLOUD_PLANS.items()}
        if _is_langfuse_cloud()
        else None
    )
    return await run_preflight(LangfusePreflightAdapter(), parsed, budget, plans=plans)


def _get_request_limit(headers: Mapping[str, Any] | None) -> int | None:
    """Return the per-minute request limit a response reports, if any."""
    value = (headers or {}).get("x-ratelimit-limit")
    try:
        limit = int(value) if value is not None else None
    except ValueError:
        return None
    return limit if limit and limit > 0 else None


def _get_host() -> str:
    """Return the Langfuse host the connection points at."""
    return (
        os.environ.get("LANGFUSE_BASE_URL")
        or os.environ.get("LANGFUSE_HOST")
        or _DEFAULT_HOST
    )


def _is_langfuse_cloud() -> bool:
    """Return whether the connection points at Langfuse Cloud."""
    return (urlsplit(_get_host()).hostname or "").lower() in _CLOUD_HOSTS


def _get_configured_plan() -> PlanLimit | None:
    """Return the Langfuse Cloud plan the connection names, if valid."""
    if not _is_langfuse_cloud():
        return None
    return _CLOUD_PLANS.get(os.environ.get(_PLAN_ENV, "").strip().lower())


def _get_metric_count(row: dict[str, Any]) -> int | None:
    """Read the aggregated count of a metrics row, whatever its alias."""
    for key, value in row.items():
        if key in _METRIC_DIMENSIONS:
            continue
        try:
            return int(float(value))
        except (TypeError, ValueError):
            continue
    return None


def _to_record(row: ObservationV2) -> ListedRecord:
    """Describe one listed observation."""
    return ListedRecord(
        trace_id=row.trace_id or "",
        session_key=row.session_id,
    )


class _UnexpectedMetricsError(Exception):
    """A metrics response had rows in an unexpected shape."""


class LangfusePreflightAdapter:
    """Langfuse observation reads for the preflight engine."""

    provider = "Langfuse"
    page_size = _PAGE_SIZE
    # A batched read pages through its traces' observations. Its second
    # read, expanding metadata keys only observations outside the window
    # carry, is rare.
    requests_per_trace = 1.0
    traces_per_read = api.TRACES_PER_READ
    read_page_size = api.OBSERVATION_LIMIT

    def __init__(self) -> None:
        """Open the hourly count cache of the connection's project."""
        # Counts are per project, which the public key names, so the cache
        # file is keyed by a hash of the host and key.
        scope = hashlib.sha256(
            f"{_get_host()}\0{os.environ.get('LANGFUSE_PUBLIC_KEY', '')}".encode()
        ).hexdigest()[:32]
        self._hours = HourlyCounts(get_count_cache_path(f"langfuse-{scope}"))

    async def _list(self, **filters: Any) -> RecordPage:
        """Read one page of observation metadata."""
        response = (
            await api.get_client().async_api.observations.with_raw_response.get_many(
                fields="core,basic",
                limit=_PAGE_SIZE,
                request_options=_PROBE_OPTIONS,
                **filters,
            )
        )
        plan = _get_configured_plan()
        return RecordPage(
            records=[_to_record(row) for row in response.data.data],
            # A configured plan stands in for the limit header that
            # successful responses lack.
            request_limit=_get_request_limit(response.headers)
            or (plan.requests_per_minute if plan else None),
        )

    async def list_window(self, since: datetime, until: datetime) -> RecordPage:
        """List the newest page of observations that start in a range.

        Args:
            since: Range start, inclusive.
            until: Range end, exclusive.

        Returns:
            The page.
        """
        return await self._list(from_start_time=since, to_start_time=until)

    async def list_trace(self, trace_id: str) -> RecordPage:
        """List the first page of the observations of one trace.

        Args:
            trace_id: Langfuse trace id.

        Returns:
            The page.
        """
        return await self._list(trace_id=trace_id)

    async def _query_buckets(
        self, since: datetime, until: datetime, granularity: str
    ) -> dict[datetime, tuple[int, int]]:
        """Read observation and root counts per time bucket from metrics.

        A response that fills the row limit may be cut short, so the range is
        split and read in halves.

        Raises:
            _UnexpectedMetricsError: A row has no bucket time or count.
        """
        query = {
            "view": "observations",
            "dimensions": [{"field": "isRootObservation"}],
            "metrics": [{"measure": "count", "aggregation": "count"}],
            "timeDimension": {"granularity": granularity},
            "fromTimestamp": since.isoformat(),
            "toTimestamp": until.isoformat(),
            "config": {"row_limit": _ROW_LIMIT},
        }
        response = await api.get_client().async_api.metrics.metrics(
            query=json.dumps(query), request_options=_PROBE_OPTIONS
        )
        width = HOUR if granularity == "hour" else MINUTE
        if len(response.data) >= _ROW_LIMIT and until - since > width:
            middle = since + (until - since) / 2
            middle = middle.replace(minute=0, second=0, microsecond=0)
            if granularity != "hour" or middle <= since:
                middle = since + width
            older, newer = await asyncio.gather(
                self._query_buckets(since, middle, granularity),
                self._query_buckets(middle, until, granularity),
            )
            return older | newer
        buckets: dict[datetime, tuple[int, int]] = {}
        for row in response.data:
            count = _get_metric_count(row)
            try:
                start = datetime.fromisoformat(str(row["time_dimension"]))
            except (KeyError, ValueError):
                raise _UnexpectedMetricsError from None
            if count is None:
                raise _UnexpectedMetricsError
            start = start if start.tzinfo else start.replace(tzinfo=UTC)
            if start >= until or start + width <= since:
                continue
            records, roots = buckets.get(start, (0, 0))
            root = row.get("isRootObservation") in _ROOT_VALUES
            buckets[start] = (records + count, roots + count * root)
        return buckets

    async def _fetch_buckets(
        self, since: datetime, until: datetime, width: timedelta
    ) -> dict[datetime, tuple[int, int]]:
        """Read observation and root counts per hour or minute.

        Hours are read in row-limit sized parts.
        """
        if width != HOUR:
            return await self._query_buckets(since, until, "minute")
        ranges = []
        while since < until:
            end = min(until, since + HOUR * _HOURS_PER_QUERY)
            ranges.append((since, end))
            since = end
        parts = await asyncio.gather(
            *(self._query_buckets(start, end, "hour") for start, end in ranges)
        )
        return {start: counts for part in parts for start, counts in part.items()}

    async def count_window(
        self, since: datetime, until: datetime
    ) -> WindowCounts | None:
        """Count observations and semantic roots from metrics.

        Counts come from the hourly series in the count cache, so repeated
        and overlapping checks reuse it. An hour the range covers only in
        part is counted per minute.

        Args:
            since: Window start.
            until: Window end.

        Returns:
            Counts, or None when the server has no metrics API or answers in
            an unexpected shape.

        Raises:
            ApiError: Langfuse rejected or rate-limited the request.
        """
        try:
            return await self._hours.count(since, until, self._fetch_buckets)
        except ApiError as exc:
            if exc.status_code == 404:
                return None
            raise
        except _UnexpectedMetricsError:
            return None

    def classify_error(self, exc: Exception) -> ProviderError | None:
        """Describe a Langfuse API or network error.

        Args:
            exc: Error a read raised.

        Returns:
            Its meaning for the preflight, None for unrelated errors.
        """
        if isinstance(exc, ApiError):
            return ProviderError(
                status=get_http_credential_status(exc.status_code),
                retry_after=api.get_retry_after(exc),
            )
        if isinstance(exc, httpx.TransportError):
            return ProviderError(status=CredentialStatus.UNREACHABLE)
        if isinstance(exc, api.CursorLoopError):
            return ProviderError(status=CredentialStatus.ERROR)
        return None

    def get_plan_limits(self) -> Sequence[PlanLimit]:
        """Return Langfuse Cloud plan limits, or none for self-hosted servers.

        Returns:
            The plan LANGFUSE_PLAN names when it is valid, the Hobby plan
            when it is not, and nothing for a self-hosted server.
        """
        if not _is_langfuse_cloud():
            return ()
        return (_get_configured_plan() or _CLOUD_PLANS["hobby"],)
