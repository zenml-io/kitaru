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
"""Logfire reads for the shared import preflight engine."""

import math
from collections.abc import Sequence
from datetime import UTC, datetime, timedelta
from typing import Any

import httpx

from kitaru.api_models.v1.import_preflight import (
    CredentialStatus,
    ImportPreflightBudget,
    ImportPreflightResult,
)
from kitaru.api_models.v1.imports import ImportQuery
from kitaru.env import get_required_env
from kitaru.task.preflight_adapter import (
    ListedRecord,
    PlanLimit,
    ProviderError,
    RecordPage,
    WindowCounts,
)
from kitaru.task.preflight_engine import run_preflight

from . import api
from .importer import get_default_join_value

__all__ = ["LogfirePreflightAdapter", "estimate"]

_PAGE_SIZE = api.ROOT_ROWS_PER_PAGE
# Records queries scan a time range server side and often exceed the 5 second
# HTTP default while still answering, so the preflight allows a little more
# while staying well under the SDK's 30 second query timeout.
_TIMEOUT = httpx.Timeout(10.0)
_SEGMENTS = 24
_LISTED_COLUMNS = "trace_id, span_id, start_timestamp, attributes"
_STATUSES = {
    401: CredentialStatus.INVALID_CREDENTIALS,
    403: CredentialStatus.FORBIDDEN,
    429: CredentialStatus.RATE_LIMITED,
}


async def estimate(
    query: ImportQuery, budget: ImportPreflightBudget
) -> ImportPreflightResult:
    """Check records read access and estimate the selection.

    Args:
        query: Provider selection.
        budget: Session target and import task time limit.

    Returns:
        Access status with per-window sessions and duration.
    """
    parsed = api.LogfireImportQuery.model_validate(query.model_dump())
    read_token = get_required_env("LOGFIRE_READ_TOKEN")
    async with api.open_http_client(read_token, _TIMEOUT) as client:
        adapter = LogfirePreflightAdapter(
            client, parsed.since or datetime.min.replace(tzinfo=UTC)
        )
        return await run_preflight(adapter, parsed, budget)


def _quote(value: str) -> str:
    """Quote a value as a SQL string literal."""
    return "'" + value.replace("'", "''") + "'"


def _to_record(row: dict[str, Any]) -> ListedRecord:
    """Describe one listed root record row."""
    return ListedRecord(
        trace_id=str(row["trace_id"]),
        session_key=get_default_join_value(row),
    )


class LogfirePreflightAdapter:
    """Logfire root record reads for the preflight engine.

    A window import discovers traces by listing root record rows, so the
    records the engine lists and counts are root rows, one per trace.
    """

    provider = "Logfire"
    page_size = _PAGE_SIZE
    requests_per_trace = 1.0
    # One records query fetches a batch of trace ids in both import modes.
    traces_per_read = api.TRACES_PER_BATCH

    def __init__(self, client: httpx.AsyncClient, min_timestamp: datetime) -> None:
        """Bind the adapter to a Query API client.

        Args:
            client: HTTP client for the read token's region.
            min_timestamp: Earliest record time trace reads scan, as the
                import sets it.
        """
        self._client = client
        self._min_timestamp = min_timestamp

    async def _list(self, where: str, **bounds: datetime) -> RecordPage:
        """Read one page of root record rows, newest first."""
        rows = await api.query_rows(
            self._client,
            {
                "sql": (
                    f"SELECT {_LISTED_COLUMNS} FROM records "
                    f"WHERE parent_span_id IS NULL AND {where} "
                    "ORDER BY start_timestamp DESC"
                ),
                **{key: value.isoformat() for key, value in bounds.items()},
                "limit": _PAGE_SIZE,
            },
        )
        return RecordPage(records=[_to_record(row) for row in rows])

    async def list_window(self, since: datetime, until: datetime) -> RecordPage:
        """List the newest page of root rows that start in a range.

        Args:
            since: Range start, inclusive.
            until: Range end, exclusive.

        Returns:
            The page.
        """
        return await self._list(
            f"start_timestamp >= {_quote(since.isoformat())} "
            f"AND start_timestamp < {_quote(until.isoformat())}",
            min_timestamp=since,
            max_timestamp=until,
        )

    async def list_trace(self, trace_id: str) -> RecordPage:
        """List the root rows of one trace.

        Args:
            trace_id: Logfire trace id.

        Returns:
            The page.
        """
        return await self._list(
            f"trace_id = {_quote(trace_id)}", min_timestamp=self._min_timestamp
        )

    async def read_sample(self, trace_ids: Sequence[str], since: datetime) -> None:
        """Read every record of a batch of traces.

        Args:
            trace_ids: Logfire trace ids.
            since: Earliest record time the read scans.
        """
        await api.fetch_batch(list(trace_ids), since, self._client)

    async def count_window(
        self, since: datetime, until: datetime
    ) -> WindowCounts | None:
        """Count root rows and traces per time bucket with one SQL query.

        Args:
            since: Window start.
            until: Window end.

        Returns:
            Counts, or None when the window is empty of time.
        """
        span = (until - since).total_seconds()
        if span <= 0:
            return None
        width = max(1, math.ceil(span / _SEGMENTS))
        bucket = (
            f"floor((date_part('epoch', start_timestamp) - {since.timestamp()}) "
            f"/ {width})"
        )
        rows = await api.query_rows(
            self._client,
            {
                "sql": (
                    f"SELECT {bucket} AS bucket, count(*) AS records, "
                    "count(DISTINCT trace_id) AS traces FROM records "
                    "WHERE parent_span_id IS NULL "
                    f"AND start_timestamp >= {_quote(since.isoformat())} "
                    f"AND start_timestamp < {_quote(until.isoformat())} "
                    "GROUP BY bucket ORDER BY bucket"
                ),
                "min_timestamp": since.isoformat(),
                "max_timestamp": until.isoformat(),
            },
        )
        segments = []
        for row in rows:
            start = since + timedelta(seconds=int(float(row["bucket"])) * width)
            end = min(start + timedelta(seconds=width), until)
            segments.append((start, end, float(row["records"])))
        return WindowCounts(
            records=sum(int(row["records"]) for row in rows),
            traces=sum(int(row["traces"]) for row in rows),
            segments=segments,
        )

    def classify_error(self, exc: Exception) -> ProviderError | None:
        """Describe a Logfire Query API or network error.

        Args:
            exc: Error a read raised.

        Returns:
            Its meaning for the preflight, None for unrelated errors.
        """
        if isinstance(exc, httpx.HTTPStatusError):
            return ProviderError(
                status=_STATUSES.get(exc.response.status_code, CredentialStatus.ERROR),
                retry_after=api.get_retry_after(exc),
            )
        if isinstance(exc, httpx.TransportError):
            return ProviderError(status=CredentialStatus.UNREACHABLE)
        if isinstance(exc, api.LogfireQueryError):
            return ProviderError(status=CredentialStatus.ERROR)
        return None

    def get_plan_limits(self) -> Sequence[PlanLimit]:
        """Return no plan limits, since Logfire publishes none for queries.

        Returns:
            An empty sequence.
        """
        return ()
