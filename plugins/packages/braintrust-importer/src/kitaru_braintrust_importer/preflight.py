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
"""Braintrust reads for the shared import preflight engine."""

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
from kitaru.task.preflight_adapter import (
    ListedRecord,
    PlanLimit,
    ProviderError,
    RecordPage,
    WindowCounts,
)
from kitaru.task.preflight_engine import run_preflight

from . import api
from .importer import get_session_id

__all__ = ["BraintrustPreflightAdapter", "estimate"]

_TIMEOUT_SECONDS = 5.0
_BUCKET_LIMIT = 1000
# The widest window each time bucket counts, so its buckets stay below the
# row limit and one query is enough.
_BUCKETS = (
    (timedelta(hours=1), "minute", timedelta(minutes=1)),
    (timedelta(days=35), "hour", timedelta(hours=1)),
)
# Braintrust documents one BTQL limit per organization for every plan, reports
# it on no response, and raises it only by agreement:
# https://www.braintrust.dev/docs/kb/btql-rate-limits-on-free-and-pro-plans
_REQUESTS_PER_MINUTE = 20
_STATUSES = {
    401: CredentialStatus.INVALID_CREDENTIALS,
    403: CredentialStatus.FORBIDDEN,
    429: CredentialStatus.RATE_LIMITED,
}


def _new_client() -> httpx.AsyncClient:
    """Create an HTTP client whose reads fail fast."""
    return httpx.AsyncClient(timeout=_TIMEOUT_SECONDS)


async def estimate(
    query: ImportQuery, budget: ImportPreflightBudget
) -> ImportPreflightResult:
    """Check project log read access and estimate the selection.

    Args:
        query: Provider selection.
        budget: Session target and import task time limit.

    Returns:
        Access status with per-window sessions and duration.
    """
    parsed = api.BraintrustImportQuery.model_validate(query.model_dump())
    async with _new_client() as client:
        adapter = BraintrustPreflightAdapter(client, parsed.project_id)
        return await run_preflight(adapter, parsed, budget)


def _parse_created(value: Any) -> datetime | None:
    """Parse a row's creation time, None when it is missing or malformed."""
    if not isinstance(value, str):
        return None
    try:
        created = datetime.fromisoformat(value)
    except ValueError:
        return None
    return created if created.tzinfo else created.replace(tzinfo=UTC)


def _get_bucket(span: timedelta) -> tuple[str, timedelta]:
    """Return the BTQL truncation function and width of a window's buckets."""
    for widest, unit, width in _BUCKETS:
        if span <= widest:
            return unit, width
    return "day", timedelta(days=1)


def _to_records(rows: list[dict[str, Any]]) -> list[ListedRecord]:
    """Describe listed root span rows, skipping rows without an id."""
    records = []
    for row in rows:
        root_span_id = row.get("root_span_id")
        if not root_span_id:
            continue
        records.append(
            ListedRecord(
                trace_id=str(root_span_id),
                session_key=get_session_id(row),
            )
        )
    return records


class BraintrustPreflightAdapter:
    """Braintrust root span reads for the preflight engine.

    Each listed record is a root span, so records and traces count alike.
    """

    provider = "Braintrust"
    page_size = api.LIST_PAGE_SIZE
    # A batch that fits on one page still returns a cursor, so reading it takes
    # a second request that answers with no rows.
    requests_per_trace = 2.0
    # One spans query fetches a batch of root span ids in both import modes.
    traces_per_read = api.TRACES_PER_BATCH

    def __init__(self, client: httpx.AsyncClient, project_id: str) -> None:
        """Initialize the adapter.

        Args:
            client: HTTP client.
            project_id: Braintrust project id.
        """
        self._client = client
        self._project_id = project_id

    def _get_source(self) -> str:
        """Return the BTQL source clause of the project's spans."""
        return f"from: project_logs('{self._project_id}') spans"

    async def _list(self, filter_: str, limit: int) -> RecordPage:
        """Read one page of root span metadata, newest first."""
        payload = await api.query_page(
            self._client,
            f"select: root_span_id, created, metadata | {self._get_source()}"
            f" | filter: {filter_} | sort: created desc | limit: {limit}",
        )
        return RecordPage(records=_to_records(payload["data"]))

    async def list_window(self, since: datetime, until: datetime) -> RecordPage:
        """List the newest page of root spans that start in a range.

        Args:
            since: Range start, inclusive.
            until: Range end.

        Returns:
            The page.
        """
        return await self._list(api.get_root_filter(since, until), self.page_size)

    async def list_trace(self, trace_id: str) -> RecordPage:
        """List the root span of one trace.

        Args:
            trace_id: Braintrust root span id.

        Returns:
            The page.
        """
        return await self._list(f"is_root AND root_span_id = '{trace_id}'", 1)

    async def count_window(
        self, since: datetime, until: datetime
    ) -> WindowCounts | None:
        """Count the root spans in a window per time bucket with one BTQL query.

        The window also matches roots by their own start time, so a root can
        be created outside it. Such a root counts in the window's first
        bucket.

        Args:
            since: Window start.
            until: Window end.

        Returns:
            Counts, or None when the answer has an unexpected shape.
        """
        unit, width = _get_bucket(until - since)
        payload = await api.query_page(
            self._client,
            f"dimensions: {unit}(created) AS bucket | measures: count(1) AS roots"
            f" | {self._get_source()} | filter: {api.get_root_filter(since, until)}"
            f" | sort: bucket desc | limit: {_BUCKET_LIMIT}",
        )
        segments: list[tuple[datetime, datetime, float]] = []
        roots = 0
        try:
            for row in payload["data"]:
                count = int(row["roots"])
                start = _parse_created(row["bucket"])
                if start is None:
                    return None
                roots += count
                if start + width <= since or start >= until:
                    start = since
                segments.append(
                    (max(start, since), min(start + width, until), float(count))
                )
        except (KeyError, TypeError, ValueError):
            return None
        return WindowCounts(records=roots, traces=roots, segments=segments)

    def classify_error(self, exc: Exception) -> ProviderError | None:
        """Describe a Braintrust API or network error.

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
        return None

    def get_plan_limits(self) -> Sequence[PlanLimit]:
        """Return the published BTQL limit, which holds for every plan.

        Returns:
            The limit.
        """
        return (PlanLimit("Starter, Pro, and Enterprise", _REQUESTS_PER_MINUTE),)
