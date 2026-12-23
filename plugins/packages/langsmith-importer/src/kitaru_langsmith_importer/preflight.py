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
"""LangSmith reads for the shared import preflight engine."""

import asyncio
from collections.abc import Sequence
from datetime import UTC, datetime
from typing import Any

import httpx
import requests
from langsmith import APIConnectionError, APIStatusError, Client
from langsmith.pagination import AsyncItemsCursorPostPagination
from langsmith.types.run import Run
from langsmith.types.run_query_v2_params import RunSelectField
from langsmith.utils import (
    LangSmithAuthError,
    LangSmithConnectionError,
    LangSmithError,
    LangSmithRateLimitError,
    LangSmithRequestTimeout,
    LangSmithRetry,
)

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
from .importer import get_default_join_value

__all__ = ["LangSmithPreflightAdapter", "estimate"]

# The runs query API returns 100 runs per page unless asked otherwise, and
# imports leave the page size at that default.
_PAGE_SIZE = 100
_TIMEOUT_MS = 5000
# Run queries LangSmith Cloud answered per minute before a 429, measured on a
# free organization. Its documentation names a higher limit, and its responses
# name none.
_REQUESTS_PER_MINUTE = 150
# Without a since bound the runs query API reads only the last day.
_EPOCH = datetime(1970, 1, 1, tzinfo=UTC)
_LISTED_SELECTS: tuple[RunSelectField, ...] = (
    "ID",
    "TRACE_ID",
    "START_TIME",
    "IS_ROOT",
    "EXTRA",
    "METADATA",
    "THREAD_ID",
)
_STATUSES = {
    401: CredentialStatus.INVALID_CREDENTIALS,
    403: CredentialStatus.FORBIDDEN,
    429: CredentialStatus.RATE_LIMITED,
}


async def estimate(
    query: ImportQuery, budget: ImportPreflightBudget
) -> ImportPreflightResult:
    """Check run read access and estimate the selection.

    Args:
        query: Provider selection.
        budget: Session target and import task time limit.

    Returns:
        Access status with per-window sessions and duration.
    """
    parsed = api.LangSmithImportQuery.model_validate(query.model_dump())
    adapter = LangSmithPreflightAdapter(
        api.RateLimitAwareClient(
            retry_config=LangSmithRetry(total=0), timeout_ms=_TIMEOUT_MS
        ),
        parsed,
    )
    return await run_preflight(adapter, parsed, budget)


def _get_session_key(run: Run) -> str | None:
    """Return the session a root run groups its trace into, if it names one."""
    if not run.is_root:
        return None
    return get_default_join_value(run.model_dump(mode="json"))


def _to_record(run: Run) -> ListedRecord:
    """Describe one listed run."""
    return ListedRecord(
        trace_id=str(run.trace_id),
        session_key=_get_session_key(run),
    )


def _get_http_status(exc: BaseException) -> int | None:
    """Return the HTTP status behind a legacy LangSmith client error."""
    cause = exc.__cause__ or exc.__context__
    if isinstance(cause, requests.HTTPError) and cause.response is not None:
        return cause.response.status_code
    return None


def _get_run_count(stats: object) -> int | None:
    """Read the run count of a run statistics response."""
    if not isinstance(stats, dict):
        return None
    count = stats.get("run_count")
    return count if isinstance(count, int) and count >= 0 else None


class LangSmithPreflightAdapter:
    """LangSmith run reads for the preflight engine."""

    provider = "LangSmith"
    page_size = _PAGE_SIZE
    requests_per_trace = 1.0
    # A window import lists root runs only, then pages through every run of
    # about TRACES_PER_BATCH traces with each range read.
    lists_traces = True
    read_page_size = _PAGE_SIZE

    def __init__(self, client: Client, query: api.LangSmithImportQuery) -> None:
        """Bind the adapter to a client and the project a query selects.

        Args:
            client: LangSmith client, configured to fail fast.
            query: Provider selection.
        """
        self._client = client
        self._query = query
        # An import by trace id reads each trace on its own.
        self.traces_per_read = (
            1 if query.trace_ids is not None else api.TRACES_PER_BATCH
        )
        self._project_lookup: asyncio.Future[str] | None = None

    async def _get_project_id(self) -> str:
        """Resolve the selected project once, failing every read alike."""
        if self._project_lookup is None:
            self._project_lookup = asyncio.ensure_future(
                api.resolve_project_id(self._client, self._query.project_name)
            )
        return await self._project_lookup

    async def _list(self, **filters: Any) -> RecordPage:
        """Read one page of run metadata."""
        page: AsyncItemsCursorPostPagination[Run] = await self._client.runs.query(
            project_ids=[await self._get_project_id()],
            selects=list(_LISTED_SELECTS),
            page_size=_PAGE_SIZE,
            **filters,
        )
        return RecordPage(records=[_to_record(run) for run in page.items])

    async def warm_up(self) -> None:
        """Look up the project and open the connection the run queries use."""
        await self._client.runs.query(
            project_ids=[await self._get_project_id()], selects=["ID"], page_size=1
        )

    async def list_window(self, since: datetime, until: datetime) -> RecordPage:
        """List the first page of runs that start in a range.

        Args:
            since: Range start, inclusive.
            until: Range end, exclusive.

        Returns:
            The page.
        """
        return await self._list(
            min_start_time=since,
            max_start_time=until,
            filter=f'lt(start_time, "{until.isoformat()}")',
        )

    async def list_trace(self, trace_id: str) -> RecordPage:
        """List the first page of the runs of one trace.

        Args:
            trace_id: LangSmith trace id.

        Returns:
            The page.
        """
        return await self._list(
            trace_id=trace_id, min_start_time=self._query.since or _EPOCH
        )

    async def _count_runs(
        self, since: datetime, until: datetime, *, roots: bool
    ) -> int | None:
        """Count runs, or only root runs, that start in a window."""
        filters: dict[str, Any] = {"is_root": True} if roots else {}
        stats = await asyncio.to_thread(
            self._client.get_run_stats,
            project_ids=[await self._get_project_id()],
            start_time=since.isoformat(),
            filter=f'lt(start_time, "{until.isoformat()}")',
            **filters,
        )
        return _get_run_count(stats)

    async def count_window(
        self, since: datetime, until: datetime
    ) -> WindowCounts | None:
        """Count runs and root runs from the run statistics endpoint.

        Args:
            since: Window start.
            until: Window end.

        Returns:
            Counts, or None when the endpoint answers in an unexpected shape.
        """
        records, traces = await asyncio.gather(
            self._count_runs(since, until, roots=False),
            self._count_runs(since, until, roots=True),
        )
        if records is None or traces is None:
            return None
        return WindowCounts(records=records, traces=traces)

    def classify_error(self, exc: Exception) -> ProviderError | None:
        """Describe a LangSmith API or network error.

        Args:
            exc: Error a read raised.

        Returns:
            Its meaning for the preflight, None for unrelated errors.
        """
        if isinstance(exc, APIStatusError):
            return ProviderError(
                status=_STATUSES.get(exc.status_code, CredentialStatus.ERROR),
                retry_after=api.get_retry_after(exc),
            )
        if isinstance(
            exc,
            APIConnectionError
            | httpx.TransportError
            | LangSmithConnectionError
            | LangSmithRequestTimeout,
        ):
            return ProviderError(status=CredentialStatus.UNREACHABLE)
        if isinstance(exc, LangSmithRateLimitError):
            return ProviderError(
                status=CredentialStatus.RATE_LIMITED,
                retry_after=api.get_retry_after(exc),
            )
        if isinstance(exc, LangSmithAuthError):
            return ProviderError(status=CredentialStatus.INVALID_CREDENTIALS)
        if isinstance(exc, LangSmithError):
            return ProviderError(
                status=_STATUSES.get(_get_http_status(exc) or 0, CredentialStatus.ERROR)
            )
        return None

    def get_plan_limits(self) -> Sequence[PlanLimit]:
        """Return the measured limit, since LangSmith does not report its own.

        Returns:
            The limit.
        """
        return (PlanLimit("Developer", _REQUESTS_PER_MINUTE),)
