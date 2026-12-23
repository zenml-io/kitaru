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
"""Arize Phoenix reads for the shared import preflight engine."""

from collections.abc import Sequence
from datetime import datetime
from typing import Any
from urllib.parse import quote

import httpx
from phoenix.client import AsyncClient
from phoenix.client.utils.config import (
    get_base_url,
    get_env_client_headers,
    get_env_project_name,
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

__all__ = ["PhoenixPreflightAdapter", "estimate"]

# The Phoenix client lists spans in pages of 100 however many an import asks
# for, so window discovery reads pages of this size.
_PAGE_SIZE = 100
_TIMEOUT_SECONDS = 5.0
_COUNT_BUCKETS = 8
_STATUSES = {
    401: CredentialStatus.INVALID_CREDENTIALS,
    403: CredentialStatus.FORBIDDEN,
    429: CredentialStatus.RATE_LIMITED,
}


async def estimate(
    query: ImportQuery, budget: ImportPreflightBudget
) -> ImportPreflightResult:
    """Check span read access and estimate the selection.

    Args:
        query: Provider selection.
        budget: Session target and import task time limit.

    Returns:
        Access status with per-window sessions and duration.

    Raises:
        ValueError: No Phoenix project is selected.
    """
    parsed = api.PhoenixImportQuery.model_validate(query.model_dump())
    project = (parsed.project or "").strip() or get_env_project_name().strip()
    if not project:
        raise ValueError("Phoenix project must be a non-empty string")
    async with create_http_client() as http:
        return await run_preflight(
            PhoenixPreflightAdapter(project, http), parsed, budget
        )


def create_http_client() -> httpx.AsyncClient:
    """Create an HTTP client configured like the Phoenix client's default.

    Returns:
        Client with the environment's base URL, credential headers, and a
        short request timeout.
    """
    return httpx.AsyncClient(
        base_url=get_base_url(),
        headers=get_env_client_headers(),
        timeout=_TIMEOUT_SECONDS,
    )


def _to_record(span: Any) -> ListedRecord | None:
    """Describe one listed span, or None when it names no trace."""
    if not isinstance(span, dict):
        return None
    context = span.get("context")
    if not isinstance(context, dict):
        return None
    trace_id = context.get("trace_id")
    return ListedRecord(trace_id=trace_id) if isinstance(trace_id, str) else None


def _get_count(value: Any) -> int | None:
    """Return a GraphQL count, or None when it is not a whole number."""
    return value if isinstance(value, int) and not isinstance(value, bool) else None


class PhoenixPreflightAdapter:
    """Phoenix span reads for the preflight engine."""

    provider = "Phoenix"
    page_size = _PAGE_SIZE
    # An import fetches many traces per request, so one request bounds a read.
    requests_per_trace = 1.0
    # One span request fetches a batch of trace ids in both import modes.
    traces_per_read = api.TRACES_PER_BATCH

    def __init__(self, project: str, http: httpx.AsyncClient) -> None:
        """Bind the adapter to one Phoenix project.

        Args:
            project: Phoenix project name or id.
            http: HTTP client for Phoenix, without retries.
        """
        self._project = project
        self._http = http
        self._client = AsyncClient(http_client=http)

    async def _list(self, params: dict[str, Any]) -> RecordPage:
        """Read one page of spans of the project."""
        response = await self._http.get(
            f"v1/projects/{quote(self._project, safe='')}/spans",
            params={"limit": _PAGE_SIZE, **params},
            headers={"accept": "application/json"},
        )
        response.raise_for_status()
        payload = response.json()
        records = [_to_record(span) for span in payload.get("data") or []]
        return RecordPage(records=[record for record in records if record is not None])

    async def list_window(self, since: datetime, until: datetime) -> RecordPage:
        """List the first page of spans that start in a range.

        Args:
            since: Range start, inclusive.
            until: Range end, exclusive.

        Returns:
            The page.
        """
        return await self._list(
            {"start_time": since.isoformat(), "end_time": until.isoformat()}
        )

    async def list_trace(self, trace_id: str) -> RecordPage:
        """List the first page of the spans of one trace.

        Args:
            trace_id: Phoenix trace id.

        Returns:
            The page.
        """
        page = await self._list({"trace_id": [trace_id]})
        # Servers older than the trace filter ignore it and list every span.
        return RecordPage(
            records=[record for record in page.records if record.trace_id == trace_id],
        )

    async def count_window(
        self, since: datetime, until: datetime
    ) -> WindowCounts | None:
        """Count spans and root traces per time bucket from Phoenix GraphQL.

        Args:
            since: Window start.
            until: Window end.

        Returns:
            Counts, or None when GraphQL does not know the project by name or
            answers in an unexpected shape.
        """
        step = (until - since) / _COUNT_BUCKETS
        bounds = [
            (
                since + step * index,
                until if index + 1 == _COUNT_BUCKETS else since + step * (index + 1),
            )
            for index in range(_COUNT_BUCKETS)
        ]
        buckets = " ".join(
            f"b{index}: recordCount(timeRange: $b{index})"
            for index in range(_COUNT_BUCKETS)
        )
        declarations = "".join(
            f", $b{index}: TimeRange" for index in range(_COUNT_BUCKETS)
        )
        variables: dict[str, Any] = {
            "name": self._project,
            "window": {"start": since.isoformat(), "end": until.isoformat()},
        }
        for index, (start, end) in enumerate(bounds):
            variables[f"b{index}"] = {
                "start": start.isoformat(),
                "end": end.isoformat(),
            }
        response = await self._http.post(
            "graphql",
            json={
                "query": (
                    f"query($name: String!, $window: TimeRange{declarations}) "
                    "{ project: getProjectByName(name: $name) { "
                    "records: recordCount(timeRange: $window) "
                    f"traces: traceCount(timeRange: $window) {buckets} }} }}"
                ),
                "variables": variables,
            },
        )
        response.raise_for_status()
        payload = response.json()
        project = (payload.get("data") or {}).get("project")
        if payload.get("errors") or not isinstance(project, dict):
            return None
        records = _get_count(project.get("records"))
        traces = _get_count(project.get("traces"))
        segments: list[tuple[datetime, datetime, float]] = []
        for index, (start, end) in enumerate(bounds):
            count = _get_count(project.get(f"b{index}"))
            if count is None:
                return None
            segments.append((start, end, float(count)))
        if records is None or traces is None:
            return None
        return WindowCounts(records=records, traces=traces, segments=segments)

    def classify_error(self, exc: Exception) -> ProviderError | None:
        """Describe a Phoenix API or network error.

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
        """Return no plan limits, since Phoenix publishes none.

        Returns:
            Nothing.
        """
        return ()
