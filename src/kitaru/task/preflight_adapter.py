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
"""Provider reads that the shared import preflight engine makes.

An importer supports import preflights by implementing `PreflightAdapter`
over its provider's read API and returning
`kitaru.task.preflight_engine.run_preflight(adapter, query, budget)` from its
`estimate` hook. The engine owns the access check, duration, rate-limit, and
suggestion logic. An adapter only translates single provider reads:

- `list_window` returns the newest page of records that start in a range. The
  engine reads one page to check access and to take the share of traces that
  belong to one session.
- `list_trace` reads the first page of records of one trace, which checks
  access for a selection of trace ids.
- `count_window` returns exact provider counts, or None when the provider has
  no count API. A narrower range should return finer time buckets, since the
  engine splits a bucket by counting its range. It raises rate-limit errors,
  so the engine can report when to retry.
- `classify_error` maps provider and network errors to a `ProviderError`, and
  returns None for anything else, which the engine re-raises.
- `get_plan_limits` names published per-minute limits when the provider does
  not report its limit on successful responses. The engine holds estimates to
  the slowest of them.

Every read must fail fast: disable SDK retries, use short request timeouts,
and let rate-limit errors raise. The engine runs inside `fail_on_rate_limits`,
so reads built on `retry_rate_limited` already raise instead of waiting.
"""

from collections.abc import Sequence
from dataclasses import dataclass, field
from datetime import datetime
from typing import Protocol, runtime_checkable

from kitaru.api_models.v1.import_preflight import CredentialStatus

__all__ = [
    "ListedRecord",
    "PagedTraceReads",
    "PlanLimit",
    "PreflightAdapter",
    "ProviderError",
    "RecordPage",
    "SampledReads",
    "TraceListing",
    "WarmedUpReads",
    "WindowCounts",
]


@dataclass(frozen=True)
class ListedRecord:
    """One record a provider listing returned, such as a span or observation.

    Attributes:
        trace_id: Trace the record belongs to.
        session_key: Session the trace groups into, None when the listing
            does not name one.
    """

    trace_id: str
    session_key: str | None = None


@dataclass(frozen=True)
class RecordPage:
    """One page of a provider listing.

    Attributes:
        records: Records on the page.
        request_limit: Requests per minute the response reports, if any.
    """

    records: list[ListedRecord]
    request_limit: int | None = None


@dataclass(frozen=True)
class WindowCounts:
    """Exact counts a provider reports for a window.

    Attributes:
        records: Records in the window, counted like the listing counts them.
        traces: Traces in the window, 0 when the provider cannot tell.
        segments: Records per time bucket, as start, end, and count.
    """

    records: int
    traces: int
    segments: list[tuple[datetime, datetime, float]] = field(default_factory=list)


@dataclass(frozen=True)
class ProviderError:
    """What a provider error means for the preflight.

    Attributes:
        status: Access status the error implies.
        retry_after: Seconds the provider asked to wait, for rate limits.
    """

    status: CredentialStatus
    retry_after: float | None = None


_HTTP_STATUSES = {
    401: CredentialStatus.INVALID_CREDENTIALS,
    403: CredentialStatus.FORBIDDEN,
    429: CredentialStatus.RATE_LIMITED,
}


def get_http_credential_status(status_code: int | None) -> CredentialStatus:
    """Map a provider's HTTP status code to the access status it implies.

    Args:
        status_code: HTTP status of the failed request, if any.

    Returns:
        The access status, `ERROR` for codes without a specific meaning.
    """
    return _HTTP_STATUSES.get(status_code or 0, CredentialStatus.ERROR)


@dataclass(frozen=True)
class PlanLimit:
    """A published per-minute request limit of one provider plan.

    Attributes:
        plan: Plan name.
        requests_per_minute: Requests the plan allows per minute.
    """

    plan: str
    requests_per_minute: int


@runtime_checkable
class PagedTraceReads(Protocol):
    """Batched trace reads that page through the records of their traces.

    An import whose batched reads return records in pages, rather than a
    fixed number of requests per read, takes more requests per read when
    its traces hold many records.

    Attributes:
        read_page_size: Records per page of one batched trace read.
    """

    read_page_size: int


@runtime_checkable
class TraceListing(Protocol):
    """A window listing that returns one record per trace.

    An import that discovers a window from its root records alone takes fewer
    listing pages than the window's records would fill.

    Attributes:
        lists_traces: Whether the import lists one record per trace.
    """

    lists_traces: bool


@runtime_checkable
class WarmedUpReads(Protocol):
    """Reads whose first request takes much longer than the following ones."""

    async def warm_up(self) -> None:
        """Open connections and resolve ids, so the next read takes its usual time."""
        ...


@runtime_checkable
class SampledReads(Protocol):
    """Trace reads whose latency is far from that of a listing page."""

    async def read_sample(self, trace_ids: Sequence[str], since: datetime) -> None:
        """Read traces the way one trace read of an import does.

        Args:
            trace_ids: Listed traces, as many as one read takes at most.
            since: Start of the window the import would read.
        """
        ...


class PreflightAdapter(Protocol):
    """Provider reads the shared preflight engine needs.

    Attributes:
        provider: Provider name, such as "Langfuse".
        page_size: Records per page of the listing an import discovers a
            window with.
        requests_per_trace: Requests one trace read usually takes at most.
        traces_per_read: Traces an import fetches with one read, 1 when it
            reads each trace with its own requests. Batched imports take
            about traces / traces_per_read times the requests of one trace
            read.
    """

    provider: str
    page_size: int
    requests_per_trace: float
    traces_per_read: int

    async def list_window(self, since: datetime, until: datetime) -> RecordPage:
        """List the newest page of the records that start in a range.

        Args:
            since: Range start, inclusive.
            until: Range end, exclusive.

        Returns:
            The page.
        """
        ...

    async def list_trace(self, trace_id: str) -> RecordPage:
        """List one page of the records of one trace.

        Args:
            trace_id: Provider trace id.

        Returns:
            The page.
        """
        ...

    async def count_window(
        self, since: datetime, until: datetime
    ) -> WindowCounts | None:
        """Count the records and traces in a window, if the provider can.

        Args:
            since: Window start.
            until: Window end.

        Returns:
            Counts, or None when the provider cannot count.
        """
        ...

    def classify_error(self, exc: Exception) -> ProviderError | None:
        """Describe a provider or network error.

        Args:
            exc: Error a read raised.

        Returns:
            Its meaning for the preflight, None for unrelated errors.
        """
        ...

    def get_plan_limits(self) -> Sequence[PlanLimit]:
        """Return published plan limits when the provider hides its own.

        Returns:
            Plan limits, or nothing when the provider reports its limit or
            publishes none.
        """
        ...
