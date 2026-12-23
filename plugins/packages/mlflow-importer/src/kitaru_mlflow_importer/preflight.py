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
"""MLflow reads for the shared import preflight engine."""

import asyncio
import os
from collections.abc import Generator, Sequence
from contextlib import contextmanager
from datetime import UTC, datetime, timedelta

import requests
from mlflow.entities import TraceInfo
from mlflow.entities.trace_metrics import (
    AggregationType,
    MetricAggregation,
    MetricViewType,
)
from mlflow.exceptions import MlflowException
from mlflow.store.tracking import SEARCH_TRACES_DEFAULT_MAX_RESULTS
from mlflow.tracing.constant import TraceMetricKey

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

__all__ = ["MlflowPreflightAdapter", "estimate"]

# `mlflow.search_traces` discovers a window in pages of this size.
_PAGE_SIZE = SEARCH_TRACES_DEFAULT_MAX_RESULTS
# MLflow reads its HTTP retry and timeout settings from the environment on
# every request and exposes no per-call override. The defaults retry for
# minutes with backoff, including on 429, which would hide rate limits from
# the preflight and outlast its timeout.
_FAIL_FAST_ENV = {
    "MLFLOW_HTTP_REQUEST_MAX_RETRIES": "0",
    "MLFLOW_HTTP_REQUEST_TIMEOUT": "5",
    "MLFLOW_GET_TRACE_OTEL_RETRY_TIMEOUT_SECONDS": "0",
}
# Dimension the trace metrics API names a time bucket with.
_TIME_BUCKET = "time_bucket"
_MISSING = "RESOURCE_DOES_NOT_EXIST"
# Statuses of a backend without the trace metrics API, such as a file store.
_UNSUPPORTED_STATUSES = frozenset({400, 404, 501})
_EPOCH = datetime(1970, 1, 1, tzinfo=UTC)
_MILLISECOND = timedelta(milliseconds=1)
_STATUSES = {
    401: CredentialStatus.INVALID_CREDENTIALS,
    403: CredentialStatus.FORBIDDEN,
    429: CredentialStatus.RATE_LIMITED,
}


async def estimate(
    query: ImportQuery, budget: ImportPreflightBudget
) -> ImportPreflightResult:
    """Check trace read access and estimate the selection.

    Args:
        query: Provider selection.
        budget: Session target and import task time limit.

    Returns:
        Access status with per-window sessions and duration.
    """
    parsed = api.MlflowImportQuery.model_validate(query.model_dump())
    api.require_tracking_uri()
    # Exact trace ids are read without searching an experiment.
    adapter = MlflowPreflightAdapter(
        [] if parsed.trace_ids is not None else api.get_experiment_ids(parsed),
        parsed.filter_string,
    )
    with _fail_fast():
        return await run_preflight(adapter, parsed, budget)


@contextmanager
def _fail_fast() -> Generator[None]:
    """Disable MLflow request retries and shorten its timeouts."""
    previous = {key: os.environ.get(key) for key in _FAIL_FAST_ENV}
    os.environ.update(_FAIL_FAST_ENV)
    try:
        yield
    finally:
        for key, value in previous.items():
            if value is None:
                os.environ.pop(key, None)
            else:
                os.environ[key] = value


def _to_record(info: TraceInfo) -> ListedRecord:
    """Describe one listed trace as a record of its own."""
    return ListedRecord(
        trace_id=info.trace_id,
        session_key=api.get_session_key(info),
    )


def _get_ceiling_ms(moment: datetime) -> int:
    """Return the first whole millisecond at or after a time.

    Start times have millisecond precision, so rounding both range bounds up
    keeps a range's records exactly those starting in it. Integer arithmetic
    avoids float error at whole milliseconds.
    """
    return -(-(moment - _EPOCH) // _MILLISECOND)


def _get_bucket(span: timedelta) -> timedelta:
    """Return the width that splits a range into a page of buckets at most."""
    if span <= timedelta(hours=2):
        return timedelta(minutes=1)
    return timedelta(hours=1) if span <= timedelta(days=7) else timedelta(days=1)


def _is_network_error(exc: BaseException) -> bool:
    """Return whether an MLflow error wraps a failed connection or timeout."""
    cause: BaseException | None = exc
    while cause is not None:
        if isinstance(cause, requests.ConnectionError | requests.Timeout):
            return True
        cause = cause.__cause__ or cause.__context__
    return False


class MlflowPreflightAdapter:
    """MLflow trace reads for the preflight engine.

    MLflow lists whole traces, so every listed record is a trace of its own.
    """

    provider = "MLflow"
    page_size = _PAGE_SIZE
    # A trace read fetches its info, then its spans.
    requests_per_trace = 2.0
    # Imports fetch batches of traces, but with one get_trace call per trace.
    traces_per_read = 1

    def __init__(self, experiment_ids: list[str], filter_string: str | None) -> None:
        """Bind the adapter to the experiments and filter a query searches.

        Args:
            experiment_ids: Experiments to search in time windows.
            filter_string: Additional MLflow search filter, None for none.
        """
        self._experiment_ids = experiment_ids
        self._filter_string = filter_string

    def _search(self, since: datetime, until: datetime) -> RecordPage:
        """Read the newest page of trace infos that start in a range."""
        window = (
            f"trace.timestamp_ms >= {_get_ceiling_ms(since)} "
            f"AND trace.timestamp_ms < {_get_ceiling_ms(until)}"
        )
        traces = api.TracingClient().search_traces(
            locations=self._experiment_ids,
            filter_string=(
                f"{window} AND {self._filter_string}" if self._filter_string else window
            ),
            max_results=_PAGE_SIZE,
            order_by=["timestamp_ms DESC"],
            include_spans=False,
        )
        return RecordPage(records=[_to_record(trace.info) for trace in traces])

    def _get_info(self, trace_id: str) -> RecordPage:
        """Read the info of one trace as a single-record page."""
        try:
            info = api.TracingClient().get_trace_info(trace_id)
        except MlflowException as exc:
            if exc.error_code != _MISSING:
                raise
            return RecordPage(records=[])
        return RecordPage(records=[_to_record(info)])

    async def list_window(self, since: datetime, until: datetime) -> RecordPage:
        """List the newest page of traces that start in a range.

        Args:
            since: Range start, inclusive.
            until: Range end, exclusive.

        Returns:
            The page.
        """
        return await asyncio.to_thread(self._search, since, until)

    async def list_trace(self, trace_id: str) -> RecordPage:
        """List one trace as its only record.

        Args:
            trace_id: MLflow trace id.

        Returns:
            The page, empty when the trace does not exist.
        """
        return await asyncio.to_thread(self._get_info, trace_id)

    async def read_sample(self, trace_ids: Sequence[str], since: datetime) -> None:
        """Read traces with their spans.

        Args:
            trace_ids: MLflow trace ids.
            since: Unused, since a trace read has no time range.
        """
        await asyncio.to_thread(api.fetch_traces, list(trace_ids))

    def _count(self, since: datetime, until: datetime) -> WindowCounts | None:
        """Count the traces that start in a range per time bucket."""
        width = _get_bucket(until - since)
        try:
            points = api.TracingClient().store.query_trace_metrics(
                experiment_ids=self._experiment_ids,
                view_type=MetricViewType.TRACES,
                metric_name=TraceMetricKey.TRACE_COUNT,
                aggregations=[MetricAggregation(AggregationType.COUNT)],
                time_interval_seconds=int(width.total_seconds()),
                start_time_ms=_get_ceiling_ms(since),
                # The metrics API includes the end.
                end_time_ms=_get_ceiling_ms(until) - 1,
            )
        except MlflowException as exc:
            if (
                not _is_network_error(exc)
                and exc.get_http_status_code() in _UNSUPPORTED_STATUSES
            ):
                return None
            raise
        segments = []
        for point in points:
            start = datetime.fromisoformat(point.dimensions[_TIME_BUCKET])
            count = point.values[AggregationType.COUNT.value]
            segments.append((max(start, since), min(start + width, until), count))
        traces = round(sum(count for _, _, count in segments))
        return WindowCounts(records=traces, traces=traces, segments=segments)

    async def count_window(
        self, since: datetime, until: datetime
    ) -> WindowCounts | None:
        """Count the traces that start in a window.

        Args:
            since: Window start.
            until: Window end.

        Returns:
            Counts, or None when the backend cannot count traces or the query
            has a search filter, which counts cannot apply.
        """
        if self._filter_string:
            return None
        return await asyncio.to_thread(self._count, since, until)

    def classify_error(self, exc: Exception) -> ProviderError | None:
        """Describe an MLflow API or network error.

        Args:
            exc: Error a read raised.

        Returns:
            Its meaning for the preflight, None for unrelated errors.
        """
        if isinstance(exc, requests.RequestException) or (
            isinstance(exc, MlflowException) and _is_network_error(exc)
        ):
            return ProviderError(status=CredentialStatus.UNREACHABLE)
        if isinstance(exc, MlflowException):
            return ProviderError(
                status=_STATUSES.get(exc.get_http_status_code(), CredentialStatus.ERROR)
            )
        return None

    def get_plan_limits(self) -> Sequence[PlanLimit]:
        """Return no plan limits, since MLflow servers are self-hosted.

        Returns:
            Nothing.
        """
        return ()
