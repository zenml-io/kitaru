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
"""Credential-first MLflow preflights."""

import copy
import json
import os
import re
from collections import Counter
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import pytest
import requests
from mlflow.entities import Trace, TraceData, TraceInfo
from mlflow.entities.trace_metrics import MetricDataPoint
from mlflow.exceptions import MlflowException, RestException
from mlflow.protos.databricks_pb2 import RESOURCE_DOES_NOT_EXIST
from mlflow.store.entities.paged_list import PagedList

import kitaru_mlflow_importer.api as api_module
from kitaru.api_models.v1.import_preflight import (
    CredentialStatus,
    ImportPreflightBudget,
)
from kitaru.api_models.v1.imports import ImportQuery
from kitaru_mlflow_importer.importer import importer
from kitaru_mlflow_importer.preflight import MlflowPreflightAdapter

FIXTURE = (
    Path(__file__).parents[2]
    / "importers"
    / "fixtures"
    / "mlflow"
    / "3.16.1"
    / "traces.json"
)
SINCE = datetime(2026, 9, 1, tzinfo=UTC)
UNTIL = SINCE + timedelta(days=60)
WINDOW = ImportQuery.model_validate(
    {"since": SINCE.isoformat(), "until": UNTIL.isoformat()}
)
_RANGE = re.compile(r"trace\.timestamp_ms >= (\d+) AND trace\.timestamp_ms < (\d+)")


@dataclass
class FakeTracingClient:
    """In-memory stand-in for the MLflow tracing client reads."""

    traces: dict[str, Trace]
    searches: list[dict[str, Any]] = field(default_factory=list)
    gets: list[str] = field(default_factory=list)
    retries: list[str | None] = field(default_factory=list)
    error: Exception | None = None
    count_error: Exception | None = None
    counts: list[dict[str, Any]] = field(default_factory=list)

    @property
    def store(self) -> "FakeTracingClient":
        """Return the tracking store, which this fake stands in for too."""
        return self

    def query_trace_metrics(self, **kwargs: Any) -> PagedList[MetricDataPoint]:
        """Count the traces in the inclusive range per time bucket."""
        self.counts.append(kwargs)
        if self.count_error is not None:
            raise self.count_error
        width = kwargs["time_interval_seconds"] * 1000
        buckets = Counter(
            t.info.request_time // width * width
            for t in self.traces.values()
            if kwargs["start_time_ms"] <= t.info.request_time <= kwargs["end_time_ms"]
        )
        return PagedList(
            [
                MetricDataPoint(
                    metric_name=kwargs["metric_name"],
                    dimensions={
                        "time_bucket": datetime.fromtimestamp(
                            start / 1000, UTC
                        ).isoformat()
                    },
                    values={"COUNT": float(count)},
                )
                for start, count in sorted(buckets.items())
            ],
            None,
        )

    def search_traces(self, **kwargs: Any) -> PagedList[Trace]:
        """Return one newest-first page of the traces in the filtered range."""
        self.searches.append(kwargs)
        self.retries.append(os.environ.get("MLFLOW_HTTP_REQUEST_MAX_RETRIES"))
        if self.error is not None:
            raise self.error
        match = _RANGE.search(kwargs["filter_string"])
        assert match is not None
        low, high = (int(value) for value in match.groups())
        matching = sorted(
            (t for t in self.traces.values() if low <= t.info.request_time < high),
            key=lambda t: t.info.request_time,
            reverse=True,
        )
        page = matching[: kwargs["max_results"]]
        token = "next" if len(matching) > len(page) else None
        return PagedList(
            [Trace(info=t.info, data=TraceData(spans=[])) for t in page], token
        )

    def get_trace_info(self, trace_id: str) -> TraceInfo:
        """Return one stored trace info, raising as the tracking client does."""
        if trace_id not in self.traces:
            raise MlflowException("missing", error_code=RESOURCE_DOES_NOT_EXIST)
        return self.traces[trace_id].info

    def get_trace(self, trace_id: str) -> Trace:
        """Return one stored trace."""
        self.gets.append(trace_id)
        return self.traces[trace_id]


def _load_documents() -> list[dict[str, Any]]:
    return json.loads(FIXTURE.read_text())["traces"]


def _clone(document: dict[str, Any], index: int, session: str) -> dict[str, Any]:
    """Copy a recorded trace under a new id, start time, and session."""
    clone = copy.deepcopy(document)
    clone["info"]["trace_id"] = f"tr-{index:032x}"
    started = SINCE + timedelta(days=1, minutes=index)
    clone["info"]["request_time"] = started.isoformat().replace("+00:00", "Z")
    clone["info"]["trace_metadata"]["mlflow.trace.session"] = session
    return clone


def _install(
    monkeypatch: pytest.MonkeyPatch, documents: list[dict[str, Any]]
) -> FakeTracingClient:
    fake = FakeTracingClient(
        {doc["info"]["trace_id"]: Trace.from_dict(doc) for doc in documents}
    )
    monkeypatch.setattr(api_module, "TracingClient", lambda: fake)
    monkeypatch.setenv("MLFLOW_TRACKING_URI", "http://mlflow.invalid")
    monkeypatch.setenv("MLFLOW_EXPERIMENT_ID", "1")
    monkeypatch.delenv("MLFLOW_HTTP_REQUEST_MAX_RETRIES", raising=False)
    return fake


def _rest_error(code: str) -> RestException:
    return RestException({"error_code": code, "message": "sensitive body"})


async def test_window_page_lists_newest_traces_with_sessions(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    documents = [_clone(_load_documents()[0], i, f"s{i // 2}") for i in range(150)]
    fake = _install(monkeypatch, documents)
    adapter = MlflowPreflightAdapter(["1", "2"], "trace.status = 'OK'")

    page = await adapter.list_window(SINCE, UNTIL)

    [search] = fake.searches
    assert search["locations"] == ["1", "2"]
    assert search["order_by"] == ["timestamp_ms DESC"]
    assert search["include_spans"] is False
    assert search["max_results"] == adapter.page_size == 100
    assert search["filter_string"].endswith(" AND trace.status = 'OK'")
    assert len(page.records) == 100
    newest = page.records[0]
    assert newest.trace_id == f"tr-{149:032x}"
    assert newest.session_key == "s74"


async def test_trace_listing_reads_one_info_and_tolerates_missing_traces(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    fake = _install(monkeypatch, [_clone(_load_documents()[0], 1, "s")])
    adapter = MlflowPreflightAdapter([], None)

    found = await adapter.list_trace(f"tr-{1:032x}")
    missing = await adapter.list_trace("tr-missing")

    assert [record.session_key for record in found.records] == ["s"]
    assert missing.records == []
    assert fake.gets == []
    assert adapter.get_plan_limits() == ()


async def test_count_window_counts_traces_per_bucket(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    documents = [_clone(_load_documents()[0], i, f"s{i}") for i in range(150)]
    fake = _install(monkeypatch, documents)
    since = SINCE + timedelta(days=1, minutes=10)
    until = SINCE + timedelta(days=1, minutes=140)
    adapter = MlflowPreflightAdapter(["1"], None)

    counts = await adapter.count_window(since, until)

    # The trace starting exactly at the end is outside the window.
    assert counts is not None
    assert (counts.records, counts.traces) == (130, 130)
    assert counts.segments == [
        (since, SINCE + timedelta(days=1, hours=1), 50.0),
        (SINCE + timedelta(days=1, hours=1), SINCE + timedelta(days=1, hours=2), 60.0),
        (SINCE + timedelta(days=1, hours=2), until, 20.0),
    ]
    assert [call["experiment_ids"] for call in fake.counts] == [["1"]]


async def test_count_window_skips_what_it_cannot_count(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    fake = _install(monkeypatch, [])
    filtered = MlflowPreflightAdapter(["1"], "trace.status = 'OK'")
    assert await filtered.count_window(SINCE, UNTIL) is None
    assert fake.counts == []

    adapter = MlflowPreflightAdapter(["1"], None)
    fake.count_error = _rest_error("INVALID_PARAMETER_VALUE")
    assert await adapter.count_window(SINCE, UNTIL) is None
    fake.count_error = _rest_error("PERMISSION_DENIED")
    with pytest.raises(MlflowException):
        await adapter.count_window(SINCE, UNTIL)


def _wrap_network_error() -> MlflowException:
    # MLflow wraps request failures without chaining them explicitly.
    wrapped = MlflowException("API request failed with exception refused")
    wrapped.__context__ = requests.ConnectionError("refused")
    return wrapped


@pytest.mark.parametrize(
    ("error", "status"),
    [
        (_rest_error("UNAUTHENTICATED"), CredentialStatus.INVALID_CREDENTIALS),
        (_rest_error("PERMISSION_DENIED"), CredentialStatus.FORBIDDEN),
        (_rest_error("REQUEST_LIMIT_EXCEEDED"), CredentialStatus.RATE_LIMITED),
        (_rest_error("INTERNAL_ERROR"), CredentialStatus.ERROR),
        (_wrap_network_error(), CredentialStatus.UNREACHABLE),
        (requests.Timeout(), CredentialStatus.UNREACHABLE),
    ],
)
def test_classifies_mlflow_errors(error: Exception, status: CredentialStatus) -> None:
    classified = MlflowPreflightAdapter([], None).classify_error(error)
    assert classified is not None
    assert classified.status == status


def test_leaves_unrelated_errors_unclassified() -> None:
    assert MlflowPreflightAdapter([], None).classify_error(ValueError()) is None


@pytest.mark.parametrize(
    ("code", "status"),
    [
        ("UNAUTHENTICATED", "invalid_credentials"),
        ("PERMISSION_DENIED", "forbidden"),
        ("REQUEST_LIMIT_EXCEEDED", "rate_limited"),
    ],
)
async def test_access_failure_stops_after_first_call(
    monkeypatch: pytest.MonkeyPatch, code: str, status: str
) -> None:
    fake = _install(monkeypatch, [])
    fake.error = _rest_error(code)

    result = await importer.estimate(WINDOW, ImportPreflightBudget())

    assert result.access_check.status == status
    assert result.windows == []
    assert len(fake.searches) == 1
    assert "sensitive" not in result.model_dump_json()


async def test_estimate_counts_without_retries_and_reads_one_trace(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    fake = _install(monkeypatch, _load_documents())

    result = await importer.estimate(WINDOW, ImportPreflightBudget())

    assert result.supported
    assert result.access_check.status == "ok"
    assert result.count_status == "counted"
    (window,) = result.windows
    assert window.traces == len(fake.traces)
    assert window.sessions
    assert window.duration_seconds
    assert result.suggestion is None
    assert len(fake.searches) == 1
    assert len(fake.gets) == 1
    assert set(fake.retries) == {"0"}
    assert "MLFLOW_HTTP_REQUEST_MAX_RETRIES" not in os.environ
