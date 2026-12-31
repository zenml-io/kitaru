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
"""Credential-first, fail-fast LangSmith import preflights."""

import uuid
from collections.abc import AsyncIterator, Generator
from datetime import UTC, datetime, timedelta
from types import SimpleNamespace
from typing import Any

import httpx
import pytest
import requests
from langsmith import APIConnectionError, APIStatusError, Client, RateLimitError
from langsmith.types.run import Run
from langsmith.utils import (
    LangSmithAuthError,
    LangSmithConnectionError,
    LangSmithError,
    LangSmithRateLimitError,
)

import kitaru_langsmith_importer.preflight as preflight_module
from kitaru.api_models.v1.import_preflight import (
    CredentialStatus,
    ImportPreflightBudget,
)
from kitaru.api_models.v1.imports import ImportQuery
from kitaru.task.preflight import EstimatingImporter
from kitaru_langsmith_importer.api import LangSmithImportQuery
from kitaru_langsmith_importer.importer import importer
from kitaru_langsmith_importer.preflight import LangSmithPreflightAdapter

from .fixtures import PROJECT_ID, build_child_run, build_root_run

WINDOW = ImportQuery.model_validate(
    {"since": "2026-07-24T00:00:00Z", "until": "2026-07-24T12:00:00Z"}
)
_REQUEST = httpx.Request("POST", "https://api.smith.langchain.com/api/v2/runs/query")


def _at(hour: int, minute: int = 0) -> datetime:
    """Return the fixture day's datetime at a UTC clock time."""
    return datetime(2026, 7, 24, hour, minute, tzinfo=UTC)


def _seed_traces(starts: list[datetime], threads: list[str | None]) -> list[Run]:
    """Build one root and one child run per trace."""
    runs: list[Run] = []
    for start, thread in zip(starts, threads, strict=True):
        trace_id = str(uuid.uuid4())
        runs.append(build_root_run(trace_id, start_time=start, thread_id=thread))
        runs.append(build_child_run(trace_id, start_time=start + timedelta(seconds=1)))
    return runs


class _FakeQuery:
    """Runs query result that is awaitable as one page and iterable in full."""

    def __init__(self, fake: "_FakeClient", kwargs: dict[str, Any]) -> None:
        self._fake = fake
        self._kwargs = kwargs

    def _match(self) -> list[Run]:
        kwargs = self._kwargs
        trace_id = kwargs.get("trace_id")
        if trace_id is not None:
            return [run for run in self._fake.runs_pool if run.trace_id == trace_id]
        since, until = kwargs["min_start_time"], kwargs["max_start_time"]
        assert kwargs["filter"] == f'lt(start_time, "{until.isoformat()}")'
        return [
            run
            for run in self._fake.runs_pool
            if run.start_time is not None and since <= run.start_time < until
        ]

    def __await__(self) -> Generator[Any, None, SimpleNamespace]:
        return self._page().__await__()

    async def _page(self) -> SimpleNamespace:
        self._fake.query_calls.append(self._kwargs)
        if self._fake.query_error is not None:
            raise self._fake.query_error
        if self._kwargs["page_size"] == 1:
            return SimpleNamespace(items=[], next_cursor=None)
        assert self._kwargs["page_size"] == 100
        offset = int(self._kwargs.get("cursor") or 0)
        matched = self._match()
        end = offset + self._fake.page_size
        return SimpleNamespace(
            items=matched[offset:end],
            next_cursor=str(end) if end < len(matched) else None,
        )

    async def __aiter__(self) -> AsyncIterator[Run]:
        self._fake.read_calls.append(self._kwargs)
        for run in self._match():
            yield run


class _FakeClient:
    """LangSmith client fake for the calls a preflight makes."""

    def __init__(self) -> None:
        self.runs_pool: list[Run] = []
        self.page_size = 100
        self.query_calls: list[dict[str, Any]] = []
        self.read_calls: list[dict[str, Any]] = []
        self.stats_calls: list[dict[str, Any]] = []
        self.project_calls = 0
        self.query_error: Exception | None = None
        self.project_error: Exception | None = None
        self.stats: dict[str, Any] | Exception | None = None
        self.root_stats: dict[str, Any] | None = None
        self.runs = SimpleNamespace(query=lambda **kwargs: _FakeQuery(self, kwargs))

    async def aread_project(self, **kwargs: Any) -> SimpleNamespace:
        self.project_calls += 1
        if self.project_error is not None:
            raise self.project_error
        return SimpleNamespace(id=uuid.UUID(PROJECT_ID))

    def get_run_stats(self, **kwargs: Any) -> dict[str, Any]:
        self.stats_calls.append(kwargs)
        if isinstance(self.stats, Exception):
            raise self.stats
        if self.stats is None:
            raise LangSmithError("Failed to POST /runs/stats in LangSmith API.")
        if kwargs.get("is_root") and self.root_stats is not None:
            return self.root_stats
        return self.stats


@pytest.fixture
def fake_client(monkeypatch: pytest.MonkeyPatch) -> _FakeClient:
    """Route preflights to a fake LangSmith client."""
    fake = _FakeClient()
    monkeypatch.setattr(preflight_module.api, "RateLimitAwareClient", lambda **_: fake)
    return fake


def _adapter(
    fake: _FakeClient, query: ImportQuery = WINDOW
) -> LangSmithPreflightAdapter:
    """Build an adapter over the fake client."""
    parsed = LangSmithImportQuery.model_validate(query.model_dump())
    return LangSmithPreflightAdapter(fake, parsed)  # ty: ignore[invalid-argument-type]


def test_window_imports_read_traces_in_range_batches() -> None:
    assert _adapter(_FakeClient()).traces_per_read == 25
    by_id = _adapter(_FakeClient(), ImportQuery(trace_ids=["a"]))
    assert by_id.traces_per_read == 1


def _status_error(code: int, headers: dict[str, str] | None = None) -> APIStatusError:
    """Build a v2 API error carrying a sensitive body."""
    response = httpx.Response(code, headers=headers, request=_REQUEST)
    error_type = RateLimitError if code == 429 else APIStatusError
    return error_type("failed", response=response, body={"detail": "sensitive"})


def _legacy_forbidden() -> LangSmithError:
    """Build the error the legacy client raises for a 403 response."""
    response = requests.Response()
    response.status_code = 403
    try:
        try:
            raise requests.HTTPError("403 Forbidden", response=response)
        except requests.HTTPError as exc:
            raise LangSmithError("Failed to GET /sessions in LangSmith API.") from exc
    except LangSmithError as error:
        return error


def test_importer_supports_preflight() -> None:
    assert isinstance(importer, EstimatingImporter)


@pytest.mark.parametrize(
    ("error", "status", "retry_after"),
    [
        (_status_error(401), CredentialStatus.INVALID_CREDENTIALS, None),
        (_status_error(403), CredentialStatus.FORBIDDEN, None),
        (
            _status_error(429, {"Retry-After": "8"}),
            CredentialStatus.RATE_LIMITED,
            8.0,
        ),
        (_status_error(500), CredentialStatus.ERROR, None),
        (
            APIConnectionError(request=_REQUEST),
            CredentialStatus.UNREACHABLE,
            None,
        ),
        (httpx.ConnectTimeout("slow"), CredentialStatus.UNREACHABLE, None),
        (
            LangSmithAuthError("bad key"),
            CredentialStatus.INVALID_CREDENTIALS,
            None,
        ),
        (_legacy_forbidden(), CredentialStatus.FORBIDDEN, None),
        (
            LangSmithRateLimitError("limited"),
            CredentialStatus.RATE_LIMITED,
            10.0,
        ),
        (LangSmithConnectionError("down"), CredentialStatus.UNREACHABLE, None),
        (LangSmithError("other"), CredentialStatus.ERROR, None),
    ],
)
def test_classify_error(
    error: Exception,
    status: CredentialStatus,
    retry_after: float | None,
) -> None:
    result = _adapter(_FakeClient()).classify_error(error)
    assert result is not None
    assert result.status == status
    assert result.retry_after == retry_after


def test_classify_error_ignores_unrelated_errors() -> None:
    assert _adapter(_FakeClient()).classify_error(ValueError("bug")) is None


@pytest.mark.parametrize(
    ("error", "status"),
    [
        (LangSmithAuthError("bad key"), "invalid_credentials"),
        (_legacy_forbidden(), "forbidden"),
        (LangSmithRateLimitError("limited"), "rate_limited"),
    ],
)
async def test_project_lookup_failure_stops_after_first_call(
    fake_client: _FakeClient, error: Exception, status: str
) -> None:
    fake_client.project_error = error
    result = await importer.estimate(WINDOW, ImportPreflightBudget())
    assert result.access_check.status == status
    assert result.windows == []
    assert fake_client.project_calls == 1
    assert fake_client.query_calls == []


async def test_listing_failure_keeps_the_body_out(fake_client: _FakeClient) -> None:
    fake_client.query_error = _status_error(429, {"Retry-After": "8"})
    result = await importer.estimate(WINDOW, ImportPreflightBudget())
    assert result.access_check.status == "rate_limited"
    assert result.rate_limited_until is not None
    assert len(fake_client.query_calls) == 1
    assert "sensitive" not in result.model_dump_json()


async def test_window_pages_map_runs_and_root_sessions(
    fake_client: _FakeClient,
) -> None:
    fake_client.runs_pool = _seed_traces(
        [_at(9), _at(10), _at(11)], ["thread-1", "thread-1", None]
    )
    adapter = _adapter(fake_client)
    page = await adapter.list_window(_at(0), _at(12))
    assert len(page.records) == 6
    roots = [record for record in page.records if record.session_key is not None]
    assert {record.session_key for record in roots} == {"thread-1"}
    call = fake_client.query_calls[0]
    assert call["project_ids"] == [PROJECT_ID]
    assert {"ID", "TRACE_ID", "START_TIME", "IS_ROOT"} <= set(call["selects"])


async def test_list_trace_reads_the_first_page(fake_client: _FakeClient) -> None:
    runs = _seed_traces([_at(9)], [None])
    fake_client.runs_pool = runs
    trace_id = str(runs[0].trace_id)
    page = await _adapter(fake_client).list_trace(trace_id)
    assert [record.trace_id for record in page.records] == [trace_id] * len(runs)
    assert fake_client.query_calls[0]["min_start_time"] == WINDOW.since


async def test_count_window_counts_runs_and_roots(fake_client: _FakeClient) -> None:
    fake_client.stats = {"run_count": 40}
    counts = await _adapter(fake_client).count_window(_at(0), _at(12))
    assert counts is not None
    assert (counts.records, counts.traces) == (40, 40)
    assert sorted(call.get("is_root", False) for call in fake_client.stats_calls) == [
        False,
        True,
    ]
    for call in fake_client.stats_calls:
        assert call["project_ids"] == [PROJECT_ID]
        assert call["start_time"] == _at(0).isoformat()
        assert call["filter"] == f'lt(start_time, "{_at(12).isoformat()}")'


async def test_count_window_rejects_an_unexpected_shape(
    fake_client: _FakeClient,
) -> None:
    fake_client.stats = {"runs": 3}
    assert await _adapter(fake_client).count_window(_at(0), _at(12)) is None


async def test_estimate_counts_traces_and_projects_sessions(
    fake_client: _FakeClient,
) -> None:
    fake_client.runs_pool = _seed_traces(
        [_at(hour) for hour in range(1, 11)], [f"thread-{n // 2}" for n in range(10)]
    )
    fake_client.page_size = 4
    fake_client.stats = {"run_count": 20}
    fake_client.root_stats = {"run_count": 10}
    result = await importer.estimate(WINDOW, ImportPreflightBudget())
    assert result.access_check.status == "ok"
    assert result.count_status == "counted"
    (window,) = result.windows
    # The newest page holds two traces of one thread.
    assert (window.traces, window.sessions) == (10, 5)
    # 1 listing page and 1 batched trace read, at 150 requests per minute.
    assert window.duration_seconds == pytest.approx(2 * 60 / 150 + 5 / 100)
    assert fake_client.read_calls == []
    # One warm-up request and the timed listing.
    assert [call["page_size"] for call in fake_client.query_calls] == [1, 100]
    assert fake_client.project_calls == 1


async def test_estimate_pages_through_roots_and_batched_runs(
    fake_client: _FakeClient,
) -> None:
    fake_client.runs_pool = _seed_traces([_at(1)], [None])
    fake_client.stats = {"run_count": 5000}
    fake_client.root_stats = {"run_count": 1000}
    result = await importer.estimate(WINDOW, ImportPreflightBudget())
    (window,) = result.windows
    # 10 pages of root runs, and 40 range reads of 125 runs, 2 pages each.
    assert window.duration_seconds == pytest.approx((10 + 80) * 60 / 150 + 1000 / 100)


async def test_estimate_without_counts_reports_no_numbers(
    fake_client: _FakeClient,
) -> None:
    fake_client.runs_pool = _seed_traces(
        [_at(hour) for hour in range(1, 11)], [None] * 10
    )
    result = await importer.estimate(WINDOW, ImportPreflightBudget())
    assert result.count_status == "failed"
    (window,) = result.windows
    assert window.sessions is None


async def test_preflight_client_disables_retries(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("LANGSMITH_API_KEY", "lsv2_test")
    monkeypatch.setattr(
        Client, "info", property(lambda self: SimpleNamespace(version="0.16.0"))
    )
    clients: list[Client] = []
    real_client = preflight_module.api.RateLimitAwareClient

    def create_client(**kwargs: Any) -> _FakeClient:
        clients.append(real_client(**kwargs))
        return _FakeClient()

    monkeypatch.setattr(preflight_module.api, "RateLimitAwareClient", create_client)
    await preflight_module.estimate(WINDOW, ImportPreflightBudget())
    [client] = clients
    assert client.retry_config.total == 0
    assert client.timeout_ms == (5000, 5000)
    assert client.runs._client.max_retries == 0
