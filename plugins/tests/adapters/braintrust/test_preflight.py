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
"""Credential-first Braintrust preflights."""

import json
import re
from collections import Counter
from datetime import UTC, datetime, timedelta
from typing import Any

import httpx
import pytest

import kitaru_braintrust_importer.preflight as preflight_module
from kitaru.api_models.v1.import_preflight import ImportPreflightBudget
from kitaru.api_models.v1.imports import ImportQuery
from kitaru.task.import_progress import fail_on_rate_limits
from kitaru.task.preflight import EstimatingImporter
from kitaru_braintrust_importer.importer import importer
from kitaru_braintrust_importer.preflight import BraintrustPreflightAdapter

from .fixtures import build_complete_rows

START = datetime(2026, 7, 24, tzinfo=UTC)
WINDOW = {
    "project_id": "project-1",
    "since": "2026-07-24T00:00:00Z",
    "until": "2026-07-24T12:00:00Z",
}
_RANGE = re.compile(r"created >= '([^']+)' AND created <= '([^']+)'")
_LIMIT = re.compile(r"limit: (\d+)")
_ROOT_ID = re.compile(r"root_span_id = '([^']+)'")


class FakeBTQL:
    """BTQL endpoint fake answering preflight listings, counts, and reads."""

    def __init__(self, roots: list[tuple[str, datetime, str | None]]) -> None:
        self.roots = roots
        self.queries: list[str] = []
        self.count_rows: list[dict[str, Any]] | None = None
        self.error: httpx.Response | None = None

    def _in_range(self, query: str) -> list[tuple[str, datetime, str | None]]:
        match = _RANGE.search(query)
        assert match is not None
        since, until = (datetime.fromisoformat(value) for value in match.groups())
        return [root for root in self.roots if since <= root[1] <= until]

    def handle(self, request: httpx.Request) -> httpx.Response:
        assert request.headers["Authorization"] == "Bearer test-key"
        query = json.loads(request.content)["query"]
        self.queries.append(query)
        if self.error is not None:
            return self.error
        if query.startswith("dimensions:"):
            rows = self.count_rows
            if rows is None:
                buckets = Counter(
                    root[1].replace(second=0, microsecond=0)
                    if "minute(created)" in query
                    else root[1].replace(minute=0, second=0, microsecond=0)
                    for root in self._in_range(query)
                )
                rows = [
                    {"bucket": f"{start:%Y-%m-%dT%H:%M:%S.000Z}", "roots": count}
                    for start, count in buckets.items()
                ]
            return httpx.Response(200, json={"data": rows})
        if query.startswith("select: *"):
            ids = _ROOT_ID.findall(query)
            rows = [row for root_id in ids for row in build_complete_rows(root_id)]
            return httpx.Response(200, json={"data": rows})
        assert "sort: created desc" in query
        if "AND root_span_id" in query:
            (root_id,) = _ROOT_ID.findall(query)
            roots = [root for root in self.roots if root[0] == root_id]
        else:
            roots = self._in_range(query)
        roots = sorted(roots, key=lambda root: root[1], reverse=True)
        limit = int(_LIMIT.findall(query)[-1])
        rows = [
            {
                "root_span_id": root_id,
                "created": created.isoformat(),
                "metadata": {"session_id": session} if session else {},
            }
            for root_id, created, session in roots[:limit]
        ]
        return httpx.Response(200, json={"data": rows})


@pytest.fixture
def fake_btql(monkeypatch: pytest.MonkeyPatch) -> FakeBTQL:
    """Route preflight BTQL requests to an in-memory fake."""
    fake = FakeBTQL(
        [
            (f"root-{index}", START + timedelta(minutes=index), f"s-{index // 2}")
            for index in range(10)
        ]
    )
    monkeypatch.setenv("BRAINTRUST_API_KEY", "test-key")
    monkeypatch.delenv("BRAINTRUST_API_URL", raising=False)
    monkeypatch.setattr(
        preflight_module,
        "_new_client",
        lambda: httpx.AsyncClient(transport=httpx.MockTransport(fake.handle)),
    )
    return fake


def _new_adapter(fake: FakeBTQL) -> BraintrustPreflightAdapter:
    client = httpx.AsyncClient(transport=httpx.MockTransport(fake.handle))
    return BraintrustPreflightAdapter(client, "project-1")


def test_importer_supports_preflight() -> None:
    assert isinstance(importer, EstimatingImporter)


async def test_list_window_returns_newest_roots_with_sessions(fake_btql) -> None:
    adapter = _new_adapter(fake_btql)
    page = await adapter.list_window(START, START + timedelta(hours=1))
    assert [record.trace_id for record in page.records][:2] == ["root-9", "root-8"]
    assert page.records[0].session_key == "s-4"
    assert "from: project_logs('project-1') spans" in fake_btql.queries[0]
    assert "limit: 1000" in fake_btql.queries[0]


async def test_rows_without_id_are_skipped(fake_btql) -> None:
    fake_btql.roots.append(("", START, None))
    page = await _new_adapter(fake_btql).list_window(START, START + timedelta(hours=1))
    assert len(page.records) == 10


async def test_list_trace_returns_its_root(fake_btql) -> None:
    page = await _new_adapter(fake_btql).list_trace("root-3")
    assert [record.trace_id for record in page.records] == ["root-3"]


async def test_count_window_counts_roots(fake_btql) -> None:
    counts = await _new_adapter(fake_btql).count_window(
        START, START + timedelta(minutes=4)
    )
    assert counts is not None
    assert (counts.records, counts.traces) == (5, 5)


async def test_count_window_returns_time_buckets(fake_btql) -> None:
    fake_btql.roots.append(("late", START + timedelta(hours=5, minutes=30), None))
    adapter = _new_adapter(fake_btql)
    since = START + timedelta(minutes=2)
    counts = await adapter.count_window(since, START + timedelta(days=1))
    assert counts is not None
    hour = timedelta(hours=1)
    assert counts.segments == [
        (since, START + hour, 8.0),
        (START + 5 * hour, START + 6 * hour, 1.0),
    ]
    narrow = await adapter.count_window(START, START + hour)
    assert narrow is not None
    assert len(narrow.segments) == 10
    assert len(fake_btql.queries) == 2


async def test_count_window_places_roots_created_outside_it_first(fake_btql) -> None:
    fake_btql.count_rows = [{"bucket": "2026-07-26T00:00:00Z", "roots": 3}]
    counts = await _new_adapter(fake_btql).count_window(
        START, START + timedelta(days=1)
    )
    assert counts is not None
    assert counts.records == 3
    assert counts.segments == [(START, START + timedelta(hours=1), 3.0)]


async def test_count_window_without_roots_is_zero(fake_btql) -> None:
    fake_btql.count_rows = []
    counts = await _new_adapter(fake_btql).count_window(
        START, START + timedelta(days=1)
    )
    assert counts is not None
    assert (counts.records, counts.segments) == (0, [])


async def test_capped_estimate_says_since_when(fake_btql) -> None:
    result = await importer.estimate(
        ImportQuery.model_validate(WINDOW), ImportPreflightBudget(session_cap=2)
    )
    (window,) = result.windows
    assert window.imported_sessions == 2
    assert window.imported_since == START
    # One listing and one count.
    assert len(fake_btql.queries) == 2


async def test_count_window_without_expected_shape_is_none(fake_btql) -> None:
    fake_btql.count_rows = [{"other": 1}]
    assert await _new_adapter(fake_btql).count_window(START, START) is None


@pytest.mark.parametrize(
    ("code", "status"),
    [
        (401, "invalid_credentials"),
        (403, "forbidden"),
        (429, "rate_limited"),
        (500, "error"),
    ],
)
async def test_access_failure_stops_after_first_call(fake_btql, code, status) -> None:
    fake_btql.error = httpx.Response(
        code, headers={"Retry-After": "8"}, json={"detail": "sensitive"}
    )
    result = await importer.estimate(
        ImportQuery.model_validate(WINDOW), ImportPreflightBudget()
    )
    assert result.access_check.status == status
    assert result.windows == []
    assert "sensitive" not in result.model_dump_json()
    # A failed listing is not retried and leaves the count unsent.
    assert len(fake_btql.queries) == 1
    assert (result.rate_limited_until is not None) == (code == 429)


async def test_rate_limit_raises_instead_of_waiting(fake_btql) -> None:
    fake_btql.error = httpx.Response(429, headers={"Retry-After": "30"})
    adapter = _new_adapter(fake_btql)
    with fail_on_rate_limits(), pytest.raises(httpx.HTTPStatusError) as caught:
        await adapter.list_window(START, START + timedelta(hours=1))
    error = adapter.classify_error(caught.value)
    assert error is not None
    assert (error.status, error.retry_after) == ("rate_limited", 30)


def test_classify_error_maps_network_errors() -> None:
    adapter = BraintrustPreflightAdapter(httpx.AsyncClient(), "project-1")
    error = adapter.classify_error(httpx.ConnectError("down"))
    assert error is not None
    assert error.status == "unreachable"
    assert adapter.classify_error(ValueError("other")) is None


async def test_estimate_counts_sessions(fake_btql) -> None:
    result = await importer.estimate(
        ImportQuery.model_validate(WINDOW), ImportPreflightBudget()
    )
    assert result.access_check.status == "ok"
    assert result.count_status == "counted"
    (window,) = result.windows
    assert (window.traces, window.sessions) == (10, 5)
    # 1 listing page and 1 batched trace read of two requests.
    assert window.duration_seconds == pytest.approx(3 * 60 / 20 + 5 / 100)
    assert not any(query.startswith("select: *") for query in fake_btql.queries)


async def test_estimate_is_held_to_the_published_rate_limit(fake_btql) -> None:
    """Estimate minutes, not seconds, for an import that waits out rate limits."""
    fake_btql.count_rows = [{"bucket": "2026-07-24T00:00:00Z", "roots": 1000}]
    result = await importer.estimate(
        ImportQuery.model_validate(WINDOW), ImportPreflightBudget()
    )
    (window,) = result.windows
    # One listing page and 40 batches of two requests, 20 requests a minute.
    assert window.duration_seconds is not None
    assert window.duration_seconds == pytest.approx(81 * 60 / 20, abs=10)
