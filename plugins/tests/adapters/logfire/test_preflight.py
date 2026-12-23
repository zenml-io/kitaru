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
"""Bounded, credential-first Logfire samples."""

import json
import re
from datetime import UTC, datetime
from functools import partial
from typing import Any

import httpx
import pytest
from logfire.query_client import AsyncLogfireQueryClient

import kitaru_logfire_importer.api as api_module
import kitaru_logfire_importer.preflight as preflight_module
from kitaru.api_models.v1.import_preflight import ImportPreflightBudget
from kitaru.api_models.v1.imports import ImportQuery
from kitaru_logfire_importer.importer import importer
from kitaru_logfire_importer.preflight import LogfirePreflightAdapter

from .fixtures import build_complete_rows, ndjson

WINDOW = ImportQuery.model_validate(
    {"since": "2026-07-24T00:00:00Z", "until": "2026-07-24T12:00:00Z"}
)
SINCE = datetime(2026, 7, 24, tzinfo=UTC)
UNTIL = datetime(2026, 7, 24, 12, tzinfo=UTC)
_RANGE = re.compile(r"start_timestamp >= '([^']+)' AND start_timestamp < '([^']+)'")
_TRACE = re.compile(r"trace_id = '([^']+)'")


def _trace_id(index: int) -> str:
    return f"{index:032x}"


class FakeQueryAPI:
    """Query API fake that answers preflight SQL from scripted root rows."""

    def __init__(self) -> None:
        self.roots: list[dict[str, Any]] = []
        self.count_rows: list[dict[str, Any]] | None = None
        self.status: int | None = None
        self.raise_transport = False
        self.bodies: list[dict[str, Any]] = []
        self.timeouts: list[dict[str, float]] = []

    def add_root(self, index: int, start: str, session: str | None = None) -> str:
        trace_id = _trace_id(index)
        self.roots.append(
            {
                "trace_id": trace_id,
                "span_id": "root",
                "start_timestamp": start,
                "attributes": {"session.id": session} if session else {},
            }
        )
        return trace_id

    def respond(self, request: httpx.Request) -> httpx.Response:
        body = json.loads(request.content)
        self.bodies.append(body)
        self.timeouts.append(request.extensions["timeout"])
        if self.raise_transport:
            raise httpx.ConnectError("down", request=request)
        if self.status is not None:
            return httpx.Response(
                self.status, headers={"Retry-After": "8"}, text="sensitive"
            )
        sql = body["sql"]
        if "GROUP BY bucket" in sql:
            if self.count_rows is None:
                return httpx.Response(400, text="sensitive")
            return httpx.Response(200, content=ndjson(self.count_rows))
        if "trace_id IN" in sql:
            ids = re.findall(r"'([0-9a-f]{32})'", sql)
            rows = [row for trace_id in ids for row in build_complete_rows(trace_id)]
            return httpx.Response(200, content=ndjson(rows))
        assert "ORDER BY start_timestamp DESC" in sql
        if match := _RANGE.search(sql):
            # Rows and bounds share one UTC ISO format, so strings compare in
            # time order.
            since, until = match.groups()
            rows = [
                row for row in self.roots if since <= row["start_timestamp"] < until
            ]
        else:
            [trace_id] = _TRACE.findall(sql)
            rows = [row for row in self.roots if row["trace_id"] == trace_id]
        rows.sort(key=lambda row: row["start_timestamp"], reverse=True)
        return httpx.Response(200, content=ndjson(rows[: body["limit"]]))


@pytest.fixture
def fake_api(monkeypatch: pytest.MonkeyPatch) -> FakeQueryAPI:
    fake = FakeQueryAPI()
    monkeypatch.setenv("LOGFIRE_READ_TOKEN", "pylf_v1_us_test")
    monkeypatch.setattr(
        api_module,
        "AsyncLogfireQueryClient",
        partial(AsyncLogfireQueryClient, transport=httpx.MockTransport(fake.respond)),
    )
    return fake


def _shrink_pages(monkeypatch: pytest.MonkeyPatch, size: int) -> None:
    monkeypatch.setattr(preflight_module, "_PAGE_SIZE", size)
    monkeypatch.setattr(LogfirePreflightAdapter, "page_size", size)


@pytest.mark.parametrize(
    ("code", "status"),
    [
        (401, "invalid_credentials"),
        (403, "forbidden"),
        (429, "rate_limited"),
        (500, "error"),
    ],
)
async def test_access_failure_reports_status_without_body(
    fake_api: FakeQueryAPI, code: int, status: str
) -> None:
    fake_api.status = code
    result = await importer.estimate(WINDOW, ImportPreflightBudget())
    assert result.access_check.status == status
    assert result.windows == []
    assert "sensitive" not in result.model_dump_json()
    assert (result.rate_limited_until is not None) == (code == 429)


async def test_unreachable_api_is_reported(fake_api: FakeQueryAPI) -> None:
    fake_api.raise_transport = True
    result = await importer.estimate(WINDOW, ImportPreflightBudget())
    assert result.access_check.status == "unreachable"


async def test_query_stream_error_is_an_error(
    fake_api: FakeQueryAPI, monkeypatch: pytest.MonkeyPatch
) -> None:
    async def fail(*args: object) -> list[dict[str, Any]]:
        raise api_module.LogfireQueryError("Logfire query failed: boom")

    monkeypatch.setattr(api_module, "query_rows", fail)
    result = await importer.estimate(WINDOW, ImportPreflightBudget())
    assert result.access_check.status == "error"


async def test_one_listing_and_counts_estimate_sessions(
    fake_api: FakeQueryAPI, listing_seconds: float
) -> None:
    fake_api.add_root(1, "2026-07-24T09:00:00+00:00", session="s1")
    fake_api.add_root(2, "2026-07-24T10:00:00+00:00", session="s1")
    fake_api.add_root(3, "2026-07-24T11:00:00+00:00")
    fake_api.count_rows = [{"bucket": 0, "records": 30, "traces": 30}]

    result = await importer.estimate(WINDOW, ImportPreflightBudget())

    assert result.access_check.status == "ok"
    assert result.count_status == "counted"
    (window,) = result.windows
    # Three listed traces fall into two sessions.
    assert (window.traces, window.sessions) == (30, 20)
    # 1 listing page and 2 batched trace reads four at a time.
    assert window.duration_seconds == pytest.approx(
        listing_seconds + 2 * listing_seconds / 4 + 20 / 100
    )
    listing = fake_api.bodies[0]
    assert listing["limit"] == preflight_module._PAGE_SIZE
    assert listing["min_timestamp"] == SINCE.isoformat()
    assert all(timeout["read"] == 10.0 for timeout in fake_api.timeouts)
    # One batch of the listed traces is read to time the import's reads.
    [sample] = [body for body in fake_api.bodies if "trace_id IN" in body["sql"]]
    assert all(_trace_id(index) in sample["sql"] for index in (1, 2, 3))
    assert sample["min_timestamp"] == SINCE.isoformat()


async def test_list_window_pages_newest_first(
    fake_api: FakeQueryAPI, monkeypatch: pytest.MonkeyPatch
) -> None:
    _shrink_pages(monkeypatch, 2)
    for index, hour in enumerate((8, 9, 10), start=1):
        fake_api.add_root(index, f"2026-07-24T{hour:02}:00:00+00:00", session="s")
    async with api_module.open_http_client("pylf_v1_us_test") as client:
        adapter = LogfirePreflightAdapter(client, SINCE)
        page = await adapter.list_window(SINCE, UNTIL)
        last = await adapter.list_window(SINCE, datetime(2026, 7, 24, 9, tzinfo=UTC))

    assert [record.trace_id for record in page.records] == [_trace_id(3), _trace_id(2)]
    assert page.records[0].session_key == "s"
    assert [record.trace_id for record in last.records] == [_trace_id(1)]


async def test_count_window_maps_buckets_to_segments(fake_api: FakeQueryAPI) -> None:
    fake_api.count_rows = [
        {"bucket": 0, "records": 4, "traces": 3},
        {"bucket": 23.0, "records": 2, "traces": 2},
    ]
    async with api_module.open_http_client("pylf_v1_us_test") as client:
        counts = await LogfirePreflightAdapter(client, SINCE).count_window(SINCE, UNTIL)

    assert counts is not None
    assert (counts.records, counts.traces) == (6, 5)
    assert counts.segments == [
        (SINCE, datetime(2026, 7, 24, 0, 30, tzinfo=UTC), 4.0),
        (datetime(2026, 7, 24, 11, 30, tzinfo=UTC), UNTIL, 2.0),
    ]
    assert "count(DISTINCT trace_id)" in fake_api.bodies[0]["sql"]


async def test_exact_trace_ids_check_access_only(
    fake_api: FakeQueryAPI,
) -> None:
    first = fake_api.add_root(1, "2026-07-24T09:00:00+00:00", session="s")
    second = fake_api.add_root(2, "2026-07-24T10:00:00+00:00", session="s")
    query = ImportQuery.model_validate({"trace_ids": [first, second]})

    result = await importer.estimate(query, ImportPreflightBudget())

    assert result.access_check.status == "ok"
    assert result.windows == []
    assert len(fake_api.bodies) == 1
