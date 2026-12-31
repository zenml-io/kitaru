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
"""Phoenix reads for the import preflight engine."""

import json
from datetime import UTC, datetime, timedelta
from typing import Any

import httpx
import pytest

import kitaru_phoenix_importer.preflight as preflight_module
from kitaru.api_models.v1.import_preflight import ImportPreflightBudget
from kitaru.task.preflight import EstimatingImporter
from kitaru_phoenix_importer.api import PhoenixImportQuery
from kitaru_phoenix_importer.importer import importer
from kitaru_phoenix_importer.preflight import PhoenixPreflightAdapter

from .fixtures import PROJECT, build_span

SINCE = datetime(2026, 8, 27, tzinfo=UTC)
UNTIL = SINCE + timedelta(hours=12)
WINDOW = PhoenixImportQuery.model_validate(
    {"project": PROJECT, "since": SINCE.isoformat(), "until": UNTIL.isoformat()}
)


def _parse_time(value: str) -> datetime:
    """Parse a timestamp the tests write with a zone."""
    return datetime.fromisoformat(value)


class FakePhoenixServer:
    """Phoenix REST and GraphQL endpoints over scripted spans."""

    def __init__(self) -> None:
        """Start with no spans and working GraphQL counts."""
        self.spans: list[dict[str, Any]] = []
        self.requests: list[httpx.Request] = []
        self.error: httpx.Response | Exception | None = None
        self.graphql: dict[str, Any] | None = None
        self.graphql_status = 200

    def add_trace(self, trace_id: str, start: datetime, children: int = 1) -> None:
        """Add a trace with a root span and children starting at start."""
        self.spans.append(
            build_span("root", trace_id, start_time=start.isoformat(), name=trace_id)
        )
        for index in range(children):
            self.spans.append(
                build_span(
                    f"child-{index}",
                    trace_id,
                    parent_id="root",
                    start_time=(start + timedelta(seconds=index + 1)).isoformat(),
                )
            )

    def _list_spans(self, request: httpx.Request) -> httpx.Response:
        """Answer a span listing newest inserted first, like Phoenix."""
        params = request.url.params
        rows = list(reversed(self.spans))
        if "start_time" in params:
            since = _parse_time(params["start_time"])
            until = _parse_time(params["end_time"])
            rows = [
                span
                for span in rows
                if since <= _parse_time(span["start_time"]) < until
            ]
        if trace_ids := params.get_list("trace_id"):
            rows = [span for span in rows if span["context"]["trace_id"] in trace_ids]
        offset = int(params.get("cursor") or 0)
        limit = int(params["limit"])
        page = rows[offset : offset + limit]
        more = offset + limit < len(rows)
        return httpx.Response(
            200,
            json={"data": page, "next_cursor": str(offset + limit) if more else None},
        )

    def _count(self, request: httpx.Request) -> httpx.Response:
        """Answer the count query from the spans."""
        if self.graphql is not None or self.graphql_status != 200:
            return httpx.Response(self.graphql_status, json=self.graphql or {})
        variables = json.loads(request.content)["variables"]

        def count(time_range: dict[str, str], *, roots: bool = False) -> int:
            start = _parse_time(time_range["start"])
            end = _parse_time(time_range["end"])
            return sum(
                start <= _parse_time(span["start_time"]) < end
                and (not roots or span["parent_id"] is None)
                for span in self.spans
            )

        project: dict[str, Any] = {
            "records": count(variables["window"]),
            "traces": count(variables["window"], roots=True),
        }
        for key, value in variables.items():
            if key.startswith("b"):
                project[key] = count(value)
        return httpx.Response(200, json={"data": {"project": project}})

    def handle(self, request: httpx.Request) -> httpx.Response:
        """Route one request.

        Args:
            request: Request the adapter sent.

        Returns:
            Scripted response.

        Raises:
            Exception: The scripted error.
        """
        self.requests.append(request)
        if request.url.path == "/arize_phoenix_version":
            return httpx.Response(200, text="23.0.0")
        if isinstance(self.error, Exception):
            raise self.error
        if self.error is not None:
            return self.error
        if request.url.path == "/graphql":
            return self._count(request)
        return self._list_spans(request)

    def paths(self) -> list[str]:
        """Return the paths of the requests, without version checks."""
        return [
            request.url.path
            for request in self.requests
            if request.url.path != "/arize_phoenix_version"
        ]


@pytest.fixture
def server(monkeypatch: pytest.MonkeyPatch) -> FakePhoenixServer:
    """Route preflight HTTP calls to a fake Phoenix server."""
    fake = FakePhoenixServer()
    monkeypatch.setattr(
        preflight_module,
        "create_http_client",
        lambda: httpx.AsyncClient(
            base_url="http://phoenix.test",
            transport=httpx.MockTransport(fake.handle),
        ),
    )
    return fake


def _create_adapter() -> PhoenixPreflightAdapter:
    """Create an adapter over the fake server."""
    return PhoenixPreflightAdapter(PROJECT, preflight_module.create_http_client())


def test_importer_supports_preflight() -> None:
    assert isinstance(importer, EstimatingImporter)


async def test_list_window_maps_one_page(
    server: FakePhoenixServer,
) -> None:
    for index in range(60):
        server.add_trace(f"t{index:02}", SINCE + timedelta(minutes=index))
    # A span without a trace id is skipped rather than failing the page.
    server.spans.append({"context": {}, "start_time": SINCE.isoformat()})
    adapter = _create_adapter()

    page = await adapter.list_window(SINCE, UNTIL)

    assert len(page.records) == 99
    assert page.records[0].trace_id == "t59"
    assert page.records[0].session_key is None
    params = server.requests[0].url.params
    assert server.requests[0].url.path == f"/v1/projects/{PROJECT}/spans"
    assert params["limit"] == "100"
    assert _parse_time(params["start_time"]) == SINCE
    assert _parse_time(params["end_time"]) == UNTIL

    tail = await adapter.list_window(SINCE, SINCE + timedelta(minutes=10))
    assert len(tail.records) == 20


async def test_list_trace_keeps_only_that_trace(server: FakePhoenixServer) -> None:
    server.add_trace("big", SINCE, children=149)
    server.add_trace("other", SINCE)

    page = await _create_adapter().list_trace("big")

    assert len(page.records) == 100
    assert {record.trace_id for record in page.records} == {"big"}
    assert server.requests[0].url.params.get_list("trace_id") == ["big"]


async def test_count_window_reads_counts_and_buckets(
    server: FakePhoenixServer,
) -> None:
    server.add_trace("early", SINCE + timedelta(minutes=5), children=2)
    server.add_trace("late", UNTIL - timedelta(minutes=5))
    adapter = _create_adapter()

    counts = await adapter.count_window(SINCE, UNTIL)

    assert counts is not None
    assert (counts.records, counts.traces) == (5, 2)
    assert len(counts.segments) == 8
    assert counts.segments[0] == (SINCE, SINCE + timedelta(hours=1.5), 3.0)
    assert counts.segments[-1][1:] == (UNTIL, 2.0)
    body = json.loads(server.requests[0].content)
    assert body["variables"]["name"] == PROJECT


@pytest.mark.parametrize(
    "graphql",
    [
        {"data": {"project": None}},
        {"data": None, "errors": [{"message": "Cannot query field"}]},
        {"data": {"project": {"records": 1, "traces": "2"}}},
    ],
)
async def test_count_window_without_usable_counts(
    server: FakePhoenixServer, graphql: dict[str, Any]
) -> None:
    server.graphql = graphql
    assert await _create_adapter().count_window(SINCE, UNTIL) is None


@pytest.mark.parametrize(
    ("code", "status"),
    [
        (401, "invalid_credentials"),
        (403, "forbidden"),
        (429, "rate_limited"),
        (500, "error"),
    ],
)
async def test_access_failure_is_classified_without_the_body(
    server: FakePhoenixServer, code: int, status: str
) -> None:
    server.error = httpx.Response(
        code, headers={"Retry-After": "8"}, json={"detail": "sensitive"}
    )

    result = await importer.estimate(WINDOW, ImportPreflightBudget())

    assert result.access_check.status == status
    assert result.windows == []
    assert "sensitive" not in result.model_dump_json()
    assert (result.rate_limited_until is not None) == (code == 429)


async def test_network_failure_is_unreachable(server: FakePhoenixServer) -> None:
    server.error = httpx.ConnectError("refused")

    result = await importer.estimate(WINDOW, ImportPreflightBudget())

    assert result.access_check.status == "unreachable"


async def test_classify_error_ignores_unrelated_errors() -> None:
    adapter = PhoenixPreflightAdapter(PROJECT, httpx.AsyncClient())
    assert adapter.classify_error(ValueError("bad")) is None


async def test_estimate_uses_phoenix_counts_for_a_large_window(
    server: FakePhoenixServer, listing_seconds: float
) -> None:
    for index in range(120):
        server.add_trace(f"t{index:03}", SINCE + timedelta(minutes=index * 5))

    result = await importer.estimate(WINDOW, ImportPreflightBudget(session_cap=10))

    assert result.access_check.status == "ok"
    assert result.count_status == "counted"
    (window,) = result.windows
    assert (window.traces, window.sessions) == (120, 120)
    assert window.imported_sessions == 10
    assert window.imported_since is not None
    # 3 listing pages of 240 spans and 1 batched read of the newest 10 traces.
    assert window.duration_seconds == pytest.approx(
        3 * listing_seconds + listing_seconds / 4 + 10 / 100
    )
    assert window.suggested
    assert result.suggestion is None


async def test_estimate_without_counts_reports_no_numbers(
    server: FakePhoenixServer,
) -> None:
    for index in range(120):
        server.add_trace(f"t{index:03}", SINCE + timedelta(minutes=index * 5))
    server.graphql_status = 404

    result = await importer.estimate(WINDOW, ImportPreflightBudget())

    assert result.count_status == "failed"
    assert result.windows[0].sessions is None
    assert result.suggestion is None


async def test_estimate_checks_exact_trace_ids_with_one_listing(
    server: FakePhoenixServer,
) -> None:
    server.add_trace("a", SINCE, children=2)
    server.add_trace("b", SINCE)
    query = PhoenixImportQuery.model_validate(
        {"project": PROJECT, "trace_ids": ["a", "b", "a"]}
    )

    result = await importer.estimate(query, ImportPreflightBudget())

    assert result.access_check.status == "ok"
    assert result.windows == []
    assert server.paths() == [f"/v1/projects/{PROJECT}/spans"]
