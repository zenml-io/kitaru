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
"""Shared Braintrust SDK and BTQL fakes for the Braintrust adapter."""

import asyncio
import re
import secrets
from collections.abc import Callable
from types import SimpleNamespace, TracebackType
from typing import Any

import httpx
import pytest
from braintrust import NOOP_SPAN, SpanImpl

import kitaru_braintrust_importer.adapter as adapter_module
import kitaru_braintrust_importer.api as api_module

RowsBuilder = Callable[[str], list[dict[str, Any]]]

_QUERY_PATTERN = re.compile(
    r"select: \* \| from: project_logs\('(?P<project_id>[^']+)'\) spans"
    r" \| filter: root_span_id = '(?P<root_span_id>[^']+)'"
    r" \| sort: _pagination_key asc \| limit: \d+"
)

_BATCH_QUERY_PATTERN = re.compile(
    r"select: \* \| from: project_logs\('(?P<project_id>[^']+)'\) spans"
    r" \| filter: (?P<filter>\(root_span_id = '[^']+'\)"
    r"(?: OR \(root_span_id = '[^']+'\))*)"
    r" \| sort: _pagination_key asc \| limit: \d+"
    r"(?: \| cursor: '(?P<cursor>[^']+)')?"
)

_ROOT_SPAN_ID_TERM = re.compile(r"root_span_id = '([^']+)'")

_LIST_QUERY_PATTERN = re.compile(
    r"select: root_span_id, created, metadata"
    r" \| from: project_logs\('(?P<project_id>[^']+)'\) spans"
    r" \| filter: is_root AND"
    r" \(\(created >= '(?P<since>[^']+)' AND created <= '(?P<until>[^']+)'\)"
    r" OR \(metrics\.start >= (?P<since_ts>[-0-9.]+)"
    r" AND metrics\.start <= (?P<until_ts>[-0-9.]+)\)\)"
    r" \| sort: _pagination_key asc"
    r" \| limit: (?P<limit>\d+)"
    r"(?: \| cursor: '(?P<cursor>[^']+)')?"
)


def build_row(
    span_id: str,
    root_span_id: str,
    *,
    parents: list[str] | None = None,
    span_type: str = "task",
    end: float | None = 1_785_000_000.5,
    **extra: Any,
) -> dict[str, Any]:
    """Build one Braintrust BTQL span row."""
    metrics: dict[str, Any] = {"start": 1_785_000_000.0}
    if end is not None:
        metrics["end"] = end
    return {
        "id": f"event-{span_id}",
        "project_id": "project-1",
        "span_id": span_id,
        "root_span_id": root_span_id,
        "span_parents": parents or [],
        "span_attributes": {"name": span_id, "type": span_type},
        "input": {"messages": [{"role": "user", "content": "Weather?"}]},
        "output": {"role": "assistant", "content": "Sunny."},
        "metrics": metrics,
        "created": "2026-07-24T10:00:00Z",
        **extra,
    }


def build_complete_rows(root_span_id: str) -> list[dict[str, Any]]:
    """Build finished rows with a root span and a nested LLM span."""
    return [
        build_row(root_span_id, root_span_id),
        build_row(
            "span-llm",
            root_span_id,
            parents=[root_span_id],
            span_type="llm",
            metadata={"model": "gpt-5-nano"},
        ),
    ]


def build_session_rows(session_id: str) -> RowsBuilder:
    """Build a rows builder whose root span joins the given session id."""

    def _builder(root_span_id: str) -> list[dict[str, Any]]:
        rows = build_complete_rows(root_span_id)
        rows[0] = {**rows[0], "metadata": {"session_id": session_id}}
        return rows

    return _builder


class FakeSpan(SpanImpl):
    """Braintrust span fake carrying only the ids the adapter reads."""

    def __init__(self, fake: "FakeBraintrust") -> None:
        self._fake = fake
        self.span_id = secrets.token_hex(8)
        self.root_span_id = secrets.token_hex(16)

    def __enter__(self) -> "FakeSpan":
        self._fake.events.append("span-enter")
        return self

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc_value: BaseException | None,
        tb: TracebackType | None,
    ) -> None:
        self._fake.events.append("span-exit")


class _FakeResponse:
    """BTQL response fake."""

    def __init__(
        self,
        rows: list[dict[str, Any]],
        cursor: str | None = None,
        error: Exception | None = None,
    ) -> None:
        self._rows = rows
        self._cursor = cursor
        self._error = error

    def raise_for_status(self) -> None:
        if self._error is not None:
            raise self._error

    def json(self) -> dict[str, Any]:
        payload: dict[str, Any] = {"data": self._rows}
        if self._cursor is not None:
            payload["cursor"] = self._cursor
        return payload


class _FakeAsyncClient:
    """HTTP client fake routing BTQL posts to the scripted rows."""

    def __init__(self, fake: "FakeBraintrust") -> None:
        self._fake = fake

    async def __aenter__(self) -> "_FakeAsyncClient":
        return self

    async def __aexit__(self, *exc_info: object) -> None:
        return None

    async def post(
        self, url: str, *, headers: dict[str, str], json: dict[str, Any]
    ) -> _FakeResponse:
        self._fake.in_flight += 1
        self._fake.peak_in_flight = max(self._fake.peak_in_flight, self._fake.in_flight)
        try:
            if self._fake.fetch_delays:
                await asyncio.sleep(self._fake.fetch_delays.pop(0))
            return self._fake.post(url, headers, json)
        finally:
            self._fake.in_flight -= 1


class FakeBraintrust:
    """Braintrust SDK and BTQL API fake with scripted span rows."""

    def __init__(self) -> None:
        self.rows_builders: list[RowsBuilder] = []
        # Preferred over rows_builders when a root span id needs a fixed
        # builder regardless of the order concurrent group fetches reach it.
        self.rows_builders_by_root_span_id: dict[str, RowsBuilder] = {}
        self.requested: list[str] = []
        self.events: list[str] = []
        self.spans: list[FakeSpan] = []
        self.no_active_logger = False
        self.project_id = "project-1"
        # Each list page is (root_span_id_entries, cursor_for_next_page). An
        # entry is a root_span_id, or a (root_span_id, session_id) pair
        # supplying the metadata.session_id field the listing query returns.
        self.list_pages: list[tuple[list[str | tuple[str, str]], str | None]] = []
        self.list_queries: list[dict[str, str]] = []
        self.list_cursors_received: list[str | None] = []
        self.fetch_delays: list[float] = []
        self.in_flight = 0
        self.peak_in_flight = 0
        self.raise_once: Exception | None = None
        # Root span ids asked for by each multi-id batch query, in query order.
        self.batch_queries: list[list[str]] = []
        self.batch_cursors_received: list[str | None] = []
        # Rows returned per batch query page. None answers a batch query in
        # one page regardless of its size.
        self.batch_page_size: int | None = None
        self._batch_rows_by_filter: dict[str, list[dict[str, Any]]] = {}

    def start_span(self, *, name: str) -> Any:
        if self.no_active_logger:
            return NOOP_SPAN
        span = FakeSpan(self)
        self.spans.append(span)
        return span

    def flush(self) -> None:
        self.events.append("flush")

    def current_logger(self) -> Any:
        if self.no_active_logger:
            return None
        return SimpleNamespace(id=self.project_id)

    def post(
        self, url: str, headers: dict[str, str], json: dict[str, Any]
    ) -> _FakeResponse:
        assert url == "https://api.braintrust.dev/btql"
        assert headers == {"Authorization": "Bearer test-key"}
        list_match = _LIST_QUERY_PATTERN.fullmatch(json["query"])
        if list_match is not None:
            assert list_match["project_id"] == self.project_id
            self.list_queries.append(list_match.groupdict())
            self.list_cursors_received.append(list_match["cursor"])
            self.events.append("list")
            assert self.list_pages, "unexpected BTQL list query"
            entries, cursor = self.list_pages.pop(0)
            rows = []
            for entry in entries:
                if isinstance(entry, tuple):
                    root_span_id, session_id = entry
                    metadata = {"session_id": session_id}
                else:
                    root_span_id, metadata = entry, {}
                rows.append({"root_span_id": root_span_id, "metadata": metadata})
            return _FakeResponse(rows, cursor=cursor)
        batch_match = _BATCH_QUERY_PATTERN.fullmatch(json["query"])
        if batch_match is not None:
            assert batch_match["project_id"] == self.project_id
            cache_key = batch_match["filter"]
            cursor = batch_match["cursor"]
            self.batch_cursors_received.append(cursor)
            if cursor is None:
                if self.raise_once is not None:
                    error = self.raise_once
                    self.raise_once = None
                    return _FakeResponse([], error=error)
                root_span_ids = _ROOT_SPAN_ID_TERM.findall(cache_key)
                self.batch_queries.append(root_span_ids)
                self.requested.extend(root_span_ids)
                self.events.append("batch")
                rows = []
                for root_span_id in root_span_ids:
                    builder = self.rows_builders_by_root_span_id.get(root_span_id)
                    if builder is None:
                        assert self.rows_builders, "unexpected BTQL batch query"
                        builder = self.rows_builders.pop(0)
                    rows.extend(builder(root_span_id))
                self._batch_rows_by_filter[cache_key] = rows
                offset = 0
            else:
                assert cache_key in self._batch_rows_by_filter, (
                    "unexpected BTQL batch cursor"
                )
                offset = int(cursor)
            all_rows = self._batch_rows_by_filter[cache_key]
            page_size = self.batch_page_size or len(all_rows)
            page = all_rows[offset : offset + page_size]
            next_offset = offset + page_size
            if next_offset < len(all_rows):
                return _FakeResponse(page, cursor=str(next_offset))
            del self._batch_rows_by_filter[cache_key]
            return _FakeResponse(page)
        match = _QUERY_PATTERN.fullmatch(json["query"])
        assert match is not None, f"unexpected BTQL query: {json['query']}"
        assert match["project_id"] == self.project_id
        if self.raise_once is not None:
            error = self.raise_once
            self.raise_once = None
            return _FakeResponse([], error=error)
        self.requested.append(match["root_span_id"])
        self.events.append("poll")
        root_span_id = match["root_span_id"]
        builder = self.rows_builders_by_root_span_id.get(root_span_id)
        if builder is None:
            assert self.rows_builders, "unexpected BTQL poll"
            builder = self.rows_builders.pop(0)
        return _FakeResponse(builder(root_span_id))


@pytest.fixture(autouse=True)
def _fast_polling(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(api_module, "_POLL_INTERVAL", 0.0)


@pytest.fixture
def fake_braintrust_api(monkeypatch: pytest.MonkeyPatch) -> FakeBraintrust:
    """Create a fake Braintrust backend and route BTQL queries to it."""
    fake = FakeBraintrust()
    monkeypatch.setenv("BRAINTRUST_API_KEY", "test-key")
    monkeypatch.delenv("BRAINTRUST_API_URL", raising=False)
    monkeypatch.setattr(
        api_module,
        "httpx",
        SimpleNamespace(
            AsyncClient=lambda timeout: _FakeAsyncClient(fake),
            HTTPStatusError=httpx.HTTPStatusError,
            Response=httpx.Response,
        ),
    )
    return fake


@pytest.fixture
def fake_braintrust(
    fake_braintrust_api: FakeBraintrust, monkeypatch: pytest.MonkeyPatch
) -> FakeBraintrust:
    """Route the adapter's Braintrust SDK calls to the fake backend as well."""
    fake = fake_braintrust_api
    monkeypatch.setattr(adapter_module, "start_span", fake.start_span)
    monkeypatch.setattr(adapter_module, "flush", fake.flush)
    monkeypatch.setattr(adapter_module, "current_logger", fake.current_logger)
    return fake
