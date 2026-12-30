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
"""Regression tests for trace importer plugin bugs."""

import asyncio
import json
from contextlib import contextmanager
from datetime import UTC, datetime, timedelta
from pathlib import Path
from types import SimpleNamespace
from typing import Any, cast

import httpx
import pytest
from langsmith.utils import LangSmithRateLimitError

import kitaru_langsmith_importer.api as langsmith_api
import kitaru_logfire_importer.adapter as logfire_adapter_mod
import kitaru_logfire_importer.api as logfire_api
import kitaru_phoenix_importer.api as phoenix_api
from kitaru.api_models.v1.imports import ImportFailure
from kitaru.task.importer import ImportedSession
from kitaru_atif_importer.harbor import collect_trajectories
from kitaru_braintrust_importer.api import fetch_spans as braintrust_fetch_spans
from kitaru_braintrust_importer.importer import parse as braintrust_parse
from kitaru_jsonl_importer.importer import parse as jsonl_parse
from kitaru_langfuse_importer.importer import parse as langfuse_parse
from kitaru_logfire_importer.adapter import LogfireAdapter
from kitaru_logfire_importer.importer import parse as logfire_parse
from kitaru_mlflow_importer.importer import InvalidImport as MLflowInvalidImport
from kitaru_mlflow_importer.importer import (
    _normalize_id,
    _reasoning_selectors,
)
from kitaru_phoenix_importer.importer import InvalidImport as PhoenixInvalidImport
from kitaru_phoenix_importer.importer import _parse_token_count


def test_harbor_collect_does_not_inspect_steps_parent_outside_root(
    tmp_path: Path,
) -> None:
    """Ignore an enclosing steps/ directory above the collected root."""
    trial_dir = tmp_path / "steps" / "my_trial"
    agent_dir = trial_dir / "agent"
    agent_dir.mkdir(parents=True)
    (trial_dir / "result.json").write_text(
        json.dumps({"id": "trial-123", "task_name": "fix-bug"}), encoding="utf-8"
    )
    (agent_dir / "trajectory.json").write_text(
        json.dumps(
            {
                "schema_version": "ATIF-v1.0",
                "session_id": "sess-1",
                "agent": {"name": "demo", "version": "1.0"},
                "steps": [],
            }
        ),
        encoding="utf-8",
    )

    bundle = collect_trajectories(trial_dir)

    assert len(bundle["trajectories"]) == 1
    entry = bundle["trajectories"][0]
    assert entry["harbor_result"]["id"] == "trial-123"
    assert "step_name" not in entry["harbor_result"]


async def test_braintrust_btql_rejects_quoted_identifiers() -> None:
    """Reject quotes and backslashes before building BTQL string literals."""
    client = httpx.AsyncClient()
    try:
        with pytest.raises(ValueError, match="Invalid BTQL identifier"):
            await braintrust_fetch_spans("proj' OR 1=1 --", "root-1", client=client)
        with pytest.raises(ValueError, match="Invalid BTQL identifier"):
            await braintrust_fetch_spans("proj-1", "root' OR 1=1 --", client=client)
        with pytest.raises(ValueError, match="Invalid BTQL identifier"):
            await braintrust_fetch_spans("proj-1", "root\\1", client=client)
    finally:
        await client.aclose()


def test_braintrust_multi_turn_session_uses_latest_turn_root_name() -> None:
    """Use the latest turn's resolved root span for ImportedSession.name."""
    payload = json.dumps(
        {
            "events": [
                {
                    "project_id": "proj-1",
                    "root_span_id": "turn-1",
                    "name": "Earlier Long Turn",
                    "created": "2026-01-01T10:00:00Z",
                    "metrics": {"start": 100.0, "end": 200.0},
                    "metadata": {"session_id": "sess-1"},
                    "input": {"messages": [{"role": "user", "content": "hi"}]},
                    "output": {"role": "assistant", "content": "hello"},
                },
                {
                    "project_id": "proj-1",
                    "root_span_id": "turn-2",
                    "name": "Latest Short Turn",
                    "created": "2026-01-01T10:05:00Z",
                    "metrics": {"start": 300.0, "end": 301.0},
                    "metadata": {"session_id": "sess-1"},
                    "input": {"messages": [{"role": "user", "content": "follow up"}]},
                    "output": {"role": "assistant", "content": "done"},
                },
            ]
        }
    ).encode("utf-8")

    items = list(braintrust_parse(payload, {}))
    assert len(items) == 1
    session = items[0]
    assert isinstance(session, ImportedSession)
    assert session.name == "Latest Short Turn"


def test_langfuse_null_trace_env_and_version_do_not_shadow_observations() -> None:
    """Preserve observation environment/version when trace values are null."""
    payload = json.dumps(
        [
            {
                "id": "trace-1",
                "projectId": "proj-1",
                "sessionId": "sess-1",
                "environment": None,
                "version": "",
                "observations": [
                    {
                        "id": "obs-1",
                        "traceId": "trace-1",
                        "type": "GENERATION",
                        "name": "chat",
                        "environment": "production",
                        "version": "2.1.0",
                        "startTime": "2026-01-01T00:00:00Z",
                        "endTime": "2026-01-01T00:00:01Z",
                        "input": "hello",
                        "output": "world",
                    }
                ],
            }
        ]
    ).encode("utf-8")

    items = list(langfuse_parse(payload, {}))
    assert len(items) == 1
    session = items[0]
    assert isinstance(session, ImportedSession)
    assert session.metadata["langfuse.environments"] == ["production"]
    assert session.metadata["langfuse.versions"] == ["2.1.0"]


async def test_langsmith_fetch_skips_missing_trace_id_without_empty_payload(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Yield nothing when requested trace_ids return no runs."""
    monkeypatch.setattr(langsmith_api, "Client", lambda: object())

    async def _resolve(*_args: Any, **_kwargs: Any) -> str:
        return "project-1"

    async def _empty_runs(*_args: Any, **_kwargs: Any) -> list[Any]:
        return []

    monkeypatch.setattr(langsmith_api, "_resolve_project_id", _resolve)
    monkeypatch.setattr(langsmith_api, "_query_trace_runs", _empty_runs)

    payloads = [
        payload async for payload in langsmith_api.fetch({"trace_ids": ["missing-1"]})
    ]
    assert payloads == []


async def test_langsmith_wait_for_runs_retries_rate_limit(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Back off and retry when wait_for_runs encounters HTTP 429."""
    monkeypatch.setattr(langsmith_api, "_POLL_INTERVAL", 0.0)
    sleeps: list[float] = []

    async def _fake_sleep(delay: float) -> None:
        sleeps.append(delay)

    monkeypatch.setattr(langsmith_api.asyncio, "sleep", _fake_sleep)
    monkeypatch.setattr("kitaru.task.importer.asyncio.sleep", _fake_sleep)

    run = SimpleNamespace(id="trace-1", end_time=datetime.now(UTC))
    calls = 0

    async def _query(*_args: Any, **_kwargs: Any) -> list[Any]:
        nonlocal calls
        calls += 1
        if calls == 1:
            raise LangSmithRateLimitError("rate limited")
        return [run]

    monkeypatch.setattr(langsmith_api, "_query_trace_runs", _query)

    runs = await langsmith_api.wait_for_runs(
        cast(Any, object()),
        "trace-1",
        project_id="project-1",
    )
    assert runs == [run]
    assert calls == 3


async def test_logfire_adapter_captures_start_before_span_and_cleans_up_on_timeout(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Record min_timestamp before span entry and clear _started_at on failure."""
    events: list[tuple[str, datetime]] = []

    @contextmanager
    def _fake_span(_name: str) -> Any:
        events.append(("span-enter", datetime.now(UTC)))
        yield SimpleNamespace(context=SimpleNamespace(trace_id=0x1234))

    monkeypatch.setattr(logfire_adapter_mod, "span", _fake_span)
    monkeypatch.setattr(logfire_adapter_mod, "force_flush", lambda: None)

    async def _hang(*_args: Any, **_kwargs: Any) -> None:
        await asyncio.sleep(10)

    monkeypatch.setattr(logfire_adapter_mod, "wait_for_trace", _hang)

    adapter = LogfireAdapter(completeness_timeout=0.05)
    with adapter.open_trace() as trace_id:
        pass
    assert adapter._started_at[trace_id] <= events[0][1]

    with pytest.raises(TimeoutError):
        async with asyncio.timeout(0.01):
            await adapter.wait_until_complete(trace_id)
    assert trace_id not in adapter._started_at


async def test_logfire_list_root_rows_sets_limit_and_paginates(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Send explicit limit and paginate with keyset cursor when pages hit the cap."""
    monkeypatch.setenv("LOGFIRE_READ_TOKEN", "token")
    monkeypatch.setattr(logfire_api, "_ROW_LIMIT", 2)
    requests: list[dict[str, Any]] = []
    pages = [
        [
            {
                "trace_id": "t1",
                "start_timestamp": "2026-01-01T00:00:00Z",
                "attributes": {},
            },
            {
                "trace_id": "t2",
                "start_timestamp": "2026-01-01T00:00:00Z",
                "attributes": {},
            },
        ],
        [
            {
                "trace_id": "t3",
                "start_timestamp": "2026-01-01T00:00:01Z",
                "attributes": {},
            },
            {
                "trace_id": "t4",
                "start_timestamp": "2026-01-01T00:00:02Z",
                "attributes": {},
            },
        ],
        [
            {
                "trace_id": "t5",
                "start_timestamp": "2026-01-01T00:00:03Z",
                "attributes": {},
            },
        ],
    ]

    async def _fake_post(
        _client: httpx.AsyncClient, _token: str, body: dict[str, Any]
    ) -> bytes:
        requests.append(body)
        rows = pages.pop(0)
        return json.dumps({"type": "data", "rows": rows}).encode("utf-8")

    monkeypatch.setattr(logfire_api, "_post_query", _fake_post)
    since = datetime(2026, 1, 1, tzinfo=UTC)
    until = since + timedelta(hours=1)
    client = httpx.AsyncClient()
    try:
        roots = await logfire_api._list_root_rows(client, since, until)
    finally:
        await client.aclose()

    assert [row["trace_id"] for row in roots] == ["t1", "t2", "t3", "t4", "t5"]
    assert all(req["limit"] == 2 for req in requests)
    assert len(requests) == 3
    assert "trace_id > 't2'" in requests[1]["sql"]


async def test_logfire_sql_escapes_single_quotes_and_rejects_nul(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Escape single quotes in SQL string literals across Logfire queries."""
    monkeypatch.setenv("LOGFIRE_READ_TOKEN", "token")
    captured_sql: list[str] = []

    async def _fake_post(
        _client: httpx.AsyncClient, _token: str, body: dict[str, Any]
    ) -> bytes:
        captured_sql.append(body["sql"])
        return json.dumps({"type": "data", "rows": []}).encode("utf-8")

    monkeypatch.setattr(logfire_api, "_post_query", _fake_post)
    now = datetime(2026, 1, 1, tzinfo=UTC)
    client = httpx.AsyncClient()
    try:
        await logfire_api.fetch_trace("a' OR 1=1 --", now, client=client)
        await logfire_api._fetch_batch(["b'c"], now, client)
        with pytest.raises(ValueError, match="NUL"):
            await logfire_api.fetch_trace("bad\x00id", now, client=client)
    finally:
        await client.aclose()

    assert captured_sql[0] == "SELECT * FROM records WHERE trace_id = 'a'' OR 1=1 --'"
    assert captured_sql[1] == "SELECT * FROM records WHERE trace_id IN ('b''c')"


def test_logfire_importer_reports_unique_non_colliding_failure_lines() -> None:
    """Use unique 1-based record lines across row, trace, and session failures."""
    rows = [
        {"span_id": "s1"},
        {"trace_id": "t-no-project-1", "span_id": "s2", "parent_span_id": None},
        {"trace_id": "t-no-project-2", "span_id": "s3", "parent_span_id": None},
        {
            "trace_id": "t-bad-sess-1",
            "span_id": "s4",
            "parent_span_id": None,
            "project_id": "proj-1",
            "attributes": {"gen_ai.usage.input_tokens": -5},
        },
        {
            "trace_id": "t-bad-sess-2",
            "span_id": "s5",
            "parent_span_id": None,
            "project_id": "proj-1",
            "attributes": {"gen_ai.usage.input_tokens": -10},
        },
    ]
    payload = json.dumps({"type": "data", "rows": rows}).encode("utf-8")

    failures = [
        item for item in logfire_parse(payload, {}) if isinstance(item, ImportFailure)
    ]
    lines = [failure.line for failure in failures]
    assert len(failures) == 5
    assert sorted(lines) == [1, 2, 3, 4, 5]


def test_mlflow_reasoning_selectors_avoid_duplicates_on_nested_blocks() -> None:
    """Do not double-collect typed reasoning dicts or lists under reasoning keys."""
    assert _reasoning_selectors(
        {"reasoning": {"type": "reasoning", "text": "step 1"}}
    ) == ["/reasoning/text"]
    assert _reasoning_selectors(
        {
            "reasoning": [
                {"type": "reasoning", "text": "a"},
                {"type": "reasoning", "text": "b"},
            ]
        }
    ) == ["/reasoning/0/text", "/reasoning/1/text"]
    assert _reasoning_selectors(
        {"reasoning": [{"type": "reasoning", "text": "step 1"}, "step 2"]}
    ) == ["/reasoning/0/text", "/reasoning/1"]
    assert _reasoning_selectors(
        {
            "reasoning": {
                "content": "summary",
                "details": [{"type": "reasoning", "text": "detail"}],
            }
        }
    ) == ["/reasoning/details/0/text", "/reasoning/content"]
    assert _reasoning_selectors({"reasoning_content": "plain reasoning"}) == [
        "/reasoning_content"
    ]


def test_mlflow_normalize_id_handles_whitespace_and_bare_0x() -> None:
    """Treat whitespace-only IDs as absent and reject bare 0x prefixes."""
    assert _normalize_id("   ") is None
    with pytest.raises(MLflowInvalidImport):
        _normalize_id("0x")
    with pytest.raises(MLflowInvalidImport):
        _normalize_id(" 0X ")


async def test_phoenix_wait_for_spans_retries_rate_limit(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Retry HTTP 429 during Phoenix completeness polling instead of crashing."""
    monkeypatch.setattr(phoenix_api, "_POLL_INTERVAL", 0.0)
    sleeps: list[float] = []

    async def _fake_sleep(delay: float) -> None:
        sleeps.append(delay)

    monkeypatch.setattr(phoenix_api.asyncio, "sleep", _fake_sleep)
    monkeypatch.setattr("kitaru.task.importer.asyncio.sleep", _fake_sleep)

    calls = 0
    root_span = {"context": {"span_id": "s1", "trace_id": "t1"}, "parent_id": None}

    async def _get_spans(**_kwargs: Any) -> list[Any]:
        nonlocal calls
        calls += 1
        if calls == 1:
            request = httpx.Request("GET", "https://phoenix.invalid/v1/spans")
            response = httpx.Response(
                429, headers={"Retry-After": "0"}, request=request
            )
            raise httpx.HTTPStatusError(
                "rate limited", request=request, response=response
            )
        return [root_span]

    fake_client = SimpleNamespace(spans=SimpleNamespace(get_spans=_get_spans))
    monkeypatch.setattr(phoenix_api, "AsyncClient", lambda: fake_client)

    spans = await phoenix_api.wait_for_spans("t1", project="default")
    assert spans == [root_span]
    assert calls == 3


def test_phoenix_parse_token_count_rejects_booleans_and_fractional_floats() -> None:
    """Reject booleans and fractional floats while accepting exact integers."""
    assert _parse_token_count(5) == 5
    assert _parse_token_count(5.0) == 5
    with pytest.raises(PhoenixInvalidImport):
        _parse_token_count(True)
    with pytest.raises(PhoenixInvalidImport):
        _parse_token_count(False)
    with pytest.raises(PhoenixInvalidImport):
        _parse_token_count(1.5)


def test_jsonl_importer_isolates_unhashable_node_indexes() -> None:
    """Yield ImportFailure instead of crashing with TypeError on unhashable indexes."""
    bad_index = json.dumps(
        {
            "external_id": "sess-bad-index",
            "status": "completed",
            "nodes": [{"index": [0], "node_type": "llm_call", "name": "step"}],
        }
    )
    bad_parent = json.dumps(
        {
            "external_id": "sess-bad-parent",
            "status": "completed",
            "nodes": [
                {
                    "index": 0,
                    "parent_index": {"id": 1},
                    "node_type": "llm_call",
                    "name": "step",
                }
            ],
        }
    )
    payload = f"{bad_index}\n{bad_parent}\n".encode()

    items = list(jsonl_parse(payload, {}))
    assert len(items) == 2
    assert all(isinstance(item, ImportFailure) for item in items)
    assert [item.line for item in items if isinstance(item, ImportFailure)] == [1, 2]
