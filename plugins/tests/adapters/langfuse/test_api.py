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
"""Focused contract tests for the Langfuse fetch entrypoint."""

import asyncio
import json
import ssl
from contextlib import aclosing
from datetime import UTC, datetime
from decimal import Decimal
from functools import partial
from types import SimpleNamespace

import httpx
import pytest
from langfuse.api import UnauthorizedError
from langfuse.api.client import AsyncLangfuseAPI
from langfuse.api.core import ApiError

import kitaru_langfuse_importer.api as api_module
from kitaru.task.importer import ImportedNode, ImportedSession, SessionImportError
from kitaru_langfuse_importer.api import fetch, fetch_trace
from kitaru_langfuse_importer.importer import importer, parse

from ..fetch_helpers import collect_payloads
from .fixtures import (
    FakeLangfuseClient,
    build_complete_trace,
    build_observation_v2,
    build_observations_page,
    seed_default_observations,
)

_WINDOW = {"since": "2026-07-24T10:00:00Z", "until": "2026-07-24T11:00:00Z"}


def _flatten(nodes: list[ImportedNode]) -> list[ImportedNode]:
    return [node for root in nodes for node in (root, *_flatten(root.children))]


def _sessions(payloads: list[bytes]) -> list[ImportedSession]:
    results = [item for payload in payloads for item in parse(payload, {})]
    assert all(isinstance(item, ImportedSession) for item in results), results
    return [item for item in results if isinstance(item, ImportedSession)]


def _seed(fake: FakeLangfuseClient, *sessions: str | None) -> list[str]:
    trace_ids = [f"trace-{index}" for index in range(len(sessions))]
    for index, (trace_id, session_id) in enumerate(
        zip(trace_ids, sessions, strict=True)
    ):
        fake.observations.append(
            build_observation_v2(
                f"root-{index}",
                trace_id,
                session_id=session_id,
                start_time=f"2026-07-24T10:{index:02d}:00Z",
                end_time=f"2026-07-24T10:{index:02d}:01Z",
            )
        )
    return trace_ids


async def test_exact_ids_use_observations_and_keep_requested_order(fake_langfuse):
    seed_default_observations(fake_langfuse, ["trace-1", "trace-2"])
    payloads = await collect_payloads(fetch({"trace_ids": ["trace-2", "trace-1"]}))
    assert fake_langfuse.requested == ["trace-2", "trace-1"]
    assert [item.metadata["langfuse.trace_ids"] for item in _sessions(payloads)] == [
        ["trace-2"],
        ["trace-1"],
    ]
    assert all(len(_flatten(item.nodes)) == 2 for item in _sessions(payloads))
    assert all(
        call["request_options"]["timeout_in_seconds"] == 60
        for call in fake_langfuse.observation_calls
    )


async def test_exact_ids_hold_shared_sessions_until_all_requested_ids_arrive(
    fake_langfuse,
):
    fake_langfuse.trace_builders = [
        partial(build_complete_trace, session_id="A"),
        build_complete_trace,
        partial(build_complete_trace, session_id="A"),
    ]
    sessions = _sessions(
        await collect_payloads(
            fetch({"trace_ids": ["one", "two", "three"], "concurrency": 1})
        )
    )
    assert [item.metadata["langfuse.trace_ids"] for item in sessions] == [
        ["two"],
        ["one", "three"],
    ]
    assert len(_flatten(sessions[1].nodes)) == 4


async def test_exact_ids_ignore_window_and_repeated_ids(fake_langfuse):
    seed_default_observations(fake_langfuse, ["trace-1"])
    sessions = _sessions(
        await collect_payloads(
            fetch(
                {"trace_ids": ["trace-1", "trace-1"], "since": "2020-01-01T00:00:00Z"}
            )
        )
    )
    assert len(sessions) == 1
    assert len(fake_langfuse.observation_calls) == 1
    assert "from_start_time" not in fake_langfuse.observation_calls[0]


async def test_exact_id_collects_every_cursor_page(fake_langfuse):
    seed_default_observations(fake_langfuse, ["trace-1"])
    fake_langfuse.observation_page_size = 1
    [session] = _sessions(await collect_payloads(fetch({"trace_ids": ["trace-1"]})))
    assert len(_flatten(session.nodes)) == 2
    assert [call["cursor"] for call in fake_langfuse.observation_calls] == [
        None,
        "offset-1",
    ]


async def test_importer_fetch_matches_api_and_file_identity(fake_langfuse):
    seed_default_observations(fake_langfuse, ["trace-1"])
    expected = await collect_payloads(fetch({"trace_ids": ["trace-1"]}))
    assert (
        await collect_payloads(importer.fetch({"trace_ids": ["trace-1"]})) == expected
    )
    [file_session] = list(
        parse(api_module.serialize_trace(build_complete_trace("trace-1")), {})
    )
    assert (
        _sessions(expected)[0].external_id
        == file_session.external_id
        == "project-1:trace-1"
    )


@pytest.mark.parametrize(
    "session_ids,expected",
    [
        (("A", None, "A"), [["trace-1"], ["trace-0", "trace-2"]]),
        (("A", "A", None), [["trace-0", "trace-1"], ["trace-2"]]),
        ((None, None, None), [["trace-0"], ["trace-1"], ["trace-2"]]),
    ],
)
async def test_window_restores_chronology_and_releases_complete_sessions(
    fake_langfuse, session_ids, expected
):
    trace_ids = _seed(fake_langfuse, *session_ids)
    fake_langfuse.observation_page_size = 1
    payloads = await collect_payloads(fetch({**_WINDOW, "concurrency": 1}))
    assert fake_langfuse.requested == trace_ids
    assert [
        item.metadata["langfuse.trace_ids"] for item in _sessions(payloads)
    ] == expected
    discovery = [
        call for call in fake_langfuse.observation_calls if "trace_id" not in call
    ]
    assert [call["cursor"] for call in discovery] == [None, "offset-1", "offset-2"]
    assert all(
        call["from_start_time"] == datetime(2026, 7, 24, 10, tzinfo=UTC)
        for call in discovery
    )
    assert all(
        call["to_start_time"] == datetime(2026, 7, 24, 11, tzinfo=UTC)
        for call in discovery
    )
    assert all("filter" not in call and "order_by" not in call for call in discovery)


async def test_window_retains_late_children_and_excludes_traces_starting_before_since(
    fake_langfuse,
):
    fake_langfuse.observations = [
        build_observation_v2("root", "selected", start_time="2026-07-24T10:59:00Z"),
        build_observation_v2(
            "child", "selected", parent_id="root", start_time="2026-07-24T11:01:00Z"
        ),
        build_observation_v2("older-root", "older", start_time="2026-07-24T09:59:00Z"),
        build_observation_v2(
            "older-child",
            "older",
            parent_id="older-root",
            start_time="2026-07-24T10:10:00Z",
        ),
    ]
    fake_langfuse.observation_page_size = 1
    [session] = _sessions(await collect_payloads(fetch(_WINDOW)))
    assert session.metadata["langfuse.trace_ids"] == ["selected"]
    assert {node.name for node in _flatten(session.nodes)} == {"root", "child"}


async def test_window_orphan_trace_is_retained_without_inventing_root_io(fake_langfuse):
    fake_langfuse.observations = [
        build_observation_v2(
            "orphan",
            "trace",
            parent_id="unexported-parent",
            is_root_observation=False,
            input='{"child_only":true}',
            output='{"child_result":42}',
        )
    ]
    [session] = _sessions(await collect_payloads(fetch(_WINDOW)))
    assert session.inputs["turns"][0]["inputs"] is None
    assert session.inputs["turns"][0]["outputs"] is None
    assert session.nodes[0].inputs == {"child_only": True}
    assert any(
        "no exported root" in warning
        for warning in session.metadata["normalization_warnings"]
    )


async def test_logical_root_with_physical_parent_supplies_trace_io(fake_langfuse):
    fake_langfuse.observations = [
        build_observation_v2("parent", "trace", input='{"outer":true}'),
        build_observation_v2(
            "root",
            "trace",
            parent_id="parent",
            is_root_observation=True,
            level="ERROR",
            status_message="logical root failed",
            input='{"question":"hello"}',
            output='{"answer":"world"}',
        ),
    ]
    [session] = _sessions(await collect_payloads(fetch({"trace_ids": ["trace"]})))
    assert session.inputs["turns"][0]["inputs"] == {"question": "hello"}
    assert session.nodes[0].children[0].name == "root"
    assert session.error == "logical root failed"


async def test_window_empty_and_default_until(fake_langfuse):
    before = datetime.now(UTC)
    assert await collect_payloads(fetch({"since": _WINDOW["since"]})) == []
    after = datetime.now(UTC)
    assert before <= fake_langfuse.observation_calls[0]["to_start_time"] <= after
    assert not fake_langfuse.requested


@pytest.mark.parametrize("window", [False, True])
async def test_capped_consumption_only_starts_bounded_trace_fetches(
    fake_langfuse, window
):
    trace_ids = _seed(fake_langfuse, None, None, None, None)
    query = _WINDOW if window else {"trace_ids": trace_ids}
    async with aclosing(fetch({**query, "concurrency": 1})) as payloads:
        first = await anext(payloads)
        assert _sessions([first])[0].metadata["langfuse.trace_ids"] == ["trace-0"]
    assert fake_langfuse.requested == ["trace-0"]


async def test_concurrency_is_bounded_and_ordered_despite_completion_order(
    fake_langfuse,
):
    trace_ids = _seed(fake_langfuse, None, None, None, None)
    fake_langfuse.observation_delays = [0.03, 0.0, 0.02, 0.0]
    payloads = await collect_payloads(fetch({"trace_ids": trace_ids, "concurrency": 2}))
    assert fake_langfuse.observation_peak_in_flight == 2
    assert [
        item.metadata["langfuse.trace_ids"][0] for item in _sessions(payloads)
    ] == trace_ids


async def test_early_close_cancels_started_trace_reads(fake_langfuse, monkeypatch):
    trace_ids = _seed(fake_langfuse, None, None, None)
    original = fake_langfuse.async_api.observations.get_many
    started = asyncio.Event()
    cancelled = asyncio.Event()

    async def get_many(**kwargs):
        if kwargs.get("trace_id") == "trace-1":
            started.set()
            try:
                await asyncio.Event().wait()
            finally:
                cancelled.set()
        return await original(**kwargs)

    monkeypatch.setattr(fake_langfuse.async_api.observations, "get_many", get_many)
    async with aclosing(fetch({"trace_ids": trace_ids, "concurrency": 2})) as payloads:
        await anext(payloads)
        await started.wait()
    assert cancelled.is_set()
    assert "trace-2" not in fake_langfuse.requested


async def test_query_validation_precedes_requests(fake_langfuse):
    with pytest.raises(ValueError, match="Extra inputs"):
        await collect_payloads(fetch({"trace_ids": ["trace"], "filter": "arbitrary"}))
    assert not fake_langfuse.observation_calls


async def test_rate_limits_retry_observation_pages(fake_langfuse, monkeypatch):
    sleeps = []

    async def sleep(seconds):
        sleeps.append(seconds)

    monkeypatch.setattr(asyncio, "sleep", sleep)
    fake_langfuse.trace_builders = [
        ApiError(status_code=429, headers={"retry-after": "3"}, body={}),
        build_complete_trace,
    ]
    assert len(await collect_payloads(fetch({"trace_ids": ["trace"]}))) == 1
    assert sleeps == [3.0]


async def test_unauthorized_errors_name_the_configured_host(fake_langfuse, monkeypatch):
    monkeypatch.setenv("LANGFUSE_BASE_URL", "https://us.cloud.langfuse.com")
    fake_langfuse.trace_builders = [
        UnauthorizedError(
            body={
                "message": (
                    "Invalid credentials. Confirm that you've configured "
                    "the correct host."
                )
            },
            headers={"x-request-id": "req-do-not-leak"},
        )
    ]
    with pytest.raises(SessionImportError) as caught:
        await collect_payloads(fetch({"trace_ids": ["trace"]}))
    message = str(caught.value)
    assert message.startswith(
        "Langfuse rejected the API keys for https://us.cloud.langfuse.com."
    )
    assert "same project" in message
    assert "headers" not in message
    assert "req-do-not-leak" not in message
    assert "Invalid credentials" not in message


def test_configured_host_strips_credentials_query_and_fragment(monkeypatch):
    monkeypatch.delenv("LANGFUSE_HOST", raising=False)
    monkeypatch.setenv(
        "LANGFUSE_BASE_URL",
        "https://user:pw@example.com:8443/langfuse?token=secret#frag",
    )
    assert api_module._get_configured_host() == "https://example.com:8443/langfuse"


def test_configured_host_uses_langfuse_host_when_only_that_is_set(monkeypatch):
    monkeypatch.delenv("LANGFUSE_BASE_URL", raising=False)
    monkeypatch.setenv("LANGFUSE_HOST", "https://self-hosted.example")
    assert api_module._get_configured_host() == "https://self-hosted.example"


def test_configured_host_prefers_base_url_when_both_are_set(monkeypatch):
    monkeypatch.setenv("LANGFUSE_BASE_URL", "https://from-base.example")
    monkeypatch.setenv("LANGFUSE_HOST", "https://from-host.example")
    assert api_module._get_configured_host() == "https://from-base.example"


def test_configured_host_skips_empty_base_url(monkeypatch):
    monkeypatch.setenv("LANGFUSE_BASE_URL", "   ")
    monkeypatch.setenv("LANGFUSE_HOST", "https://self-hosted.example")
    assert api_module._get_configured_host() == "https://self-hosted.example"


@pytest.mark.parametrize(
    "raw",
    [
        "cloud.langfuse.com",
        "user:pw@host",
        "http://[]",
    ],
)
def test_configured_host_hides_invalid_values(monkeypatch, raw):
    monkeypatch.delenv("LANGFUSE_HOST", raising=False)
    monkeypatch.setenv("LANGFUSE_BASE_URL", raw)
    host = api_module._get_configured_host()
    assert host == "the configured host"
    assert raw not in host


async def test_unreachable_host_errors_name_the_configured_host(
    fake_langfuse, monkeypatch
):
    monkeypatch.setenv("LANGFUSE_BASE_URL", "https://langfuse.example.invalid")
    fake_langfuse.trace_builders = [httpx.ConnectError("Name or service not known")]
    with pytest.raises(
        SessionImportError,
        match=(
            r"^Couldn't reach Langfuse at https://langfuse\.example\.invalid\. "
            r"Check the host URL in the connection\.$"
        ),
    ):
        await collect_payloads(fetch({"trace_ids": ["trace"]}))


async def test_mapped_errors_keep_original_detail_on_stderr(
    fake_langfuse, monkeypatch, capsys
):
    monkeypatch.setenv("LANGFUSE_BASE_URL", "https://cloud.langfuse.com")
    original = "upstream-auth-detail"
    fake_langfuse.trace_builders = [
        UnauthorizedError(body={"message": original}, headers={})
    ]
    with pytest.raises(SessionImportError) as caught:
        await collect_payloads(fetch({"trace_ids": ["trace"]}))
    captured = capsys.readouterr()
    assert "UnauthorizedError" in captured.err
    assert original in captured.err
    assert original not in str(caught.value)


async def test_mapped_errors_strip_nul_bytes_from_stderr(
    fake_langfuse, monkeypatch, capsys
):
    monkeypatch.setenv("LANGFUSE_BASE_URL", "https://cloud.langfuse.com")
    fake_langfuse.trace_builders = [
        httpx.ConnectError("Name or service not known\x00hidden")
    ]
    with pytest.raises(SessionImportError):
        await collect_payloads(fetch({"trace_ids": ["trace"]}))
    captured = capsys.readouterr()
    assert "ConnectError" in captured.err
    assert "Name or service not knownhidden" in captured.err
    assert "\x00" not in captured.err


@pytest.mark.parametrize(
    ("exc", "expected"),
    [
        (
            ApiError(status_code=403, body={"message": "Forbidden"}),
            (
                "Langfuse refused access at https://cloud.langfuse.com (403). "
                "Check that the keys belong to the project you want to import."
            ),
        ),
        (
            ApiError(status_code=404, body={"message": "Not Found"}),
            (
                "Langfuse at https://cloud.langfuse.com returned 404. Use the "
                "base URL only, e.g. https://cloud.langfuse.com, without /api "
                "or a project path. Self-hosted Langfuse must be 4.59.0 or later."
            ),
        ),
        (
            ApiError(status_code=429, body={"message": "Too Many Requests"}),
            (
                "Langfuse kept rate-limiting the import from "
                "https://cloud.langfuse.com. Try again in a few minutes, or "
                "import a shorter time window."
            ),
        ),
        (
            ApiError(status_code=502, body={"message": "Bad Gateway"}),
            (
                "Langfuse at https://cloud.langfuse.com had a server error "
                "(502). Try again in a few minutes."
            ),
        ),
        (
            httpx.ReadTimeout("timed out"),
            (
                "Langfuse at https://cloud.langfuse.com took too long to "
                "respond. Try again, or import a shorter time window."
            ),
        ),
        (
            ApiError(status_code=422, body={"message": "validation failed"}),
            "Langfuse at https://cloud.langfuse.com returned an error (422).",
        ),
        (
            ApiError(
                status_code=404,
                body=(
                    '<!DOCTYPE html><html lang="en"><head><title>Not Found'
                    "</title></head><body>missing</body></html>"
                ),
            ),
            # 404 has its own message; HTML body must not leak into it.
            (
                "Langfuse at https://cloud.langfuse.com returned 404. Use the "
                "base URL only, e.g. https://cloud.langfuse.com, without /api "
                "or a project path. Self-hosted Langfuse must be 4.59.0 or later."
            ),
        ),
        (
            httpx.ConnectTimeout("connect timed out"),
            (
                "Couldn't reach Langfuse at https://cloud.langfuse.com. "
                "Check the host URL in the connection."
            ),
        ),
        (
            httpx.ProxyError("proxy failed"),
            (
                "Couldn't reach Langfuse at https://cloud.langfuse.com. "
                "Check the host URL in the connection."
            ),
        ),
        (
            httpx.ReadError("connection reset"),
            (
                "The connection to Langfuse at https://cloud.langfuse.com "
                "was interrupted. Try again."
            ),
        ),
        (
            httpx.WriteError("broken pipe"),
            (
                "The connection to Langfuse at https://cloud.langfuse.com "
                "was interrupted. Try again."
            ),
        ),
        (
            httpx.CloseError("close failed"),
            (
                "The connection to Langfuse at https://cloud.langfuse.com "
                "was interrupted. Try again."
            ),
        ),
        (
            httpx.RemoteProtocolError("peer closed connection"),
            (
                "The connection to Langfuse at https://cloud.langfuse.com "
                "was interrupted. Try again."
            ),
        ),
        (
            httpx.UnsupportedProtocol("missing scheme"),
            (
                "The Langfuse host URL isn't valid. It must start with "
                "https:// or http://."
            ),
        ),
        (
            httpx.InvalidURL("Invalid IPv6 address"),
            (
                "The Langfuse host URL isn't valid. It must start with "
                "https:// or http://."
            ),
        ),
        (
            ApiError(
                status_code=418,
                body=("<!DOCTYPE html><html><body>" + ("x" * 50) + "</body></html>"),
            ),
            "Langfuse at https://cloud.langfuse.com returned an error (418).",
        ),
        (
            ApiError(status_code=418, body={"message": "x" * 201}),
            "Langfuse at https://cloud.langfuse.com returned an error (418).",
        ),
    ],
)
def test_mapped_langfuse_failures_name_the_host(monkeypatch, exc, expected):
    monkeypatch.setenv("LANGFUSE_BASE_URL", "https://cloud.langfuse.com")
    mapped = api_module._translate_langfuse_error(exc)
    assert isinstance(mapped, SessionImportError)
    assert str(mapped) == expected
    assert "<!DOCTYPE" not in str(mapped)
    assert "<html" not in str(mapped).lower()


def test_tls_errors_use_the_certificate_message(monkeypatch):
    monkeypatch.setenv("LANGFUSE_BASE_URL", "https://cloud.langfuse.com")
    wrapped = httpx.ConnectError("tls failed")
    wrapped.__context__ = ssl.SSLCertVerificationError("CERTIFICATE_VERIFY_FAILED")
    mapped = api_module._translate_langfuse_error(wrapped)
    assert str(mapped) == (
        "Langfuse at https://cloud.langfuse.com presented a TLS certificate "
        "that could not be verified. Check the host's TLS certificate."
    )
    assert "host URL" not in str(mapped)


def test_certificate_verification_error_uses_the_certificate_message(monkeypatch):
    monkeypatch.setenv("LANGFUSE_BASE_URL", "https://cloud.langfuse.com")
    mapped = api_module._translate_langfuse_error(
        ssl.SSLCertVerificationError("CERTIFICATE_VERIFY_FAILED")
    )
    assert str(mapped) == (
        "Langfuse at https://cloud.langfuse.com presented a TLS certificate "
        "that could not be verified. Check the host's TLS certificate."
    )


def test_connect_error_with_plain_ssl_error_asks_about_https(monkeypatch):
    monkeypatch.setenv("LANGFUSE_BASE_URL", "https://cloud.langfuse.com")
    wrapped = httpx.ConnectError("tls failed")
    wrapped.__context__ = ssl.SSLError("WRONG_VERSION_NUMBER")
    mapped = api_module._translate_langfuse_error(wrapped)
    assert str(mapped) == (
        "Couldn't make a secure connection to Langfuse at "
        "https://cloud.langfuse.com. Check whether the host URL should start "
        "with https:// or http://."
    )
    assert "TLS certificate" not in str(mapped)
    assert "Couldn't reach" not in str(mapped)


def test_read_error_with_ssl_error_uses_the_interrupted_message(monkeypatch):
    monkeypatch.setenv("LANGFUSE_BASE_URL", "https://cloud.langfuse.com")
    wrapped = httpx.ReadError("connection dropped")
    wrapped.__context__ = ssl.SSLError("EOF occurred in violation of protocol")
    mapped = api_module._translate_langfuse_error(wrapped)
    assert str(mapped) == (
        "The connection to Langfuse at https://cloud.langfuse.com was "
        "interrupted. Try again."
    )


def test_timeouts_in_the_exception_chain_are_classified(monkeypatch):
    monkeypatch.setenv("LANGFUSE_BASE_URL", "https://cloud.langfuse.com")
    wrapped = RuntimeError("request failed")
    wrapped.__cause__ = httpx.ReadTimeout("timed out")
    mapped = api_module._translate_langfuse_error(wrapped)
    assert str(mapped) == (
        "Langfuse at https://cloud.langfuse.com took too long to respond. "
        "Try again, or import a shorter time window."
    )


def test_error_chain_walk_stops_on_cycles(monkeypatch):
    monkeypatch.setenv("LANGFUSE_BASE_URL", "https://cloud.langfuse.com")
    outer = RuntimeError("outer")
    inner = httpx.ReadTimeout("timed out")
    outer.__cause__ = inner
    inner.__context__ = outer
    mapped = api_module._translate_langfuse_error(outer)
    assert isinstance(mapped, SessionImportError)
    assert "took too long to respond" in str(mapped)


async def test_exhausted_rate_limits_use_the_clear_message(fake_langfuse, monkeypatch):
    monkeypatch.setenv("LANGFUSE_BASE_URL", "https://cloud.langfuse.com")

    async def sleep(_seconds):
        return None

    monkeypatch.setattr(asyncio, "sleep", sleep)
    fake_langfuse.trace_builders = [
        ApiError(status_code=429, body={"message": "Too Many Requests"})
        for _ in range(11)
    ]
    with pytest.raises(
        SessionImportError,
        match=r"^Langfuse kept rate-limiting the import from https://cloud\.langfuse\.com\.",
    ):
        await collect_payloads(fetch({"trace_ids": ["trace"]}))


@pytest.mark.parametrize("window", [False, True])
async def test_real_sdk_http_transport_deserializes_rich_trace_into_parser(
    monkeypatch, window
):
    requests = []
    root = {
        "id": "root",
        "traceId": "trace",
        "projectId": "project-1",
        "type": "SPAN",
        "startTime": "2026-07-24T10:00:00Z",
        "endTime": "2026-07-24T10:00:02Z",
        "isRootObservation": True,
        "sessionId": "conversation",
        "traceName": "Answer question",
        "name": "agent",
        "tags": ["release-test"],
        "release": "v5",
        "metadata": {"conversation_key": "x" * 200},
        "input": '{"question":"hello"}',
        "output": '{"answer":"world"}',
    }
    generation = {
        **root,
        "id": "llm",
        "parentObservationId": "root",
        "isRootObservation": False,
        "type": "GENERATION",
        "name": "model",
        "model": "gpt-5-nano",
        "input": '[{"role":"user","content":"hello"}]',
        "output": '{"content":"world"}',
        "modelParameters": {"temperature": 0.2},
        "usageDetails": {"input": 3, "output": 5},
        "costDetails": {"total": 0.001},
        "totalCost": 0.001,
        "promptName": "answer",
        "promptVersion": 2,
        "metadata": {"attributes": {"gen_ai.provider.name": "openai"}},
    }

    def respond(request):
        requests.append(request)
        assert request.method == "GET"
        assert request.url.path == "/api/public/v2/observations"
        params = request.url.params
        if "traceId" not in params:
            assert window
            assert params["fields"] == "core,basic"
            assert datetime.fromisoformat(params["fromStartTime"]) == datetime(
                2026, 7, 24, 10, tzinfo=UTC
            )
            assert datetime.fromisoformat(params["toStartTime"]) == datetime(
                2026, 7, 24, 11, tzinfo=UTC
            )
            return httpx.Response(200, json={"data": [root], "meta": {"cursor": None}})
        assert params["traceId"] == "trace"
        if params["fields"] == "core,metadata":
            assert params["expandMetadata"] == "conversation_key"
            minimal = {
                key: root[key]
                for key in ("id", "traceId", "projectId", "type", "startTime")
            }
            minimal["metadata"] = {"conversation_key": "x" * 300}
            return httpx.Response(
                200, json={"data": [minimal], "meta": {"cursor": None}}
            )
        assert set(params["fields"].split(",")) == {
            "core",
            "basic",
            "time",
            "io",
            "metadata",
            "model",
            "usage",
            "prompt",
            "trace_context",
        }
        assert set(params["expandMetadata"].split(",")) == {
            "attributes",
            "resourceAttributes",
        }
        assert (
            "parseIoAsJson" not in params
            and "orderBy" not in params
            and "filter" not in params
        )
        if "cursor" not in params:
            return httpx.Response(
                200, json={"data": [generation], "meta": {"cursor": "next"}}
            )
        assert params["cursor"] == "next"
        return httpx.Response(200, json={"data": [root], "meta": {"cursor": None}})

    async with httpx.AsyncClient(transport=httpx.MockTransport(respond)) as http:
        api = AsyncLangfuseAPI(
            base_url="https://langfuse.invalid",
            username="public",
            password="secret",
            httpx_client=http,
        )
        monkeypatch.setattr(
            api_module, "get_client", lambda: SimpleNamespace(async_api=api)
        )
        query = _WINDOW if window else {"trace_ids": ["trace"]}
        [session] = _sessions(await collect_payloads(fetch(query)))
    assert len(requests) == (4 if window else 3)
    assert session.external_id == "project-1:conversation"
    assert session.name == "Answer question"
    assert session.inputs["turns"][0]["inputs"] == {"question": "hello"}
    assert session.inputs["turns"][0]["outputs"] == {"answer": "world"}
    [node] = session.nodes[0].children
    assert node.inputs == [{"role": "user", "content": "hello"}]
    assert node.model == "gpt-5-nano"
    assert node.model_provider == "openai"
    assert node.tokens is not None
    assert node.tokens.input_tokens == 3 and node.tokens.output_tokens == 5
    assert node.cost == Decimal("0.001")
    assert node.model_params == {"temperature": 0.2}
    assert node.metadata["langfuse.prompt_name"] == "answer"
    assert node.metadata["langfuse.prompt_version"] == 2
    assert node.metadata["langfuse.trace.tags"] == ["release-test"]
    assert session.metadata["langfuse.releases"] == ["v5"]


async def test_short_custom_metadata_needs_only_one_read(fake_langfuse):
    row = build_observation_v2("root", "trace", metadata={"region": "eu"})
    fake_langfuse.observations = [row]

    trace = await fetch_trace("trace")

    assert trace.observations == [row]
    assert len(fake_langfuse.observation_calls) == 1


async def test_nested_join_metadata_expands_only_the_parent_key(fake_langfuse):
    root = build_observation_v2(
        "root", "trace", metadata={"customer": {"case": "x" * 200}, "region": "eu"}
    )
    expanded = build_observation_v2(
        "root", "trace", metadata={"customer": {"case": "x" * 300}}
    )
    fake_langfuse.observation_pages["trace"] = [
        build_observations_page([root]),
        build_observations_page([expanded]),
    ]

    trace = await fetch_trace("trace")

    assert trace.observations[0].metadata == {
        "customer": {"case": "x" * 300},
        "region": "eu",
    }
    assert fake_langfuse.observation_calls[-1]["expand_metadata"] == "customer"


async def test_custom_metadata_is_expanded_before_parser_join(fake_langfuse):
    attributes = {"model": "z" * 300}
    root = build_observation_v2(
        "root",
        "trace",
        input="question",
        metadata={"conversation_key": "x" * 200, "attributes": attributes},
    )
    child = build_observation_v2(
        "child",
        "trace",
        parent_id="root",
        output="answer",
        metadata={"note": "y" * 200},
    )
    expanded_root = build_observation_v2(
        "root", "trace", metadata={"conversation_key": "x" * 300}
    )
    expanded_child = build_observation_v2(
        "child", "trace", parent_id="root", metadata={"note": "y" * 300}
    )
    # A new observation appeared between the I/O read and the metadata read.
    extra = build_observation_v2("another", "trace", parent_id="root")
    fake_langfuse.observation_pages["trace"] = [
        build_observations_page([child], cursor="root"),
        build_observations_page([root]),
        build_observations_page([extra, expanded_root], cursor="child"),
        build_observations_page([expanded_child]),
    ]
    trace = await fetch_trace("trace")
    calls = fake_langfuse.observation_calls
    assert [call["cursor"] for call in calls] == [None, "root", None, "child"]
    assert all("io" in call["fields"].split(",") for call in calls[:2])
    assert all(call["fields"] == "core,metadata" for call in calls[2:])
    assert calls[-1]["expand_metadata"] == "conversation_key,note"
    fetched_child, fetched_root = trace.observations
    assert fetched_root.metadata == {
        "conversation_key": "x" * 300,
        "attributes": attributes,
    }
    assert fetched_child.metadata == {"note": "y" * 300}
    assert fetched_root.input == "question"
    assert fetched_child.output == "answer"
    [session] = list(
        parse(
            api_module.serialize_trace(trace), {"join_on": "metadata.conversation_key"}
        )
    )
    assert isinstance(session, ImportedSession)
    assert session.metadata["langfuse.session_id"] == "x" * 300


async def test_bulk_fetch_retries_a_shifted_metadata_snapshot_once(fake_langfuse):
    root = build_observation_v2("root", "trace", metadata={"join": "x" * 200})
    stable = root.model_copy(update={"metadata": {"join": "stable"}})
    fake_langfuse.observation_pages["trace"] = [
        build_observations_page([root]),
        build_observations_page([]),
        build_observations_page([stable]),
    ]

    [payload] = await collect_payloads(fetch({"trace_ids": ["trace"]}))
    [session] = list(parse(payload, {"join_on": "metadata.join"}))
    assert isinstance(session, ImportedSession)
    assert session.metadata["langfuse.session_id"] == "stable"
    assert len(fake_langfuse.observation_calls) == 3


async def test_missing_expanded_join_key_fails_instead_of_importing_a_truncated_id(
    fake_langfuse,
):
    root = build_observation_v2("root", "trace", metadata={"join": "x" * 200})
    fake_langfuse.observation_pages["trace"] = [
        build_observations_page([root]),
        build_observations_page([root.model_copy(update={"metadata": {}})]),
    ] * 2

    with pytest.raises(SessionImportError, match="metadata expansion"):
        await collect_payloads(fetch({"trace_ids": ["trace"]}))
    assert len(fake_langfuse.observation_calls) == 4


@pytest.mark.parametrize(
    "wire_value,expected",
    [
        ('{"key":[1,true]}', {"key": [1, True]}),
        ("[1,2]", [1, 2]),
        ('"hello"', "hello"),
        ("42", 42),
        ("true", True),
        ("null", None),
        ("plain text", "plain text"),
        (json.dumps('{"nested":1}'), '{"nested":1}'),
        (json.dumps("[1,2]"), "[1,2]"),
        (json.dumps('"quoted"'), '"quoted"'),
        (json.dumps("42"), "42"),
    ],
)
async def test_v2_raw_json_io_is_decoded_without_changing_file_parser(
    fake_langfuse, wire_value, expected
):
    fake_langfuse.observations = [
        build_observation_v2("root", "trace", input=wire_value, output=wire_value)
    ]
    [session] = _sessions(await collect_payloads(fetch({"trace_ids": ["trace"]})))
    assert session.inputs["turns"][0]["inputs"] == expected
    assert session.inputs["turns"][0]["outputs"] == expected
    assert session.nodes[0].inputs == expected
    assert session.nodes[0].outputs == expected


@pytest.mark.parametrize("child_after_until", [False, True])
async def test_window_resolves_session_context_missing_from_roots(
    fake_langfuse, child_after_until
):
    child_time = "2026-07-24T11:01:00Z" if child_after_until else "2026-07-24T10:02:00Z"
    fake_langfuse.observations = [
        build_observation_v2("root-a", "trace-a", start_time="2026-07-24T10:00:00Z"),
        build_observation_v2("root-b", "trace-b", start_time="2026-07-24T10:01:00Z"),
        build_observation_v2(
            "child-a",
            "trace-a",
            parent_id="root-a",
            session_id="conversation",
            start_time=child_time,
        ),
        build_observation_v2(
            "child-b",
            "trace-b",
            parent_id="root-b",
            session_id="conversation",
            start_time=child_time,
        ),
    ]
    async with aclosing(fetch({**_WINDOW, "concurrency": 1})) as payloads:
        # A capped consumer must receive all turns in its first payload.
        [session] = _sessions([await anext(payloads)])
        assert session.external_id == "project-1:conversation"
        assert session.metadata["langfuse.trace_ids"] == ["trace-a", "trace-b"]
        assert len(session.inputs["turns"]) == 2


async def test_ambiguous_application_roots_leave_trace_io_unknown(fake_langfuse):
    fake_langfuse.observations = [
        build_observation_v2(
            "first", "trace", is_root_observation=True, input='{"first":1}'
        ),
        build_observation_v2(
            "second", "trace", is_root_observation=True, input='{"second":2}'
        ),
    ]
    [session] = _sessions(await collect_payloads(fetch({"trace_ids": ["trace"]})))
    assert session.inputs["turns"][0]["inputs"] is None
    assert any(
        "2 root observations" in warning
        for warning in session.metadata["normalization_warnings"]
    )


@pytest.mark.parametrize(
    "session_ids,expected,requested",
    [
        (("A", "A", None), ["trace-0", "trace-1"], ["trace-0", "trace-1"]),
        (("A", None, "A"), ["trace-1"], ["trace-0", "trace-1"]),
    ],
)
async def test_capped_window_preserves_complete_session_release_order(
    fake_langfuse, session_ids, expected, requested
):
    _seed(fake_langfuse, *session_ids)
    async with aclosing(fetch({**_WINDOW, "concurrency": 1})) as payloads:
        [session] = _sessions([await anext(payloads)])
        assert session.metadata["langfuse.trace_ids"] == expected
    assert fake_langfuse.requested == requested
