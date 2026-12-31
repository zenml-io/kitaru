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
"""Langfuse API error translation and fetch diagnostics."""

import asyncio
import ssl

import httpx
import pytest
from langfuse.api import UnauthorizedError
from langfuse.api.core import ApiError

import kitaru_langfuse_importer.api as api_module
from kitaru.task.importer import SessionImportError
from kitaru_langfuse_importer.api import fetch
from kitaru_langfuse_importer.errors import (
    get_configured_host,
    translate_langfuse_error,
)

from ..fetch_helpers import collect_payloads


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
    assert get_configured_host() == "https://example.com:8443/langfuse"


def test_configured_host_uses_langfuse_host_when_only_that_is_set(monkeypatch):
    monkeypatch.delenv("LANGFUSE_BASE_URL", raising=False)
    monkeypatch.setenv("LANGFUSE_HOST", "https://self-hosted.example")
    assert get_configured_host() == "https://self-hosted.example"


def test_configured_host_prefers_base_url_when_both_are_set(monkeypatch):
    monkeypatch.setenv("LANGFUSE_BASE_URL", "https://from-base.example")
    monkeypatch.setenv("LANGFUSE_HOST", "https://from-host.example")
    assert get_configured_host() == "https://from-base.example"


def test_configured_host_skips_empty_base_url(monkeypatch):
    monkeypatch.setenv("LANGFUSE_BASE_URL", "   ")
    monkeypatch.setenv("LANGFUSE_HOST", "https://self-hosted.example")
    assert get_configured_host() == "https://self-hosted.example"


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
    host = get_configured_host()
    assert host == "the configured host"
    assert raw not in host


async def test_unreachable_host_errors_name_the_configured_host(
    fake_langfuse, monkeypatch
):
    monkeypatch.setenv("LANGFUSE_BASE_URL", "https://langfuse.example.invalid")
    monkeypatch.setattr(api_module, "_TRANSIENT_BACKOFF_SECONDS", 0)
    fake_langfuse.trace_builders = [
        httpx.ConnectError("Name or service not known")
        for _ in range(api_module._TRANSIENT_RETRIES + 1)
    ]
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
    monkeypatch.setattr(api_module, "_TRANSIENT_BACKOFF_SECONDS", 0)
    fake_langfuse.trace_builders = [
        httpx.ConnectError("Name or service not known\x00hidden")
        for _ in range(api_module._TRANSIENT_RETRIES + 1)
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
    mapped = translate_langfuse_error(exc)
    assert isinstance(mapped, SessionImportError)
    assert str(mapped) == expected
    assert "<!DOCTYPE" not in str(mapped)
    assert "<html" not in str(mapped).lower()


def test_tls_errors_use_the_certificate_message(monkeypatch):
    monkeypatch.setenv("LANGFUSE_BASE_URL", "https://cloud.langfuse.com")
    wrapped = httpx.ConnectError("tls failed")
    wrapped.__context__ = ssl.SSLCertVerificationError("CERTIFICATE_VERIFY_FAILED")
    mapped = translate_langfuse_error(wrapped)
    assert str(mapped) == (
        "Langfuse at https://cloud.langfuse.com presented a TLS certificate "
        "that could not be verified. Check the host's TLS certificate."
    )
    assert "host URL" not in str(mapped)


def test_certificate_verification_error_uses_the_certificate_message(monkeypatch):
    monkeypatch.setenv("LANGFUSE_BASE_URL", "https://cloud.langfuse.com")
    mapped = translate_langfuse_error(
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
    mapped = translate_langfuse_error(wrapped)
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
    mapped = translate_langfuse_error(wrapped)
    assert str(mapped) == (
        "The connection to Langfuse at https://cloud.langfuse.com was "
        "interrupted. Try again."
    )


def test_timeouts_in_the_exception_chain_are_classified(monkeypatch):
    monkeypatch.setenv("LANGFUSE_BASE_URL", "https://cloud.langfuse.com")
    wrapped = RuntimeError("request failed")
    wrapped.__cause__ = httpx.ReadTimeout("timed out")
    mapped = translate_langfuse_error(wrapped)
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
    mapped = translate_langfuse_error(outer)
    assert isinstance(mapped, SessionImportError)
    assert "took too long to respond" in str(mapped)


async def test_exhausted_rate_limits_use_the_clear_message(fake_langfuse, monkeypatch):
    monkeypatch.setenv("LANGFUSE_BASE_URL", "https://cloud.langfuse.com")

    async def sleep(_seconds):
        return None

    monkeypatch.setattr(asyncio, "sleep", sleep)
    monkeypatch.setattr(api_module, "_RATE_LIMIT_RETRIES", 1)
    fake_langfuse.window_errors = [
        ApiError(status_code=429, body={"message": "Too Many Requests"})
        for _ in range(2)
    ]
    with pytest.raises(
        SessionImportError,
        match=r"^Langfuse kept rate-limiting the import from https://cloud\.langfuse\.com\.",
    ):
        await collect_payloads(fetch({"since": "2020-01-01T00:00:00Z"}))
