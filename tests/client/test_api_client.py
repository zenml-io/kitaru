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
"""Retry and idempotency tests for the API client."""

import gzip
import uuid
import zlib
from collections.abc import AsyncIterator, Callable
from pathlib import Path

import httpx
import pytest

from kitaru.client.api_client import KitaruAPIClient
from kitaru.client.credential_store import CredentialStore
from kitaru.client.exceptions import (
    APIError,
    InvalidServerResponseError,
    NotFoundError,
    ResponseTooLargeError,
    ServerError,
)
from kitaru.transport import IDEMPOTENCY_KEY_HEADER, RetryTransport


def mock_api_client(
    handler: Callable[[httpx.Request], httpx.Response], retries: int = 3
) -> KitaruAPIClient:
    """Build an SDK client routed to a scripted transport.

    Args:
        handler: Handler producing the response for each request.
        retries: Retry count for failed requests.

    Returns:
        Client wired to a mock transport.
    """
    client = KitaruAPIClient(base_url="http://test")
    client._http = httpx.AsyncClient(
        transport=RetryTransport(
            httpx.MockTransport(handler), retries=retries, backoff=0.0
        ),
        base_url="http://test",
        headers=client._http.headers,
    )
    return client


class TrackingStream(httpx.AsyncByteStream):
    """Yield scripted chunks while recording how far a response was read."""

    def __init__(self, chunks: list[bytes]) -> None:
        self.chunks = chunks
        self.yielded = 0

    async def __aiter__(self) -> AsyncIterator[bytes]:
        for chunk in self.chunks:
            self.yielded += 1
            yield chunk


async def test_retries_transport_error() -> None:
    """Retry a transport error and return the eventual response."""
    requests: list[httpx.Request] = []

    def handler(request: httpx.Request) -> httpx.Response:
        requests.append(request)
        if len(requests) == 1:
            raise httpx.ConnectError("connection refused", request=request)
        return httpx.Response(200, json={})

    client = mock_api_client(handler)
    response = await client.request("GET", "/api/v1/accounts")
    assert response.status_code == 200
    assert len(requests) == 2


async def test_retries_retryable_status_with_same_idempotency_key() -> None:
    """Retry a retryable status and reuse the idempotency key."""
    requests: list[httpx.Request] = []

    def handler(request: httpx.Request) -> httpx.Response:
        requests.append(request)
        if len(requests) == 1:
            return httpx.Response(503)
        return httpx.Response(200, json={})

    client = mock_api_client(handler)
    response = await client.request("POST", "/api/v1/users", json={"name": "alice"})
    assert response.status_code == 200
    assert len(requests) == 2
    keys = {request.headers[IDEMPOTENCY_KEY_HEADER] for request in requests}
    assert len(keys) == 1


async def test_no_retry_on_client_error() -> None:
    """Surface a non-retryable status without retrying."""
    requests: list[httpx.Request] = []

    def handler(request: httpx.Request) -> httpx.Response:
        requests.append(request)
        return httpx.Response(404, json={"detail": "not found"})

    client = mock_api_client(handler)
    with pytest.raises(NotFoundError):
        await client.request("GET", "/api/v1/accounts")
    assert len(requests) == 1


async def test_html_success_response_raises_a_typed_error() -> None:
    """Surface a success response carrying an HTML page as a typed error."""

    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(
            200,
            headers={"Content-Type": "text/html; charset=utf-8"},
            text="<!doctype html><html></html>",
        )

    client = mock_api_client(handler)
    with pytest.raises(InvalidServerResponseError) as exc_info:
        await client.request("GET", "/api/v1/info")
    assert "GET /api/v1/info" in str(exc_info.value)


async def test_bounded_response_rejects_declared_length_before_reading() -> None:
    """Reject an oversized Content-Length without consuming the body."""
    stream = TrackingStream([b"not read"])

    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(
            200,
            headers={"Content-Length": "100"},
            stream=stream,
        )

    client = mock_api_client(handler)
    with pytest.raises(ResponseTooLargeError) as exc_info:
        await client.experiments.get(uuid.uuid4(), max_bytes=10)

    assert exc_info.value.max_bytes == 10
    assert exc_info.value.content_length == 100
    assert stream.yielded == 0


async def test_bounded_response_ignores_encoded_declared_length() -> None:
    """Bound an encoded response by decoded bytes, not its declared length."""
    decoded = b"ok"
    encoded = gzip.compress(decoded)
    stream = TrackingStream([encoded])

    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(
            200,
            headers={
                "Content-Encoding": "gzip",
                "Content-Length": str(len(encoded)),
            },
            stream=stream,
        )

    assert len(encoded) > len(decoded)
    client = mock_api_client(handler)
    response = await client.request(
        "GET", "/api/v1/info", max_response_bytes=len(decoded)
    )

    assert response.content == decoded
    assert stream.yielded == 1


async def test_bounded_response_caps_decompression_before_materializing_chunk(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Reject a compressed expansion without using HTTPX's unbounded decoder."""
    decoded = b"x" * (1024 * 1024)
    encoded = gzip.compress(decoded)
    stream = TrackingStream([encoded])

    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(
            200,
            headers={"Content-Encoding": "gzip"},
            stream=stream,
        )

    async def reject_unbounded_decoder(
        response: httpx.Response, chunk_size: int | None = None
    ) -> AsyncIterator[bytes]:
        raise AssertionError("bounded responses must not use aiter_bytes")
        yield b""  # pragma: no cover

    monkeypatch.setattr(httpx.Response, "aiter_bytes", reject_unbounded_decoder)
    assert len(encoded) < 4096
    client = mock_api_client(handler)

    with pytest.raises(ResponseTooLargeError) as exc_info:
        await client.request("GET", "/api/v1/info", max_response_bytes=4096)

    assert exc_info.value.max_bytes == 4096
    assert stream.yielded == 1


async def test_bounded_response_stops_chunked_body_at_limit() -> None:
    """Stop a response with no declared length at the first oversized chunk."""
    stream = TrackingStream([b"1234", b"56", b"not read"])

    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(200, stream=stream)

    client = mock_api_client(handler)
    with pytest.raises(ResponseTooLargeError) as exc_info:
        await client.blobs.download(uuid.uuid4(), max_bytes=5)

    assert exc_info.value.max_bytes == 5
    assert exc_info.value.content_length is None
    assert stream.yielded == 2


async def test_bounded_response_returns_decoded_json() -> None:
    """Return decoded content without asking HTTPX to decompress it twice."""
    content = gzip.compress(b'{"ok":true}')

    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(
            200,
            headers={
                "Content-Encoding": "gzip",
                "Content-Length": str(len(content)),
                "Content-Type": "application/json",
            },
            stream=TrackingStream([content]),
        )

    client = mock_api_client(handler)
    response = await client.request("GET", "/api/v1/info", max_response_bytes=100)

    assert response.json() == {"ok": True}
    assert "Content-Encoding" not in response.headers
    assert response.headers["Content-Length"] == str(len(b'{"ok":true}'))


async def test_bounded_response_decodes_concatenated_gzip_members() -> None:
    """Decode every gzip member within one cumulative response limit."""
    decoded = b'{"ok":true}'
    content = gzip.compress(b'{"ok":') + gzip.compress(b"true}")

    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(
            200,
            headers={
                "Content-Encoding": "gzip",
                "Content-Type": "application/json",
            },
            stream=TrackingStream([content]),
        )

    client = mock_api_client(handler)
    response = await client.request(
        "GET", "/api/v1/info", max_response_bytes=len(decoded)
    )

    assert response.content == decoded
    assert response.json() == {"ok": True}


async def test_bounded_response_caps_output_across_gzip_members() -> None:
    """Apply one decoded-byte limit across every member in a gzip response."""
    content = gzip.compress(b"1234") + gzip.compress(b"5678")

    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(
            200,
            headers={"Content-Encoding": "gzip"},
            stream=TrackingStream([content]),
        )

    client = mock_api_client(handler)
    with pytest.raises(ResponseTooLargeError) as exc_info:
        await client.request("GET", "/api/v1/info", max_response_bytes=6)

    assert exc_info.value.max_bytes == 6


async def test_bounded_response_rejects_truncated_compressed_body() -> None:
    """Reject compressed content that never reaches its stream end marker."""
    content = gzip.compress(b'{"ok":true}')[:-8]
    stream = TrackingStream([content])

    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(
            200,
            headers={"Content-Encoding": "gzip"},
            stream=stream,
        )

    client = mock_api_client(handler)
    with pytest.raises(httpx.DecodingError, match="Truncated compressed response"):
        await client.request("GET", "/api/v1/info", max_response_bytes=100)

    assert stream.yielded == 1


@pytest.mark.parametrize("raw", [False, True])
async def test_bounded_response_decodes_deflate(raw: bool) -> None:
    """Decode zlib-wrapped and raw deflate responses within the limit."""
    decoded = b'{"ok":true}'
    if raw:
        compressor = zlib.compressobj(wbits=-zlib.MAX_WBITS)
        encoded = compressor.compress(decoded) + compressor.flush()
    else:
        encoded = zlib.compress(decoded)

    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(
            200,
            headers={
                "Content-Encoding": "Deflate",
                "Content-Type": "application/json",
            },
            stream=TrackingStream([encoded]),
        )

    client = mock_api_client(handler)
    response = await client.request(
        "GET", "/api/v1/info", max_response_bytes=len(decoded)
    )

    assert response.json() == {"ok": True}
    assert "Content-Encoding" not in response.headers


async def test_bounded_response_rejects_unsupported_encoding_before_reading() -> None:
    """Fail closed when a response encoding has no bounded decoder."""
    stream = TrackingStream([b"not read"])

    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(
            200,
            headers={"Content-Encoding": "br"},
            stream=stream,
        )

    client = mock_api_client(handler)
    with pytest.raises(InvalidServerResponseError):
        await client.request("GET", "/api/v1/info", max_response_bytes=100)

    assert stream.yielded == 0


async def test_raises_after_retries_exhausted() -> None:
    """Raise the typed error once every retry attempt failed."""
    requests: list[httpx.Request] = []

    def handler(request: httpx.Request) -> httpx.Response:
        requests.append(request)
        return httpx.Response(503, json={"detail": "unavailable"})

    client = mock_api_client(handler, retries=2)
    with pytest.raises(ServerError) as exc_info:
        await client.request("GET", "/api/v1/accounts")
    assert exc_info.value.status_code == 503
    assert len(requests) == 3


async def test_raises_transport_error_after_retries_exhausted() -> None:
    """Raise the transport error once every retry attempt failed."""
    requests: list[httpx.Request] = []

    def handler(request: httpx.Request) -> httpx.Response:
        requests.append(request)
        raise httpx.ConnectError("connection refused", request=request)

    client = mock_api_client(handler, retries=2)
    with pytest.raises(httpx.ConnectError):
        await client.request("GET", "/api/v1/accounts")
    assert len(requests) == 3


async def test_fresh_idempotency_key_per_request() -> None:
    """Send a new idempotency key for each logical request."""
    requests: list[httpx.Request] = []

    def handler(request: httpx.Request) -> httpx.Response:
        requests.append(request)
        return httpx.Response(200, json={})

    client = mock_api_client(handler)
    await client.request("POST", "/api/v1/users", json={"name": "alice"})
    await client.request("POST", "/api/v1/users", json={"name": "bob"})
    keys = {request.headers[IDEMPOTENCY_KEY_HEADER] for request in requests}
    assert len(keys) == 2


async def test_normalizes_explicit_idempotency_key() -> None:
    """Normalize an explicit idempotency key before sending it."""
    requests: list[httpx.Request] = []

    def handler(request: httpx.Request) -> httpx.Response:
        requests.append(request)
        return httpx.Response(200, json={})

    client = mock_api_client(handler)
    await client.request(
        "POST",
        "/api/v1/users",
        json={"name": "alice"},
        idempotency_key=" caller-key ",
    )
    assert requests[0].headers[IDEMPOTENCY_KEY_HEADER] == "caller-key"


@pytest.mark.parametrize("key", [" ", "line\nbreak", "clé", "a" * 256])
async def test_rejects_invalid_explicit_idempotency_key(key: str) -> None:
    """Reject an invalid explicit idempotency key before sending a request."""
    requests: list[httpx.Request] = []

    def handler(request: httpx.Request) -> httpx.Response:
        requests.append(request)
        return httpx.Response(200, json={})

    client = mock_api_client(handler)
    with pytest.raises(APIError, match="Invalid idempotency_key") as exc_info:
        await client.request(
            "POST",
            "/api/v1/users",
            json={"name": "alice"},
            idempotency_key=key,
        )
    assert exc_info.value.status_code == 400
    assert requests == []


async def test_idempotency_key_stamped_only_for_post() -> None:
    """Stamp the idempotency key for POST, not other methods."""
    requests: list[httpx.Request] = []

    def handler(request: httpx.Request) -> httpx.Response:
        requests.append(request)
        return httpx.Response(200, json={})

    client = mock_api_client(handler)
    await client.request("GET", "/api/v1/accounts")
    await client.request("PUT", "/api/v1/accounts/1")
    await client.request("DELETE", "/api/v1/accounts/1")
    await client.request("POST", "/api/v1/users", json={"name": "alice"})
    await client.request("PATCH", "/api/v1/users/1", json={"name": "alice"})
    methods = {
        request.method: IDEMPOTENCY_KEY_HEADER in request.headers
        for request in requests
    }
    assert methods == {
        "GET": False,
        "PUT": False,
        "DELETE": False,
        "POST": True,
        "PATCH": False,
    }


async def test_no_retry_for_streaming_request_body() -> None:
    """Send a request with a non-replayable body exactly once."""
    requests: list[httpx.Request] = []

    def handler(request: httpx.Request) -> httpx.Response:
        requests.append(request)
        return httpx.Response(503)

    async def body() -> AsyncIterator[bytes]:
        yield b"chunk"

    async with httpx.AsyncClient(
        transport=RetryTransport(httpx.MockTransport(handler), backoff=0.0),
        base_url="http://test",
    ) as http:
        response = await http.post("/api/v1/blobs", content=body())
    assert response.status_code == 503
    assert len(requests) == 1


def test_client_registers_every_resource() -> None:
    """Expose every endpoint group as an attribute on the client."""
    client = KitaruAPIClient("http://test")
    expected = {
        "accounts",
        "agents",
        "agent_versions",
        "api_keys",
        "auth",
        "blobs",
        "cohorts",
        "cohort_versions",
        "devices",
        "evaluations",
        "evaluators",
        "experiments",
        "experiment_runs",
        "importers",
        "imports",
        "info",
        "jobs",
        "replays",
        "secrets",
        "session_runs",
        "sessions",
        "tags",
        "tasks",
        "workers",
    }
    assert expected <= vars(client).keys()


def test_conflicting_auth_inputs_are_rejected(tmp_path: Path) -> None:
    """Raise ValueError when both an API key and a credential store are supplied."""
    store = CredentialStore(path=tmp_path / "credentials.json")
    with pytest.raises(ValueError):
        KitaruAPIClient("http://test", api_key="key", credential_store=store)


async def test_closing_a_view_keeps_the_shared_transport_open() -> None:
    """Close a token view without closing the transport it shares."""

    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(200, json={})

    client = mock_api_client(handler)
    view = client.with_token("view-token")

    async with view:
        pass
    response = await client.request("GET", "/api/v1/accounts")

    assert response.status_code == 200
    await client.close()


async def test_view_authenticates_with_its_own_token() -> None:
    """Send the view's bearer token instead of the parent client's."""
    tokens: list[str | None] = []

    def handler(request: httpx.Request) -> httpx.Response:
        header = request.headers.get("Authorization")
        tokens.append(header.removeprefix("Bearer ") if header else None)
        return httpx.Response(200, json={})

    client = mock_api_client(handler)
    view = client.with_token("view-token")

    await client.request("GET", "/api/v1/accounts")
    await view.request("GET", "/api/v1/accounts")

    assert tokens == [None, "view-token"]


async def test_streaming_response_is_not_consumed() -> None:
    """Return a successful response with its stream unread."""

    async def chunks() -> AsyncIterator[bytes]:
        yield b"first"
        yield b"second"

    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(200, content=chunks())

    async with (
        httpx.AsyncClient(
            transport=RetryTransport(httpx.MockTransport(handler), backoff=0.0),
            base_url="http://test",
        ) as http,
        http.stream("GET", "/api/v1/events") as response,
    ):
        collected = [chunk async for chunk in response.aiter_bytes()]
    assert collected == [b"first", b"second"]


async def test_with_options_view_sends_the_prefer_header() -> None:
    """Send the strong consistency preference only through the view."""
    prefers: list[str | None] = []

    def handler(request: httpx.Request) -> httpx.Response:
        prefers.append(request.headers.get("Prefer"))
        return httpx.Response(200, json={})

    client = mock_api_client(handler)
    view = client.with_options(consistency="strong")

    await client.request("GET", "/api/v1/accounts")
    await view.request("GET", "/api/v1/accounts")

    assert prefers == [None, "consistency=strong"]
    await client.close()


async def test_closing_a_with_options_view_keeps_the_parent_usable() -> None:
    """Close a strong consistency view without closing what it shares."""

    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(200, json={})

    client = mock_api_client(handler)
    view = client.with_token("view-token").with_options(consistency="strong")

    async with view:
        pass
    response = await client.request("GET", "/api/v1/accounts")

    assert response.status_code == 200
    await client.close()
