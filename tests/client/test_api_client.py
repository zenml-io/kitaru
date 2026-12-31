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

import subprocess
import sys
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


def test_fresh_sdk_loads_only_requested_exports_and_resources() -> None:
    """Discovery must not import clients or bind unused resource classes."""
    script = """
import asyncio
import sys
import kitaru.client as sdk

discovered = set(dir(sdk))
assert set(sdk.__all__) <= discovered
assert not any(name.startswith("kitaru.client.") for name in sys.modules)
assert sdk.exceptions.APIError is sdk.APIError
assert sdk.references.__name__ == "kitaru.client.references"
assert sdk.resources.__name__ == "kitaru.client.resources"
assert {"exceptions", "references", "resources"} <= discovered
assert "kitaru.client.api_client" not in sys.modules
from kitaru.client import KitaruAPIClient

assert sdk.KitaruAPIClient is KitaruAPIClient
assert "kitaru.client.client" not in sys.modules
assert "kitaru.client.sync_client" not in sys.modules
client = KitaruAPIClient("https://example.test", api_key="test-key")
assert "sessions" in dir(client)
assert not any(name.startswith("kitaru.client.resources.") for name in sys.modules)
assert client.info is client.info
assert "kitaru.client.resources.info" in sys.modules
assert "kitaru.client.resources.sessions" not in sys.modules
asyncio.run(client.close())

from kitaru.client import *
assert all(globals()[name] is getattr(sdk, name) for name in sdk.__all__)
"""
    result = subprocess.run(
        [sys.executable, "-c", script], capture_output=True, text=True, timeout=15
    )
    assert result.returncode == 0, result.stderr


async def test_resource_requests_use_the_active_view() -> None:
    """Cached resources follow neither a parent nor a sibling's request options."""
    requests: list[tuple[str | None, str | None]] = []

    def handler(request: httpx.Request) -> httpx.Response:
        headers = request.headers
        requests.append((headers.get("Authorization"), headers.get("Prefer")))
        return httpx.Response(200, json={"items": [], "next_cursor": None})

    async with mock_api_client(handler) as client:
        await client.accounts.list()
        async with client.with_token("view-token") as token_view:
            await token_view.accounts.list()
            async with token_view.with_options(consistency="strong") as strong_view:
                await strong_view.accounts.list()
            await token_view.accounts.list()
        await client.accounts.list()

    assert requests == [
        (None, None),
        ("Bearer view-token", None),
        ("Bearer view-token", "consistency=strong"),
        ("Bearer view-token", None),
        (None, None),
    ]


def test_client_registers_every_resource() -> None:
    """Expose every endpoint group as an attribute on the client."""
    client = KitaruAPIClient("http://test")
    expected = {
        "accounts",
        "agents",
        "agent_versions",
        "analyses",
        "analyzers",
        "annotations",
        "api_keys",
        "auth",
        "blobs",
        "cohorts",
        "cohort_versions",
        "connections",
        "devices",
        "evaluations",
        "evaluators",
        "experiments",
        "experiment_runs",
        "importers",
        "imports",
        "info",
        "insights",
        "investigations",
        "jobs",
        "replays",
        "secrets",
        "service_accounts",
        "session_runs",
        "sessions",
        "tags",
        "tasks",
        "users",
        "workers",
    }
    assert expected <= set(dir(client))
    for name in expected:
        resource = getattr(client, name)
        assert type(resource).__module__ == f"kitaru.client.resources.{name}"
        assert resource is getattr(client, name)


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
