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
"""Tests for the async analytics client."""

import asyncio
import json
import uuid

import httpx
import pytest

from kitaru.analytics.client import AnalyticsClient
from kitaru.analytics.source import (
    AnalyticsSource,
    EventContext,
    current_event_context,
)


def record_requests(client: AnalyticsClient) -> list[httpx.Request]:
    """Route the client's HTTP traffic to an in-memory recorder.

    Args:
        client: Client to reroute.

    Returns:
        List collecting every sent request.
    """
    requests: list[httpx.Request] = []

    def handler(request: httpx.Request) -> httpx.Response:
        requests.append(request)
        return httpx.Response(200)

    client._http = httpx.AsyncClient(
        base_url="https://analytics.test", transport=httpx.MockTransport(handler)
    )
    return requests


async def test_track_posts_message_batch() -> None:
    """Post a queued track message to the batch endpoint."""
    client = AnalyticsClient()
    requests = record_requests(client)
    user_id = uuid.uuid4()

    client.track(user_id, "Test event", {"key": "value"})
    await client.aclose()

    assert len(requests) == 1
    request = requests[0]
    assert request.url.path == "/batch"
    assert request.headers["Source-Context"] == "kitaru-python"
    assert request.headers["Content-Type"] == "application/json"
    assert json.loads(request.content) == [
        {
            "user_id": str(user_id),
            "event": "Test event",
            "properties": {"key": "value"},
            "type": "track",
            "debug": False,
        }
    ]


async def test_identify_posts_message_batch() -> None:
    """Post a queued identify message to the batch endpoint."""
    client = AnalyticsClient(debug=True)
    requests = record_requests(client)
    user_id = uuid.uuid4()

    client.identify(user_id, {"email": "alice@example.com"})
    await client.aclose()

    assert len(requests) == 1
    assert json.loads(requests[0].content) == [
        {
            "user_id": str(user_id),
            "traits": {"email": "alice@example.com"},
            "type": "identify",
            "debug": True,
        }
    ]


async def test_messages_grouped_by_source() -> None:
    """Send one request per source found in a batch."""
    client = AnalyticsClient()
    requests = record_requests(client)

    client.track(uuid.uuid4(), "Test event")
    token = current_event_context.set(EventContext(source=AnalyticsSource.UI))
    try:
        client.track(uuid.uuid4(), "Test event")
    finally:
        current_event_context.reset(token)
    await client.aclose()

    assert [request.headers["Source-Context"] for request in requests] == [
        "kitaru-python",
        "kitaru-ui",
    ]


async def test_disabled_client_posts_nothing() -> None:
    """Drop all messages when the client is disabled."""
    client = AnalyticsClient(enabled=False)
    requests = record_requests(client)

    client.track(uuid.uuid4(), "Test event")
    client.identify(uuid.uuid4())
    await client.aclose()

    assert requests == []


async def test_send_failure_is_swallowed() -> None:
    """Never raise when the analytics server rejects a batch."""
    client = AnalyticsClient()
    client._http = httpx.AsyncClient(
        base_url="https://analytics.test",
        transport=httpx.MockTransport(lambda request: httpx.Response(500)),
    )

    client.track(uuid.uuid4(), "Test event")
    await client.aclose()


async def test_set_context_merges_into_tracks_and_the_identify_server_id() -> None:
    """Merge the context into track properties and only the server id into traits."""
    client = AnalyticsClient()
    requests = record_requests(client)
    server_id = uuid.uuid4()

    client.set_context({"server_id": server_id, "environment": "docker"})
    client.track(uuid.uuid4(), "Test event", {"key": "value"})
    client.identify(uuid.uuid4(), {"email": "alice@example.com"})
    await client.aclose()

    track, identify = json.loads(requests[0].content)
    assert track["properties"] == {
        "key": "value",
        "server_id": str(server_id),
        "environment": "docker",
    }
    assert identify["traits"] == {
        "email": "alice@example.com",
        "server_id": str(server_id),
    }


async def test_identify_without_context_omits_the_server_id() -> None:
    """Leave the server id out of the traits when no context is set."""
    client = AnalyticsClient()
    requests = record_requests(client)

    client.identify(uuid.uuid4(), {"email": "alice@example.com"})
    await client.aclose()

    (identify,) = json.loads(requests[0].content)
    assert identify["traits"] == {"email": "alice@example.com"}


async def test_aclose_timeout_cancels_worker_and_closes_http_client() -> None:
    """Clean up the worker task and HTTP client when aclose is timed out."""
    started = asyncio.Event()
    never = asyncio.Event()

    class HangingTransport(httpx.AsyncBaseTransport):
        async def handle_async_request(self, request: httpx.Request) -> httpx.Response:
            started.set()
            await never.wait()
            return httpx.Response(200)

    client = AnalyticsClient()
    client._http = httpx.AsyncClient(
        base_url="https://analytics.test", transport=HangingTransport()
    )

    client.track(uuid.uuid4(), "Test event")
    await started.wait()

    with pytest.raises(TimeoutError):
        async with asyncio.timeout(0.05):
            await client.aclose()

    assert client._worker is not None
    assert client._worker.done()
    assert client._http.is_closed
