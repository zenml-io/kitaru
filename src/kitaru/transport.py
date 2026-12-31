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
"""Retrying HTTP transport."""

import asyncio
import gzip
import random
import re
import uuid
from typing import ClassVar

import httpx
from httpx._utils import get_environment_proxies

IDEMPOTENCY_KEY_HEADER = "Idempotency-Key"
MAX_GZIP_BYTES = 8 * 1024 * 1024
_MIN_GZIP_BYTES = 64 * 1024
_TRACE_PATH = re.compile(r"/api/v1/sessions/(?:ingest|[^/]+/nodes)")
_IDEMPOTENT_METHODS = {"POST"}


def is_trace_upload(method: str, path: str) -> bool:
    """Return whether this endpoint accepts a gzip-compressed JSON body.

    Args:
        method: HTTP method.
        path: Request path relative to the server root.

    Returns:
        True for initial session ingestion or a batch of nodes.
    """
    return method == "POST" and _TRACE_PATH.fullmatch(path) is not None


async def _compress_request(request: httpx.Request) -> httpx.Request:
    """Compress the exact bytes httpx encoded, preserving the original for retries."""
    if "content-encoding" in request.headers or not (
        _MIN_GZIP_BYTES <= len(request.content) <= MAX_GZIP_BYTES
    ):
        return request
    packed = await asyncio.to_thread(
        gzip.compress, request.content, compresslevel=1, mtime=0
    )
    if len(packed) >= len(request.content):
        return request
    headers = request.headers.copy()
    headers["content-encoding"] = "gzip"
    headers["content-length"] = str(len(packed))
    return httpx.Request(
        request.method,
        request.url,
        content=packed,
        headers=headers,
        extensions=request.extensions,
    )


async def _rejects_gzip(response: httpx.Response) -> bool:
    """Recognize older servers that rejected gzip before route execution."""
    if response.status_code != 400:
        return response.status_code == 415
    await response.aread()
    try:
        detail = response.json()
    except ValueError:
        return False
    return (
        isinstance(detail, dict)
        and detail.get("detail") == "There was an error parsing the body"
    )


class RetryTransport(httpx.AsyncBaseTransport):
    """Retrying HTTP transport."""

    _RETRY_STATUS_CODES: ClassVar[set[int]] = {408, 429, 502, 503, 504}

    def __init__(
        self,
        transport: httpx.AsyncBaseTransport,
        retries: int = 3,
        backoff: float = 0.5,
    ) -> None:
        """Initialize the transport.

        Args:
            transport: Transport sending the requests.
            retries: Retry count for failed requests.
            backoff: Base backoff delay in seconds.
        """
        self._transport = transport
        self._retries = retries
        self._backoff_seconds = backoff

    async def handle_async_request(self, request: httpx.Request) -> httpx.Response:
        """Send a request, retrying transport errors and retryable statuses.

        Requests with a non-replayable body are sent exactly once. POST
        requests carry an idempotency key held stable across attempts.

        Args:
            request: Request to send.

        Returns:
            HTTP response.
        """
        if request.method in _IDEMPOTENT_METHODS:
            request.headers.setdefault(IDEMPOTENCY_KEY_HEADER, str(uuid.uuid4()))
        replayable = self._is_replayable(request)
        retries = self._retries if replayable else 0
        original = request
        if replayable and request.extensions.get("kitaru.gzip"):
            request = await _compress_request(request)
        attempt = 0
        while True:
            try:
                response = await self._transport.handle_async_request(request)
            except httpx.TransportError:
                if attempt == retries:
                    raise
            else:
                # The format fallback shares the retry budget and idempotency key.
                if request is not original and await _rejects_gzip(response):
                    await response.aclose()
                    request = original
                    request.extensions.pop("kitaru.gzip", None)
                    continue
                if (
                    attempt == retries
                    or response.status_code not in self._RETRY_STATUS_CODES
                ):
                    return response
                await response.aclose()
            await self._backoff(attempt)
            attempt += 1

    async def aclose(self) -> None:
        """Close the wrapped transport."""
        await self._transport.aclose()

    @staticmethod
    def _is_replayable(request: httpx.Request) -> bool:
        # A streaming body is consumed by the first attempt, so a retry would
        # resend it empty. In-memory bodies expose their bytes through
        # content, while streaming bodies raise RequestNotRead.
        try:
            _ = request.content
        except httpx.RequestNotRead:
            return False
        return True

    async def _backoff(self, index: int) -> None:
        base = self._backoff_seconds
        await asyncio.sleep(base * (2**index) + random.uniform(0, base))


def build_async_client(
    base_url: str,
    headers: dict[str, str],
    timeout: float,
    retries: int,
    pool_size: int,
) -> httpx.AsyncClient:
    """Build a retrying HTTP client the way this SDK builds them.

    Args:
        base_url: Base URL requests are sent relative to.
        headers: Headers sent on every request.
        timeout: Request timeout in seconds.
        retries: Retry count for failed requests.
        pool_size: Connection pool size.

    Returns:
        HTTP client wrapped in a retrying transport.
    """
    limits = httpx.Limits(
        max_connections=pool_size, max_keepalive_connections=pool_size
    )
    # Mount the environment proxies explicitly because httpx ignores them
    # when a custom transport is passed.
    mounts: dict[str, httpx.AsyncBaseTransport | None] = {
        pattern: RetryTransport(
            httpx.AsyncHTTPTransport(limits=limits, proxy=proxy), retries=retries
        )
        if proxy
        else None
        for pattern, proxy in get_environment_proxies().items()
    }
    return httpx.AsyncClient(
        base_url=base_url,
        headers=headers,
        timeout=timeout,
        transport=RetryTransport(
            httpx.AsyncHTTPTransport(limits=limits), retries=retries
        ),
        mounts=mounts,
    )
