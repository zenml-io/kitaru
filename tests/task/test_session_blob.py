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
"""Tests for direct compressed bulk session ingestion on the worker."""

import gzip
from types import SimpleNamespace
from typing import cast

import httpx
import pytest

from kitaru.api_models.v1.session import SessionCreateRequest, SessionOrigin
from kitaru.api_models.v1.session_node import (
    SessionIngestBatchResponse,
    SessionIngestBulkItem,
    SessionIngestOutcome,
    SessionIngestRequest,
    SessionIngestResult,
)
from kitaru.client.api_client import KitaruAPIClient
from kitaru.client.exceptions import APIError
from kitaru.task.session_bulk import ingest_session_bulk


class _Client:
    """Fake client recording direct bulk ingest requests."""

    def __init__(self, load_error: APIError | None = None) -> None:
        self.payloads: list[tuple[bytes, bool]] = []
        self._load_error = load_error

        async def ingest_bulk(
            payload: bytes, *, compressed: bool = True
        ) -> SessionIngestBatchResponse:
            self.payloads.append((payload, compressed))
            if self._load_error is not None:
                raise self._load_error
            return SessionIngestBatchResponse(
                results=[
                    SessionIngestResult(outcome=SessionIngestOutcome.CREATED)
                    for _ in range(2)
                ]
            )

        self.client = cast(
            KitaruAPIClient,
            SimpleNamespace(sessions=SimpleNamespace(ingest_bulk=ingest_bulk)),
        )


def _entries() -> list[tuple[int, SessionIngestRequest]]:
    """Build the entries of two sessions on non-consecutive source lines."""
    return [
        (
            line,
            SessionIngestRequest(
                session=SessionCreateRequest(
                    origin=SessionOrigin.IMPORTED,
                    inputs=None,
                    outputs=None,
                    external_id=external_id,
                ),
                nodes=[],
            ),
        )
        for line, external_id in ((3, "a"), (7, "b"))
    ]


async def test_ingest_session_bulk_sends_gzipped_lines_directly() -> None:
    """Send one gzipped NDJSON line per session without a separate blob upload."""
    fake = _Client()
    results = await ingest_session_bulk(fake.client, _entries())
    assert results is not None
    assert len(results) == 2
    [(content, compressed)] = fake.payloads
    assert compressed is True
    items = [
        SessionIngestBulkItem.model_validate_json(line)
        for line in gzip.decompress(content).splitlines()
    ]
    assert [(item.line, item.session.external_id) for item in items] == [
        (3, "a"),
        (7, "b"),
    ]


@pytest.mark.parametrize(
    ("status", "detail"),
    [
        (httpx.codes.NOT_FOUND, "Not Found"),
        (httpx.codes.METHOD_NOT_ALLOWED, "Method Not Allowed"),
    ],
)
async def test_ingest_session_bulk_returns_none_without_endpoint(
    status: int, detail: str
) -> None:
    """Report a server without the bulk endpoint as None."""
    fake = _Client(load_error=APIError(status, detail))
    assert await ingest_session_bulk(fake.client, _entries()) is None


async def test_ingest_session_bulk_propagates_domain_404_and_other_errors() -> None:
    """Propagate domain 404s and 5xx errors instead of disabling bulk mode."""
    fake_domain_404 = _Client(
        load_error=APIError(httpx.codes.NOT_FOUND, "Task abc was not found")
    )
    with pytest.raises(APIError, match="Task abc"):
        await ingest_session_bulk(fake_domain_404.client, _entries())

    fake_500 = _Client(load_error=APIError(httpx.codes.INTERNAL_SERVER_ERROR, "boom"))
    with pytest.raises(APIError, match="boom"):
        await ingest_session_bulk(fake_500.client, _entries())
