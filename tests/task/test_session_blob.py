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
"""Tests for loading normalized sessions through an uploaded blob."""

import gzip
import uuid
from types import SimpleNamespace
from typing import Any, cast

import httpx
import pytest

from kitaru.api_models.v1.session import SessionCreateRequest, SessionOrigin
from kitaru.api_models.v1.session_node import (
    SessionIngestBatchResponse,
    SessionIngestBlobItem,
    SessionIngestBlobRequest,
    SessionIngestOutcome,
    SessionIngestRequest,
    SessionIngestResult,
)
from kitaru.client.api_client import KitaruAPIClient
from kitaru.client.exceptions import APIError
from kitaru.task.session_blob import GZIP_MEDIA_TYPE, load_session_blob


class _Client:
    """Fake client recording the upload and the load request."""

    def __init__(self, load_error: APIError | None = None) -> None:
        self.uploads: list[tuple[bytes, str]] = []
        self.requests: list[SessionIngestBlobRequest] = []
        self.blob_id = uuid.uuid4()
        self.upload_error: APIError | None = None
        self._load_error = load_error

        async def upload(content: bytes, media_type: str) -> Any:
            if self.upload_error is not None:
                raise self.upload_error
            self.uploads.append((content, media_type))
            return SimpleNamespace(id=self.blob_id)

        async def ingest_blob(
            request: SessionIngestBlobRequest,
        ) -> SessionIngestBatchResponse:
            self.requests.append(request)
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
            SimpleNamespace(
                blobs=SimpleNamespace(upload=upload),
                sessions=SimpleNamespace(ingest_blob=ingest_blob),
            ),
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


async def test_load_session_blob_uploads_gzipped_lines_and_loads_the_blob() -> None:
    """Upload one gzip line per session and ask the server to load the blob."""
    fake = _Client()
    results = await load_session_blob(fake.client, _entries())
    assert results is not None
    assert len(results) == 2
    [(content, media_type)] = fake.uploads
    assert media_type == GZIP_MEDIA_TYPE
    items = [
        SessionIngestBlobItem.model_validate_json(line)
        for line in gzip.decompress(content).splitlines()
    ]
    assert [(item.line, item.session.external_id) for item in items] == [
        (3, "a"),
        (7, "b"),
    ]
    assert fake.requests == [SessionIngestBlobRequest(blob_id=fake.blob_id)]


@pytest.mark.parametrize(
    "status", [httpx.codes.NOT_FOUND, httpx.codes.METHOD_NOT_ALLOWED]
)
async def test_load_session_blob_returns_none_without_a_load_endpoint(
    status: int,
) -> None:
    """Report a server without the load endpoint as None."""
    fake = _Client(load_error=APIError(status, "missing"))
    assert await load_session_blob(fake.client, _entries()) is None


async def test_load_session_blob_raises_other_load_errors() -> None:
    """Propagate a load failure that is not a missing endpoint."""
    fake = _Client(load_error=APIError(httpx.codes.INTERNAL_SERVER_ERROR, "boom"))
    with pytest.raises(APIError, match="boom"):
        await load_session_blob(fake.client, _entries())


async def test_load_session_blob_raises_upload_errors() -> None:
    """Propagate an upload failure, a missing upload route is not a missing load."""
    fake = _Client()
    fake.upload_error = APIError(httpx.codes.NOT_FOUND, "missing")
    with pytest.raises(APIError, match="missing"):
        await load_session_blob(fake.client, _entries())
    assert fake.requests == []
