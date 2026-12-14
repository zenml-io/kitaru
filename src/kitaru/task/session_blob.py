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
"""Loading of normalized sessions through an uploaded blob."""

import gzip

import httpx

from kitaru.api_models.v1.session_node import (
    SessionIngestBlobItem,
    SessionIngestBlobRequest,
    SessionIngestRequest,
    SessionIngestResult,
)
from kitaru.client.api_client import KitaruAPIClient
from kitaru.client.exceptions import APIError

BLOB_CHUNK_MAX_SESSIONS = 2000
BLOB_CHUNK_MAX_NODES = 40_000
GZIP_MEDIA_TYPE = "application/gzip"
GZIP_COMPRESSION_LEVEL = 1


async def load_session_blob(
    client: KitaruAPIClient, entries: list[tuple[int, SessionIngestRequest]]
) -> list[SessionIngestResult] | None:
    """Upload sessions as one normalized blob and have the server load it.

    Args:
        client: API client.
        entries: Source line and ingest request per session.

    Raises:
        APIError: The upload failed, or the load failed for a reason other
            than a server without the load endpoint.

    Returns:
        Result per session in entry order, None when the server has no load
        endpoint.
    """
    lines = [
        SessionIngestBlobItem.model_construct(
            line=line, session=request.session, nodes=request.nodes
        ).model_dump_json(exclude_unset=True)
        for line, request in entries
    ]
    data = gzip.compress(
        ("\n".join(lines) + "\n").encode(), compresslevel=GZIP_COMPRESSION_LEVEL
    )
    blob = await client.blobs.upload(data, media_type=GZIP_MEDIA_TYPE)
    try:
        response = await client.sessions.ingest_blob(
            SessionIngestBlobRequest(blob_id=blob.id)
        )
    except APIError as exc:
        if exc.status_code in (httpx.codes.NOT_FOUND, httpx.codes.METHOD_NOT_ALLOWED):
            return None
        raise
    return response.results
