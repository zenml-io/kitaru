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
"""Worker-local, size-bounded cache of evaluator input sessions."""

import asyncio
import hashlib
import uuid
from collections import OrderedDict
from datetime import datetime
from typing import NamedTuple

from pydantic import BaseModel, ConfigDict

from kitaru.client.api_client import KitaruAPIClient

_Key = tuple[str, uuid.UUID]


class _Entry(NamedTuple):
    version: bytes
    content: bytes


class _SessionHeader(BaseModel):
    """Keep new metadata fields in the revision without decoding plugin DTOs."""

    model_config = ConfigDict(extra="allow", hide_input_in_errors=True)
    id: uuid.UUID
    updated: datetime


class _FullSessionHeader(BaseModel):
    """Read the session header without constructing node models."""

    model_config = ConfigDict(hide_input_in_errors=True)
    session: _SessionHeader


def _get_version(session_id: uuid.UUID, content: bytes, *, full: bool) -> bytes:
    """Identify a session revision, including linked data outside the session row."""
    session = (
        _FullSessionHeader.model_validate_json(content).session
        if full
        else _SessionHeader.model_validate_json(content)
    )
    if session.id != session_id:
        raise ValueError("The server returned a different session.")
    # Every node upsert stamps session.updated, even when the rollups don't
    # change. Tag edits and foreign keys cleared on deletion need not stamp it.
    metadata = session.model_dump_json(exclude={"inputs", "outputs"})
    return hashlib.sha256(metadata.encode()).digest()


class SessionCache:
    """Retain immutable full-session JSON for one worker registration."""

    def __init__(self, max_bytes: int = 64 * 1024 * 1024) -> None:
        """Initialize the cache.

        Args:
            max_bytes: Total retained JSON byte budget.
        """
        self._max_bytes = max_bytes
        self._size = 0
        self._entries: OrderedDict[_Key, _Entry] = OrderedDict()
        self._pending: dict[_Key, asyncio.Future[_Entry | None]] = {}

    async def get(self, client: KitaruAPIClient, session_id: uuid.UUID) -> bytes:
        """Fetch a full session or reauthorize and validate a cached copy.

        Args:
            client: Client authenticated with this task's own token.
            session_id: Session the task will score.

        Returns:
            JSON bytes for a private copy in the task's work directory.
        """
        key = (client.base_url, session_id)
        path = f"/api/v1/sessions/{session_id}"
        # Hold the pending result across this task's own grant check, even
        # when the response is too large to retain after the download.
        pending = self._pending.get(key)
        if pending is not None or key in self._entries:
            current = await client.request(
                "GET", path, params={"include_payloads": False}
            )
            version = await asyncio.to_thread(
                _get_version, session_id, current.content, full=False
            )
            pending = pending or self._pending.get(key)
            while pending is not None:
                shared = await asyncio.shield(pending)
                if shared is not None and shared.version == version:
                    return shared.content
                pending = self._pending.get(key)

            cached = self._entries.get(key)
            if cached is not None and cached.version == version:
                self._entries.move_to_end(key)
                return cached.content

            if cached is not None:
                self._size -= len(self._entries.pop(key).content)

        pending = self._pending[key] = asyncio.get_running_loop().create_future()
        entry = None
        try:
            response = await client.request("GET", f"{path}/full")
            content = response.content
            version = await asyncio.to_thread(
                _get_version, session_id, content, full=True
            )
            entry = _Entry(version, content)
            if len(content) <= self._max_bytes:
                while self._size + len(content) > self._max_bytes:
                    self._size -= len(self._entries.popitem(last=False)[1].content)
                self._entries[key] = entry
                self._size += len(content)
            return content
        finally:
            # A failed or canceled download lets another task try its own token.
            del self._pending[key]
            pending.set_result(entry)
