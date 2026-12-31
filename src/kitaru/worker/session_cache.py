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
from typing import NamedTuple
from weakref import WeakValueDictionary

from pydantic import TypeAdapter

from kitaru.api_models.v1.session import SessionDetailResponse
from kitaru.api_models.v1.session_node import SessionWithNodesResponse
from kitaru.client.api_client import KitaruAPIClient

_Key = tuple[str, uuid.UUID]
_SESSION_JSON = TypeAdapter(SessionWithNodesResponse)


class _Entry(NamedTuple):
    version: bytes
    content: bytes


def _get_version(session: SessionDetailResponse) -> bytes:
    """Identify a session revision, including linked data outside the session row."""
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
        self._locks: WeakValueDictionary[_Key, asyncio.Lock] = WeakValueDictionary()

    async def get(self, client: KitaruAPIClient, session_id: uuid.UUID) -> bytes:
        """Fetch a full session or reauthorize and validate a cached copy.

        Args:
            client: Client authenticated with this task's own token.
            session_id: Session the task will score.

        Returns:
            JSON bytes for a private copy in the task's work directory.
        """
        key = (client.base_url, session_id)
        lock = self._locks.setdefault(key, asyncio.Lock())
        # A cold read authorizes itself. Other evaluators can check their
        # grants and the current revision in parallel while the first fills.
        version = None
        if key in self._entries or lock.locked():
            current = await client.sessions.get(session_id, include_payloads=False)
            version = _get_version(current)

        async with lock:
            cached = self._entries.get(key)
            if cached is not None and cached.version == version:
                self._entries.move_to_end(key)
                return cached.content

            if cached is not None:
                self._size -= len(self._entries.pop(key).content)
            full = await client.sessions.get_with_nodes(session_id)
            if full.session.id != session_id:
                raise ValueError("The server returned a different session.")
            content = await asyncio.to_thread(_SESSION_JSON.dump_json, full)
            if len(content) <= self._max_bytes:
                while self._size + len(content) > self._max_bytes:
                    self._size -= len(self._entries.popitem(last=False)[1].content)
                self._entries[key] = _Entry(_get_version(full.session), content)
                self._size += len(content)
            return content
