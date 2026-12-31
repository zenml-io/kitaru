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
"""Blob data store backed by S3."""

import asyncio
import hashlib
from collections import OrderedDict
from collections.abc import Mapping, Sequence
from typing import Any

import obstore
from obstore.store import S3Store

from kitaru.server.blob_storage_settings import S3BlobStorageSettings
from kitaru.server.domain.blob import BlobContentNotFound

_CACHE_MAX_BYTES = 64 * 1024 * 1024
_CACHE_MAX_BLOB_BYTES = 1024 * 1024
_CACHE_MAX_ENTRIES = 4096


class S3BlobDataStore:
    """Blob content store backed by an S3 bucket."""

    def __init__(self, settings: S3BlobStorageSettings) -> None:
        """Initialize the data store.

        Args:
            settings: S3 blob storage settings.
        """
        self._prefix = settings.prefix
        config: dict[str, Any] = {"bucket": settings.bucket}
        if settings.region is not None:
            config["region"] = settings.region
        if settings.endpoint_url is not None:
            config["endpoint"] = settings.endpoint_url
        if settings.access_key_id is not None:
            config["access_key_id"] = settings.access_key_id
        if settings.secret_access_key is not None:
            config["secret_access_key"] = settings.secret_access_key.get_secret_value()
        self._store = S3Store(**config)
        self._cache: OrderedDict[str, bytes] = OrderedDict()
        self._cached_bytes = 0
        self._delete_generation = 0

    def _key(self, sha256: str) -> str:
        """Build the object key for a content hash.

        Args:
            sha256: Content hash.

        Returns:
            Object key.
        """
        if self._prefix:
            return f"{self._prefix}/{sha256}"
        return sha256

    async def put(self, sha256: str, data: bytes) -> None:
        """Store content under its hash, idempotent on a repeat hash.

        Args:
            sha256: Content hash.
            data: Content bytes.
        """
        await obstore.put_async(self._store, self._key(sha256), data)

    async def put_many(self, data_by_sha256: Mapping[str, bytes]) -> None:
        """Store many contents under their hashes, idempotent per hash.

        Args:
            data_by_sha256: Content bytes keyed by their sha256.
        """
        await asyncio.gather(
            *(self.put(sha256, data) for sha256, data in data_by_sha256.items())
        )

    async def get(self, sha256: str) -> bytes:
        """Load content by its hash.

        Args:
            sha256: Content hash.

        Raises:
            BlobContentNotFound: No content is stored under this hash.

        Returns:
            Content bytes.
        """
        cached = self._cache.get(sha256)
        if cached is not None:
            self._cache.move_to_end(sha256)
            return cached

        generation = self._delete_generation
        try:
            result = await obstore.get_async(self._store, self._key(sha256))
        except FileNotFoundError as exc:
            raise BlobContentNotFound(sha256) from exc
        data = bytes(await result.bytes_async())
        # A concurrent read may have filled the cache, or a delete may have
        # removed the object while this request was in flight.
        if (
            generation == self._delete_generation
            and sha256 not in self._cache
            and len(data) <= _CACHE_MAX_BLOB_BYTES
            and hashlib.sha256(data).hexdigest() == sha256
        ):
            self._cache[sha256] = data
            self._cached_bytes += len(data)
            while (
                self._cached_bytes > _CACHE_MAX_BYTES
                or len(self._cache) > _CACHE_MAX_ENTRIES
            ):
                _, evicted = self._cache.popitem(last=False)
                self._cached_bytes -= len(evicted)
        return data

    async def get_many(self, sha256s: Sequence[str]) -> dict[str, bytes]:
        """Load many contents by their hashes.

        Args:
            sha256s: Content hashes.

        Raises:
            BlobContentNotFound: A requested hash has no stored content.

        Returns:
            Content bytes keyed by their sha256.
        """
        hashes = dict.fromkeys(sha256s)
        data = await asyncio.gather(*(self.get(sha256) for sha256 in hashes))
        return dict(zip(hashes, data, strict=True))

    async def delete(self, sha256: str) -> None:
        """Delete content by its hash, idempotent on a missing hash.

        Args:
            sha256: Content hash.
        """
        try:
            await obstore.delete_async(self._store, self._key(sha256))
        finally:
            # S3 may have deleted the object even if the response was lost.
            self._delete_generation += 1
            self._cached_bytes -= len(self._cache.pop(sha256, b""))
