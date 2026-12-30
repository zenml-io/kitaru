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
"""Content-addressed on-disk cache for blob content."""

import asyncio
import contextlib
import hashlib
import os
import tempfile
import threading
import time
from pathlib import Path


class BlobCacheError(Exception):
    """Blob cache error."""


class BlobCache:
    """Content-addressed file cache keyed by sha256."""

    def __init__(self, root: Path, max_bytes: int | None = None) -> None:
        """Initialize the cache.

        Args:
            root: Directory holding cached blob files.
            max_bytes: Eviction budget in bytes, unbounded when None.
        """
        self._root = root
        self._max_bytes = max_bytes
        self._tracked_bytes: int | None = None
        self._lock = threading.Lock()
        self._root.mkdir(parents=True, exist_ok=True)

    def path(self, sha256: str) -> Path:
        """Return the path a blob is cached at, whether or not it exists.

        Args:
            sha256: Content hash of the blob.

        Returns:
            Path the blob is stored at.
        """
        return self._root / sha256

    async def get(self, sha256: str) -> Path | None:
        """Return the cached path of a blob, touching its mtime on a hit.

        Args:
            sha256: Content hash of the blob.

        Returns:
            Cached path, or None on a miss.
        """
        return await asyncio.to_thread(self._get, sha256)

    async def put(self, sha256: str, content: bytes) -> Path:
        """Cache blob content, evicting older entries to make room.

        Args:
            sha256: Expected content hash of the blob.
            content: Blob content.

        Raises:
            BlobCacheError: The content does not hash to sha256.

        Returns:
            Path the content was cached at.
        """
        return await asyncio.to_thread(self._put, sha256, content)

    def _get(self, sha256: str) -> Path | None:
        """Return the cached path of a blob, touching its mtime on a hit.

        Args:
            sha256: Content hash of the blob.

        Returns:
            Cached path, or None on a miss.
        """
        path = self.path(sha256)
        try:
            now = time.time()
            os.utime(path, (now, now))
        except OSError:
            return None
        return path

    def _put(self, sha256: str, content: bytes) -> Path:
        """Verify and write blob content through a temp file and atomic rename.

        Args:
            sha256: Expected content hash of the blob.
            content: Blob content.

        Raises:
            BlobCacheError: The content does not hash to sha256.

        Returns:
            Path the content was cached at.
        """
        digest = hashlib.sha256(content).hexdigest()
        if digest != sha256:
            raise BlobCacheError(f"Content hashes to {digest}, expected {sha256}.")
        path = self.path(sha256)
        handle, temp_name = tempfile.mkstemp(
            dir=self._root, prefix=f".{sha256}.", suffix=".part"
        )
        try:
            with os.fdopen(handle, "wb") as file:
                file.write(content)
            if self._max_bytes is not None:
                self._commit_bounded(sha256, temp_name, path, len(content))
            else:
                self._replace_temp_file(temp_name, path)
        except BaseException:
            Path(temp_name).unlink(missing_ok=True)
            raise
        return path

    def _commit_bounded(
        self, sha256: str, temp_name: str, path: Path, content_bytes: int
    ) -> None:
        """Update tracked size, evict when over budget, and move temp file in place."""
        assert self._max_bytes is not None
        with self._lock:
            try:
                existing_bytes = os.stat(path).st_size
            except OSError:
                existing_bytes = 0
            if self._tracked_bytes is None:
                self._tracked_bytes = self._scan_total_bytes()
            projected = self._tracked_bytes - existing_bytes + content_bytes
            if projected > self._max_bytes:
                self._evict_to_fit(content_bytes, exclude_name=sha256)
                self._replace_temp_file(temp_name, path)
                self._tracked_bytes += content_bytes
            else:
                self._replace_temp_file(temp_name, path)
                self._tracked_bytes = projected

    def _replace_temp_file(self, temp_name: str, path: Path) -> None:
        """Atomically move a completed temp file into its content-addressed path."""
        try:
            os.replace(temp_name, path)
        except OSError:
            # Content-addressed, so an existing destination already holds
            # the right content even when the rename itself failed.
            if not path.exists():
                raise
            Path(temp_name).unlink(missing_ok=True)

    def _scan_total_bytes(self) -> int:
        """Compute total size of complete entries using one scandir pass."""
        total = 0
        with os.scandir(self._root) as entries:
            for entry in entries:
                if entry.name.endswith(".part"):
                    continue
                try:
                    if not entry.is_file(follow_symlinks=False):
                        continue
                    total += entry.stat(follow_symlinks=False).st_size
                except OSError:
                    # Another process sharing the cache removed the entry first.
                    continue
        return total

    def _evict_to_fit(
        self, incoming_bytes: int, *, exclude_name: str | None = None
    ) -> None:
        """Evict least-recently-used complete entries until content fits.

        Args:
            incoming_bytes: Size of the content about to be written.
            exclude_name: Entry name being replaced, excluded from eviction and total.
        """
        candidates: list[tuple[str, float, int]] = []
        disk_total = 0
        with os.scandir(self._root) as entries:
            for entry in entries:
                if entry.name.endswith(".part") or entry.name == exclude_name:
                    continue
                try:
                    if not entry.is_file(follow_symlinks=False):
                        continue
                    stat = entry.stat(follow_symlinks=False)
                except OSError:
                    # Another process sharing the cache evicted the entry first.
                    continue
                candidates.append((entry.path, stat.st_mtime, stat.st_size))
                disk_total += stat.st_size

        assert self._max_bytes is not None
        total = incoming_bytes + disk_total
        if total > self._max_bytes:
            candidates.sort(key=lambda candidate: candidate[1])
            for entry_path, _, size in candidates:
                if total <= self._max_bytes:
                    break
                with contextlib.suppress(OSError):
                    Path(entry_path).unlink()
                    # Only counts as reclaimed space once the unlink succeeds.
                    total -= size
                    disk_total -= size
        self._tracked_bytes = disk_total
