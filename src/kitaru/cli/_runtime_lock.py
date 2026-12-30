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
"""Cross-platform exclusive locking for local Kitaru runtime operations."""

import os
import sys
from collections.abc import Generator
from contextlib import contextmanager
from pathlib import Path

from kitaru.cli.output import CLIError
from kitaru.client.config import DIRECTORY_MODE, FILE_MODE


@contextmanager
def _guard_lock(directory: Path) -> Generator[None]:
    """Serialize lockfile checks and updates via an OS-backed guard file."""
    guard_path = directory / ".operation.guard"
    fd = os.open(guard_path, os.O_RDWR | os.O_CREAT, FILE_MODE)
    try:
        if sys.platform == "win32":
            import msvcrt

            os.lseek(fd, 0, os.SEEK_SET)
            msvcrt.locking(fd, msvcrt.LK_LOCK, 1)
            try:
                yield
            finally:
                os.lseek(fd, 0, os.SEEK_SET)
                msvcrt.locking(fd, msvcrt.LK_UNLCK, 1)
        else:
            import fcntl

            fcntl.flock(fd, fcntl.LOCK_EX)
            try:
                yield
            finally:
                fcntl.flock(fd, fcntl.LOCK_UN)
    finally:
        os.close(fd)


def _is_pid_lock_stale(path: Path) -> bool:
    """Return whether an existing PID lockfile belongs to a dead or invalid process."""
    try:
        pid = int(path.read_text(encoding="utf-8"))
        if pid <= 0:
            return True
    except FileNotFoundError:
        return True
    except (OSError, ValueError):
        return True
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return True
    except PermissionError:
        return False
    return False


@contextmanager
def acquire_operation_lock(directory: Path, lock_path: Path) -> Generator[None]:
    """Acquire an exclusive per-deployment lock serialized by an OS guard lock.

    Args:
        directory: Runtime state directory holding the lock files.
        lock_path: Path of the active-operation PID lock file.

    Raises:
        CLIError: Another live local Kitaru operation already holds the lock.

    Yields:
        Control while the exclusive operation lock is held.
    """
    directory.mkdir(parents=True, exist_ok=True, mode=DIRECTORY_MODE)
    os.chmod(directory, DIRECTORY_MODE)
    my_pid = str(os.getpid())
    with _guard_lock(directory):
        if lock_path.exists():
            if not _is_pid_lock_stale(lock_path):
                raise CLIError(
                    "conflict", "Another local Kitaru operation is already running."
                )
            lock_path.unlink(missing_ok=True)
        fd = os.open(lock_path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, FILE_MODE)
        with os.fdopen(fd, "w", encoding="utf-8") as file:
            file.write(my_pid)
    try:
        yield
    finally:
        with _guard_lock(directory):
            try:
                if lock_path.read_text(encoding="utf-8") == my_pid:
                    lock_path.unlink(missing_ok=True)
            except OSError:
                pass
