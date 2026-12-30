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
"""Regression tests for cross-process local runtime operation locking."""

import errno
import multiprocessing
import os
import time
from pathlib import Path

import pytest

from kitaru.cli import local_runtime
from kitaru.cli.output import CLIError


def _paths(directory: Path) -> local_runtime.LocalRuntimePaths:
    return local_runtime.LocalRuntimePaths(
        directory=directory,
        compose=directory / "docker-compose.yml",
        environment=directory / ".env",
        state=directory / "state.json",
        lock=directory / "operation.lock",
    )


def _contend_worker(
    directory_str: str,
    rounds: int,
    barrier_file_str: str,
    result_queue: multiprocessing.Queue[tuple[int, int]],
) -> None:
    """Repeatedly acquire the lock and detect any overlapping holder via marker file."""
    directory = Path(directory_str)
    paths = _paths(directory)
    marker = Path(barrier_file_str)
    acquired = 0
    overlaps = 0
    for _ in range(rounds):
        try:
            with local_runtime._operation_lock(paths):
                acquired += 1
                try:
                    fd = os.open(marker, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
                    os.close(fd)
                except FileExistsError:
                    overlaps += 1
                    continue
                time.sleep(0.002)
                marker.unlink(missing_ok=True)
        except CLIError:
            pass
    result_queue.put((acquired, overlaps))


def test_operation_lock_works_when_hard_links_are_unsupported(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Acquire and release without os.link (exFAT / FAT32 compatibility)."""

    def _no_link(_src: object, _dst: object) -> None:
        raise OSError(errno.ENOTSUP, "Operation not supported")

    monkeypatch.setattr(os, "link", _no_link)
    paths = _paths(tmp_path)
    with local_runtime._operation_lock(paths):
        assert paths.lock.read_text(encoding="utf-8") == str(os.getpid())
    assert not paths.lock.exists()


def test_operation_lock_prevents_overlaps_under_multiprocess_contention(
    tmp_path: Path,
) -> None:
    """Serialize concurrent stale-lock recovery and live contention across processes."""
    paths = _paths(tmp_path)
    # Seed a stale dead-PID lock so competing processes also race on recovery.
    paths.lock.write_text("999999999", encoding="utf-8")
    marker = tmp_path / "active.marker"

    ctx = multiprocessing.get_context("spawn")
    queue: multiprocessing.Queue[tuple[int, int]] = ctx.Queue()
    workers = [
        ctx.Process(
            target=_contend_worker, args=(str(tmp_path), 40, str(marker), queue)
        )
        for _ in range(4)
    ]
    for worker in workers:
        worker.start()
    for worker in workers:
        worker.join(timeout=30)
        assert worker.exitcode == 0

    results = [queue.get(timeout=5) for _ in workers]
    total_acquired = sum(a for a, _ in results)
    total_overlaps = sum(o for _, o in results)
    assert total_acquired >= 4
    assert total_overlaps == 0
    assert not paths.lock.exists()
