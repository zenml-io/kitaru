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
"""Regression tests for atomic local runtime operation lock acquisition."""

import os
from pathlib import Path

from kitaru.cli import local_runtime


def test_operation_lock_publishes_pid_atomically_without_empty_window(
    tmp_path: Path,
) -> None:
    """Write PID before linking paths.lock so concurrent readers never see 0 bytes."""
    paths = local_runtime.LocalRuntimePaths(
        directory=tmp_path,
        compose=tmp_path / "docker-compose.yml",
        environment=tmp_path / ".env",
        state=tmp_path / "state.json",
        lock=tmp_path / "operation.lock",
    )
    with local_runtime._operation_lock(paths):
        assert paths.lock.read_text(encoding="utf-8") == str(os.getpid())
        assert not list(tmp_path.glob(".operation.lock.*"))
    assert not paths.lock.exists()
