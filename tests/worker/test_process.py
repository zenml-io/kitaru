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
"""Tests for subprocess supervision and process/environment building."""

import asyncio
import logging
import subprocess
import sys
import time
import tomllib
import uuid
from collections.abc import Iterator
from datetime import UTC, datetime
from pathlib import Path
from unittest.mock import Mock, patch

import pytest

from kitaru.worker import process as process_module
from kitaru.worker.process import (
    TailBuffer,
    TaskProcess,
    build_process_env,
    get_python_run_argv,
    parse_inline_dependencies,
    run_task_process,
)


def test_tail_buffer_keeps_only_the_most_recent_bytes() -> None:
    """Writing past the bound drops the oldest bytes first."""
    buffer = TailBuffer(max_bytes=5)
    buffer.write(b"abc")
    buffer.write(b"defgh")
    assert buffer.decode() == "defgh"


def test_tail_buffer_decodes_invalid_utf8_with_replacement() -> None:
    """Invalid UTF-8 bytes decode using the replacement character."""
    buffer = TailBuffer(max_bytes=10)
    buffer.write(b"\xff\xfe")
    assert "�" in buffer.decode()


async def test_run_task_process_captures_stdout_and_exit_code() -> None:
    """A successful command reports its exit code and stdout tail."""
    process = TaskProcess(
        command="echo hello", working_dir=None, env={}, timeout_seconds=5
    )
    result = await run_task_process(process, asyncio.Event())
    assert result.returncode == 0
    assert "stdout tail:\nhello" in result.tail


async def test_run_task_process_captures_stderr() -> None:
    """Stderr output is captured into its own labeled tail section."""
    process = TaskProcess(
        command="echo oops 1>&2",
        working_dir=None,
        env={},
        timeout_seconds=5,
    )
    result = await run_task_process(process, asyncio.Event())
    assert result.returncode == 0
    assert "stderr tail:\noops" in result.tail
    assert "stdout tail:" not in result.tail


async def test_run_task_process_nonzero_exit() -> None:
    """A failing command reports its nonzero exit code."""
    process = TaskProcess(command="exit 3", working_dir=None, env={}, timeout_seconds=5)
    result = await run_task_process(process, asyncio.Event())
    assert result.returncode == 3


async def test_run_task_process_empty_tail_when_nothing_captured() -> None:
    """A silent command reports an empty tail."""
    process = TaskProcess(command="true", working_dir=None, env={}, timeout_seconds=5)
    result = await run_task_process(process, asyncio.Event())
    assert result.tail == ""


async def test_run_task_process_killed_on_timeout() -> None:
    """A command outliving its timeout is killed and reports no exit code."""
    process = TaskProcess(
        command="sleep 5", working_dir=None, env={}, timeout_seconds=0
    )
    started = time.monotonic()
    result = await run_task_process(process, asyncio.Event())
    elapsed = time.monotonic() - started
    assert result.returncode is None
    assert elapsed < 4


async def test_run_task_process_killed_on_cancel() -> None:
    """Setting the cancel event kills a long-running command early."""
    canceled = asyncio.Event()
    process = TaskProcess(
        command="sleep 30", working_dir=None, env={}, timeout_seconds=30
    )
    run = asyncio.create_task(run_task_process(process, canceled))
    await asyncio.sleep(0.2)
    canceled.set()
    started = time.monotonic()
    result = await run
    elapsed = time.monotonic() - started
    assert result.returncode is None
    assert elapsed < 5


async def test_run_task_process_records_exit_before_a_later_cancel() -> None:
    """An exit recorded before the cancel event fires wins over the cancel."""
    canceled = asyncio.Event()
    loop = asyncio.get_running_loop()
    loop.call_later(0.1, canceled.set)
    process = TaskProcess(command="exit 7", working_dir=None, env={}, timeout_seconds=5)
    result = await run_task_process(process, canceled)
    assert result.returncode == 7


async def test_run_task_process_kills_the_whole_process_group() -> None:
    """Killing the process group also stops a child the command spawns."""
    canceled = asyncio.Event()
    process = TaskProcess(
        command="sh -c 'sleep 30 & wait'",
        working_dir=None,
        env={},
        timeout_seconds=30,
    )
    run = asyncio.create_task(run_task_process(process, canceled))
    await asyncio.sleep(0.2)
    canceled.set()
    result = await asyncio.wait_for(run, timeout=5)
    assert result.returncode is None


async def test_run_task_process_runs_an_argv_directly() -> None:
    """An argv-based process bypasses the shell and captures its tail."""
    process = TaskProcess(
        command=[sys.executable, "-c", "print('hello')"],
        working_dir=None,
        env={},
        timeout_seconds=5,
    )
    result = await run_task_process(process, asyncio.Event())
    assert result.returncode == 0
    assert "stdout tail:\nhello" in result.tail


async def test_run_task_process_completes_when_a_descendant_holds_stdout() -> None:
    """A descendant that inherits stdout and outlives the leader is killed too.

    Regression test: the leader exiting normally used to leave the drain
    tasks waiting forever on the descendant's still-open stdout copy.
    """
    process = TaskProcess(
        command="sh -c 'sleep 300 & echo leader-done'",
        working_dir=None,
        env={},
        timeout_seconds=30,
    )
    started = time.monotonic()
    result = await asyncio.wait_for(
        run_task_process(process, asyncio.Event()), timeout=10
    )
    elapsed = time.monotonic() - started
    assert result.returncode == 0
    assert elapsed < 8
    assert "leader-done" in result.tail


async def test_run_task_process_cancellation_of_the_caller_tears_down_promptly() -> (
    None
):
    """Cancelling the coroutine running run_task_process returns promptly.

    Regression test: the previous teardown awaited unbounded drains and
    process waits inside the finally block, so cancelling the caller both
    leaked the child process and hung the await.
    """
    process = TaskProcess(
        command="sleep 300",
        working_dir=None,
        env={},
        timeout_seconds=300,
    )
    run = asyncio.create_task(run_task_process(process, asyncio.Event()))
    await asyncio.sleep(0.2)
    run.cancel()
    started = time.monotonic()
    with pytest.raises(asyncio.CancelledError):
        await asyncio.wait_for(run, timeout=8)
    elapsed = time.monotonic() - started
    assert elapsed < 8


async def _run_and_get_child_deadline(env: dict[str, str], timeout: int) -> float:
    """Run a child process and return the deadline it received."""
    process = TaskProcess(
        command='echo "$KITARU_TASK_DEADLINE"',
        working_dir=None,
        env=env,
        timeout_seconds=timeout,
    )
    result = await run_task_process(process, asyncio.Event())
    assert result.returncode == 0
    return float(result.tail.removeprefix("stdout tail:\n"))


async def test_run_task_process_passes_the_deadline_to_the_child() -> None:
    """The child receives the wall-clock time at which it would be killed."""
    before = time.time()
    deadline = await _run_and_get_child_deadline({}, timeout=60)
    after = time.time()
    assert before + 60 <= deadline <= after + 60


async def test_run_task_process_overwrites_an_inherited_deadline() -> None:
    """A deadline already in the env never reaches the child."""
    before = time.time()
    deadline = await _run_and_get_child_deadline(
        {"KITARU_TASK_DEADLINE": "1.0"}, timeout=60
    )
    after = time.time()
    assert before + 60 <= deadline <= after + 60


@pytest.mark.parametrize(
    "env", [{"SOME_VAR": "value"}, {"KITARU_TASK_DEADLINE": "1.0"}]
)
async def test_run_task_process_leaves_the_process_env_unchanged(
    env: dict[str, str],
) -> None:
    """Setting the child's deadline does not mutate the caller's env."""
    original = dict(env)
    await _run_and_get_child_deadline(env, timeout=60)
    assert env == original


def test_build_process_env_clears_an_inherited_deadline(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """An inherited deadline is cleared like any other contract variable."""
    monkeypatch.setenv("KITARU_API_URL", "https://api.example.com")
    monkeypatch.setenv("KITARU_TASK_DEADLINE", "1.0")
    env = build_process_env(uuid.uuid4(), {}, {}, {}, token="task-token")
    assert "KITARU_TASK_DEADLINE" not in env


def test_build_process_env_layers_and_strips_contract_variables(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The env layers run/extra/secret env and re-asserts contract variables."""
    monkeypatch.setenv("KITARU_API_URL", "https://api.example.com")
    monkeypatch.setenv("KITARU_API_KEY", "worker-key")
    monkeypatch.setenv("SOME_INHERITED_VAR", "inherited")
    monkeypatch.setenv("KITARU_TASK_ID", "leaked-from-parent")

    task_id = uuid.uuid4()
    env = build_process_env(
        task_id,
        run_env={"RUN_VAR": "run"},
        extra_env={"KITARU_SESSION_NAME": "run-1"},
        secret_env={"SECRET_VAR": "secret"},
        token="task-token",
    )

    assert env["SOME_INHERITED_VAR"] == "inherited"
    assert env["RUN_VAR"] == "run"
    assert env["KITARU_SESSION_NAME"] == "run-1"
    assert env["SECRET_VAR"] == "secret"
    assert env["KITARU_API_URL"] == "https://api.example.com"
    assert env["KITARU_API_TOKEN"] == "task-token"
    assert env["KITARU_TASK_ID"] == str(task_id)
    assert "KITARU_API_KEY" not in env


def test_build_process_env_drops_unset_inherited_variables(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Unset variables leave the inherited env, and spec values still apply."""
    monkeypatch.setenv("KITARU_API_URL", "https://api.example.com")
    monkeypatch.setenv("OPENAI_API_KEY", "worker-key")
    monkeypatch.setenv("LANGFUSE_BASE_URL", "https://worker")

    env = build_process_env(
        uuid.uuid4(),
        run_env={},
        extra_env={"LANGFUSE_BASE_URL": "https://connection"},
        secret_env={},
        token="task-token",
        unset_env=["OPENAI_API_KEY", "LANGFUSE_BASE_URL"],
    )

    assert "OPENAI_API_KEY" not in env
    assert env["LANGFUSE_BASE_URL"] == "https://connection"


def test_build_process_env_extras_cannot_override_contract_variables(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A contract variable smuggled through a layer is cleared and reset."""
    monkeypatch.setenv("KITARU_API_URL", "https://api.example.com")
    monkeypatch.delenv("KITARU_API_KEY", raising=False)

    task_id = uuid.uuid4()
    env = build_process_env(
        task_id,
        run_env={"KITARU_API_URL": "https://evil.example.com"},
        extra_env={"KITARU_TASK_ID": "spoofed", "KITARU_API_TOKEN": "spoofed-token"},
        secret_env={"KITARU_API_KEY": "spoofed-key"},
        token="task-token",
    )

    assert env["KITARU_API_URL"] == "https://api.example.com"
    assert env["KITARU_TASK_ID"] == str(task_id)
    assert env["KITARU_API_TOKEN"] == "task-token"
    assert "KITARU_API_KEY" not in env


def test_build_process_env_never_sets_api_key(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """KITARU_API_TOKEN is set and KITARU_API_KEY is absent, even when inherited."""
    monkeypatch.setenv("KITARU_API_URL", "https://api.example.com")

    monkeypatch.delenv("KITARU_API_KEY", raising=False)
    env = build_process_env(uuid.uuid4(), {}, {}, {}, token="task-token")
    assert env["KITARU_API_TOKEN"] == "task-token"
    assert "KITARU_API_KEY" not in env

    monkeypatch.setenv("KITARU_API_KEY", "worker-key")
    env = build_process_env(uuid.uuid4(), {}, {}, {}, token="task-token")
    assert "KITARU_API_KEY" not in env


def test_parse_inline_dependencies_reads_the_script_block(tmp_path: Path) -> None:
    """A PEP 723 script block yields its declared dependencies."""
    script = tmp_path / "plugin.py"
    script.write_text(
        "# /// script\n"
        "# dependencies = [\n"
        '#   "requests<3",\n'
        '#   "rich",\n'
        "# ]\n"
        "# ///\n"
        "\n"
        "def evaluate(session, **params):\n"
        "    pass\n"
    )
    assert parse_inline_dependencies(script) == ["requests<3", "rich"]


def test_parse_inline_dependencies_returns_empty_without_a_block(
    tmp_path: Path,
) -> None:
    """A file with no script metadata block yields no dependencies."""
    script = tmp_path / "plugin.py"
    script.write_text("def evaluate(session, **params):\n    pass\n")
    assert parse_inline_dependencies(script) == []


def test_parse_inline_dependencies_rejects_multiple_blocks(tmp_path: Path) -> None:
    """More than one script metadata block raises ValueError."""
    script = tmp_path / "plugin.py"
    script.write_text(
        "# /// script\n"
        "# dependencies = []\n"
        "# ///\n"
        "\n"
        "# /// script\n"
        "# dependencies = []\n"
        "# ///\n"
    )
    with pytest.raises(ValueError, match="Multiple inline script metadata blocks"):
        parse_inline_dependencies(script)


def test_get_python_run_argv_without_dependencies() -> None:
    """A bare module invocation runs directly under sys.executable."""
    argv = get_python_run_argv("kitaru.task", ["evaluate"], [])
    assert argv == [sys.executable, "-m", "kitaru.task", "evaluate"]


def test_get_python_run_argv_with_dependencies() -> None:
    """Dependencies run outside the worker's current project environment."""
    argv = get_python_run_argv("kitaru.task", ["import"], ["requests<3", "rich>=13"])
    assert argv == [
        "uv",
        "run",
        "--no-project",
        "--python",
        sys.executable,
        "--prerelease=allow",
        "--with",
        "requests<3",
        "--with",
        "rich>=13",
        "python",
        "-m",
        "kitaru.task",
        "import",
    ]


@pytest.fixture
def uv_probe(monkeypatch: pytest.MonkeyPatch) -> Iterator[Mock]:
    """Isolate the cached uv capability probe from the host installation."""
    probe = Mock(return_value=subprocess.CompletedProcess([], 0))
    monkeypatch.setattr(process_module.subprocess, "run", probe)
    process_module._get_uv_cutoff_format.cache_clear()
    yield probe
    process_module._get_uv_cutoff_format.cache_clear()


@pytest.mark.usefixtures("uv_probe")
def test_get_python_run_argv_allows_fresh_pinned_kitaru_plugins() -> None:
    """New Kitaru releases can resolve under the worker's project cutoff."""
    argv = get_python_run_argv(
        "kitaru.task",
        ["import"],
        ["kitaru-langfuse-importer[api]==0.4.0", "requests==2.32.5"],
    )
    assert argv == [
        "uv",
        "run",
        "--no-project",
        "--python",
        sys.executable,
        "--prerelease=allow",
        "--exclude-newer-package",
        "kitaru=0 days",
        "--exclude-newer-package",
        "kitaru-langfuse-importer=0 days",
        "--with",
        "kitaru-langfuse-importer[api]==0.4.0",
        "--with",
        "requests==2.32.5",
        "python",
        "-m",
        "kitaru.task",
        "import",
    ]


def test_get_python_run_argv_allows_all_released_kitaru_packages(
    uv_probe: Mock,
) -> None:
    """Every published first-party plugin can bypass a stale project cutoff."""
    inventory = Path(__file__).resolve().parents[2] / "release/release-units.toml"
    units = tomllib.loads(inventory.read_text())["units"]
    for unit in units:
        package = unit["distribution"]
        if unit["registry"] != "pypi" or not package.startswith("kitaru-"):
            continue
        argv = get_python_run_argv("kitaru.task", ["evaluate"], [f"{package}==1.0.0"])
        assert f"{package}=0 days" in argv, package
    uv_probe.assert_called_once()


def test_get_python_run_argv_keeps_legacy_uv_compatible(
    uv_probe: Mock, caplog: pytest.LogCaptureFixture
) -> None:
    """Older uv versions use the prior argv and warn once about the cutoff."""
    uv_probe.return_value = subprocess.CompletedProcess([], 2)
    with caplog.at_level(logging.WARNING, logger=process_module.__name__):
        for _ in range(2):
            argv = get_python_run_argv(
                "kitaru.task", ["import"], ["kitaru-langfuse-importer[api]==0.4.0"]
            )
            assert argv == [
                "uv",
                "run",
                "--no-project",
                "--python",
                sys.executable,
                "--prerelease=allow",
                "--with",
                "kitaru-langfuse-importer[api]==0.4.0",
                "python",
                "-m",
                "kitaru.task",
                "import",
            ]
    assert uv_probe.call_count == 2
    assert sum("upgrade uv" in record.message for record in caplog.records) == 1


@pytest.mark.parametrize(
    "dependency",
    ["kitaru-custom==1.0.0", "kitaru-custom>=1", "kitaru-evaluator==1.*", "kitaru>=1"],
)
def test_get_python_run_argv_keeps_other_requirements_under_cutoff(
    dependency: str, uv_probe: Mock
) -> None:
    """Only exact first-party pins qualify for a package-age exception."""
    argv = get_python_run_argv("kitaru.task", ["import"], [dependency])
    assert "--exclude-newer-package" not in argv
    uv_probe.assert_not_called()


def test_get_python_run_argv_refreshes_absolute_cutoffs_for_older_uv(
    uv_probe: Mock,
) -> None:
    """Versions 0.8.4 through 0.9.16 accept timestamps but reject durations."""
    uv_probe.side_effect = [
        subprocess.CompletedProcess([], 2),
        subprocess.CompletedProcess([], 0),
    ]
    with patch.object(process_module, "datetime") as clock:
        clock.now.side_effect = [
            datetime(2026, 9, 28, 12, tzinfo=UTC),
            datetime(2026, 9, 29, 12, tzinfo=UTC),
        ]
        first = get_python_run_argv("kitaru.task", ["evaluate"], ["kitaru==1.0.0"])
        second = get_python_run_argv("kitaru.task", ["evaluate"], ["kitaru==1.0.0"])
    assert "kitaru=2026-09-28T12:00:00Z" in first
    assert "kitaru=2026-09-29T12:00:00Z" in second
