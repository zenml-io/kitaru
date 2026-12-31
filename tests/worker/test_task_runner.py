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
"""Tests for the TaskRunner status protocol and outcome ranking."""

import asyncio
import json
import logging
import os
import uuid
from collections.abc import Awaitable, Callable
from pathlib import Path

import httpx
import pytest
from fakes import (
    FakeKitaruAPIClient,
    as_client,
    make_agent_spec,
    make_claimed,
    make_evaluator_spec,
    make_importer_spec,
    make_session_response,
    make_task,
)

from kitaru.api_models.v1.base import Page
from kitaru.api_models.v1.hook import CopyWorkdirHook, TeardownCommandHook
from kitaru.api_models.v1.imports import ImportQuery
from kitaru.api_models.v1.session import SessionStatus
from kitaru.api_models.v1.task import (
    ApiImportSourceSpec,
    PackagePluginSpec,
    TaskKind,
    TaskStatus,
    TaskUpdateRequest,
)
from kitaru.client.exceptions import (
    APIError,
    AuthenticationError,
    AuthorizationError,
)
from kitaru.worker import task_runner as task_runner_module
from kitaru.worker.blob_cache import BlobCache
from kitaru.worker.context import ExecutionContext
from kitaru.worker.process import ProcessResult, TaskProcess
from kitaru.worker.task_runner import (
    MAX_LOG_TAIL_CHARS,
    MAX_RESULT_BYTES,
    TaskRunner,
)


def _ctx(tmp_path: Path, client: FakeKitaruAPIClient) -> ExecutionContext:
    return ExecutionContext(
        client=as_client(client),
        blob_cache=BlobCache(tmp_path / "blobs"),
        payload_cache=BlobCache(tmp_path / "payloads"),
    )


_NO_RESULT = object()

_FakeRunTaskProcess = Callable[[TaskProcess, asyncio.Event], Awaitable[ProcessResult]]


def _fake_run_task_process(
    returncode: int | None,
    tail: str = "",
    result_content: object = _NO_RESULT,
    result_bytes: bytes | None = None,
) -> _FakeRunTaskProcess:
    """Build a fake run_task_process that writes a scripted result file."""

    async def _fake(process: TaskProcess, canceled: asyncio.Event) -> ProcessResult:
        result_path = Path(process.env["KITARU_TASK_RESULT_PATH"])
        if result_bytes is not None:
            result_path.write_bytes(result_bytes)
        elif result_content is not _NO_RESULT:
            result_path.write_text(json.dumps(result_content))
        return ProcessResult(returncode=returncode, tail=tail)

    return _fake


def _patch_run_task_process(
    monkeypatch: pytest.MonkeyPatch, fake: _FakeRunTaskProcess
) -> None:
    monkeypatch.setattr(task_runner_module, "run_task_process", fake)


async def test_exit_zero_without_a_result_file_completes_with_no_result(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A clean exit with no result file completes with a null result."""
    _patch_run_task_process(monkeypatch, _fake_run_task_process(0))
    client = FakeKitaruAPIClient()
    task = make_task(kind=TaskKind.AGENT, status=TaskStatus.CLAIMED, attempt=1)
    spec = make_agent_spec(task.id)
    running_task = make_task(
        kind=TaskKind.AGENT, status=TaskStatus.RUNNING, attempt=1
    ).model_copy(update={"id": task.id})
    completed_task = running_task.model_copy(update={"status": TaskStatus.COMPLETED})
    client.tasks.update_responses.append(running_task)
    client.tasks.update_responses.append(completed_task)

    result = await TaskRunner(_ctx(tmp_path, client)).execute(
        make_claimed(task, spec), asyncio.Event()
    )

    assert result.status == TaskStatus.COMPLETED
    _, completed_request = client.tasks.update_calls[-1]
    assert completed_request.status == TaskStatus.COMPLETED
    assert completed_request.result is None


async def test_exit_zero_with_a_result_file_completes_with_the_result(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A clean exit with a result file rides the completion as the result."""
    _patch_run_task_process(
        monkeypatch, _fake_run_task_process(0, result_content=[{"name": "quality"}])
    )
    client = FakeKitaruAPIClient()
    task = make_task(kind=TaskKind.EVALUATOR, status=TaskStatus.CLAIMED, attempt=1)
    spec = make_agent_spec(task.id)  # process construction is faked, kind unused here
    running_task = task.model_copy(update={"status": TaskStatus.RUNNING})
    completed_task = running_task.model_copy(update={"status": TaskStatus.COMPLETED})
    client.tasks.update_responses.append(running_task)
    client.tasks.update_responses.append(completed_task)

    await TaskRunner(_ctx(tmp_path, client)).execute(
        make_claimed(task, spec), asyncio.Event()
    )

    _, completed_request = client.tasks.update_calls[-1]
    assert completed_request.result == [{"name": "quality"}]


async def test_oversized_result_fails_the_task(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A result file over the size cap fails the task instead of completing."""
    _patch_run_task_process(
        monkeypatch,
        _fake_run_task_process(0, result_bytes=b"x" * (MAX_RESULT_BYTES + 1)),
    )
    client = FakeKitaruAPIClient()
    task = make_task(kind=TaskKind.AGENT, attempt=1)
    spec = make_agent_spec(task.id)
    running_task = task.model_copy(update={"status": TaskStatus.RUNNING})
    failed_task = running_task.model_copy(update={"status": TaskStatus.FAILED})
    client.tasks.update_responses.append(running_task)
    client.tasks.update_responses.append(failed_task)

    await TaskRunner(_ctx(tmp_path, client)).execute(
        make_claimed(task, spec), asyncio.Event()
    )

    _, request = client.tasks.update_calls[-1]
    assert request.status == TaskStatus.FAILED
    assert f"larger than {MAX_RESULT_BYTES} bytes" in request.error


async def test_invalid_json_result_fails_the_task(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A result file that is not valid JSON fails the task."""
    _patch_run_task_process(
        monkeypatch, _fake_run_task_process(0, result_bytes=b"not json{{")
    )
    client = FakeKitaruAPIClient()
    task = make_task(kind=TaskKind.AGENT, attempt=1)
    spec = make_agent_spec(task.id)
    running_task = task.model_copy(update={"status": TaskStatus.RUNNING})
    failed_task = running_task.model_copy(update={"status": TaskStatus.FAILED})
    client.tasks.update_responses.append(running_task)
    client.tasks.update_responses.append(failed_task)

    await TaskRunner(_ctx(tmp_path, client)).execute(
        make_claimed(task, spec), asyncio.Event()
    )

    _, request = client.tasks.update_calls[-1]
    assert request.status == TaskStatus.FAILED
    assert "invalid JSON result" in request.error


async def test_nonzero_exit_fails_with_code_and_tail(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A nonzero exit fails the task with its code and the log tail."""
    _patch_run_task_process(
        monkeypatch, _fake_run_task_process(2, tail="stdout tail:\nboom")
    )
    client = FakeKitaruAPIClient()
    task = make_task(kind=TaskKind.AGENT, attempt=1)
    spec = make_agent_spec(task.id)
    running_task = task.model_copy(update={"status": TaskStatus.RUNNING})
    failed_task = running_task.model_copy(update={"status": TaskStatus.FAILED})
    client.tasks.update_responses.append(running_task)
    client.tasks.update_responses.append(failed_task)

    await TaskRunner(_ctx(tmp_path, client)).execute(
        make_claimed(task, spec), asyncio.Event()
    )

    _, request = client.tasks.update_calls[-1]
    assert request.status == TaskStatus.FAILED
    assert "Agent process exited with code 2." in request.error
    assert "boom" in request.error


async def test_nonzero_exit_attaches_a_readable_result_as_diagnostic(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A nonzero exit that still wrote a readable result attaches it."""
    _patch_run_task_process(
        monkeypatch,
        _fake_run_task_process(1, result_content={"created": 3, "failed": 1}),
    )
    client = FakeKitaruAPIClient()
    task = make_task(kind=TaskKind.IMPORTER, attempt=1)
    spec = make_agent_spec(task.id)
    running_task = task.model_copy(update={"status": TaskStatus.RUNNING})
    failed_task = running_task.model_copy(update={"status": TaskStatus.FAILED})
    client.tasks.update_responses.append(running_task)
    client.tasks.update_responses.append(failed_task)

    await TaskRunner(_ctx(tmp_path, client)).execute(
        make_claimed(task, spec), asyncio.Event()
    )

    _, request = client.tasks.update_calls[-1]
    assert request.result == {"created": 3, "failed": 1}


async def test_nonzero_exit_ignores_an_unreadable_result_file(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A nonzero exit with an unreadable result file fails with no result."""
    _patch_run_task_process(
        monkeypatch, _fake_run_task_process(1, result_bytes=b"not json")
    )
    client = FakeKitaruAPIClient()
    task = make_task(kind=TaskKind.AGENT, attempt=1)
    spec = make_agent_spec(task.id)
    running_task = task.model_copy(update={"status": TaskStatus.RUNNING})
    failed_task = running_task.model_copy(update={"status": TaskStatus.FAILED})
    client.tasks.update_responses.append(running_task)
    client.tasks.update_responses.append(failed_task)

    await TaskRunner(_ctx(tmp_path, client)).execute(
        make_claimed(task, spec), asyncio.Event()
    )

    _, request = client.tasks.update_calls[-1]
    assert request.result is None


async def test_killed_with_cancel_event_set_cancels_the_task(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A kill with the cancel event set reports the task as canceled."""
    _patch_run_task_process(monkeypatch, _fake_run_task_process(None))
    client = FakeKitaruAPIClient()
    task = make_task(kind=TaskKind.AGENT, attempt=1)
    spec = make_agent_spec(task.id)
    running_task = task.model_copy(update={"status": TaskStatus.RUNNING})
    canceled_task = running_task.model_copy(update={"status": TaskStatus.CANCELED})
    client.tasks.update_responses.append(running_task)
    client.tasks.update_responses.append(canceled_task)

    canceled = asyncio.Event()
    canceled.set()
    await TaskRunner(_ctx(tmp_path, client)).execute(make_claimed(task, spec), canceled)

    _, request = client.tasks.update_calls[-1]
    assert request.status == TaskStatus.CANCELED
    assert request.error is None


async def test_killed_without_cancel_event_times_out(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A kill without the cancel event reports the task as timed out."""
    _patch_run_task_process(monkeypatch, _fake_run_task_process(None, tail="slow"))
    client = FakeKitaruAPIClient()
    task = make_task(kind=TaskKind.AGENT, attempt=1)
    spec = make_agent_spec(task.id, timeout_seconds=45)
    running_task = task.model_copy(update={"status": TaskStatus.RUNNING})
    timed_out_task = running_task.model_copy(update={"status": TaskStatus.TIMED_OUT})
    client.tasks.update_responses.append(running_task)
    client.tasks.update_responses.append(timed_out_task)

    await TaskRunner(_ctx(tmp_path, client)).execute(
        make_claimed(task, spec), asyncio.Event()
    )

    _, request = client.tasks.update_calls[-1]
    assert request.status == TaskStatus.TIMED_OUT
    assert "Task timed out after 45 seconds." in request.error
    assert "slow" in request.error


_IMPORT_STATS = {"created": 0, "skipped": 0, "failed": 1}
_FATAL_IMPORT_RESULT = {**_IMPORT_STATS, "fatal_error": "403 Forbidden"}
_TIMEOUT_ERROR = "Task timed out after 45 seconds."
_TIMEOUT_TAIL = "stderr tail:\nslow"


async def _run_killed_task(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    result_bytes: bytes | None,
    kind: TaskKind = TaskKind.IMPORTER,
    cancel: bool = False,
) -> TaskUpdateRequest:
    """Run a task whose process is killed and return the reported update."""
    _patch_run_task_process(
        monkeypatch,
        _fake_run_task_process(None, tail=_TIMEOUT_TAIL, result_bytes=result_bytes),
    )
    client = FakeKitaruAPIClient()
    task = make_task(kind=kind, attempt=1)
    plugin = PackagePluginSpec(entrypoint="pkg.mod:run", requirement="pkg==1.0")
    if kind is TaskKind.IMPORTER:
        spec = make_importer_spec(
            task.id,
            plugin=plugin,
            source=ApiImportSourceSpec(query=ImportQuery(trace_ids=["t1"])),
            timeout_seconds=45,
        )
    else:
        spec = make_evaluator_spec(task.id, plugin=plugin, timeout_seconds=45)
    running_task = task.model_copy(update={"status": TaskStatus.RUNNING})
    client.tasks.update_responses.append(running_task)
    client.tasks.update_responses.append(running_task)
    canceled = asyncio.Event()
    if cancel:
        canceled.set()

    await TaskRunner(_ctx(tmp_path, client)).execute(make_claimed(task, spec), canceled)
    _, request = client.tasks.update_calls[-1]
    return request


async def test_timed_out_import_reports_its_saved_fatal_error(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A timed-out import reports the timeout, its fatal error, and the tail."""
    request = await _run_killed_task(
        tmp_path, monkeypatch, json.dumps(_FATAL_IMPORT_RESULT).encode()
    )

    assert request.status == TaskStatus.TIMED_OUT
    assert request.error == (
        f"{_TIMEOUT_ERROR} The import failed before the timeout: 403 Forbidden"
        f"\n\n{_TIMEOUT_TAIL}"
    )
    assert request.result is None


@pytest.mark.parametrize(
    "result_bytes",
    [
        None,
        b"not json",
        b"[]",
        json.dumps({"fatal_error": "403 Forbidden"}).encode(),
        json.dumps({**_IMPORT_STATS, "fatal_error": 403}).encode(),
        json.dumps(_IMPORT_STATS).encode(),
        json.dumps({**_IMPORT_STATS, "fatal_error": None}).encode(),
        json.dumps({**_IMPORT_STATS, "fatal_error": ""}).encode(),
    ],
    ids=[
        "missing",
        "invalid-json",
        "not-an-object",
        "missing-fields",
        "non-string-error",
        "no-fatal-error",
        "null-fatal-error",
        "empty-fatal-error",
    ],
)
async def test_timed_out_import_without_a_fatal_error_keeps_the_message(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, result_bytes: bytes | None
) -> None:
    """Without a usable fatal error, an import timeout reads as before."""
    request = await _run_killed_task(tmp_path, monkeypatch, result_bytes)

    assert request.status == TaskStatus.TIMED_OUT
    assert request.error == f"{_TIMEOUT_ERROR}\n\n{_TIMEOUT_TAIL}"


async def test_timed_out_non_import_ignores_a_fatal_error(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Only imports add a saved fatal error to the timeout message."""
    request = await _run_killed_task(
        tmp_path,
        monkeypatch,
        json.dumps(_FATAL_IMPORT_RESULT).encode(),
        kind=TaskKind.EVALUATOR,
    )

    assert request.status == TaskStatus.TIMED_OUT
    assert request.error == f"{_TIMEOUT_ERROR}\n\n{_TIMEOUT_TAIL}"


async def test_canceled_import_ignores_a_fatal_error(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A canceled import is still reported without an error or result."""
    request = await _run_killed_task(
        tmp_path,
        monkeypatch,
        json.dumps(_FATAL_IMPORT_RESULT).encode(),
        cancel=True,
    )

    assert request.status == TaskStatus.CANCELED
    assert request.error is None
    assert request.result is None


async def test_exit_before_kill_wins_over_a_requested_cancel(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A recorded exit code is reported even when a cancel was requested."""
    _patch_run_task_process(monkeypatch, _fake_run_task_process(0))
    client = FakeKitaruAPIClient()
    task = make_task(kind=TaskKind.AGENT, attempt=1)
    spec = make_agent_spec(task.id)
    running_task = task.model_copy(update={"status": TaskStatus.RUNNING})
    completed_task = running_task.model_copy(update={"status": TaskStatus.COMPLETED})
    client.tasks.update_responses.append(running_task)
    client.tasks.update_responses.append(completed_task)

    canceled = asyncio.Event()
    canceled.set()
    result = await TaskRunner(_ctx(tmp_path, client)).execute(
        make_claimed(task, spec), canceled
    )

    assert result.status == TaskStatus.COMPLETED
    _, request = client.tasks.update_calls[-1]
    assert request.status == TaskStatus.COMPLETED


async def test_execute_scopes_client_calls_and_process_env_to_the_claimed_token(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The runner threads the claimed task's token to the client and the process."""
    captured_envs: list[dict[str, str]] = []

    async def _fake(process: TaskProcess, canceled: asyncio.Event) -> ProcessResult:
        captured_envs.append(process.env)
        return ProcessResult(returncode=0, tail="")

    _patch_run_task_process(monkeypatch, _fake)
    client = FakeKitaruAPIClient()
    seen_tokens: list[str] = []
    real_with_token = client.with_token

    def _spy_with_token(token: str) -> FakeKitaruAPIClient:
        seen_tokens.append(token)
        return real_with_token(token)

    monkeypatch.setattr(client, "with_token", _spy_with_token)
    task = make_task(kind=TaskKind.AGENT, attempt=1)
    spec = make_agent_spec(task.id)
    running_task = task.model_copy(update={"status": TaskStatus.RUNNING})
    completed_task = running_task.model_copy(update={"status": TaskStatus.COMPLETED})
    client.tasks.update_responses.append(running_task)
    client.tasks.update_responses.append(completed_task)

    await TaskRunner(_ctx(tmp_path, client)).execute(
        make_claimed(task, spec, token="claim-token-xyz"), asyncio.Event()
    )

    assert seen_tokens == ["claim-token-xyz"]
    assert captured_envs[0]["KITARU_API_TOKEN"] == "claim-token-xyz"


async def test_prepare_failure_fails_the_task_with_the_label_and_exception(
    tmp_path: Path,
) -> None:
    """A handler.prepare failure fails the task with a labeled message."""
    client = FakeKitaruAPIClient()
    task = make_task(kind=TaskKind.AGENT, attempt=1)
    # A set() is not JSON serializable, which fails inside AgentHandler.prepare.
    spec = make_agent_spec(task.id, inputs={1, 2, 3})
    running_task = task.model_copy(update={"status": TaskStatus.RUNNING})
    failed_task = running_task.model_copy(update={"status": TaskStatus.FAILED})
    client.tasks.update_responses.append(running_task)
    client.tasks.update_responses.append(failed_task)

    await TaskRunner(_ctx(tmp_path, client)).execute(
        make_claimed(task, spec), asyncio.Event()
    )

    _, request = client.tasks.update_calls[-1]
    assert request.status == TaskStatus.FAILED
    assert request.error.startswith("Failed to prepare the Agent process:")


async def test_failing_setup_hook_fails_the_task(tmp_path: Path) -> None:
    """A setup hook failure fails the task with the hook type in the error."""
    client = FakeKitaruAPIClient()
    task = make_task(kind=TaskKind.AGENT, attempt=1)
    # The run spec has no working directory, so the copy_workdir setup raises.
    spec = make_agent_spec(task.id, hooks=[CopyWorkdirHook()])
    running_task = task.model_copy(update={"status": TaskStatus.RUNNING})
    failed_task = running_task.model_copy(update={"status": TaskStatus.FAILED})
    client.tasks.update_responses.append(running_task)
    client.tasks.update_responses.append(failed_task)

    await TaskRunner(_ctx(tmp_path, client)).execute(
        make_claimed(task, spec), asyncio.Event()
    )

    _, request = client.tasks.update_calls[-1]
    assert request.status == TaskStatus.FAILED
    assert request.error.startswith("Hook copy_workdir failed:")


async def test_failing_teardown_command_fails_a_successful_task(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A teardown command failure fails a task whose process succeeded."""
    _patch_run_task_process(monkeypatch, _fake_run_task_process(0))
    client = FakeKitaruAPIClient()
    task = make_task(kind=TaskKind.AGENT, attempt=1)
    working_dir = tmp_path / "work"
    working_dir.mkdir()
    spec = make_agent_spec(
        task.id,
        working_dir=str(working_dir),
        hooks=[TeardownCommandHook(command="exit 3")],
    )
    running_task = task.model_copy(update={"status": TaskStatus.RUNNING})
    failed_task = running_task.model_copy(update={"status": TaskStatus.FAILED})
    client.tasks.update_responses.append(running_task)
    client.tasks.update_responses.append(failed_task)

    await TaskRunner(_ctx(tmp_path, client)).execute(
        make_claimed(task, spec), asyncio.Event()
    )

    _, request = client.tasks.update_calls[-1]
    assert request.status == TaskStatus.FAILED
    assert "Hook teardown_command failed:" in request.error


async def test_copy_workdir_hook_runs_the_process_in_the_copied_directory(
    tmp_path: Path,
) -> None:
    """A copy_workdir hook runs the task process in the copy, not the original."""
    client = FakeKitaruAPIClient()
    original = tmp_path / "original"
    original.mkdir()
    task = make_task(kind=TaskKind.AGENT, attempt=1)
    command = 'touch marker.txt && printf \'"%s"\' "$PWD" > "$KITARU_TASK_RESULT_PATH"'
    spec = make_agent_spec(
        task.id,
        command=command,
        working_dir=str(original),
        hooks=[CopyWorkdirHook()],
    )
    running_task = task.model_copy(update={"status": TaskStatus.RUNNING})
    completed_task = running_task.model_copy(update={"status": TaskStatus.COMPLETED})
    client.tasks.update_responses.append(running_task)
    client.tasks.update_responses.append(completed_task)

    await TaskRunner(_ctx(tmp_path, client)).execute(
        make_claimed(task, spec), asyncio.Event()
    )

    _, request = client.tasks.update_calls[-1]
    assert request.status == TaskStatus.COMPLETED
    assert request.result.endswith("hook-0-workdir")
    assert not (original / "marker.txt").exists()


async def test_running_transition_conflict_abandons_without_running_the_process(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A 409 on the running transition abandons the attempt immediately."""
    called = False

    async def _unexpected_run(
        process: TaskProcess, canceled: asyncio.Event
    ) -> ProcessResult:
        nonlocal called
        called = True
        return ProcessResult(returncode=0, tail="")

    _patch_run_task_process(monkeypatch, _unexpected_run)
    client = FakeKitaruAPIClient()
    task = make_task(kind=TaskKind.AGENT, attempt=1)
    spec = make_agent_spec(task.id)
    client.tasks.update_responses.append(APIError(409, "stale attempt"))

    result = await TaskRunner(_ctx(tmp_path, client)).execute(
        make_claimed(task, spec), asyncio.Event()
    )

    assert result == task
    assert called is False
    assert len(client.tasks.update_calls) == 1


async def test_running_transition_hard_failure_abandons_the_attempt(
    tmp_path: Path,
) -> None:
    """A hard transport failure on the running transition abandons the attempt."""
    client = FakeKitaruAPIClient()
    task = make_task(kind=TaskKind.AGENT, attempt=1)
    spec = make_agent_spec(task.id)
    client.tasks.update_responses.append(httpx.ConnectError("down"))

    result = await TaskRunner(_ctx(tmp_path, client)).execute(
        make_claimed(task, spec), asyncio.Event()
    )

    assert result == task
    assert len(client.tasks.update_calls) == 1


@pytest.mark.parametrize(
    "error",
    [
        AuthenticationError(401, "token rejected"),
        AuthorizationError(403, "token rejected"),
    ],
)
async def test_running_transition_token_rejection_abandons_without_running_the_process(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, error: APIError
) -> None:
    """A rejected token on the running transition abandons the attempt immediately."""
    called = False

    async def _unexpected_run(
        process: TaskProcess, canceled: asyncio.Event
    ) -> ProcessResult:
        nonlocal called
        called = True
        return ProcessResult(returncode=0, tail="")

    _patch_run_task_process(monkeypatch, _unexpected_run)
    client = FakeKitaruAPIClient()
    task = make_task(kind=TaskKind.AGENT, attempt=1)
    spec = make_agent_spec(task.id)
    client.tasks.update_responses.append(error)

    result = await TaskRunner(_ctx(tmp_path, client)).execute(
        make_claimed(task, spec), asyncio.Event()
    )

    assert result == task
    assert called is False
    assert len(client.tasks.update_calls) == 1


async def test_completion_conflict_with_reclaimed_attempt_drops_the_transition(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A completion conflict on a superseded attempt only refetches the task."""
    _patch_run_task_process(monkeypatch, _fake_run_task_process(0))
    client = FakeKitaruAPIClient()
    task = make_task(kind=TaskKind.AGENT, attempt=1)
    spec = make_agent_spec(task.id)
    running_task = task.model_copy(update={"status": TaskStatus.RUNNING})
    client.tasks.update_responses.append(running_task)
    client.tasks.update_responses.append(APIError(409, "conflict"))
    reclaimed_task = task.model_copy(
        update={"attempt": 2, "status": TaskStatus.RUNNING}
    )
    client.tasks.get_responses.append(reclaimed_task)

    result = await TaskRunner(_ctx(tmp_path, client)).execute(
        make_claimed(task, spec), asyncio.Event()
    )

    assert result == reclaimed_task
    # Only the running PATCH and the rejected completion PATCH were sent, no
    # failed transition follows a superseded attempt.
    assert len(client.tasks.update_calls) == 2


async def test_completion_conflict_agent_without_result_session(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """An agent completion conflict with no linked session names that fact."""
    _patch_run_task_process(monkeypatch, _fake_run_task_process(0))
    client = FakeKitaruAPIClient()
    task = make_task(kind=TaskKind.AGENT, attempt=1)
    spec = make_agent_spec(task.id)
    running_task = task.model_copy(update={"status": TaskStatus.RUNNING})
    client.tasks.update_responses.append(running_task)
    client.tasks.update_responses.append(APIError(409, "conflict"))
    client.tasks.get_responses.append(running_task)
    client.sessions.list_responses.append(Page(items=[], next_cursor=None))
    client.tasks.update_responses.append(
        running_task.model_copy(update={"status": TaskStatus.FAILED})
    )

    await TaskRunner(_ctx(tmp_path, client)).execute(
        make_claimed(task, spec), asyncio.Event()
    )

    _, request = client.tasks.update_calls[-1]
    assert request.status == TaskStatus.FAILED
    assert request.error == (
        "Agent process exited successfully without recording a result session."
    )


async def test_completion_conflict_agent_with_incomplete_session(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """An agent completion conflict with a non-completed session names its status."""
    _patch_run_task_process(monkeypatch, _fake_run_task_process(0))
    client = FakeKitaruAPIClient()
    task = make_task(kind=TaskKind.AGENT, attempt=1)
    spec = make_agent_spec(task.id)
    running_task = task.model_copy(update={"status": TaskStatus.RUNNING})
    client.tasks.update_responses.append(running_task)
    client.tasks.update_responses.append(APIError(409, "conflict"))
    client.tasks.get_responses.append(running_task)
    session = make_session_response(status=SessionStatus.FAILED)
    client.sessions.list_responses.append(Page(items=[session], next_cursor=None))
    client.tasks.update_responses.append(
        running_task.model_copy(update={"status": TaskStatus.FAILED})
    )

    await TaskRunner(_ctx(tmp_path, client)).execute(
        make_claimed(task, spec), asyncio.Event()
    )

    _, request = client.tasks.update_calls[-1]
    assert request.error == f"Result session {session.id} is failed, not completed."


async def test_completion_conflict_agent_with_failed_session_names_its_error(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """An agent completion conflict carries the failed result session's error."""
    _patch_run_task_process(monkeypatch, _fake_run_task_process(0))
    client = FakeKitaruAPIClient()
    task = make_task(kind=TaskKind.AGENT, attempt=1)
    spec = make_agent_spec(task.id)
    running_task = task.model_copy(update={"status": TaskStatus.RUNNING})
    client.tasks.update_responses.append(running_task)
    client.tasks.update_responses.append(APIError(409, "conflict"))
    client.tasks.get_responses.append(running_task)
    session = make_session_response(
        status=SessionStatus.FAILED, error="No history result for tool lookup"
    )
    client.sessions.list_responses.append(Page(items=[session], next_cursor=None))
    client.tasks.update_responses.append(
        running_task.model_copy(update={"status": TaskStatus.FAILED})
    )

    await TaskRunner(_ctx(tmp_path, client)).execute(
        make_claimed(task, spec), asyncio.Event()
    )

    _, request = client.tasks.update_calls[-1]
    assert request.error == (
        f"Result session {session.id} is failed, not completed. "
        "No history result for tool lookup"
    )


async def test_completion_conflict_non_agent_missing_result(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """An evaluator/importer completion conflict names the missing result."""
    _patch_run_task_process(monkeypatch, _fake_run_task_process(0))
    client = FakeKitaruAPIClient()
    task = make_task(kind=TaskKind.EVALUATOR, attempt=1)
    plugin = PackagePluginSpec(entrypoint="pkg.mod:evaluate", requirement="pkg==1.0")
    spec = make_evaluator_spec(task.id, plugin=plugin)
    running_task = task.model_copy(update={"status": TaskStatus.RUNNING})
    client.tasks.update_responses.append(running_task)
    client.tasks.update_responses.append(APIError(409, "conflict"))
    client.tasks.get_responses.append(running_task)
    client.tasks.update_responses.append(
        running_task.model_copy(update={"status": TaskStatus.FAILED})
    )

    await TaskRunner(_ctx(tmp_path, client)).execute(
        make_claimed(task, spec), asyncio.Event()
    )

    _, request = client.tasks.update_calls[-1]
    assert request.error == (
        "Evaluator process exited successfully without writing a result."
    )


async def test_completion_conflict_transport_failure_on_the_refetch_abandons(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A hard failure fetching the task after a completion conflict abandons."""
    _patch_run_task_process(monkeypatch, _fake_run_task_process(0))
    client = FakeKitaruAPIClient()
    task = make_task(kind=TaskKind.AGENT, attempt=1)
    spec = make_agent_spec(task.id)
    running_task = task.model_copy(update={"status": TaskStatus.RUNNING})
    client.tasks.update_responses.append(running_task)
    client.tasks.update_responses.append(APIError(409, "conflict"))
    client.tasks.get_responses.append(httpx.ConnectError("down"))

    result = await TaskRunner(_ctx(tmp_path, client)).execute(
        make_claimed(task, spec), asyncio.Event()
    )

    assert result == running_task
    assert len(client.tasks.update_calls) == 2


@pytest.mark.parametrize(
    "error",
    [
        AuthenticationError(401, "token rejected"),
        AuthorizationError(403, "token rejected"),
    ],
)
async def test_completion_conflict_token_rejection_on_the_refetch_abandons(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, error: APIError
) -> None:
    """A rejected token fetching the task after a completion conflict abandons."""
    _patch_run_task_process(monkeypatch, _fake_run_task_process(0))
    client = FakeKitaruAPIClient()
    task = make_task(kind=TaskKind.AGENT, attempt=1)
    spec = make_agent_spec(task.id)
    running_task = task.model_copy(update={"status": TaskStatus.RUNNING})
    client.tasks.update_responses.append(running_task)
    client.tasks.update_responses.append(APIError(409, "conflict"))
    client.tasks.get_responses.append(error)

    result = await TaskRunner(_ctx(tmp_path, client)).execute(
        make_claimed(task, spec), asyncio.Event()
    )

    assert result == running_task
    assert len(client.tasks.update_calls) == 2


async def test_completion_hard_failure_returns_the_running_task(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A non-409 completion failure logs and abandons, keeping the running task."""
    _patch_run_task_process(monkeypatch, _fake_run_task_process(0))
    client = FakeKitaruAPIClient()
    task = make_task(kind=TaskKind.AGENT, attempt=1)
    spec = make_agent_spec(task.id)
    running_task = task.model_copy(update={"status": TaskStatus.RUNNING})
    client.tasks.update_responses.append(running_task)
    client.tasks.update_responses.append(APIError(500, "boom"))

    result = await TaskRunner(_ctx(tmp_path, client)).execute(
        make_claimed(task, spec), asyncio.Event()
    )

    assert result == running_task
    assert len(client.tasks.update_calls) == 2


@pytest.mark.parametrize(
    "error",
    [
        AuthenticationError(401, "token rejected"),
        AuthorizationError(403, "token rejected"),
    ],
)
async def test_completion_token_rejection_returns_the_running_task(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, error: APIError
) -> None:
    """A rejected token on completion abandons, keeping the running task."""
    _patch_run_task_process(monkeypatch, _fake_run_task_process(0))
    client = FakeKitaruAPIClient()
    task = make_task(kind=TaskKind.AGENT, attempt=1)
    spec = make_agent_spec(task.id)
    running_task = task.model_copy(update={"status": TaskStatus.RUNNING})
    client.tasks.update_responses.append(running_task)
    client.tasks.update_responses.append(error)

    result = await TaskRunner(_ctx(tmp_path, client)).execute(
        make_claimed(task, spec), asyncio.Event()
    )

    assert result == running_task
    assert len(client.tasks.update_calls) == 2


async def test_nonzero_exit_logs_tail_summary_and_job_inspect_hint(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    """A nonzero exit logs the stderr tail summary and job inspection command."""
    tail = (
        "stdout tail:\n"
        "booting agent\n"
        "stderr tail:\n"
        "Traceback (most recent call last):\n"
        '  File "agent.py", line 1, in <module>\n'
        "    import missing_pkg\n"
        "ModuleNotFoundError: No module named 'missing_pkg'\n"
    )
    _patch_run_task_process(monkeypatch, _fake_run_task_process(1, tail=tail))
    client = FakeKitaruAPIClient()
    task = make_task(kind=TaskKind.AGENT, attempt=1)
    spec = make_agent_spec(task.id)
    running_task = task.model_copy(update={"status": TaskStatus.RUNNING})
    failed_task = running_task.model_copy(update={"status": TaskStatus.FAILED})
    client.tasks.update_responses.extend([running_task, failed_task])

    with caplog.at_level(logging.INFO, logger="kitaru.worker.task_runner"):
        await TaskRunner(_ctx(tmp_path, client)).execute(
            make_claimed(task, spec), asyncio.Event()
        )

    failure_logs = [
        record.getMessage() for record in caplog.records if "failed:" in record.message
    ]
    assert len(failure_logs) == 1
    message = failure_logs[0]
    assert f"Task {task.id} (job {task.job_id}) failed:" in message
    assert "Agent process exited with code 1." in message
    assert (
        "Last output: import missing_pkg | "
        "ModuleNotFoundError: No module named 'missing_pkg'"
    ) in message
    assert "booting agent" not in message
    assert f"(inspect with: kitaru job get {task.job_id} --tasks)" in message


@pytest.mark.parametrize(
    ("tail", "expected_fragment", "forbid_last_output"),
    [
        (
            "stdout tail:\nfirst line\nfatal from stdout\nstderr tail:\n   \n",
            "Last output: first line | fatal from stdout",
            False,
        ),
        (
            "",
            "",
            True,
        ),
        (
            f"stderr tail:\n{'x' * (MAX_LOG_TAIL_CHARS + 50)}\nValueError: bad input\n",
            "Last output: ValueError: bad input",
            False,
        ),
        (
            f"stderr tail:\n{'z' * (MAX_LOG_TAIL_CHARS + 50)}\n",
            f"Last output: {'z' * (MAX_LOG_TAIL_CHARS - 3)}...",
            False,
        ),
    ],
)
async def test_nonzero_exit_log_tail_summary_edge_cases(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
    tail: str,
    expected_fragment: str,
    forbid_last_output: bool,
) -> None:
    """Failure logs fall back to stdout, bound length, and omit empty tails."""
    _patch_run_task_process(monkeypatch, _fake_run_task_process(1, tail=tail))
    client = FakeKitaruAPIClient()
    task = make_task(kind=TaskKind.AGENT, attempt=1)
    spec = make_agent_spec(task.id)
    running_task = task.model_copy(update={"status": TaskStatus.RUNNING})
    failed_task = running_task.model_copy(update={"status": TaskStatus.FAILED})
    client.tasks.update_responses.extend([running_task, failed_task])

    with caplog.at_level(logging.INFO, logger="kitaru.worker.task_runner"):
        await TaskRunner(_ctx(tmp_path, client)).execute(
            make_claimed(task, spec), asyncio.Event()
        )

    failure_logs = [
        record.getMessage() for record in caplog.records if "failed:" in record.message
    ]
    assert len(failure_logs) == 1
    message = failure_logs[0]
    assert f"(inspect with: kitaru job get {task.job_id} --tasks)" in message
    if forbid_last_output:
        assert "Last output:" not in message
    else:
        assert expected_fragment in message


async def test_timeout_logs_tail_summary_and_job_inspect_hint(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    """A timed-out task logs its tail snippet and job inspection command."""
    _patch_run_task_process(
        monkeypatch,
        _fake_run_task_process(None, tail="stderr tail:\nwaiting on upstream\n"),
    )
    client = FakeKitaruAPIClient()
    task = make_task(kind=TaskKind.AGENT, attempt=1)
    spec = make_agent_spec(task.id, timeout_seconds=45)
    running_task = task.model_copy(update={"status": TaskStatus.RUNNING})
    timed_out_task = running_task.model_copy(update={"status": TaskStatus.TIMED_OUT})
    client.tasks.update_responses.extend([running_task, timed_out_task])

    with caplog.at_level(logging.INFO, logger="kitaru.worker.task_runner"):
        await TaskRunner(_ctx(tmp_path, client)).execute(
            make_claimed(task, spec), asyncio.Event()
        )

    timeout_logs = [
        record.getMessage()
        for record in caplog.records
        if "timed out after" in record.message
    ]
    assert len(timeout_logs) == 1
    message = timeout_logs[0]
    assert f"Task {task.id} (job {task.job_id}) timed out after 45 seconds." in message
    assert "Last output: waiting on upstream" in message
    assert f"(inspect with: kitaru job get {task.job_id} --tasks)" in message


async def test_agent_command_and_working_dir_logged_once_per_agent_version(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    """The runner logs each agent version's command and working_dir once."""
    _patch_run_task_process(monkeypatch, _fake_run_task_process(0))
    client = FakeKitaruAPIClient()
    runner = TaskRunner(_ctx(tmp_path, client))

    version_a = uuid.uuid4()
    version_b = uuid.uuid4()

    async def _run_agent(
        version_id: uuid.UUID, command: str, working_dir: str | None
    ) -> None:
        task = make_task(kind=TaskKind.AGENT, attempt=1, agent_version_id=version_id)
        spec = make_agent_spec(task.id, command=command, working_dir=working_dir)
        running_task = task.model_copy(update={"status": TaskStatus.RUNNING})
        completed_task = running_task.model_copy(
            update={"status": TaskStatus.COMPLETED}
        )
        client.tasks.update_responses.extend([running_task, completed_task])
        await runner.execute(make_claimed(task, spec), asyncio.Event())

    with caplog.at_level(logging.INFO, logger="kitaru.worker.task_runner"):
        await _run_agent(version_a, "uv run python agent.py", "/srv/agent")
        await _run_agent(version_a, "uv run python agent.py", "/srv/agent")
        await _run_agent(version_a, "python -m agent", "/srv/agent")
        await _run_agent(version_b, "python other.py", None)

        eval_task = make_task(kind=TaskKind.EVALUATOR, attempt=1)
        eval_spec = make_evaluator_spec(
            eval_task.id,
            plugin=PackagePluginSpec(
                entrypoint="pkg.mod:evaluate", requirement="pkg==1.0"
            ),
        )
        eval_running = eval_task.model_copy(update={"status": TaskStatus.RUNNING})
        eval_completed = eval_running.model_copy(
            update={"status": TaskStatus.COMPLETED}
        )
        client.tasks.update_responses.extend([eval_running, eval_completed])
        await runner.execute(make_claimed(eval_task, eval_spec), asyncio.Event())

    command_logs = [
        record.getMessage()
        for record in caplog.records
        if record.getMessage().startswith(("Agent version ", "Agent command:"))
    ]
    assert command_logs == [
        f"Agent version {version_a} command: uv run python agent.py "
        "(working_dir: /srv/agent)",
        f"Agent version {version_a} command: python -m agent (working_dir: /srv/agent)",
        f"Agent version {version_b} command: python other.py "
        f"(working_dir: {os.getcwd()} (inherited from worker))",
    ]
