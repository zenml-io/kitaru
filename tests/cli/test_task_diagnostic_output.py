#  Copyright (c) ZenML GmbH 2026. All Rights Reserved.
"""Readable worker coverage updates without raw task payloads."""

import io
import json
import uuid
from contextlib import asynccontextmanager
from datetime import UTC, datetime
from types import SimpleNamespace
from typing import TextIO, cast

import pytest
from tests.cli.experiment_run_fakes import StubRunsClient, build_run

from kitaru.api_models.v1.experiment_run import ExperimentRunStatus
from kitaru.api_models.v1.job import JobKind, JobResponse, JobStatus
from kitaru.api_models.v1.task import TaskDiagnosticsResponse
from kitaru.cli import app as app_module
from kitaru.cli import experiment_runs, invocation_context, jobs
from kitaru.cli.config import ClientConfig
from kitaru.cli.output import (
    CLIError,
    CommandResult,
    OutputContext,
    emit_error,
    emit_event,
    emit_result,
    reset_output_context,
    set_output_context,
)


class _TTYStringIO(io.StringIO):
    """In-memory stream reporting an interactive terminal and tracking flushes."""

    def __init__(self) -> None:
        super().__init__()
        self.flush_count = 0

    def isatty(self) -> bool:
        """Report an interactive terminal."""
        return True

    def flush(self) -> None:
        """Record and perform one flush."""
        self.flush_count += 1
        super().flush()


class _BrokenTTYStringIO(_TTYStringIO):
    """Interactive stream whose write fails with a broken pipe."""

    def write(self, s: str) -> int:
        """Simulate a closed terminal stream."""
        raise BrokenPipeError


def test_text_diagnostics_show_warning_and_recovery_without_line_injection() -> None:
    """Text mode escapes newlines/controls and deduplicates repeated lines."""
    stdout = io.StringIO()
    token = set_output_context(
        OutputContext(
            command="job.watch",
            mode="text",
            debug=False,
            traceback=False,
            stdout=stdout,
            stderr=io.StringIO(),
            rich=False,
        )
    )
    try:
        emit_event("diagnostics", {"warnings": []})
        emit_event(
            "diagnostics",
            {
                "task_diagnostics": {"groups": [{"labels": {"internal": "value"}}]},
                "warnings": [
                    "One analyzer task needs --claim analyzer.\n"
                    "Worker coverage restored.\t"
                ],
            },
        )
        emit_event(
            "diagnostics",
            {
                "warnings": [
                    "One analyzer task needs --claim analyzer.\n"
                    "Worker coverage restored.\t"
                ],
            },
        )
        emit_event("diagnostics", {"warnings": []})
        emit_event("diagnostics", {"warnings": []})
    finally:
        reset_output_context(token)

    assert stdout.getvalue().splitlines() == [
        "Warning: One analyzer task needs --claim analyzer."
        "\\u000aWorker coverage restored.\\u0009",
        "Worker coverage restored.",
    ]


def test_json_diagnostics_forward_to_tty_stderr_only() -> None:
    """Explicit JSON forwards diagnostics to TTY stderr without touching stdout."""
    stdout = io.StringIO()
    stderr = _TTYStringIO()
    token = set_output_context(
        OutputContext(
            command="experiment.run.start",
            mode="json",
            debug=False,
            traceback=False,
            stdout=stdout,
            stderr=stderr,
            rich=False,
        )
    )
    try:
        emit_event("snapshot", {"status": "running"})
        emit_event(
            "diagnostics",
            {
                "task_diagnostics": {"groups": [{"kind": "agent"}]},
                "warnings": [
                    "16 agent task(s) pending; Authorization: Bearer secret-token "
                    "label=\x1b[31mred\nWorker coverage restored."
                ],
            },
        )
        first_flushes = stderr.flush_count
        assert first_flushes >= 1
        assert len(stderr.getvalue().splitlines()) == 1
        emit_event("diagnostics", {"warnings": []})
        assert stderr.flush_count > first_flushes
    finally:
        reset_output_context(token)

    assert stdout.getvalue() == ""
    lines = stderr.getvalue().splitlines()
    assert len(lines) == 2
    assert lines[0].startswith("Warning: 16 agent task(s) pending;")
    assert "secret-token" not in lines[0]
    assert "\x1b[31m" not in lines[0]
    assert "\\u001b[31m" in lines[0]
    assert "\\u000aWorker coverage restored." in lines[0]
    assert lines[1] == "Worker coverage restored."


@pytest.mark.parametrize(
    ("stderr_factory", "machine"),
    [
        (io.StringIO, False),
        (_TTYStringIO, True),
    ],
)
def test_json_diagnostics_stay_silent_when_piped_or_machine_mode(
    stderr_factory: type[io.StringIO], machine: bool
) -> None:
    """Piped or --machine JSON keeps stderr clean for single-document errors."""
    stdout = io.StringIO()
    stderr = stderr_factory()
    token = set_output_context(
        OutputContext(
            command="experiment.run.start",
            mode="json",
            debug=False,
            traceback=False,
            stdout=stdout,
            stderr=stderr,
            rich=False,
            machine=machine,
        )
    )
    try:
        emit_event(
            "diagnostics",
            {
                "warnings": ["16 agent task(s) pending; no compatible live worker."],
            },
        )
        emit_event("diagnostics", {"warnings": []})
    finally:
        reset_output_context(token)

    assert stdout.getvalue() == ""
    assert stderr.getvalue() == ""


@pytest.mark.parametrize("machine_flag", [False, True])
def test_cli_main_honors_machine_flag_for_json_tty_diagnostics(
    monkeypatch: pytest.MonkeyPatch, machine_flag: bool
) -> None:
    """`app.main` forwards JSON diagnostics on TTY stderr unless `--machine` is set."""

    @asynccontextmanager
    async def _fake_open_asset_client():
        yield object()

    async def _fake_watch_job(*_args: object, **_kwargs: object) -> CommandResult:
        emit_event(
            "diagnostics",
            {"warnings": ["1 agent task(s) pending; no compatible live worker."]},
        )
        return CommandResult(item={"status": "completed"}, event="terminal")

    monkeypatch.delenv("KITARU_MACHINE_MODE", raising=False)
    monkeypatch.setattr(app_module, "read_config", ClientConfig)
    monkeypatch.setattr(
        invocation_context, "open_asset_client", _fake_open_asset_client
    )
    monkeypatch.setattr(jobs, "watch_job", _fake_watch_job)
    stdout = io.StringIO()
    stderr = _TTYStringIO()
    argv = ["job", "watch", str(uuid.uuid4()), "--output", "json"]
    if machine_flag:
        argv.append("--machine")
    with monkeypatch.context() as scoped:
        scoped.setattr(app_module.sys, "stdout", stdout)
        scoped.setattr(app_module.sys, "stderr", stderr)
        assert app_module.main(argv) == 0

    assert json.loads(stdout.getvalue())["item"] == {"status": "completed"}
    if machine_flag:
        assert stderr.getvalue() == ""
    else:
        assert "Warning: 1 agent task(s) pending" in stderr.getvalue()


@pytest.mark.parametrize("stderr_kind", ["none", "closed", "broken_pipe"])
def test_json_diagnostics_tolerate_unavailable_or_broken_stderr(
    stderr_kind: str,
) -> None:
    """Advisory stderr failures never abort JSON output on stdout."""
    stdout = io.StringIO()
    stderr: TextIO
    if stderr_kind == "none":
        stderr = cast(TextIO, None)
    elif stderr_kind == "closed":
        closed = _TTYStringIO()
        closed.close()
        stderr = closed
    else:
        stderr = _BrokenTTYStringIO()
    token = set_output_context(
        OutputContext(
            command="experiment.run.start",
            mode="json",
            debug=False,
            traceback=False,
            stdout=stdout,
            stderr=stderr,
            rich=False,
        )
    )
    try:
        emit_event(
            "diagnostics",
            {"warnings": ["16 agent task(s) pending; no compatible live worker."]},
        )
        assert emit_result(CommandResult(item={"status": "completed"})) == 0
    finally:
        reset_output_context(token)

    payload = json.loads(stdout.getvalue())
    assert payload["ok"] is True
    assert payload["item"] == {"status": "completed"}


async def test_poll_run_json_deduplicates_diagnostics_and_recovery_on_tty_stderr() -> (
    None
):
    """Repeated warning snapshots and draining healthy counts print once each."""
    run_client = StubRunsClient()
    agent_version_id = uuid.uuid4()
    running = build_run(
        run_client.run_id,
        ExperimentRunStatus.RUNNING,
        experiment_id=run_client.experiment.id,
        cohort_version_id=run_client.cohort_version.id,
        agent_version_id=run_client.agent_version.id,
    )
    completed = build_run(
        run_client.run_id,
        ExperimentRunStatus.COMPLETED,
        experiment_id=run_client.experiment.id,
        cohort_version_id=run_client.cohort_version.id,
        agent_version_id=run_client.agent_version.id,
        completed=16,
    )
    run_client.get_responses = [running, running, running, running, running, completed]

    def _snapshot(
        live_workers: int, pending_tasks: int, reasons: list[str]
    ) -> TaskDiagnosticsResponse:
        return TaskDiagnosticsResponse.model_validate(
            {
                "live_worker_count": live_workers,
                "pending_task_count": pending_tasks,
                "truncated": False,
                "groups": [
                    {
                        "kind": "agent",
                        "agent_version_id": str(agent_version_id),
                        "labels": {},
                        "reasons": reasons,
                        "task_count": pending_tasks,
                        "task_ids": [],
                        "job_ids": [],
                    }
                ],
            }
        )

    observations = [
        _snapshot(1, 16, ["claim_mismatch"]),
        _snapshot(2, 16, ["claim_mismatch"]),
        _snapshot(3, 16, []),
        _snapshot(3, 10, []),
        _snapshot(3, 4, []),
    ]

    class _Tasks:
        async def diagnostics(self, **_kwargs) -> TaskDiagnosticsResponse:
            return observations.pop(0)

    async def _no_sleep(_: float) -> None:
        return None

    client = SimpleNamespace(
        experiment_runs=run_client.experiment_runs,
        tasks=_Tasks(),
    )
    stdout = io.StringIO()
    stderr = _TTYStringIO()
    token = set_output_context(
        OutputContext(
            command="experiment.run.start",
            mode="json",
            debug=False,
            traceback=False,
            stdout=stdout,
            stderr=stderr,
            rich=False,
        )
    )
    try:
        settled = await experiment_runs.poll_run(
            client,
            run_client.run_id,
            interval=1.0,
            timeout=60.0,
            sleep=_no_sleep,
        )
        assert emit_result(CommandResult(item=settled.model_dump(mode="json"))) == 0
    finally:
        reset_output_context(token)

    assert observations == []
    payload = json.loads(stdout.getvalue())
    assert payload["ok"] is True
    assert payload["item"]["status"] == "completed"
    stderr_lines = stderr.getvalue().splitlines()
    assert len(stderr_lines) == 2
    assert f"--claim agent={agent_version_id}" in stderr_lines[0]
    assert stderr_lines[1] == "Worker coverage restored."


async def test_poll_job_json_tty_stderr_warns_before_timeout_error() -> None:
    """`poll_job` warns on TTY stderr during wait and writes the JSON error last."""
    now = datetime.now(UTC)
    job = JobResponse(
        id=uuid.uuid4(),
        owner_id=uuid.uuid4(),
        created=now,
        updated=now,
        kind=JobKind.IMPORT,
        status=JobStatus.RUNNING,
    )

    class _Clock:
        def __init__(self) -> None:
            self.now = 0.0

        def __call__(self) -> float:
            return self.now

        async def sleep(self, seconds: float) -> None:
            self.now += seconds

    class _Tasks:
        async def diagnostics(self, **_kwargs) -> TaskDiagnosticsResponse:
            return TaskDiagnosticsResponse.model_validate(
                {
                    "live_worker_count": 1,
                    "pending_task_count": 1,
                    "truncated": False,
                    "groups": [
                        {
                            "kind": "analyzer",
                            "labels": {},
                            "reasons": ["claim_mismatch"],
                            "task_count": 1,
                            "task_ids": [],
                            "job_ids": [],
                        }
                    ],
                }
            )

    async def _get_job(_job_id: uuid.UUID) -> JobResponse:
        return job

    client = SimpleNamespace(
        jobs=SimpleNamespace(get=_get_job),
        tasks=_Tasks(),
    )
    clock = _Clock()
    stdout = io.StringIO()
    stderr = _TTYStringIO()
    token = set_output_context(
        OutputContext(
            command="job.watch",
            mode="json",
            debug=False,
            traceback=False,
            stdout=stdout,
            stderr=stderr,
            rich=False,
        )
    )
    try:
        with pytest.raises(CLIError) as raised:
            await jobs.poll_job(
                client,
                job.id,
                interval=1.0,
                timeout=1.0,
                clock=clock,
                sleep=clock.sleep,
            )
        assert emit_error(raised.value) == 7
    finally:
        reset_output_context(token)

    assert stdout.getvalue() == ""
    stderr_lines = stderr.getvalue().splitlines()
    assert len(stderr_lines) == 2
    assert stderr_lines[0].startswith("Warning: 1 analyzer task(s) pending;")
    error_doc = json.loads(stderr_lines[-1])
    assert error_doc["ok"] is False
    assert error_doc["error"]["kind"] == "timeout"
