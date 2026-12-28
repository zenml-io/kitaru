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
"""Worker CLI configuration, lifecycle, and inspection behavior."""

import asyncio
import builtins
import inspect
import io
import json
import signal
import uuid
from collections.abc import Callable
from dataclasses import dataclass, field
from datetime import UTC, datetime
from types import SimpleNamespace
from typing import Any, TextIO, get_args

import httpx
import pytest

from kitaru.api_models.v1.task import TaskKind
from kitaru.api_models.v1.worker import (
    LabelSelector,
    WorkerClaim,
    WorkerListParams,
    WorkerResponse,
    WorkerRuntime,
)
from kitaru.cli import app as app_module
from kitaru.cli import command_registry, worker_commands, workers
from kitaru.cli.config import ResolvedTarget
from kitaru.cli.output import (
    CLIError,
    CommandResult,
    OutputContext,
    emit_event,
    emit_result,
    reset_output_context,
    set_output_context,
)


class DrainWorker:
    """Worker fake that exposes whether graceful drain waits for held work."""

    def __init__(self) -> None:
        self.started = asyncio.Event()
        self.release = asyncio.Event()
        self.stop: asyncio.Event | None = None
        self.canceled = asyncio.Event()

    async def run(self, stop: asyncio.Event | None = None) -> None:
        """Wait for stop, then model a held task that drains later."""
        assert stop is not None
        self.stop = stop
        self.started.set()
        await stop.wait()
        await self.release.wait()

    def cancel_inflight(self) -> None:
        """Record that cancellation of held tasks was requested."""
        self.canceled.set()


@dataclass
class StubWorkers:
    """Worker resource fake for list and exact-id lookup."""

    items: list[WorkerResponse]
    list_calls: list[Any] = field(default_factory=list)

    async def list(self, params: Any = None) -> Any:
        self.list_calls.append(params)
        return SimpleNamespace(items=self.items, next_cursor=None)

    async def iter(self):
        for item in self.items:
            yield item

    async def get(self, worker_id: uuid.UUID) -> WorkerResponse:
        return next(item for item in self.items if item.id == worker_id)


def _response(name: str, *, live: bool) -> WorkerResponse:
    """Build a worker response with only behavior-relevant fields."""
    now = datetime.now(UTC)
    return WorkerResponse(
        id=uuid.uuid4(),
        owner_id=uuid.uuid4(),
        created=now,
        updated=now,
        name=name,
        scope={"claims": [{"kind": "agent"}]},
        runtime=WorkerRuntime(platform="bare"),
        concurrency=1,
        last_seen_at=datetime.now(UTC),
        live=live,
        metadata={},
    )


def _output_context(stdout: TextIO, stderr: TextIO) -> OutputContext:
    return OutputContext(
        command="worker.start",
        mode="jsonl",
        debug=False,
        traceback=False,
        stdout=stdout,
        stderr=stderr,
        rich=False,
    )


def test_config_merge_overrides_only_explicit_scope_fields(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """CLI claims refine env scope while preserving selectors and job id."""
    job_id = uuid.uuid4()
    monkeypatch.setenv("KITARU_WORKER_SCOPE__CLAIMS", '[{"kind": "importer"}]')
    monkeypatch.setenv(
        "KITARU_WORKER_SCOPE__SELECTORS",
        '[{"key":"pool","values":["cpu"],"required":true}]',
    )
    monkeypatch.setenv("KITARU_WORKER_SCOPE__JOB_ID", str(job_id))
    monkeypatch.setenv("KITARU_WORKER_CONCURRENCY", "2")
    monkeypatch.setenv("KITARU_WORKER_METADATA", '{"source":"env"}')

    config = workers.build_worker_config(
        claims=["agent", "evaluator"],
        concurrency=4,
        metadata=["source=cli", "pool=local"],
    )

    assert config.scope.claims == [
        WorkerClaim(kind=TaskKind.AGENT),
        WorkerClaim(kind=TaskKind.EVALUATOR),
    ]
    assert config.scope.selectors == [
        LabelSelector(key="pool", values=["cpu"], required=True)
    ]
    assert config.scope.job_id == job_id
    assert config.concurrency == 4
    assert config.metadata == {"source": "cli", "pool": "local"}
    assert "request_timeout" not in type(config).model_fields


def test_config_merge_defaults_exclude_agent_claims() -> None:
    """Default CLI worker claims exclude agent tasks even when pinned to a job."""
    job_id = uuid.uuid4()
    default_config = workers.build_worker_config()
    job_pinned = workers.build_worker_config(job_id=job_id)

    expected = {TaskKind.EVALUATOR, TaskKind.IMPORTER, TaskKind.ANALYZER}
    assert {claim.kind for claim in default_config.scope.claims} == expected
    assert {claim.kind for claim in job_pinned.scope.claims} == expected
    assert job_pinned.scope.job_id == job_id


def test_config_merge_parses_a_versioned_agent_claim() -> None:
    """A --claim value of agent=UUID parses to a versioned agent claim."""
    agent_version_id = uuid.uuid4()
    config = workers.build_worker_config(claims=[f"agent={agent_version_id}"])
    assert config.scope.claims == [
        WorkerClaim(kind=TaskKind.AGENT, agent_version_id=agent_version_id)
    ]


def test_claim_help_lists_every_task_kind() -> None:
    """The --claim help and schema name every kind the parser accepts."""
    spec = command_registry.FUNCTION_SPECS[worker_commands.worker_start]
    schema = next(item for item in spec.parameters if item.name == "--claim")
    annotation = inspect.signature(worker_commands.worker_start).parameters["claims"]
    help_text = get_args(annotation.annotation)[1].help
    for kind in TaskKind:
        assert kind.value in schema.type
        assert kind.value in schema.description
        assert kind.value in help_text


def test_config_merge_rejects_an_invalid_claim_value() -> None:
    """An unrecognized --claim value raises a CLI error."""
    with pytest.raises(CLIError) as error:
        workers.build_worker_config(claims=["bogus"])
    assert error.value.kind == "invalid_arguments"


@pytest.mark.parametrize(
    "kwargs",
    [
        {"claims": ["agent"]},
        {"selectors": ["env=prod"]},
        {"job_id": uuid.uuid4()},
    ],
)
def test_config_merge_rejects_scope_flags_with_a_worker_id(
    monkeypatch: pytest.MonkeyPatch, kwargs: dict[str, Any]
) -> None:
    """A scope flag alongside KITARU_WORKER_ID raises a CLI error."""
    monkeypatch.setenv("KITARU_WORKER_ID", str(uuid.uuid4()))
    with pytest.raises(CLIError) as error:
        workers.build_worker_config(**kwargs)
    assert error.value.kind == "invalid_arguments"


def test_config_merge_keeps_a_worker_id_without_scope_flags(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A worker id from the environment survives a merge with no scope flags."""
    worker_id = uuid.uuid4()
    monkeypatch.setenv("KITARU_WORKER_ID", str(worker_id))

    config = workers.build_worker_config(concurrency=2)

    assert config.id == worker_id
    assert config.concurrency == 2


def test_worker_summary_reports_the_id_instead_of_a_scope(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The lifecycle summary reports a pre-registered id instead of scope fields."""
    worker_id = uuid.uuid4()
    monkeypatch.setenv("KITARU_WORKER_ID", str(worker_id))

    config = workers.build_worker_config(concurrency=2)
    summary = workers._worker_summary(config)

    assert summary["id"] == str(worker_id)
    assert "claims" not in summary
    assert "selectors" not in summary
    assert "job_id" not in summary


def test_configure_worker_logging_installs_the_requested_level(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Install a root logging handler at the requested level."""
    calls: list[dict[str, Any]] = []
    monkeypatch.setattr(
        workers.logging, "basicConfig", lambda **kwargs: calls.append(kwargs)
    )
    workers._configure_worker_logging("debug")
    assert calls[0]["level"] == workers.logging.DEBUG


def test_configure_worker_logging_rejects_an_unknown_level() -> None:
    """An unrecognized log level raises a CLI error."""
    with pytest.raises(CLIError) as error:
        workers._configure_worker_logging("chatty")
    assert error.value.kind == "invalid_arguments"


def test_drain_timeout_merges_explicit_over_environment(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """--drain-timeout overrides KITARU_WORKER_DRAIN_TIMEOUT when both are set."""
    monkeypatch.setenv("KITARU_WORKER_DRAIN_TIMEOUT", "5")

    explicit = workers.build_worker_config(drain_timeout=30.0)
    assert explicit.drain_timeout == 30.0

    from_env = workers.build_worker_config()
    assert from_env.drain_timeout == 5.0


def test_pool_merges_explicit_over_environment(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """--pool overrides KITARU_WORKER_POOL when both are set."""
    monkeypatch.setenv("KITARU_WORKER_POOL", "env-pool")

    explicit = workers.build_worker_config(pool="cli-pool")
    assert explicit.pool == "cli-pool"

    from_env = workers.build_worker_config()
    assert from_env.pool == "env-pool"


def test_selector_shorthand_and_json_cover_required_behavior() -> None:
    """Compact selectors stay convenient while JSON exposes `required`."""
    config = workers.build_worker_config(
        selectors=[
            "pool=cpu,gpu",
            "kitaru/requires-credentials=",
            '{"key":"tenant","values":["prod"],"required":true}',
        ]
    )
    assert config.scope.selectors == [
        LabelSelector(key="pool", values=["cpu", "gpu"]),
        LabelSelector(key="kitaru/requires-credentials", values=[]),
        LabelSelector(key="tenant", values=["prod"], required=True),
    ]
    with pytest.raises(CLIError, match="Invalid --selector"):
        workers.build_worker_config(selectors=["missing-separator"])
    with pytest.raises(ValueError, match="greater than or equal to 1"):
        workers.build_worker_config(concurrency=0)


def test_contract_environment_removes_credentials_path_and_restores(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Worker startup never forwards a credential-store path."""
    monkeypatch.setenv("KITARU_API_URL", "https://previous.example.com")
    monkeypatch.setenv("KITARU_CREDENTIALS_PATH", "/previous/credentials.json")
    monkeypatch.setenv("KITARU_API_KEY", "KITKEY_environment")

    with (
        pytest.raises(RuntimeError, match="startup failed"),
        workers.worker_contract_environment(
            ResolvedTarget("https://previous.example.com", "environment")
        ),
    ):
        assert workers.os.environ["KITARU_API_URL"] == "https://previous.example.com"
        assert workers.os.environ["KITARU_API_KEY"] == "KITKEY_environment"
        assert "KITARU_CREDENTIALS_PATH" not in workers.os.environ
        raise RuntimeError("startup failed")

    assert workers.os.environ["KITARU_API_URL"] == "https://previous.example.com"
    assert workers.os.environ["KITARU_CREDENTIALS_PATH"] == "/previous/credentials.json"
    assert workers.os.environ["KITARU_API_KEY"] == "KITKEY_environment"


def test_contract_environment_exports_an_explicit_server(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """An explicit --server overrides KITARU_API_URL for the worker."""
    monkeypatch.setenv("KITARU_API_URL", "https://previous.example.com")

    with workers.worker_contract_environment(
        ResolvedTarget("https://selected.example.com", "explicit")
    ):
        assert workers.os.environ["KITARU_API_URL"] == "https://selected.example.com"

    assert workers.os.environ["KITARU_API_URL"] == "https://previous.example.com"


def test_contract_environment_allows_stored_or_device_only_auth(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Worker startup without an environment API key defers to client credentials."""
    monkeypatch.delenv("KITARU_API_KEY", raising=False)
    monkeypatch.setenv("KITARU_CREDENTIALS_PATH", "/stored/credentials.json")

    with workers.worker_contract_environment(
        ResolvedTarget("https://selected.example.com", "stored")
    ):
        assert "KITARU_API_KEY" not in workers.os.environ
        assert "KITARU_CREDENTIALS_PATH" not in workers.os.environ

    assert workers.os.environ["KITARU_CREDENTIALS_PATH"] == "/stored/credentials.json"


async def test_natural_completion_reports_completed_and_restores_signals() -> None:
    """Natural completion reports its reason and restores process handlers."""

    class CompletedWorker:
        async def run(self, stop: asyncio.Event | None = None) -> None:
            assert stop is not None

        def cancel_inflight(self) -> None:
            """Not exercised by this test."""

    stdout = io.StringIO()
    stderr = io.StringIO()
    token = set_output_context(_output_context(stdout, stderr))
    previous_sigint = signal.getsignal(signal.SIGINT)
    previous_sigterm = (
        signal.getsignal(signal.SIGTERM) if hasattr(signal, "SIGTERM") else None
    )
    try:
        result = await workers.ForegroundWorkerProcess(
            CompletedWorker(), {"name": "local"}
        ).run()
    finally:
        reset_output_context(token)

    assert result.exit_code == 0
    assert result.item == {
        "name": "local",
        "status": "stopped",
        "server_record": "retained_until_stale",
        "stop_reason": "completed",
    }
    assert signal.getsignal(signal.SIGINT) is previous_sigint
    if hasattr(signal, "SIGTERM"):
        assert signal.getsignal(signal.SIGTERM) is previous_sigterm


async def test_repeated_sigint_preserves_safe_drain() -> None:
    """A second interrupt cancels held tasks without bypassing the drain wait."""
    stdout = io.StringIO()
    stderr = io.StringIO()
    token = set_output_context(_output_context(stdout, stderr))
    try:
        worker = DrainWorker()
        process = workers.ForegroundWorkerProcess(worker, {"name": "local"})
        run = asyncio.create_task(process.run())
        await worker.started.wait()

        process.handle_sigint()
        await asyncio.sleep(0)
        assert process.stop.is_set()
        assert not worker.canceled.is_set()
        assert not run.done()

        process.handle_sigint()
        await asyncio.sleep(0)
        assert worker.canceled.is_set()
        assert not run.done()

        worker.release.set()
        result = await run
        assert result.exit_code == 130
        assert result.event == "stopped"
        assert result.item is not None
        assert result.item["stop_reason"] == "sigint"
        assert result.item["server_record"] == "retained_until_stale"
    finally:
        reset_output_context(token)

    events = [json.loads(line) for line in stdout.getvalue().splitlines()]
    assert [event["event"] for event in events] == ["starting", "draining", "canceling"]
    assert events[1]["item"] == {"reason": "sigint"}
    assert events[2]["item"] == {"reason": "sigint"}
    assert stderr.getvalue() == ""


async def test_third_signal_is_ignored_after_drain_and_cancel() -> None:
    """A signal past the second is a no-op once a cancel is already in flight."""
    stdout = io.StringIO()
    stderr = io.StringIO()
    token = set_output_context(_output_context(stdout, stderr))
    try:
        worker = DrainWorker()
        process = workers.ForegroundWorkerProcess(worker, {"name": "local"})
        run = asyncio.create_task(process.run())
        await worker.started.wait()

        process.handle_sigint()
        process.handle_sigint()
        await asyncio.sleep(0)
        assert worker.canceled.is_set()
        worker.canceled.clear()

        process.handle_sigint()
        await asyncio.sleep(0)
        assert not worker.canceled.is_set()

        worker.release.set()
        await run
    finally:
        reset_output_context(token)

    events = [json.loads(line) for line in stdout.getvalue().splitlines()]
    assert [event["event"] for event in events] == ["starting", "draining", "canceling"]


async def test_sigterm_then_sigint_preserves_first_stop_reason() -> None:
    """A later SIGINT does not bypass or relabel an active SIGTERM drain."""
    if not hasattr(signal, "SIGTERM"):
        pytest.skip("SIGTERM is not available")

    stdout = io.StringIO()
    stderr = io.StringIO()
    token = set_output_context(_output_context(stdout, stderr))
    try:
        worker = DrainWorker()
        process = workers.ForegroundWorkerProcess(worker, {"name": "local"})
        run = asyncio.create_task(process.run())
        await worker.started.wait()

        process.handle_sigterm()
        process.handle_sigterm()
        await asyncio.sleep(0)
        assert process.stop.is_set()
        assert worker.canceled.is_set()
        assert not run.done()
        worker.canceled.clear()

        process.handle_sigint()
        await asyncio.sleep(0)
        assert not worker.canceled.is_set()
        assert not run.done()

        worker.release.set()
        result = await run
        assert result.exit_code == 143
        assert result.item is not None
        assert result.item["stop_reason"] == "sigterm"
        assert result.item["server_record"] == "retained_until_stale"
    finally:
        reset_output_context(token)

    events = [json.loads(line) for line in stdout.getvalue().splitlines()]
    assert [event["event"] for event in events] == ["starting", "draining", "canceling"]
    assert events[1]["item"] == {"reason": "sigterm"}
    assert events[2]["item"] == {"reason": "sigterm"}
    assert stderr.getvalue() == ""


class _FailedFlushWriter(io.StringIO):
    """Structured writer whose consumer closes during flush."""

    def __init__(self, error_type: type[Exception]) -> None:
        super().__init__()
        self._error_type = error_type

    def flush(self) -> None:
        """Simulate a closed downstream consumer."""
        raise self._error_type("output stream is closed")


def test_signal_sets_stop_before_emitting_drain(monkeypatch) -> None:
    """Signal handling requests the drain before writing its lifecycle event."""
    process = workers.ForegroundWorkerProcess(DrainWorker(), {"name": "local"})
    stop_states: list[bool] = []
    monkeypatch.setattr(
        workers,
        "emit_event",
        lambda *args: stop_states.append(process.stop.is_set()),
    )

    process.handle_sigint()

    assert stop_states == [True]


@pytest.mark.parametrize("error_type", [BrokenPipeError, ValueError])
def test_closed_output_cannot_prevent_signal_drain(
    error_type: type[Exception],
) -> None:
    """A failed drain event write still records the signal and sets stop."""
    stdout = _FailedFlushWriter(error_type)
    token = set_output_context(_output_context(stdout, io.StringIO()))
    try:
        process = workers.ForegroundWorkerProcess(DrainWorker(), {"name": "local"})
        process.handle_sigint()
    finally:
        reset_output_context(token)

    assert process.stop.is_set()


class _SignalDuringFlushRaw(io.RawIOBase):
    """Raw pipe that delivers a signal while its buffered writer is flushing."""

    def __init__(self) -> None:
        super().__init__()
        self.written = bytearray()
        self.on_first_write: Callable[[], None] | None = None

    def writable(self) -> bool:
        """Accept writes like a stdout pipe."""
        return True

    def write(self, data: Any) -> int:
        """Record bytes, then run the pending handler under the writer's lock."""
        self.written.extend(data)
        handler, self.on_first_write = self.on_first_write, None
        if handler is not None:
            handler()
        return len(data)


async def test_signal_during_stdout_flush_still_drains() -> None:
    """A signal that lands mid-flush must not write to the locked stdout."""
    raw = _SignalDuringFlushRaw()
    stdout = io.TextIOWrapper(io.BufferedWriter(raw), encoding="utf-8")
    stderr = io.StringIO()

    class ReadyWorker:
        async def run(self, stop: asyncio.Event | None = None) -> None:
            assert stop is not None
            raw.on_first_write = process.handle_sigint
            emit_event("ready")
            await stop.wait()

        def cancel_inflight(self) -> None:
            """Not exercised by this test."""

    token = set_output_context(_output_context(stdout, stderr))
    try:
        process = workers.ForegroundWorkerProcess(ReadyWorker(), {"name": "local"})
        result = await process.run()
        emit_result(result)
    finally:
        reset_output_context(token)

    events = [json.loads(line) for line in raw.written.decode().splitlines()]
    assert [event["event"] for event in events] == [
        "starting",
        "ready",
        "draining",
        "stopped",
    ]
    assert events[2]["item"] == {"reason": "sigint"}
    assert result.exit_code == 130


def test_worker_start_schema_describes_safe_graceful_signals() -> None:
    """Offline discovery promises only the safe first-signal drain."""
    description = command_registry.FUNCTION_SPECS[
        worker_commands.worker_start
    ].description
    assert "first SIGINT or SIGTERM requests a safe drain" in description
    assert "exits immediately" not in description


async def test_worker_failure_propagates_without_a_false_stopped_event() -> None:
    """Startup/runtime failures are left to the shared CLI error boundary."""

    class FailedWorker:
        async def run(self, stop: asyncio.Event | None = None) -> None:
            del stop
            raise RuntimeError("worker failed")

        def cancel_inflight(self) -> None:
            """Not exercised by this test."""

    stdout = io.StringIO()
    stderr = io.StringIO()
    token = set_output_context(_output_context(stdout, stderr))
    try:
        process = workers.ForegroundWorkerProcess(FailedWorker(), {"name": "broken"})
        with pytest.raises(RuntimeError, match="worker failed"):
            await process.run()
    finally:
        reset_output_context(token)
    assert [json.loads(line)["event"] for line in stdout.getvalue().splitlines()] == [
        "starting"
    ]


async def test_list_and_get_report_live_or_stale() -> None:
    """Inspection never describes stale server records as stopped workers."""
    live = _response("shared", live=True)
    stale = _response("old", live=False)
    resource = StubWorkers([live, stale])
    client = SimpleNamespace(workers=resource)

    listed = await workers.list_workers(
        client, size=20, cursor=None, sort="created:desc", filter=None
    )
    assert [item["status"] for item in listed.items or []] == ["live", "stale"]

    fetched = await workers.get_worker(client, stale.id)
    assert fetched.item["id"] == str(stale.id)
    assert fetched.item["status"] == "stale"


async def test_worker_list_rejects_unsupported_sort_before_network_call() -> None:
    """Worker list names its valid sort values without relying on server rejection."""
    resource = StubWorkers([])
    client = SimpleNamespace(workers=resource)

    with pytest.raises(CLIError) as error:
        await workers.list_workers(
            client,
            size=20,
            cursor=None,
            sort="last_seen_at:desc",
            filter=None,
        )

    assert error.value.kind == "invalid_arguments"
    assert error.value.message == "--sort must be created:asc or created:desc."
    assert resource.list_calls == []


def test_worker_list_defaults_to_newest_first() -> None:
    """The CLI requests workers from newest to oldest by default."""
    default_sort = (
        inspect.signature(worker_commands.worker_list).parameters["sort"].default
    )
    assert WorkerListParams(sort=default_sort).sort == "created:desc"


async def test_worker_get_reads_one_record_by_id_among_shared_names() -> None:
    """Workers sharing a name stay individually addressable by id."""
    first = _response("duplicate", live=True)
    second = _response("duplicate", live=False)
    client = SimpleNamespace(workers=StubWorkers([first, second]))

    assert (await workers.get_worker(client, first.id)).item["id"] == str(first.id)
    assert (await workers.get_worker(client, second.id)).item["id"] == str(second.id)


def test_missing_worker_extra_has_actionable_hint(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    """Only foreground start requires and reports the worker extra."""
    real_import = builtins.__import__

    def missing_worker(name, globals=None, locals=None, fromlist=(), level=0):
        if name == "kitaru.worker":
            raise ModuleNotFoundError(
                "No module named 'pydantic_settings'", name="pydantic_settings"
            )
        return real_import(name, globals, locals, fromlist, level)

    monkeypatch.setattr(builtins, "__import__", missing_worker)
    assert app_module.main(["worker", "--help"]) == 0
    assert "Run and inspect generic local workers" in capsys.readouterr().out

    with pytest.raises(CLIError) as error:
        workers.load_worker_runtime()
    assert error.value.kind == "invalid_configuration"
    assert error.value.hint == "Install kitaru[cli,worker]."


def test_cli_start_passes_claim_scope_and_emits_stream_result(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    """The app maps CLI claims into the generic worker without provider state."""
    calls: list[tuple[ResolvedTarget, dict[str, Any]]] = []

    async def fake_start(target: ResolvedTarget, **options: Any) -> CommandResult:
        calls.append((target, options))
        return CommandResult(item={"status": "stopped"}, event="stopped")

    monkeypatch.setattr(workers, "start_worker", fake_start)

    assert (
        app_module.main(
            [
                "worker",
                "start",
                "--server",
                "https://api.example.com",
                "--machine",
                "--claim",
                "agent",
                "--claim",
                "importer",
                "--job-id",
                str(job_id := uuid.uuid4()),
                "--concurrency",
                "3",
                "--drain-timeout",
                "15",
                "--request-timeout",
                "7.5",
            ]
        )
        == 0
    )

    captured = capsys.readouterr()
    payload = json.loads(captured.out)
    assert payload["command"] == "worker.start"
    assert payload["event"] == "stopped"
    target, options = calls[0]
    assert target.server_url == "https://api.example.com"
    assert options["claims"] == ["agent", "importer"]
    assert options["job_id"] == job_id
    assert options["concurrency"] == 3
    assert options["drain_timeout"] == 15.0
    assert "request_timeout" not in options
    assert captured.err == ""


def test_cli_start_network_error_identifies_server(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    """A worker connection failure names the server it could not reach."""
    server = "https://api.example.com/kitaru"

    async def fail_start(target: ResolvedTarget, **options: Any) -> CommandResult:
        request = httpx.Request("GET", f"{target.server_url}/api/v1/workers")
        raise httpx.ConnectError(
            "All connection attempts failed",
            request=request,
        )

    monkeypatch.setattr(workers, "start_worker", fail_start)

    assert (
        app_module.main(
            [
                "worker",
                "start",
                "--server",
                server,
                "--output",
                "json",
            ]
        )
        == 6
    )

    captured = capsys.readouterr()
    assert captured.out == ""
    payload = json.loads(captured.err)
    assert payload["error"] == {
        "kind": "network_error",
        "message": (
            f"The server at {server} is unavailable: All connection attempts failed"
        ),
        "retryable": True,
        "details": {"server_url": server},
        "hint": "Check the selected server with `kitaru status`, then retry.",
    }
