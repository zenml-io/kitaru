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
"""Worker-to-plugin input handoff and session reuse."""

import asyncio
import hashlib
import json
import os
import uuid
from pathlib import Path

import httpx
import pytest
from fakes import (
    FakeKitaruAPIClient,
    as_client,
    make_analyzer_spec,
    make_claimed,
    make_evaluator_spec,
    make_importer_spec,
    make_session_response,
    make_task,
)

from kitaru.api_models.v1.imports import ImportQuery
from kitaru.api_models.v1.task import (
    ApiImportSourceSpec,
    EvaluationBaselineContext,
    EvaluationTaskDetails,
    PackagePluginSpec,
    ScriptPluginSpec,
    TaskKind,
    TaskStatus,
)
from kitaru.client.api_client import KitaruAPIClient
from kitaru.task import analyzer, evaluator, importer
from kitaru.worker import task_runner
from kitaru.worker.blob_cache import BlobCache
from kitaru.worker.context import ExecutionContext
from kitaru.worker.process import ProcessResult, TaskProcess, run_task_process


def _make_runner(client: KitaruAPIClient, tmp_path: Path) -> task_runner.TaskRunner:
    return task_runner.TaskRunner(
        ExecutionContext(
            client, BlobCache(tmp_path / "blobs"), BlobCache(tmp_path / "payloads")
        )
    )


async def test_reject_mismatched_task_and_session_files(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Fail closed before executing a plugin or fetching substitute inputs."""
    fake = FakeKitaruAPIClient()
    task_id = uuid.uuid4()
    spec = make_evaluator_spec(
        task_id, PackagePluginSpec(entrypoint="pkg:score", requirement="pkg==1")
    )
    spec_path = tmp_path / "spec.json"
    spec_path.write_text(
        spec.model_dump_json(include={"task_id", "timeout_seconds", "details"})
    )
    monkeypatch.setenv("KITARU_TASK_SPEC_PATH", str(spec_path))
    session_path = tmp_path / "session.json"
    other = await fake.sessions.get_with_nodes(uuid.uuid4())
    session_path.write_text(other.model_dump_json())
    monkeypatch.setenv("KITARU_TASK_SESSION_PATH", str(session_path))
    with pytest.raises(ValueError, match="different task"):
        await evaluator.run(as_client(fake), str(uuid.uuid4()))
    with pytest.raises(evaluator.EvaluationError, match="different session"):
        await evaluator.run(as_client(fake), str(task_id))
    session_path.write_bytes(b"private malformed input")
    with pytest.raises(
        evaluator.EvaluationError, match=r"^Invalid evaluator session file\.$"
    ):
        await evaluator.run(as_client(fake), str(task_id))


@pytest.mark.parametrize("status", [TaskStatus.CANCELED, TaskStatus.TIMED_OUT])
async def test_interrupt_evaluator_session_download(
    status: TaskStatus, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The evaluator deadline and heartbeat cancellation cover the session read."""
    fake = FakeKitaruAPIClient()
    canceled = asyncio.Event()
    task = make_task(kind=TaskKind.EVALUATOR)
    spec = make_evaluator_spec(
        task.id,
        PackagePluginSpec(entrypoint="pkg:score", requirement="pkg==1"),
        timeout_seconds=1,
    )
    fake.tasks.update_responses.extend(
        task.model_copy(update={"status": state})
        for state in (TaskStatus.RUNNING, status)
    )

    async def stalled(session_id: uuid.UUID) -> None:
        if status == TaskStatus.CANCELED:
            canceled.set()
        await asyncio.Event().wait()

    monkeypatch.setattr(fake.sessions, "get_with_nodes", stalled)
    async with asyncio.timeout(4):
        await _make_runner(as_client(fake), tmp_path).execute(
            make_claimed(task, spec), canceled
        )
    assert [request.status for _, request in fake.tasks.update_calls] == [
        TaskStatus.RUNNING,
        status,
    ]


async def test_evaluators_reuse_full_session_with_their_own_token_and_baseline(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Download only once, with fresh authorization and private files per task."""
    monkeypatch.setenv("KITARU_API_URL", "http://127.0.0.1:1")
    session = make_session_response()
    header = {**session.model_dump(mode="json"), "inputs": "q", "outputs": "a"}
    node = {
        "id": str(uuid.uuid4()),
        "session_id": str(session.id),
        "external_id": "call",
        "name": "call",
        "node_type": "llm_call",
        "status": "completed",
        "links": [],
        "metadata": {},
        "inputs": ["input"],
        "outputs": {"text": "answer"},
        "attributes": {"extra": 7},
        "new_server_field": "visible to a newer evaluator",
    }
    full = json.dumps({"session": header, "nodes": [node]}).encode()
    reads: list[tuple[str, str]] = []
    script = b"""
from kitaru.api_models.v1.evaluation import EvaluationResult

def score(view, threshold):
    assert view.session.inputs == "q" and view.session.outputs == "a"
    assert view.nodes[0].inputs == ["input"]
    assert view.nodes[0].outputs == {"text": "answer"}
    assert view.nodes[0].attributes == {"extra": 7}
    score = threshold + view.baseline.metadata["offset"]
    return EvaluationResult(name="score", score=score)
"""
    plugin = ScriptPluginSpec(
        entrypoint="score",
        blob_id=uuid.uuid4(),
        sha256=hashlib.sha256(script).hexdigest(),
    )
    paths: list[Path] = []
    scores: list[float] = []

    def respond(request: httpx.Request) -> httpx.Response:
        if request.method == "PATCH":
            body = json.loads(request.content)
            return httpx.Response(200, json={**task.model_dump(mode="json"), **body})
        token = request.headers["Authorization"]
        if request.url.path == f"/api/v1/sessions/{session.id}/full":
            reads.append(("full", token))
            if token == "Bearer denied":
                return httpx.Response(403, json={"detail": "denied"})
            return httpx.Response(200, content=full)
        assert request.url.path == f"/api/v1/sessions/{session.id}"
        assert request.url.params["include_payloads"] == "false"
        reads.append(("metadata", token))
        if token == "Bearer denied":
            return httpx.Response(403, json={"detail": "denied"})
        return httpx.Response(200, json={**header, "inputs": None, "outputs": None})

    async def run(process: TaskProcess, canceled: asyncio.Event) -> ProcessResult:
        assert 0 < process.timeout_seconds < spec.timeout_seconds
        path = Path(process.env["KITARU_TASK_SESSION_PATH"])
        result_path = Path(process.env["KITARU_TASK_RESULT_PATH"])
        assert path.parent == result_path.parent
        assert path.read_bytes() == full
        if os.name == "posix":
            assert path.stat().st_mode & 0o077 == 0
        paths.append(path)
        result = await run_task_process(process, canceled)
        assert result.returncode == 0, result.tail
        scores.append(json.loads(result_path.read_bytes())[0]["score"])
        path.write_bytes(b"modified by evaluator")
        return result

    monkeypatch.setattr(task_runner, "run_task_process", run)
    async with KitaruAPIClient() as client:
        client._http = httpx.AsyncClient(
            base_url=client.base_url, transport=httpx.MockTransport(respond)
        )
        blobs = BlobCache(tmp_path / "blobs")
        await blobs.put(plugin.sha256, script)
        runner = task_runner.TaskRunner(
            ExecutionContext(client, blobs, BlobCache(tmp_path / "payloads"))
        )
        for index, token in enumerate(("first", "second", "denied")):
            task = make_task(kind=TaskKind.EVALUATOR, input_session_id=session.id)
            spec = make_evaluator_spec(task.id, plugin, input_session_id=session.id)
            assert isinstance(spec.details, EvaluationTaskDetails)
            spec.details.params = {"threshold": 0.5}
            spec.details.baseline = EvaluationBaselineContext(
                session_id=uuid.uuid4(), metadata={"offset": index}
            )
            result = await runner.execute(
                make_claimed(task, spec, token), asyncio.Event()
            )
            if token == "denied":
                assert result.status == TaskStatus.FAILED, reads
            else:
                assert result.status == TaskStatus.COMPLETED, result.error
    assert scores == [0.5, 1.5]
    assert reads == [
        ("full", "Bearer first"),
        ("metadata", "Bearer second"),
        ("metadata", "Bearer denied"),
    ]
    assert len(set(paths)) == 2 and not any(path.exists() for path in paths)


@pytest.mark.parametrize("kind", [TaskKind.IMPORTER, TaskKind.ANALYZER])
async def test_plugin_reads_only_claimed_details(
    kind: TaskKind, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Avoid refetching the spec and leave connection credentials out of files."""
    task = make_task(kind=kind)
    plugin = PackagePluginSpec(entrypoint="pkg:run", requirement="pkg==1")
    if kind is TaskKind.IMPORTER:
        spec = make_importer_spec(
            task.id,
            plugin,
            source=ApiImportSourceSpec(query=ImportQuery(trace_ids=["t1"])),
        )
    else:
        spec = make_analyzer_spec(task.id, plugin)
    spec.secret_env = {"PROVIDER_SECRET": "hidden-secret"}
    spec.env = {"CONFIG": "extra-value"}
    spec.unset_env = ["OTHER_SECRET"]
    calls: list[str] = []
    paths: list[Path] = []

    def respond(request: httpx.Request) -> httpx.Response:
        if request.method == "PATCH":
            body = json.loads(request.content)
            return httpx.Response(200, json={**task.model_dump(mode="json"), **body})
        calls.append(request.url.path)
        return httpx.Response(200, json={"items": [], "next_cursor": None})

    async def run(process: TaskProcess, canceled: asyncio.Event) -> ProcessResult:
        assert process.env["PROVIDER_SECRET"] == "hidden-secret"
        assert process.env["KITARU_API_TOKEN"] == "claim-token"
        assert "KITARU_TASK_SESSION_PATH" not in process.env
        path = Path(process.env["KITARU_TASK_SPEC_PATH"])
        assert path.parent == Path(process.env["KITARU_TASK_RESULT_PATH"]).parent
        if os.name == "posix":
            assert path.stat().st_mode & 0o077 == 0
        payload = json.loads(path.read_bytes())
        assert payload == {
            "task_id": str(task.id),
            "timeout_seconds": spec.timeout_seconds,
            "details": spec.details.model_dump(mode="json"),
        }
        # A newer worker can add fields that this plugin does not use.
        payload["new_worker_field"] = True
        path.write_text(json.dumps(payload))
        paths.append(path)
        with monkeypatch.context() as child:
            for key, value in process.env.items():
                if key.startswith("KITARU_TASK_"):
                    child.setenv(key, value)
            if kind is TaskKind.ANALYZER:
                child.setattr(
                    analyzer, "load_source_ref", lambda ref, label: lambda ids: []
                )
                await analyzer.run(client, str(task.id))
            else:
                child.setattr(
                    importer,
                    "_resolve_importer",
                    lambda details: (None, lambda query: iter(())),
                )
                await importer.run(client, str(task.id))
        return ProcessResult(0, "")

    monkeypatch.setattr(task_runner, "run_task_process", run)
    async with KitaruAPIClient() as client:
        client._http = httpx.AsyncClient(
            base_url=client.base_url, transport=httpx.MockTransport(respond)
        )
        result = await _make_runner(client, tmp_path).execute(
            make_claimed(task, spec, "claim-token"), asyncio.Event()
        )
    assert result.status == TaskStatus.COMPLETED
    assert calls == (["/api/v1/sessions"] if kind is TaskKind.ANALYZER else [])
    assert len(paths) == 1 and not paths[0].exists()
