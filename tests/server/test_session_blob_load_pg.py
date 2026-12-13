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
"""End-to-end PostgreSQL tests for the session blob load endpoint."""

import gzip
import json
import uuid
from collections.abc import AsyncGenerator, Iterator, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Any

import boto3
import httpx
import pytest
from fastapi import FastAPI
from moto.server import ThreadedMotoServer

from conftest import db_settings, lifespan_client
from kitaru.api_models.v1.job import JobKind, JobStatus
from kitaru.api_models.v1.task import TaskStatus
from kitaru.api_models.v1.worker import WorkerRuntime
from kitaru.server.adapters.db.repositories.account_repository import (
    SQLAccountRepository,
)
from kitaru.server.adapters.db.repositories.agent_repository import SQLAgentRepository
from kitaru.server.adapters.db.repositories.agent_version_repository import (
    SQLAgentVersionRepository,
)
from kitaru.server.adapters.db.repositories.blob_repository import SQLBlobRepository
from kitaru.server.adapters.db.repositories.import_repository import (
    SQLImportRepository,
)
from kitaru.server.adapters.db.repositories.job_repository import SQLJobRepository
from kitaru.server.adapters.db.repositories.session_repository import (
    SQLSessionRepository,
)
from kitaru.server.adapters.db.repositories.task_repository import SQLTaskRepository
from kitaru.server.adapters.db.repositories.worker_repository import (
    SQLWorkerRepository,
)
from kitaru.server.adapters.rest.dependencies.auth import _resolve_auth_context
from kitaru.server.application.models.auth import (
    AuthContext,
    TaskAuthContext,
    TaskPrincipal,
)
from kitaru.server.application.models.session_ingest import (
    SessionIngest,
    SessionIngestResult,
)
from kitaru.server.application.services.session_ingestion_service import (
    SessionIngestionService,
)
from kitaru.server.domain.account import Account
from kitaru.server.domain.agent import Agent
from kitaru.server.domain.agent_version import AgentVersion
from kitaru.server.domain.blob import Blob, BlobStorageBackend
from kitaru.server.domain.imports import Import
from kitaru.server.domain.job import Job
from kitaru.server.domain.task import AgentTask, ImportTask
from kitaru.server.domain.worker import Worker
from kitaru.transport import IDEMPOTENCY_KEY_HEADER
from kitaru_test_support import UNSCOPED_WORKER_SCOPE

GZIP = "application/gzip"
NDJSON = "application/x-ndjson"
LOAD_PATH = "/api/v1/sessions/ingest/blob"


@dataclass
class LoadApp:
    """Running app with the import task the caller acts as."""

    client: httpx.AsyncClient
    app: FastAPI
    owner: Account
    principal: TaskPrincipal
    agent_task_principal: TaskPrincipal
    task_id: uuid.UUID
    auth: dict[str, AuthContext]

    async def get_blob_status(self, blob_id: str) -> int:
        """Read the status of a blob lookup made as the account owner."""
        self.auth["current"] = AuthContext(account=self.owner)
        response = await self.client.get(f"/api/v1/blobs/{blob_id}")
        self.act_as_import_task()
        return response.status_code

    def act_as_import_task(self) -> None:
        """Send the following requests as the import task."""
        self.auth["current"] = TaskAuthContext(
            account=self.owner, principal=self.principal
        )


async def _seed(
    app: FastAPI, client: httpx.AsyncClient, auth: dict[str, AuthContext]
) -> LoadApp:
    """Create the account, agent, and tasks an import load acts on."""
    now = datetime.now(UTC)
    async for session in app.state.database.get_async_session():
        owner = await SQLAccountRepository(session).create(Account(name="owner"))
        agent = await SQLAgentRepository(session).create(
            Agent(owner_id=owner.id, name="agent")
        )
        version = await SQLAgentVersionRepository(session).create(
            AgentVersion(owner_id=owner.id, agent_id=agent.id)
        )
        worker = await SQLWorkerRepository(session).register(
            Worker(
                owner_id=owner.id,
                name="worker",
                scope=UNSCOPED_WORKER_SCOPE,
                runtime=WorkerRuntime(platform="bare"),
                last_seen_at=now,
            )
        )
        job = await SQLJobRepository(session).create(
            Job(owner_id=owner.id, kind=JobKind.IMPORT, status=JobStatus.RUNNING)
        )
        payload = await SQLBlobRepository(session).create(
            Blob(
                owner_id=owner.id,
                sha256="a" * 64,
                size=1,
                media_type=NDJSON,
                stored_in=BlobStorageBackend.DATABASE,
            )
        )
        import_ = await SQLImportRepository(session).create(
            Import(
                owner_id=owner.id,
                job_id=job.id,
                agent_id=agent.id,
                payload_blob_id=payload[0].id,
            )
        )
        import_task = await SQLTaskRepository(session).create(
            ImportTask(
                job_id=job.id,
                import_id=import_.id,
                status=TaskStatus.RUNNING,
                attempt=1,
                worker_id=worker.id,
                claimed_at=now,
                heartbeat_at=now,
                started_at=now,
            )
        )
        agent_task = await SQLTaskRepository(session).create(
            AgentTask(
                job_id=job.id,
                agent_version_id=version.id,
                status=TaskStatus.RUNNING,
                attempt=1,
                worker_id=worker.id,
                claimed_at=now,
                heartbeat_at=now,
                started_at=now,
            )
        )
        await session.commit()
        break
    return LoadApp(
        client=client,
        app=app,
        owner=owner,
        principal=TaskPrincipal(
            task_id=import_task.id, attempt=1, worker_id=worker.id, job_id=job.id
        ),
        agent_task_principal=TaskPrincipal(
            task_id=agent_task.id, attempt=1, worker_id=worker.id, job_id=job.id
        ),
        task_id=import_task.id,
        auth=auth,
    )


async def _run_app(**settings: Any) -> AsyncGenerator[LoadApp, None]:
    """Run the app with the caller acting as an import task."""
    auth: dict[str, AuthContext] = {}
    holder: list[FastAPI] = []

    def configure(app: FastAPI) -> None:
        holder.append(app)
        app.dependency_overrides[_resolve_auth_context] = lambda: auth["current"]

    async with lifespan_client(
        db_settings(PAYLOAD_OFFLOAD_THRESHOLD_BYTES=64, **settings),
        mutate_app=configure,
    ) as client:
        loaded = await _seed(holder[0], client, auth)
        loaded.act_as_import_task()
        yield loaded


@pytest.fixture
async def load_app() -> AsyncGenerator[LoadApp, None]:
    """Provide the app on the database blob store."""
    async for loaded in _run_app():
        yield loaded


def _session_line(
    line: int, external_id: str, node_count: int = 2, **session: Any
) -> dict[str, Any]:
    """Build a normalized session line with llm call nodes."""
    return {
        "line": line,
        "session": {
            "origin": "imported",
            "status": "completed",
            "external_id": external_id,
            "imported_from": "acme",
            "inputs": "session input " * 10,
            "outputs": "short",
            **session,
        },
        "nodes": [
            {
                "external_id": f"{external_id}-node-{index}",
                "node_type": "llm_call",
                "name": f"call-{index}",
                "status": "completed",
                "inputs": {"question": "node input " * 10},
                "outputs": "ok",
                "attributes": None,
                "tokens": {"input_tokens": 3, "output_tokens": 4},
                "cost": "0.0125",
            }
            for index in range(node_count)
        ],
    }


def _encode(lines: Sequence[dict[str, Any] | bytes], gzipped: bool = True) -> bytes:
    """Serialize lines into blob content."""
    raw = b"\n".join(
        line if isinstance(line, bytes) else json.dumps(line).encode() for line in lines
    )
    return gzip.compress(raw + b"\n") if gzipped else raw + b"\n"


async def _upload(client: httpx.AsyncClient, data: bytes, media_type: str) -> str:
    """Upload blob content and return the blob id."""
    response = await client.post(
        "/api/v1/blobs", files={"file": ("blob", data, media_type)}
    )
    assert response.status_code in (200, 201), response.text
    return response.json()["id"]


async def _load(
    load_app: LoadApp,
    lines: Sequence[dict[str, Any] | bytes],
    gzipped: bool = True,
    key: str | None = None,
) -> httpx.Response:
    """Upload the lines as a blob and ask the server to load it."""
    blob_id = await _upload(
        load_app.client, _encode(lines, gzipped), GZIP if gzipped else NDJSON
    )
    headers = {IDEMPOTENCY_KEY_HEADER: key} if key else {}
    return await load_app.client.post(
        LOAD_PATH, json={"blob_id": blob_id}, headers=headers
    )


def _outcomes(response: httpx.Response) -> list[str]:
    """Return the outcome of each result of a load response."""
    assert response.status_code == 201, response.text
    return [result["outcome"] for result in response.json()["results"]]


async def _get_full(client: httpx.AsyncClient, session_id: str) -> dict[str, Any]:
    """Read a session with its nodes."""
    response = await client.get(f"/api/v1/sessions/{session_id}/full")
    assert response.status_code == 200, response.text
    return response.json()


async def _list_sessions(client: httpx.AsyncClient) -> list[dict[str, Any]]:
    """List all sessions."""
    response = await client.get("/api/v1/sessions", params={"size": 100})
    return response.json()["items"]


def _normalize(full: dict[str, Any], prefix: str) -> str:
    """Drop the identity and timestamp fields of a session read."""

    def clean(value: Any) -> Any:
        if isinstance(value, dict):
            return {
                key: clean(item)
                for key, item in value.items()
                if key not in {"id", "session_id", "created", "updated", "number"}
            }
        if isinstance(value, list):
            return [clean(item) for item in value]
        return value

    return json.dumps(clean(full), sort_keys=True).replace(prefix, "x")


async def test_load_creates_sessions_with_nodes_and_rollups(
    load_app: LoadApp,
) -> None:
    """Create each session with its nodes, offloaded payloads, and rollups."""
    response = await _load(
        load_app, [_session_line(1, "s1", 3), _session_line(2, "s2", 1)]
    )
    assert _outcomes(response) == ["created", "created"]
    first = await _get_full(
        load_app.client, response.json()["results"][0]["session_id"]
    )
    assert first["session"]["llm_call_count"] == 3
    assert first["session"]["tokens"]["input_tokens"] == 9
    assert first["session"]["cost"] == "0.0375"
    assert first["session"]["inputs"] == "session input " * 10
    assert len(first["nodes"]) == 3
    assert first["nodes"][0]["inputs"] == {"question": "node input " * 10}
    assert first["session"]["task_id"] == str(load_app.task_id)


async def test_load_uses_the_direct_path_for_regular_lines(
    load_app: LoadApp, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Create regular lines without the validating ingestion service."""

    async def forbidden(*args: Any, **kwargs: Any) -> None:
        raise AssertionError("validating path used")

    monkeypatch.setattr(SessionIngestionService, "ingest_sessions", forbidden)
    response = await _load(load_app, [_session_line(1, "one")])
    assert _outcomes(response) == ["created"]


async def test_load_matches_the_batch_endpoint(load_app: LoadApp) -> None:
    """Store the same content the batch endpoint stores for the same sessions."""
    lines = [_session_line(index, f"blob-{index}") for index in range(1, 4)]
    lines[1]["nodes"][0]["parent_external_id"] = lines[1]["nodes"][1]["external_id"]
    lines[2]["session"]["metadata"] = {"source": "test"}
    loaded = await _load(load_app, lines)
    sessions = []
    for line in lines:
        session = json.loads(json.dumps(line).replace("blob-", "rest-"))
        del session["line"]
        sessions.append(session)
    batch = await load_app.client.post(
        "/api/v1/sessions/ingest/batch", json={"sessions": sessions}
    )
    assert _outcomes(loaded) == _outcomes(batch) == ["created"] * 3
    for blob_result, batch_result in zip(
        loaded.json()["results"], batch.json()["results"], strict=True
    ):
        assert _normalize(
            await _get_full(load_app.client, blob_result["session_id"]), "blob-"
        ) == _normalize(
            await _get_full(load_app.client, batch_result["session_id"]), "rest-"
        )


async def test_load_reads_an_uncompressed_blob(load_app: LoadApp) -> None:
    """Load newline-delimited content that is not compressed."""
    response = await _load(load_app, [_session_line(1, "plain")], gzipped=False)
    assert _outcomes(response) == ["created"]


async def test_load_ingests_a_rejected_line_through_validation(
    load_app: LoadApp, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Create a session whose line the direct path rejects but validation accepts."""
    line = _session_line(2, "validated")
    line["nodes"][0]["cost"] = 0.5
    validated: list[int] = []
    original = SessionIngestionService.ingest_sessions

    async def record(
        self: SessionIngestionService, items: list[SessionIngest], actor: AuthContext
    ) -> list[SessionIngestResult]:
        validated.append(len(items))
        return await original(self, items, actor)

    monkeypatch.setattr(SessionIngestionService, "ingest_sessions", record)
    response = await _load(load_app, [_session_line(1, "direct"), line])
    assert validated == [1]
    assert _outcomes(response) == ["created", "created"]
    full = await _get_full(load_app.client, response.json()["results"][1]["session_id"])
    assert full["nodes"][0]["cost"] == "0.5"


async def test_load_fails_an_invalid_line_without_affecting_the_others(
    load_app: LoadApp,
) -> None:
    """Report an invalid line as failed and create the lines around it."""
    invalid = _session_line(2, "invalid")
    invalid["nodes"][0]["node_type"] = "bogus"
    response = await _load(
        load_app, [_session_line(1, "before"), invalid, _session_line(3, "after")]
    )
    assert _outcomes(response) == ["created", "failed", "created"]
    assert "node_type" in response.json()["results"][1]["error"]
    assert len(await _list_sessions(load_app.client)) == 2


async def test_load_fails_a_line_that_is_not_utf8(load_app: LoadApp) -> None:
    """Report invalid UTF-8 bytes as a failed line."""
    response = await _load(
        load_app,
        [_session_line(1, "before"), b'{"line": 2, "session": "\xff\xfe"}'],
    )
    assert _outcomes(response) == ["created", "failed"]


async def test_load_uses_the_validating_path_when_the_direct_load_fails(
    load_app: LoadApp, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Create every session through validation when the row copy raises."""

    async def failing_copy(*args: Any, **kwargs: Any) -> set[uuid.UUID]:
        raise RuntimeError("injected copy failure")

    monkeypatch.setattr(SQLSessionRepository, "copy_rows", failing_copy)
    response = await _load(load_app, [_session_line(1, "one"), _session_line(2, "two")])
    assert _outcomes(response) == ["created", "created"]
    assert len(await _list_sessions(load_app.client)) == 2


async def test_load_fails_only_the_failing_sub_chunk_lines(
    load_app: LoadApp, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Isolate a failing session when its sub-chunk fails the bulk loads."""

    async def failing_copy(*args: Any, **kwargs: Any) -> set[uuid.UUID]:
        raise RuntimeError("injected copy failure")

    monkeypatch.setattr(SQLSessionRepository, "copy_rows", failing_copy)
    unknown_version = _session_line(2, "unknown", agent_version_id=str(uuid.uuid4()))
    response = await _load(
        load_app,
        [_session_line(1, "one"), unknown_version, _session_line(3, "three")],
    )
    assert _outcomes(response) == ["created", "failed", "created"]


async def test_load_skips_duplicates(load_app: LoadApp) -> None:
    """Report a session that already exists as a duplicate."""
    lines = [_session_line(1, "same"), _session_line(2, "same")]
    first = await _load(load_app, lines)
    assert _outcomes(first) == ["created", "duplicate"]
    second = await _load(load_app, [_session_line(1, "same"), _session_line(2, "new")])
    assert _outcomes(second) == ["duplicate", "created"]
    assert len(await _list_sessions(load_app.client)) == 2


async def test_load_keeps_session_numbers_in_line_order(
    load_app: LoadApp, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Number sessions by line across sub-chunks and direct and validated runs."""
    monkeypatch.setattr(
        "kitaru.server.application.session_blob_lines.SUB_CHUNK_MAX_SESSIONS", 3
    )
    lines = [_session_line(index, f"s{index}") for index in range(1, 9)]
    lines[3]["nodes"][0]["cost"] = 0.5
    response = await _load(load_app, lines)
    assert _outcomes(response) == ["created"] * 8
    numbers = [
        (await _get_full(load_app.client, result["session_id"]))["session"]["number"]
        for result in response.json()["results"]
    ]
    assert numbers == sorted(numbers)
    assert len(set(numbers)) == 8


async def test_load_fails_a_line_over_the_size_cap(
    load_app: LoadApp, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Fail an oversized line without decoding it and load the rest."""
    monkeypatch.setattr(
        "kitaru.server.application.session_blob_lines.MAX_LINE_BYTES", 4000
    )
    oversized = _session_line(2, "huge", inputs="x" * 6000)
    response = await _load(
        load_app,
        [_session_line(1, "before"), oversized, _session_line(3, "after")],
    )
    assert _outcomes(response) == ["created", "failed", "created"]
    assert "exceeds" in response.json()["results"][1]["error"]


async def test_load_rejects_content_that_is_not_gzip(load_app: LoadApp) -> None:
    """Answer 422 for a gzip blob whose bytes are not a gzip stream."""
    blob_id = await _upload(load_app.client, b"not gzip at all", GZIP)
    response = await load_app.client.post(LOAD_PATH, json={"blob_id": blob_id})
    assert response.status_code == 422
    assert "gzip" in response.json()["detail"]
    assert await _list_sessions(load_app.client) == []


async def test_load_rejects_truncated_gzip_and_keeps_the_blob(
    load_app: LoadApp,
) -> None:
    """Answer 422 for a truncated gzip stream and leave the blob in place."""
    data = _encode([_session_line(1, "truncated")])
    blob_id = await _upload(load_app.client, data[: len(data) // 2], GZIP)
    response = await load_app.client.post(LOAD_PATH, json={"blob_id": blob_id})
    assert response.status_code == 422
    assert await load_app.get_blob_status(blob_id) == 200


async def test_load_deletes_the_blob(load_app: LoadApp) -> None:
    """Remove the chunk blob once its sessions are loaded."""
    blob_id = await _upload(load_app.client, _encode([_session_line(1, "once")]), GZIP)
    response = await load_app.client.post(LOAD_PATH, json={"blob_id": blob_id})
    assert _outcomes(response) == ["created"]
    assert await load_app.get_blob_status(blob_id) == 404


async def test_load_replays_the_stored_response_for_a_repeated_key(
    load_app: LoadApp,
) -> None:
    """Answer a retry with the stored response, the blob is gone by then."""
    blob_id = await _upload(load_app.client, _encode([_session_line(1, "retry")]), GZIP)
    headers = {IDEMPOTENCY_KEY_HEADER: str(uuid.uuid4())}
    body = {"blob_id": blob_id}
    first = await load_app.client.post(LOAD_PATH, json=body, headers=headers)
    assert _outcomes(first) == ["created"]
    replay = await load_app.client.post(LOAD_PATH, json=body, headers=headers)
    assert replay.status_code == 201
    assert replay.headers["Idempotent-Replayed"] == "true"
    assert replay.json() == first.json()
    assert len(await _list_sessions(load_app.client)) == 1


async def test_load_rejects_a_blob_of_another_account(load_app: LoadApp) -> None:
    """Answer 403 for a blob another account owns and create nothing."""
    async for session in load_app.app.state.database.get_async_session():
        other = await SQLAccountRepository(session).create(Account(name="other"))
        await session.commit()
        break
    load_app.auth["current"] = AuthContext(account=other)
    blob_id = await _upload(
        load_app.client, _encode([_session_line(1, "foreign")]), GZIP
    )
    load_app.act_as_import_task()
    response = await load_app.client.post(LOAD_PATH, json={"blob_id": blob_id})
    assert response.status_code == 403
    assert await _list_sessions(load_app.client) == []
    assert await load_app.get_blob_status(blob_id) == 200


async def test_load_rejects_a_missing_blob(load_app: LoadApp) -> None:
    """Answer 404 for a blob that does not exist."""
    response = await load_app.client.post(
        LOAD_PATH, json={"blob_id": str(uuid.uuid4())}
    )
    assert response.status_code == 404


async def test_load_rejects_a_caller_that_is_not_a_task(load_app: LoadApp) -> None:
    """Answer 403 for an account caller."""
    load_app.auth["current"] = AuthContext(account=load_app.owner)
    blob_id = await _upload(
        load_app.client, _encode([_session_line(1, "account")]), GZIP
    )
    response = await load_app.client.post(LOAD_PATH, json={"blob_id": blob_id})
    assert response.status_code == 403
    assert await _list_sessions(load_app.client) == []


async def test_load_rejects_a_task_that_is_not_an_import(load_app: LoadApp) -> None:
    """Answer 403 for a task of another kind."""
    blob_id = await _upload(load_app.client, _encode([_session_line(1, "agent")]), GZIP)
    load_app.auth["current"] = TaskAuthContext(
        account=load_app.owner, principal=load_app.agent_task_principal
    )
    response = await load_app.client.post(LOAD_PATH, json={"blob_id": blob_id})
    assert response.status_code == 403
    assert await _list_sessions(load_app.client) == []


async def test_load_rejects_a_task_that_is_not_running(load_app: LoadApp) -> None:
    """Answer 409 once the import task left the running status."""
    async for session in load_app.app.state.database.get_async_session():
        repository = SQLTaskRepository(session)
        task = await repository.get(load_app.task_id)
        task.status = TaskStatus.COMPLETED
        await repository.update(task)
        await session.commit()
        break
    response = await _load(load_app, [_session_line(1, "late")])
    assert response.status_code == 409
    assert await _list_sessions(load_app.client) == []


@pytest.fixture(scope="module")
def s3_endpoint() -> Iterator[str]:
    """Run an in-process moto S3 server and yield its endpoint URL."""
    server = ThreadedMotoServer(ip_address="127.0.0.1", port=0, verbose=False)
    server.start()
    host, port = server.get_host_and_port()
    yield f"http://{host}:{port}"
    server.stop()


async def test_load_reads_the_blob_from_s3(
    s3_endpoint: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Load a blob the S3 store holds and offload payloads to it."""
    pytest.importorskip("obstore")
    # obstore rejects plain-HTTP endpoints unless this is set.
    monkeypatch.setenv("AWS_ALLOW_HTTP", "true")
    bucket = f"kitaru-{uuid.uuid4().hex}"
    boto3.client(
        "s3",
        endpoint_url=s3_endpoint,
        region_name="us-east-1",
        aws_access_key_id="test",
        aws_secret_access_key="test",
    ).create_bucket(Bucket=bucket)
    storage = {
        "backend": "s3",
        "s3": {
            "bucket": bucket,
            "region": "us-east-1",
            "endpoint_url": s3_endpoint,
            "access_key_id": "test",
            "secret_access_key": "test",
        },
    }
    async for load_app in _run_app(BLOB_STORAGE=storage):
        blob_id = await _upload(
            load_app.client, _encode([_session_line(1, "from-s3")]), GZIP
        )
        response = await load_app.client.post(LOAD_PATH, json={"blob_id": blob_id})
        assert _outcomes(response) == ["created"]
        full = await _get_full(
            load_app.client, response.json()["results"][0]["session_id"]
        )
        assert full["session"]["inputs"] == "session input " * 10
        assert full["nodes"][0]["inputs"] == {"question": "node input " * 10}
