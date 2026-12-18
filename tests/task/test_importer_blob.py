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
"""Tests for the direct bulk ingest path and double-buffering in the import flow."""

import gzip
import json
import uuid
from collections.abc import Callable
from pathlib import Path
from types import SimpleNamespace
from typing import Any, cast

import httpx
import pytest

from kitaru.api_models.v1.imports import ImportStats
from kitaru.api_models.v1.session_node import (
    SessionIngestBatchRequest,
    SessionIngestBatchResponse,
    SessionIngestBulkItem,
    SessionIngestOutcome,
    SessionIngestRequest,
    SessionIngestResult,
    SessionNodeBatchRequest,
)
from kitaru.api_models.v1.task import (
    BlobImportSourceSpec,
    ImportTaskDetails,
    ScriptPluginSpec,
    TaskKind,
    TaskSpecResponse,
)
from kitaru.client.api_client import KitaruAPIClient
from kitaru.client.exceptions import APIError
from kitaru.task.importer import SESSION_BATCH_SIZE, run

_PARSER_SCRIPT = """
from kitaru.api_models.v1.imports import ImportFailure
from kitaru.api_models.v1.session import SessionStatus
from kitaru.api_models.v1.session_node import NodeStatus, NodeType
from kitaru.task.importer import ImportedNode, ImportedSession


def build_session(external_id, node_count, inputs=None, bad_node=False):
    nodes = [
        ImportedNode(
            external_id="" if bad_node else f"{external_id}-node-{i}",
            node_type=NodeType.LLM_CALL,
            name=f"call-{i}",
            status=NodeStatus.COMPLETED,
            inputs=None,
            outputs=None,
            attributes=None,
        )
        for i in range(node_count)
    ]
    return ImportedSession(
        status=SessionStatus.COMPLETED,
        name=external_id,
        inputs=inputs,
        outputs=None,
        external_id=external_id,
        nodes=nodes,
    )


def parse(payload: bytes, params: dict):
    for item in params["items"]:
        if item["kind"] == "failure":
            yield ImportFailure(
                line=item["line"], external_id=None, error="unparsable item"
            )
        else:
            yield build_session(
                item["id"],
                item.get("nodes", 0),
                inputs=item.get("inputs"),
                bad_node=item.get("bad_node", False),
            )
"""


def _sessions(*external_ids: str, nodes: int = 0) -> list[dict[str, Any]]:
    """Build parser items for sessions with the given external ids."""
    return [{"kind": "session", "id": item, "nodes": nodes} for item in external_ids]


class _ImportRun:
    """Fake client and recorded calls of one import run."""

    def __init__(
        self,
        tmp_path: Path,
        monkeypatch: pytest.MonkeyPatch,
        items: list[dict[str, Any]],
        max_sessions: int | None = None,
    ) -> None:
        task_id = uuid.uuid4()
        spec = TaskSpecResponse(
            task_id=task_id,
            kind=TaskKind.IMPORTER,
            timeout_seconds=30,
            env={},
            secret_env={},
            details=ImportTaskDetails(
                plugin=ScriptPluginSpec(
                    entrypoint="parse", blob_id=uuid.uuid4(), sha256="x"
                ),
                source=BlobImportSourceSpec(blob_id=uuid.uuid4(), sha256="x"),
                agent_id=uuid.uuid4(),
                provider="acme",
                params={"items": items},
                max_sessions=max_sessions,
            ),
        )
        self.task_id = task_id
        self.monkeypatch = monkeypatch
        self.result_path = tmp_path / "result.json"
        plugin_path = tmp_path / "importer.py"
        plugin_path.write_text(_PARSER_SCRIPT)
        payload_path = tmp_path / "payload.json"
        payload_path.write_text("{}")
        monkeypatch.setenv("KITARU_TASK_PLUGIN_PATH", str(plugin_path))
        monkeypatch.setenv("KITARU_TASK_PAYLOAD_PATH", str(payload_path))
        monkeypatch.setenv("KITARU_TASK_RESULT_PATH", str(self.result_path))
        self.bulk_loads: list[list[SessionIngestBulkItem]] = []
        self.batches: list[int] = []
        self.singles: list[str] = []
        self.node_ingests: list[tuple[uuid.UUID, int]] = []
        self.created_ids: dict[str, uuid.UUID] = {}
        self.bulk_supported = True
        self.bulk_error_status: int | None = None

        async def get_spec(requested_task_id: uuid.UUID) -> TaskSpecResponse:
            return spec

        async def ingest_bulk(
            payload: bytes, *, compressed: bool = True
        ) -> SessionIngestBatchResponse:
            raw = gzip.decompress(payload) if compressed else payload
            items = [
                SessionIngestBulkItem.model_validate_json(line)
                for line in raw.splitlines()
                if line
            ]
            self.bulk_loads.append(items)
            if self.bulk_error_status is not None:
                raise APIError(self.bulk_error_status, "rejected")
            if not self.bulk_supported:
                raise APIError(httpx.codes.NOT_FOUND, "Not Found")
            return SessionIngestBatchResponse(
                results=[self._result_for(item.session.external_id) for item in items]
            )

        async def ingest_batch(
            request: SessionIngestBatchRequest,
        ) -> SessionIngestBatchResponse:
            self.batches.append(len(request.sessions))
            return SessionIngestBatchResponse(
                results=[
                    self._result_for(item.session.external_id)
                    for item in request.sessions
                ]
            )

        async def ingest(request: SessionIngestRequest) -> Any:
            self.singles.append(request.session.external_id or "")
            return SimpleNamespace(id=uuid.uuid4())

        async def ingest_nodes(
            session_id: uuid.UUID, request: SessionNodeBatchRequest
        ) -> None:
            self.node_ingests.append((session_id, len(request.nodes)))

        self.client = cast(
            KitaruAPIClient,
            SimpleNamespace(
                tasks=SimpleNamespace(get_spec=get_spec),
                sessions=SimpleNamespace(
                    ingest_bulk=ingest_bulk,
                    ingest_batch=ingest_batch,
                    ingest=ingest,
                    ingest_nodes=ingest_nodes,
                ),
            ),
        )

    def _result_for(self, external_id: str | None) -> SessionIngestResult:
        """Answer the way a server does, an external id starting with dup exists."""
        ext = external_id or ""
        if ext.startswith("dup"):
            return SessionIngestResult(outcome=SessionIngestOutcome.DUPLICATE)
        if ext.startswith("bad"):
            return SessionIngestResult(
                outcome=SessionIngestOutcome.FAILED, error="rejected"
            )
        session_id = self.created_ids.setdefault(ext, uuid.uuid4())
        return SessionIngestResult(
            outcome=SessionIngestOutcome.CREATED, session_id=session_id
        )

    async def run(self) -> ImportStats:
        """Run the import flow and read the stats it wrote."""
        await run(self.client, str(self.task_id))
        return ImportStats.model_validate(json.loads(self.result_path.read_text()))


@pytest.fixture
def new_run(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> Callable[..., _ImportRun]:
    """Provide a builder of import runs over parser items."""

    def build(
        items: list[dict[str, Any]], max_sessions: int | None = None
    ) -> _ImportRun:
        return _ImportRun(tmp_path, monkeypatch, items, max_sessions)

    return build


async def test_run_sends_a_bulk_chunk_per_session_limit(
    new_run: Callable[..., _ImportRun], monkeypatch: pytest.MonkeyPatch
) -> None:
    """Flush pending sessions to the bulk endpoint at the session limit."""
    monkeypatch.setattr("kitaru.task.importer.BULK_CHUNK_MAX_SESSIONS", 3)
    import_run = new_run(_sessions("a", "b", "c", "d", "e", "f", "g"))
    stats = await import_run.run()
    assert [len(entries) for entries in import_run.bulk_loads] == [3, 3, 1]
    assert [
        entry.line for entries in import_run.bulk_loads for entry in entries
    ] == list(range(1, 8))
    assert (stats.created, stats.skipped, stats.failed) == (7, 0, 0)
    assert import_run.batches == []
    assert import_run.singles == []


async def test_run_sends_a_bulk_chunk_per_node_limit(
    new_run: Callable[..., _ImportRun], monkeypatch: pytest.MonkeyPatch
) -> None:
    """Flush pending sessions to the bulk endpoint at the node limit."""
    monkeypatch.setattr("kitaru.task.importer.BULK_CHUNK_MAX_NODES", 5)
    import_run = new_run(_sessions("a", "b", "c", "d", "e", nodes=2))
    await import_run.run()
    assert [len(entries) for entries in import_run.bulk_loads] == [3, 2]


async def test_run_reports_failures_in_line_order(
    new_run: Callable[..., _ImportRun],
) -> None:
    """Report parse failures and load failures in source line order."""
    import_run = new_run(
        [
            {"kind": "session", "id": "a"},
            {"kind": "failure", "line": 2},
            {"kind": "session", "id": "bad-b"},
            {"kind": "session", "id": "dup-c"},
            {"kind": "session", "id": "d"},
        ]
    )
    stats = await import_run.run()
    assert (stats.created, stats.skipped, stats.failed) == (2, 1, 2)
    assert [(failure.line, failure.error) for failure in stats.failures] == [
        (2, "unparsable item"),
        (3, "rejected"),
    ]


async def test_run_falls_back_to_batch_endpoint_without_bulk_endpoint(
    new_run: Callable[..., _ImportRun], monkeypatch: pytest.MonkeyPatch
) -> None:
    """Ingest through the batch endpoint for the rest of the run."""
    monkeypatch.setattr("kitaru.task.importer.BULK_CHUNK_MAX_SESSIONS", 30)
    import_run = new_run(_sessions(*(f"s{i}" for i in range(80))))
    import_run.bulk_supported = False
    stats = await import_run.run()
    assert len(import_run.bulk_loads) == 1
    assert import_run.batches == [SESSION_BATCH_SIZE, 5, SESSION_BATCH_SIZE, 25]
    assert import_run.singles == []
    assert stats.created == 80


async def test_run_falls_back_to_batch_when_bulk_chunk_rejected(
    new_run: Callable[..., _ImportRun], monkeypatch: pytest.MonkeyPatch
) -> None:
    """Fall back to batch ingest when a bulk chunk is rejected pre-commit (413/422)."""
    monkeypatch.setattr("kitaru.task.importer.BULK_CHUNK_MAX_SESSIONS", 3)
    import_run = new_run(_sessions("a", "b", "c", "d", "e"))
    import_run.bulk_error_status = httpx.codes.REQUEST_ENTITY_TOO_LARGE
    stats = await import_run.run()
    assert [len(entries) for entries in import_run.bulk_loads] == [3, 2]
    assert import_run.batches == [3, 2]
    assert import_run.singles == []
    assert stats.created == 5


@pytest.mark.parametrize(
    "status_code",
    [
        httpx.codes.INTERNAL_SERVER_ERROR,
        httpx.codes.BAD_GATEWAY,
        httpx.codes.CONFLICT,
        httpx.codes.FORBIDDEN,
    ],
)
async def test_run_propagates_bulk_server_and_fenced_errors_without_fallback(
    new_run: Callable[..., _ImportRun],
    monkeypatch: pytest.MonkeyPatch,
    status_code: int,
) -> None:
    """Do not re-post to /ingest/batch on 5xx or task/auth errors."""
    monkeypatch.setattr("kitaru.task.importer.BULK_CHUNK_MAX_SESSIONS", 3)
    import_run = new_run(_sessions("a", "b", "c", "d", "e"))
    import_run.bulk_error_status = status_code
    with pytest.raises(APIError) as caught:
        await import_run.run()
    assert caught.value.status_code == status_code
    assert len(import_run.bulk_loads) == 1
    assert import_run.batches == []
    assert import_run.singles == []


async def test_run_routes_oversized_single_session_directly(
    new_run: Callable[..., _ImportRun], monkeypatch: pytest.MonkeyPatch
) -> None:
    """Route a single session above the bulk size cap directly to /ingest."""
    monkeypatch.setattr("kitaru.task.importer.BULK_MAX_SINGLE_SESSION_BYTES", 500)
    import_run = new_run(
        [
            {"kind": "session", "id": "small-1"},
            {"kind": "session", "id": "huge", "inputs": "x" * 1000},
            {"kind": "session", "id": "small-2"},
        ]
    )
    stats = await import_run.run()
    assert stats.created == 3
    assert import_run.singles == ["huge"]
    assert [
        entry.session.external_id for chunk in import_run.bulk_loads for entry in chunk
    ] == ["small-1", "small-2"]


async def test_run_validation_error_preserves_earlier_buffered_sessions(
    new_run: Callable[..., _ImportRun],
) -> None:
    """One invalid node records a failure without dropping earlier valid sessions."""
    import_run = new_run(
        [
            {"kind": "session", "id": "valid-1"},
            {"kind": "session", "id": "bad-node-session", "nodes": 1, "bad_node": True},
            {"kind": "session", "id": "valid-2"},
        ]
    )
    stats = await import_run.run()
    assert (stats.created, stats.skipped, stats.failed) == (2, 0, 1)
    assert stats.failures[0].line == 2
    assert stats.failures[0].external_id == "bad-node-session"


async def test_run_stops_at_exactly_max_sessions(
    new_run: Callable[..., _ImportRun],
) -> None:
    """Create exactly the session limit with a bulk chunk larger than it."""
    import_run = new_run(_sessions(*(f"s{i}" for i in range(10))), max_sessions=5)
    stats = await import_run.run()
    assert stats.created == 5
    assert stats.limit_reached is True
    assert [len(entries) for entries in import_run.bulk_loads] == [5]


async def test_run_does_not_count_duplicates_against_max_sessions(
    new_run: Callable[..., _ImportRun],
) -> None:
    """Keep loading until the limit of created sessions is reached."""
    import_run = new_run(
        _sessions("dup-1", "dup-2", "a", "b", "c", "d", "e", "f"), max_sessions=3
    )
    stats = await import_run.run()
    assert (stats.created, stats.skipped, stats.limit_reached) == (3, 2, True)


async def test_run_adds_the_nodes_of_a_repeated_external_id_to_its_session(
    new_run: Callable[..., _ImportRun], monkeypatch: pytest.MonkeyPatch
) -> None:
    """Drain pending and in-flight chunks before appending repeat nodes."""
    monkeypatch.setattr("kitaru.task.importer.BULK_CHUNK_MAX_SESSIONS", 2)
    import_run = new_run(_sessions("a", "b", "a", "c", nodes=1))
    stats = await import_run.run()
    assert [len(entries) for entries in import_run.bulk_loads] == [2, 1]
    assert import_run.node_ingests == [(import_run.created_ids["a"], 1)]
    assert (stats.created, stats.skipped, stats.failed) == (3, 1, 0)


async def test_run_preserves_repeated_external_id_nodes_at_max_sessions(
    new_run: Callable[..., _ImportRun],
) -> None:
    """Append repeat nodes to the last allowed session before stopping."""
    import_run = new_run(_sessions("a", "a", "b", nodes=1), max_sessions=1)
    stats = await import_run.run()
    assert [len(entries) for entries in import_run.bulk_loads] == [1]
    assert import_run.node_ingests == [(import_run.created_ids["a"], 1)]
    assert (stats.created, stats.skipped, stats.failed, stats.limit_reached) == (
        1,
        1,
        0,
        True,
    )
