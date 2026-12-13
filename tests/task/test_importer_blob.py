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
"""Tests for the blob load path of the import flow."""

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
import json

from kitaru.api_models.v1.imports import ImportFailure
from kitaru.api_models.v1.session import SessionStatus
from kitaru.api_models.v1.session_node import NodeStatus, NodeType
from kitaru.task.importer import ImportedNode, ImportedSession


def build_session(external_id, node_count):
    nodes = [
        ImportedNode(
            external_id=f"{external_id}-node-{i}",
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
        inputs=None,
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
            yield build_session(item["id"], item.get("nodes", 0))
"""

_ENTRY_LOADS = list[list[tuple[int, SessionIngestRequest]]]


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
        self.blob_loads: _ENTRY_LOADS = []
        self.batches: list[int] = []
        self.singles: list[str] = []
        self.node_ingests: list[tuple[uuid.UUID, int]] = []
        self.created_ids: dict[str, uuid.UUID] = {}

        async def get_spec(requested_task_id: uuid.UUID) -> TaskSpecResponse:
            return spec

        async def ingest_batch(
            request: SessionIngestBatchRequest,
        ) -> SessionIngestBatchResponse:
            self.batches.append(len(request.sessions))
            return SessionIngestBatchResponse(
                results=[self._result(item) for item in request.sessions]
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
                    ingest_batch=ingest_batch,
                    ingest=ingest,
                    ingest_nodes=ingest_nodes,
                ),
            ),
        )

    def _result(self, request: SessionIngestRequest) -> SessionIngestResult:
        """Answer the way a server does, an external id starting with dup exists."""
        external_id = request.session.external_id or ""
        if external_id.startswith("dup"):
            return SessionIngestResult(outcome=SessionIngestOutcome.DUPLICATE)
        if external_id.startswith("bad"):
            return SessionIngestResult(
                outcome=SessionIngestOutcome.FAILED, error="rejected"
            )
        session_id = self.created_ids.setdefault(external_id, uuid.uuid4())
        return SessionIngestResult(
            outcome=SessionIngestOutcome.CREATED, session_id=session_id
        )

    def set_loader(self, supported: bool = True, failing: bool = False) -> None:
        """Replace the blob loader of the import flow."""

        async def load_session_blob(
            client: KitaruAPIClient, entries: list[tuple[int, SessionIngestRequest]]
        ) -> list[SessionIngestResult] | None:
            self.blob_loads.append(entries)
            if failing:
                raise APIError(httpx.codes.INTERNAL_SERVER_ERROR, "boom")
            if not supported:
                return None
            return [self._result(request) for _, request in entries]

        self.monkeypatch.setattr(
            "kitaru.task.importer.load_session_blob", load_session_blob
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


async def test_run_loads_a_blob_per_session_chunk(
    new_run: Callable[..., _ImportRun], monkeypatch: pytest.MonkeyPatch
) -> None:
    """Flush the pending sessions to the blob loader at the session limit."""
    monkeypatch.setattr("kitaru.task.importer.BLOB_CHUNK_MAX_SESSIONS", 3)
    import_run = new_run(_sessions("a", "b", "c", "d", "e", "f", "g"))
    import_run.set_loader()
    stats = await import_run.run()
    assert [len(entries) for entries in import_run.blob_loads] == [3, 3, 1]
    assert [line for entries in import_run.blob_loads for line, _ in entries] == list(
        range(1, 8)
    )
    assert (stats.created, stats.skipped, stats.failed) == (7, 0, 0)
    assert import_run.batches == []
    assert import_run.singles == []


async def test_run_loads_a_blob_per_node_chunk(
    new_run: Callable[..., _ImportRun], monkeypatch: pytest.MonkeyPatch
) -> None:
    """Flush the pending sessions to the blob loader at the node limit."""
    monkeypatch.setattr("kitaru.task.importer.BLOB_CHUNK_MAX_NODES", 5)
    import_run = new_run(_sessions("a", "b", "c", "d", "e", nodes=2))
    import_run.set_loader()
    await import_run.run()
    assert [len(entries) for entries in import_run.blob_loads] == [3, 2]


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
    import_run.set_loader()
    stats = await import_run.run()
    assert (stats.created, stats.skipped, stats.failed) == (2, 1, 2)
    assert [(failure.line, failure.error) for failure in stats.failures] == [
        (2, "unparsable item"),
        (3, "rejected"),
    ]


async def test_run_falls_back_to_the_batch_endpoint_without_a_load_endpoint(
    new_run: Callable[..., _ImportRun], monkeypatch: pytest.MonkeyPatch
) -> None:
    """Ingest through the batch endpoint for the rest of the run."""
    monkeypatch.setattr("kitaru.task.importer.BLOB_CHUNK_MAX_SESSIONS", 30)
    import_run = new_run(_sessions(*(f"s{i}" for i in range(80))))
    import_run.set_loader(supported=False)
    stats = await import_run.run()
    assert len(import_run.blob_loads) == 1
    assert import_run.batches == [SESSION_BATCH_SIZE, 5, SESSION_BATCH_SIZE, 25]
    assert import_run.singles == []
    assert stats.created == 80


async def test_run_ingests_one_session_at_a_time_when_a_load_fails(
    new_run: Callable[..., _ImportRun], monkeypatch: pytest.MonkeyPatch
) -> None:
    """Fall back to single sessions for the failed chunk and keep loading blobs."""
    monkeypatch.setattr("kitaru.task.importer.BLOB_CHUNK_MAX_SESSIONS", 3)
    import_run = new_run(_sessions("a", "b", "c", "d", "e"))
    import_run.set_loader(failing=True)
    stats = await import_run.run()
    assert [len(entries) for entries in import_run.blob_loads] == [3, 2]
    assert import_run.singles == ["a", "b", "c", "d", "e"]
    assert import_run.batches == []
    assert stats.created == 5


async def test_run_stops_at_exactly_max_sessions(
    new_run: Callable[..., _ImportRun],
) -> None:
    """Create exactly the session limit with a blob chunk larger than it."""
    import_run = new_run(_sessions(*(f"s{i}" for i in range(10))), max_sessions=5)
    import_run.set_loader()
    stats = await import_run.run()
    assert stats.created == 5
    assert stats.limit_reached is True
    assert [len(entries) for entries in import_run.blob_loads] == [5]


async def test_run_does_not_count_duplicates_against_max_sessions(
    new_run: Callable[..., _ImportRun],
) -> None:
    """Keep loading until the limit of created sessions is reached."""
    import_run = new_run(
        _sessions("dup-1", "dup-2", "a", "b", "c", "d", "e", "f"), max_sessions=3
    )
    import_run.set_loader()
    stats = await import_run.run()
    assert (stats.created, stats.skipped, stats.limit_reached) == (3, 2, True)


async def test_run_adds_the_nodes_of_a_repeated_external_id_to_its_session(
    new_run: Callable[..., _ImportRun],
) -> None:
    """Load the pending chunk first, then ingest the repeat as nodes."""
    import_run = new_run(_sessions("a", "b", "a", "c", nodes=1))
    import_run.set_loader()
    stats = await import_run.run()
    assert [len(entries) for entries in import_run.blob_loads] == [2, 1]
    assert import_run.node_ingests == [(import_run.created_ids["a"], 1)]
    assert (stats.created, stats.skipped, stats.failed) == (3, 1, 0)
