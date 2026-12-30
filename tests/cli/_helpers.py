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
"""Shared fakes, fixtures, and helpers for CLI unit tests."""

import io
import uuid
from collections.abc import Callable, Collection, Generator, Sequence
from contextlib import asynccontextmanager, contextmanager
from dataclasses import dataclass, field, replace
from datetime import UTC, datetime, timedelta
from types import SimpleNamespace
from typing import Any, Literal, TypeVar

import pytest

from kitaru.api_models.v1.evaluation import EvaluationBatchCreateRequest
from kitaru.api_models.v1.job import JobKind, JobResponse, JobStatus
from kitaru.api_models.v1.session import SessionListParams
from kitaru.api_models.v1.task import (
    TaskKind,
    TaskOnFailure,
    TaskResponse,
    TaskStatus,
)
from kitaru.cli import invocation_context
from kitaru.cli.output import (
    OutputContext,
    reset_output_context,
    set_output_context,
)
from kitaru.client.exceptions import APIError

_TClient = TypeVar("_TClient")


def install_asset_client(monkeypatch: pytest.MonkeyPatch, client: _TClient) -> _TClient:
    """Patch CLI asset client opening to yield the given fake."""

    @asynccontextmanager
    async def fake_open_client():
        yield client

    monkeypatch.setattr(invocation_context, "open_asset_client", fake_open_client)
    return client


@contextmanager
def capture_output_context(
    command: str,
    *,
    mode: Literal["text", "json", "jsonl"] = "json",
    debug: bool = False,
    traceback: bool = False,
    rich: bool = False,
    terminal_width: int | None = None,
    stdout: io.StringIO | None = None,
    stderr: io.StringIO | None = None,
) -> Generator[tuple[io.StringIO, io.StringIO], None, None]:
    """Activate an OutputContext backed by in-memory string streams."""
    out = stdout if stdout is not None else io.StringIO()
    err = stderr if stderr is not None else io.StringIO()
    token = set_output_context(
        OutputContext(
            command=command,
            mode=mode,
            debug=debug,
            traceback=traceback,
            stdout=out,
            stderr=err,
            rich=rich,
            terminal_width=terminal_width,
        )
    )
    try:
        yield out, err
    finally:
        reset_output_context(token)


@dataclass
class StubModel:
    """Small response exposing the Pydantic JSON serialization surface."""

    id: uuid.UUID
    values: dict[str, Any] = field(default_factory=dict)

    def __getattr__(self, name: str) -> Any:
        """Expose keys stored in values as attributes."""
        try:
            return self.values[name]
        except KeyError as error:
            raise AttributeError(name) from error

    def model_dump(self, *, mode: str) -> dict[str, Any]:
        """Return a JSON-like response projection."""
        assert mode == "json"
        return {"id": str(self.id), **self.values}


@dataclass
class AssetStubModel:
    """Named asset response exposing the SDK model surface used by helpers."""

    name: str
    id: uuid.UUID = field(default_factory=uuid.uuid4)
    latest_version: int = 1
    version: int = 1
    values: dict[str, Any] = field(default_factory=dict)

    def model_dump(self, *, mode: str) -> dict[str, Any]:
        """Return a JSON-like response projection."""
        assert mode == "json"
        return {
            "id": str(self.id),
            "name": self.name,
            "latest_version": self.latest_version,
            "version": self.version,
            **self.values,
        }


class StubAssetResource:
    """Configurable async SDK resource fake for registered assets."""

    def __init__(self, items: list[Any] | None = None) -> None:
        """Initialize resource state."""
        self.items: list[Any] = items or []
        self.versions: list[Any] = []
        self.created_requests: list[Any] = []
        self.version_requests: list[tuple[uuid.UUID, Any]] = []
        self.version_error: Exception | None = None
        self.refresh_error: Exception | None = None
        self.parent: Any = AssetStubModel("created")
        self.version: Any = AssetStubModel("version", version=2)
        self.deleted: list[uuid.UUID] = []

    async def list(self, params: Any = None) -> Any:
        """Return one configured bounded parent page."""
        assert params is not None
        return SimpleNamespace(items=self.items[: params.size], next_cursor=None)

    async def get(self, item_id: uuid.UUID) -> Any:
        """Return one exact configured UUID."""
        if self.version_requests and self.refresh_error:
            raise self.refresh_error
        for item in self.items:
            if item.id == item_id:
                return item
        raise AssertionError("unexpected UUID")

    async def delete(self, item_id: uuid.UUID) -> None:
        """Record one deletion."""
        self.deleted.append(item_id)

    async def iter_versions(self, parent_id: uuid.UUID):
        """Yield configured versions for one parent."""
        del parent_id
        for item in self.versions:
            yield item

    async def get_version(self, parent_id: uuid.UUID, version: int) -> Any:
        """Return one configured numeric version."""
        del parent_id
        for item in self.versions:
            if item.version == version:
                return item
        raise AssertionError("unexpected version")

    async def list_versions(self, parent_id: uuid.UUID, params: Any = None) -> Any:
        """Return one configured bounded version page."""
        del parent_id
        assert params is not None
        return SimpleNamespace(items=self.versions[: params.size], next_cursor=None)

    async def create(self, request: Any, idempotency_key: str | None = None) -> Any:
        """Record parent creation."""
        del idempotency_key
        self.created_requests.append(request)
        return self.parent

    async def create_version(
        self,
        parent_id: uuid.UUID,
        request: Any,
        idempotency_key: str | None = None,
    ) -> Any:
        """Record version creation."""
        del idempotency_key
        self.version_requests.append((parent_id, request))
        if self.version_error:
            raise self.version_error
        parent = next(
            (item for item in self.items if item.id == parent_id), self.parent
        )
        self.items = [item for item in self.items if item.id != parent_id]
        self.items.append(
            replace(
                parent,
                latest_version=max(parent.latest_version, self.version.version),
                values={"updated": "after version creation"},
            )
        )
        return self.version


class StubBlobs:
    """Blob upload fake recording exact bytes."""

    def __init__(self) -> None:
        """Initialize uploads."""
        self.uploads: list[tuple[bytes, str, str | None]] = []
        self.blob = AssetStubModel("blob")

    async def upload(
        self, content: bytes, media_type: str, filename: str | None
    ) -> AssetStubModel:
        """Record one upload."""
        self.uploads.append((content, media_type, filename))
        return self.blob


class StubAssetClient:
    """Asset SDK client fake."""

    def __init__(
        self,
        resource_factory: Callable[[], Any] = StubAssetResource,
    ) -> None:
        """Initialize all asset resources."""
        self.agents = resource_factory()
        self.importers = resource_factory()
        self.evaluators = resource_factory()
        self.analyzers = resource_factory()
        self.connections = resource_factory()
        self.sessions = resource_factory()
        self.cohorts = resource_factory()
        self.blobs = StubBlobs()


def build_job(
    status: JobStatus = JobStatus.PENDING,
    *,
    kind: JobKind = JobKind.IMPORT,
    job_id: uuid.UUID | None = None,
    updated_offset: int = 0,
    failed_error: str = "remote failure",
) -> JobResponse:
    """Build one JobResponse fixture with deterministic timestamps."""
    resolved_id = job_id or uuid.uuid4()
    now = datetime(2026, 8, 3, tzinfo=UTC)
    return JobResponse(
        id=resolved_id,
        owner_id=uuid.uuid5(uuid.NAMESPACE_URL, str(resolved_id)),
        created=now,
        updated=now + timedelta(seconds=updated_offset),
        kind=kind,
        status=status,
        started_at=now if status is not JobStatus.PENDING else None,
        ended_at=(
            now
            if status in {JobStatus.COMPLETED, JobStatus.FAILED, JobStatus.CANCELED}
            else None
        ),
        error=failed_error if status is JobStatus.FAILED else None,
    )


def build_task(
    job: JobResponse,
    *,
    kind: TaskKind = TaskKind.IMPORTER,
    status: TaskStatus = TaskStatus.COMPLETED,
    on_failure: TaskOnFailure = TaskOnFailure.CONTINUE,
    attempt: int | None = None,
    plugin_version_id: uuid.UUID | None = None,
    input_session_id: uuid.UUID | None = None,
    error: str | None = None,
    failed_error: str | None = None,
    failed_statuses: Collection[TaskStatus] = (
        TaskStatus.FAILED,
        TaskStatus.TIMED_OUT,
        TaskStatus.ABANDONED,
    ),
    result: Any = None,
) -> TaskResponse:
    """Build one TaskResponse fixture with deterministic timestamps."""
    now = datetime(2026, 8, 3, tzinfo=UTC)
    resolved_error = (
        error
        if error is not None
        else (
            failed_error
            if failed_error is not None and status in failed_statuses
            else None
        )
    )
    resolved_attempt = (
        (0 if status is TaskStatus.SKIPPED else 1) if attempt is None else attempt
    )
    return TaskResponse(
        id=uuid.uuid4(),
        job_id=job.id,
        kind=kind,
        status=status,
        on_failure=on_failure,
        attempt=resolved_attempt,
        labels={},
        plugin_version_id=plugin_version_id,
        input_session_id=input_session_id,
        error=resolved_error,
        result=result,
        created=now,
        updated=now,
    )


def build_evaluator_task(
    job: JobResponse,
    session_id: uuid.UUID,
    evaluator_version_id: uuid.UUID,
    *,
    status: TaskStatus = TaskStatus.COMPLETED,
    result: Any = None,
) -> TaskResponse:
    """Build one evaluator TaskResponse bound to a session and version pair."""
    return build_task(
        job,
        kind=TaskKind.EVALUATOR,
        status=status,
        attempt=1,
        plugin_version_id=evaluator_version_id,
        input_session_id=session_id,
        failed_error="scoring failed",
        result=result,
    )


class BatchEvaluationClient:
    """Client fake supporting configurable caps, multi-job creation, and failures."""

    def __init__(
        self,
        *,
        info_pair_limit: int | None = 100,
        server_enforced_cap: int | None = None,
        fail_on_request_index: int | None = None,
        failure_error: Exception | None = None,
        evaluator_names: tuple[str, ...] = ("quality", "judge", "tone"),
        evaluator_specs: Sequence[tuple[str, int]] | None = None,
        fixed_job: JobResponse | None = None,
    ) -> None:
        self.info_pair_limit = info_pair_limit
        self.server_enforced_cap = server_enforced_cap
        self.fail_on_request_index = fail_on_request_index
        self.failure_error = failure_error
        self.fixed_job = fixed_job
        specs = (
            list(evaluator_specs)
            if evaluator_specs is not None
            else [(name, 1) for name in evaluator_names]
        )
        self.evaluator_records = [
            SimpleNamespace(id=uuid.uuid4(), name=name, latest_version=version)
            for name, version in specs
        ]
        self.evaluator_versions = {
            record.id: SimpleNamespace(
                id=uuid.uuid4(),
                evaluator_id=record.id,
                version=record.latest_version,
            )
            for record in self.evaluator_records
        }
        self.requests: list[EvaluationBatchCreateRequest] = []
        self.create_idempotency_keys: list[str | None] = []
        self.created_jobs: list[JobResponse] = []
        self.selected_sessions: list[SimpleNamespace] = []

        self.info = self._Info(self)
        self.evaluators = self._Evaluators(self)
        self.evaluations = self._Evaluations(self)
        self.sessions = self._Sessions(self)

    class _Info:
        def __init__(self, owner: "BatchEvaluationClient") -> None:
            self.owner = owner
            self.calls = 0

        async def get(self) -> Any:
            self.calls += 1
            return SimpleNamespace(evaluation_pair_limit=self.owner.info_pair_limit)

    class _Sessions:
        def __init__(self, owner: "BatchEvaluationClient") -> None:
            self.owner = owner
            self.params: SessionListParams | None = None

        async def iter(self, params: Any):
            self.params = params
            for session in self.owner.selected_sessions:
                yield session

    class _Evaluators:
        def __init__(self, owner: "BatchEvaluationClient") -> None:
            self.owner = owner

        async def list(self, _params: Any) -> Any:
            return SimpleNamespace(items=self.owner.evaluator_records, next_cursor=None)

        async def get(self, parent_id: uuid.UUID) -> Any:
            for record in self.owner.evaluator_records:
                if record.id == parent_id:
                    return record
            raise AssertionError(f"Unexpected evaluator ID: {parent_id}")

        async def get_version(self, parent_id: uuid.UUID, version: int) -> Any:
            record = self.owner.evaluator_versions[parent_id]
            if record.version != version:
                raise AssertionError(
                    f"Unexpected evaluator version: {parent_id}@{version}"
                )
            return record

    class _Evaluations:
        def __init__(self, owner: "BatchEvaluationClient") -> None:
            self.owner = owner

        async def create(
            self,
            request: EvaluationBatchCreateRequest,
            idempotency_key: str | None = None,
        ) -> JobResponse:
            call_index = len(self.owner.requests)
            self.owner.requests.append(request)
            self.owner.create_idempotency_keys.append(idempotency_key)

            pairs = len(request.input_session_ids) * len(request.evaluators)
            if (
                self.owner.server_enforced_cap is not None
                and pairs > self.owner.server_enforced_cap
            ):
                raise APIError(
                    422,
                    f"Evaluation request holds {pairs} pairs, the cap is "
                    f"{self.owner.server_enforced_cap}",
                )
            if (
                self.owner.fail_on_request_index is not None
                and call_index == self.owner.fail_on_request_index
            ):
                raise self.owner.failure_error or APIError(
                    500, "temporary server failure"
                )
            job = (
                self.owner.fixed_job
                if self.owner.fixed_job is not None
                else build_job(
                    kind=JobKind.EVALUATION, failed_error="evaluation failed"
                )
            )
            self.owner.created_jobs.append(job)
            return job
