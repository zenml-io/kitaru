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
"""Tests for WorkerConfig environment parsing."""

import uuid

import pytest
from pydantic import ValidationError

from kitaru.api_models.v1.task import TaskKind
from kitaru.api_models.v1.worker import LabelSelector, WorkerClaim, WorkerScope
from kitaru.server.domain.task import (
    AgentTask,
    AnalysisTask,
    EvaluationTask,
    ImportTask,
)
from kitaru.server.domain.worker import scope_covers
from kitaru.worker.config import (
    DEFAULT_CONCURRENCY,
    DEFAULT_WORKER_CLAIMS,
    WorkerConfig,
)
from kitaru.worker.worker import default_worker_name


def test_defaults(monkeypatch: pytest.MonkeyPatch) -> None:
    """Fields fall back to their defaults when no environment is set."""
    monkeypatch.delenv("KITARU_WORKER_CONCURRENCY", raising=False)
    config = WorkerConfig()
    assert config.id is None
    assert config.name is None
    assert config.scope == WorkerScope(claims=list(DEFAULT_WORKER_CLAIMS))
    assert {claim.kind for claim in config.scope.claims} == {
        TaskKind.EVALUATOR,
        TaskKind.IMPORTER,
        TaskKind.IMPORT_PREFLIGHT,
        TaskKind.ANALYZER,
    }
    assert config.concurrency == DEFAULT_CONCURRENCY
    assert config.claim_batch_size is None
    assert config.timeout is None
    assert config.metadata == {}


def test_default_scope_excludes_agent_tasks_and_covers_plugin_tasks() -> None:
    """Default worker claims cover portable plugins without claiming agent replays."""
    scope = WorkerConfig().scope
    job_id = uuid.uuid4()
    agent_task = AgentTask(job_id=job_id, agent_version_id=uuid.uuid4())
    evaluation_task = EvaluationTask(
        job_id=job_id,
        plugin_version_id=uuid.uuid4(),
        input_session_id=uuid.uuid4(),
    )
    import_task = ImportTask(job_id=job_id, import_id=uuid.uuid4())
    analysis_task = AnalysisTask(
        job_id=job_id,
        plugin_version_id=uuid.uuid4(),
        agent_id=uuid.uuid4(),
        import_id=uuid.uuid4(),
    )

    assert scope_covers(scope, agent_task) is False
    assert scope_covers(scope, evaluation_task) is True
    assert scope_covers(scope, import_task) is True
    assert scope_covers(scope, analysis_task) is True


def test_id_from_env(monkeypatch: pytest.MonkeyPatch) -> None:
    """KITARU_WORKER_ID takes a bare uuid value."""
    worker_id = uuid.uuid4()
    monkeypatch.setenv("KITARU_WORKER_ID", str(worker_id))
    config = WorkerConfig()
    assert config.id == worker_id


def test_id_rejects_a_scope_from_env(monkeypatch: pytest.MonkeyPatch) -> None:
    """KITARU_WORKER_SCOPE__* alongside KITARU_WORKER_ID fails validation."""
    monkeypatch.setenv("KITARU_WORKER_ID", str(uuid.uuid4()))
    monkeypatch.setenv("KITARU_WORKER_SCOPE__CLAIMS", '[{"kind": "agent"}]')
    with pytest.raises(ValidationError, match="KITARU_WORKER_SCOPE"):
        WorkerConfig()


def test_concurrency_from_env(monkeypatch: pytest.MonkeyPatch) -> None:
    """KITARU_WORKER_CONCURRENCY sets the concurrency field."""
    monkeypatch.setenv("KITARU_WORKER_CONCURRENCY", "5")
    config = WorkerConfig()
    assert config.concurrency == 5


def test_explicit_config_values_override_environment(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """An explicit constructor value wins over the matching environment variable."""
    monkeypatch.setenv("KITARU_WORKER_CONCURRENCY", "4")
    config = WorkerConfig(concurrency=2)
    assert config.concurrency == 2


def test_scope_claims_from_env(monkeypatch: pytest.MonkeyPatch) -> None:
    """KITARU_WORKER_SCOPE__CLAIMS takes a JSON list of claim objects."""
    monkeypatch.setenv("KITARU_WORKER_SCOPE__CLAIMS", '[{"kind": "importer"}]')
    config = WorkerConfig()
    assert config.scope.claims == [WorkerClaim(kind=TaskKind.IMPORTER)]


def test_scope_selectors_from_env(monkeypatch: pytest.MonkeyPatch) -> None:
    """KITARU_WORKER_SCOPE__SELECTORS takes a JSON list of selector objects."""
    monkeypatch.setenv("KITARU_WORKER_SCOPE__CLAIMS", '[{"kind": "agent"}]')
    monkeypatch.setenv(
        "KITARU_WORKER_SCOPE__SELECTORS",
        '[{"key": "agent_version", "values": ["v1"], "required": false}]',
    )
    config = WorkerConfig()
    assert config.scope.selectors == [
        LabelSelector(key="agent_version", values=["v1"], required=False)
    ]


def test_scope_job_id_from_env(monkeypatch: pytest.MonkeyPatch) -> None:
    """KITARU_WORKER_SCOPE__JOB_ID takes a bare uuid value."""
    job_id = uuid.uuid4()
    monkeypatch.setenv("KITARU_WORKER_SCOPE__CLAIMS", '[{"kind": "agent"}]')
    monkeypatch.setenv("KITARU_WORKER_SCOPE__JOB_ID", str(job_id))
    config = WorkerConfig()
    assert config.scope.job_id == job_id


def test_metadata_from_env(monkeypatch: pytest.MonkeyPatch) -> None:
    """KITARU_WORKER_METADATA takes a JSON object."""
    monkeypatch.setenv("KITARU_WORKER_METADATA", '{"region": "eu-west-1"}')
    config = WorkerConfig()
    assert config.metadata == {"region": "eu-west-1"}


def test_config_is_frozen(monkeypatch: pytest.MonkeyPatch) -> None:
    """The config cannot be mutated after construction."""
    config = WorkerConfig()
    with pytest.raises(Exception):  # noqa: B017 - pydantic raises ValidationError
        config.concurrency = 5  # ty: ignore[invalid-assignment]


@pytest.mark.parametrize(
    ("hostname", "pid", "expected"),
    [
        ("worker-1.local", 42, "worker-1-local-42"),
        ("WORKER_1", 7, "WORKER_1-7"),
        ("--weird..host--", 1, "weird--host---1"),
    ],
)
def test_default_worker_name_sanitizes(
    monkeypatch: pytest.MonkeyPatch, hostname: str, pid: int, expected: str
) -> None:
    """The default name replaces disallowed characters and trims edges."""
    monkeypatch.setattr("socket.gethostname", lambda: hostname)
    monkeypatch.setattr("os.getpid", lambda: pid)
    assert default_worker_name() == expected
