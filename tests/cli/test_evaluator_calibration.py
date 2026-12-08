"""Tests for evaluator expectation, download, and calibration commands."""

import builtins
import json
import uuid
from contextlib import asynccontextmanager
from datetime import UTC, datetime
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest

from kitaru.api_models.v1.evaluator_expectation import (
    EvaluatorCalibrationResponse,
    EvaluatorCalibrationSummary,
    EvaluatorExpectationResponse,
    ExpectationSplit,
    ExpectationStatus,
)
from kitaru.api_models.v1.plugin import PackagePluginSource, ScriptPluginSource
from kitaru.api_models.v1.session import (
    SessionDetailResponse,
    SessionOrigin,
    SessionStatus,
)
from kitaru.cli import app as app_module
from kitaru.cli import invocation_context
from kitaru.cli.evaluator_calibration import get_agreement
from kitaru.server.domain.evaluation import Evaluation
from kitaru.server.domain.evaluator_expectation import EvaluatorExpectation
from kitaru.task.evaluator import EvaluationResult

NOW = datetime(2026, 12, 8, tzinfo=UTC)
EVALUATOR_ID = uuid.uuid4()
OWNER_ID = uuid.uuid4()
SPLITS = (ExpectationSplit.TRAIN, ExpectationSplit.VALIDATION, ExpectationSplit.TEST)


def _expectation(
    session_id: uuid.UUID,
    *,
    name: str = "policy_compliant",
    passed: bool | None = None,
    value: str | None = None,
    score: float | None = None,
    tolerance: float | None = None,
    split: ExpectationSplit = ExpectationSplit.TRAIN,
) -> EvaluatorExpectationResponse:
    """Build a confirmed expectation response."""
    return EvaluatorExpectationResponse(
        id=uuid.uuid4(),
        owner_id=OWNER_ID,
        created=NOW,
        updated=NOW,
        evaluator_id=EVALUATOR_ID,
        session_id=session_id,
        name=name,
        passed=passed,
        value=value,
        score=score,
        tolerance=tolerance,
        status=ExpectationStatus.CONFIRMED,
        source="human",
        split=split,
    )


def _summary(labeled: int) -> EvaluatorCalibrationSummary:
    """Build an empty calibration summary with a labeled count."""
    values: dict[str, Any] = {}
    for field, info in EvaluatorCalibrationSummary.model_fields.items():
        annotation = str(info.annotation)
        values[field] = (
            [] if "list" in annotation else None if "None" in annotation else 0
        )
    values["labeled"] = labeled
    return EvaluatorCalibrationSummary.model_validate(values)


def _calibration() -> EvaluatorCalibrationResponse:
    """Build a calibration whose sets differ by labeled count."""
    return EvaluatorCalibrationResponse(
        version=2,
        compared_version=1,
        split=ExpectationSplit.TRAIN,
        names=["policy_compliant"],
        splits=[
            {"split": split, "summary": _summary(index + 1)}
            for index, split in enumerate(SPLITS)
        ],
        versions=[
            {
                "version": version,
                "splits": [
                    {"split": split, "summary": _summary(index + 1)}
                    for index, split in enumerate(SPLITS)
                ],
            }
            for version in (1, 2)
        ],
        rows=[],
        truncated=False,
    )


class StubEvaluators:
    """Evaluator SDK resource recording calls."""

    def __init__(self) -> None:
        """Start with one script-backed version and no expectations."""
        self.expectations: list[EvaluatorExpectationResponse] = []
        self.list_params: list[Any] = []
        self.created: list[Any] = []
        self.calibrate_calls: list[Any] = []
        self.source: Any = ScriptPluginSource(
            blob_id=uuid.uuid4(), entrypoint="evaluate"
        )

    async def get(self, evaluator_id: uuid.UUID) -> Any:
        """Return the evaluator."""
        return SimpleNamespace(id=evaluator_id, name="returns-policy", latest_version=2)

    async def list(self, params: Any) -> Any:
        """Resolve the evaluator by name."""
        return SimpleNamespace(
            items=[
                SimpleNamespace(
                    id=EVALUATOR_ID, name="returns-policy", latest_version=2
                )
            ],
            next_cursor=None,
        )

    async def get_version(self, evaluator_id: uuid.UUID, version: int) -> Any:
        """Return one version."""
        return SimpleNamespace(
            id=uuid.uuid4(),
            version=version,
            source=self.source,
            spec=SimpleNamespace(model_dump=lambda mode: {"results": []}),
        )

    async def list_expectations(self, evaluator_id: uuid.UUID, params: Any) -> Any:
        """Return every stored expectation."""
        self.list_params.append(params)
        return SimpleNamespace(items=self.expectations, next_cursor=None)

    async def iter_expectations(self, evaluator_id: uuid.UUID, params: Any) -> Any:
        """Yield every stored expectation."""
        self.list_params.append(params)
        for item in self.expectations:
            yield item

    async def create_expectation(self, evaluator_id: uuid.UUID, request: Any) -> Any:
        """Record a create request."""
        self.created.append(request)
        return SimpleNamespace(model_dump=lambda mode: request.model_dump(mode=mode))

    async def calibrate_version(
        self,
        evaluator_id: uuid.UUID,
        version: int,
        request: Any,
        idempotency_key: str | None = None,
    ) -> builtins.list[Any]:
        """Record a calibration request and return one job."""
        self.calibrate_calls.append((version, request))
        return [SimpleNamespace(id=uuid.uuid4(), model_dump=lambda mode: {"id": "j"})]

    async def get_calibration(
        self,
        evaluator_id: uuid.UUID,
        version: int,
        name: str | None = None,
        split: ExpectationSplit | None = None,
        compare_to: int | None = None,
    ) -> EvaluatorCalibrationResponse:
        """Return a calibration of every set."""
        return _calibration()


class StubClient:
    """SDK client exposing the resources the commands use."""

    def __init__(self) -> None:
        """Wire the stub resources."""
        self.evaluators = StubEvaluators()
        self.blob = b"def evaluate(session):\n    return []\n"
        self.sessions_by_id: dict[uuid.UUID, Any] = {}
        self.blobs = SimpleNamespace(download=self._download)
        self.sessions = SimpleNamespace(get_with_nodes=self._get_with_nodes)

    async def _download(self, blob_id: uuid.UUID) -> bytes:
        return self.blob

    async def _get_with_nodes(self, session_id: uuid.UUID) -> Any:
        return self.sessions_by_id[session_id]


@pytest.fixture
def client(monkeypatch: pytest.MonkeyPatch) -> StubClient:
    """Route the CLI's SDK client to a stub."""
    stub = StubClient()

    @asynccontextmanager
    async def open_client():
        yield stub

    monkeypatch.setattr(invocation_context, "open_asset_client", open_client)
    return stub


def _run(args: list[str], capsys: pytest.CaptureFixture[str]) -> tuple[int, Any]:
    """Run one command and parse its JSON output."""
    code = app_module.main([*args, "--output", "json"])
    captured = capsys.readouterr()
    return code, json.loads(captured.out or captured.err)


@pytest.mark.parametrize(
    ("expected", "result"),
    [
        ({"passed": True}, EvaluationResult(name="r", score=True, passed=True)),
        ({"passed": True}, EvaluationResult(name="r", score=False)),
        ({"passed": False}, EvaluationResult(name="r", value="refund")),
        ({"value": "refund"}, EvaluationResult(name="r", value="refund")),
        ({"value": "refund"}, EvaluationResult(name="r", value="reject")),
        ({"score": 0.5, "tolerance": 0.1}, EvaluationResult(name="r", score=0.55)),
        ({"score": 0.5}, EvaluationResult(name="r", score=0.55)),
        ({"score": 0.5, "passed": True}, EvaluationResult(name="r", score=0.5)),
    ],
)
def test_agreement_follows_the_server_rule(
    expected: dict[str, Any], result: EvaluationResult
) -> None:
    """Agree with the server's comparison on every channel and fallback."""
    session_id = uuid.uuid4()
    server = EvaluatorExpectation(
        owner_id=OWNER_ID,
        evaluator_id=EVALUATOR_ID,
        session_id=session_id,
        name="r",
        **expected,
    ).get_agreement(
        Evaluation(
            owner_id=OWNER_ID,
            session_id=session_id,
            name=result.name,
            data_type=result.data_type,
            score=result.score,
            value=result.value,
            passed=result.passed,
        )
    )

    local = get_agreement(
        _expectation(session_id, name="r", **expected),
        result.model_dump(mode="json"),
    )

    assert local == server


def test_expectation_list_requires_a_split(
    client: StubClient, capsys: pytest.CaptureFixture[str]
) -> None:
    """Refuse to list without a set and filter on the chosen one."""
    code, _ = _run(["evaluator", "expectation", "list", "returns-policy"], capsys)
    assert code != 0

    code, payload = _run(
        [
            "evaluator",
            "expectation",
            "list",
            "returns-policy",
            "--split",
            "train",
            "--status",
            "confirmed",
        ],
        capsys,
    )

    assert code == 0
    assert payload["items"] == []
    conditions = client.evaluators.list_params[0].filter.model_dump(
        mode="json", by_alias=True
    )
    assert conditions["and"] == [
        {"field": "split", "op": "eq", "value": "train"},
        {"field": "status", "op": "eq", "value": "confirmed"},
    ]


def test_expectation_create_defaults_to_proposed(
    client: StubClient, capsys: pytest.CaptureFixture[str]
) -> None:
    """Leave a created expectation for a person to confirm."""
    session_id = uuid.uuid4()

    code, payload = _run(
        [
            "evaluator",
            "expectation",
            "create",
            "returns-policy",
            "--session",
            str(session_id),
            "--name",
            "policy_compliant",
            "--failed",
        ],
        capsys,
    )

    assert code == 0
    request = client.evaluators.created[0]
    assert request.status == ExpectationStatus.PROPOSED
    assert request.passed is False
    assert payload["item"]["session_id"] == str(session_id)


def test_version_download_writes_the_source_once(
    client: StubClient, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    """Write the script and refuse to overwrite it without --force."""
    target = tmp_path / "evaluator.py"
    args = ["evaluator", "version", "download", "returns-policy@1", "--to"]

    code, payload = _run([*args, str(target)], capsys)
    assert code == 0
    assert payload["item"]["entrypoint"] == "evaluate"
    assert target.read_bytes() == client.blob

    code, payload = _run([*args, str(target)], capsys)
    assert code != 0
    assert payload["error"]["kind"] == "conflict"

    client.evaluators.source = PackagePluginSource(
        requirement="kitaru-scorer==1.0.0", entrypoint="pkg:score"
    )
    code, payload = _run([*args, str(tmp_path / "other.py")], capsys)
    assert code != 0
    assert "package-backed" in payload["error"]["message"]


def test_calibration_get_keeps_only_the_chosen_set(
    client: StubClient, capsys: pytest.CaptureFixture[str]
) -> None:
    """Leave the other sets' summaries out of the output."""
    code, payload = _run(
        [
            "evaluator",
            "calibration",
            "get",
            "returns-policy@2",
            "--split",
            "validation",
        ],
        capsys,
    )

    assert code == 0
    item = payload["item"]
    assert item["split"] == "validation"
    assert item["summary"]["labeled"] == 2
    assert [entry["summary"]["labeled"] for entry in item["versions"]] == [2, 2]
    assert "splits" not in item


def test_calibration_run_starts_jobs_for_one_set(
    client: StubClient, capsys: pytest.CaptureFixture[str]
) -> None:
    """Send the chosen set and params without waiting."""
    code, payload = _run(
        [
            "evaluator",
            "calibration",
            "run",
            "returns-policy@2",
            "--split",
            "train",
            "--params",
            '{"strict": true}',
        ],
        capsys,
    )

    assert code == 0
    version, request = client.evaluators.calibrate_calls[0]
    assert version == 2
    assert request.split == ExpectationSplit.TRAIN
    assert request.params == {"strict": True}
    assert payload["item"]["jobs"] == [{"id": "j"}]


def test_calibration_local_scores_a_script_on_one_set(
    client: StubClient, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    """Run a local file in a child process and compare its results."""
    passing, failing, broken = uuid.uuid4(), uuid.uuid4(), uuid.uuid4()
    client.evaluators.expectations = [
        _expectation(passing, passed=True),
        _expectation(failing, passed=True),
        _expectation(broken, passed=True),
    ]
    for session_id, inputs in (
        (passing, {"ok": True}),
        (failing, {"ok": False}),
        (broken, None),
    ):
        client.sessions_by_id[session_id] = SimpleNamespace(
            session=SessionDetailResponse(
                id=session_id,
                owner_id=OWNER_ID,
                agent_id=uuid.uuid4(),
                number=1,
                origin=SessionOrigin.RECORDED,
                status=SessionStatus.COMPLETED,
                inputs=inputs,
                outputs=None,
                metadata={},
                llm_call_count=0,
                tool_call_count=0,
                created=NOW,
                updated=NOW,
            ),
            nodes=[],
        )
    script = tmp_path / "local_evaluator.py"
    script.write_text(
        "from kitaru.task.evaluator import EvaluationResult\n\n"
        "def evaluate(session, threshold=1):\n"
        "    ok = session.session.inputs['ok']\n"
        "    return EvaluationResult(name='policy_compliant', score=ok, passed=ok)\n",
        encoding="utf-8",
    )

    code, payload = _run(
        [
            "evaluator",
            "calibration",
            "local",
            "returns-policy",
            "--script",
            str(script),
            "--entrypoint",
            "evaluate",
            "--split",
            "train",
            "--params",
            '{"threshold": 2}',
        ],
        capsys,
    )

    assert code == 0, payload
    item = payload["item"]
    assert (item["matches"], item["compared"], item["errors"]) == (1, 2, 1)
    assert item["agreement"] == 0.5
    assert [row["agreement"] for row in item["rows"]] == ["mismatch", None, "match"]
    assert item["rows"][1]["error"] is not None
    filter_ = client.evaluators.list_params[0].filter.model_dump(
        mode="json", by_alias=True
    )
    assert {"field": "split", "op": "eq", "value": "train"} in filter_["and"]
    assert {"field": "status", "op": "eq", "value": "confirmed"} in filter_["and"]
