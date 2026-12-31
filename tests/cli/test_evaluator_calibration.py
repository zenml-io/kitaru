"""Tests for evaluator expectation, download, and calibration commands."""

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
    EvaluatorCalibrationRunResponse,
    EvaluatorCalibrationSummary,
    EvaluatorExpectationResponse,
    ExpectationSplit,
    ExpectationStatus,
)
from kitaru.api_models.v1.job import JobKind, JobResponse, JobStatus
from kitaru.api_models.v1.plugin import PackagePluginSource, ScriptPluginSource
from kitaru.api_models.v1.session import (
    SessionDetailResponse,
    SessionOrigin,
    SessionStatus,
)
from kitaru.api_models.v1.task import (
    TaskKind,
    TaskOnFailure,
    TaskResponse,
    TaskStatus,
)
from kitaru.cli import app as app_module
from kitaru.cli import evaluator_calibration, invocation_context, receipts
from kitaru.cli.evaluator_calibration import get_agreement
from kitaru.client.held_out import TEST_RESULTS_IN_UI_ONLY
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


def _calibration(split: ExpectationSplit) -> EvaluatorCalibrationResponse:
    """Build one set's calibration, as the server returns it.

    The labeled count follows the set's position, so the sets differ.
    """
    entry = {"split": split, "summary": _summary(SPLITS.index(split) + 1)}
    current = {**entry, "difference": "inconclusive", "labels_needed": 26}
    return EvaluatorCalibrationResponse(
        version=2,
        compared_version=1,
        split=split,
        names=["policy_compliant"],
        splits=[current],
        versions=[{"version": version, "splits": [entry]} for version in (1, 2)],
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
        self.updated: list[Any] = []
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

    async def update_expectation(
        self, evaluator_id: uuid.UUID, expectation_id: uuid.UUID, request: Any
    ) -> Any:
        """Record the fields an update sets."""
        self.updated.append(request.model_dump(exclude_unset=True))
        return self.expectations[0]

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
    ) -> EvaluatorCalibrationRunResponse:
        """Record a calibration request and return one created job."""
        self.calibrate_calls.append((version, request))
        return EvaluatorCalibrationRunResponse(
            jobs=[_job(JobStatus.PENDING)], in_flight_jobs=[]
        )

    async def get_calibration(
        self,
        evaluator_id: uuid.UUID,
        version: int,
        name: str | None = None,
        split: ExpectationSplit | None = None,
        compare_to: int | None = None,
    ) -> EvaluatorCalibrationResponse:
        """Return the requested set's calibration."""
        return _calibration(split or ExpectationSplit.TRAIN)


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
        ({"value": "Blue hat"}, EvaluationResult(name="r", value="blue  hat ")),
        ({"score": 0.5, "tolerance": 0.1}, EvaluationResult(name="r", score=0.55)),
        ({"score": 0.5}, EvaluationResult(name="r", score=0.55)),
        ({"score": 0.8, "tolerance": 0.1}, EvaluationResult(name="r", score=0.7)),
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


def _update(label: EvaluatorExpectationResponse, *options: str) -> list[str]:
    """Build the arguments that update one expectation."""
    command = ["evaluator", "expectation", "update", "returns-policy"]
    return [*command, str(label.id), *options]


def test_expectation_update_suggests_a_changed_result(
    client: StubClient, capsys: pytest.CaptureFixture[str]
) -> None:
    """Leave a changed result for a person to confirm, and say so."""
    label = _expectation(uuid.uuid4(), passed=True)
    client.evaluators.expectations = [label]

    code, payload = _run(_update(label, "--failed"), capsys)

    assert code == 0
    assert client.evaluators.updated == [
        {"passed": False, "status": ExpectationStatus.PROPOSED}
    ]
    assert "until a person confirms it" in payload["warnings"][0]
    assert "returns-policy" in payload["next_actions"][0]


@pytest.mark.parametrize(
    ("options", "fields"),
    [
        (("--note", "why"), {"note": "why"}),
        (
            ("--failed", "--status", "confirmed"),
            {"passed": False, "status": ExpectationStatus.CONFIRMED},
        ),
    ],
)
def test_expectation_update_keeps_other_changes_as_given(
    client: StubClient,
    capsys: pytest.CaptureFixture[str],
    options: tuple[str, ...],
    fields: dict[str, Any],
) -> None:
    """Touch the status neither for a note nor when one is named."""
    label = _expectation(uuid.uuid4(), passed=True)
    client.evaluators.expectations = [label]

    code, payload = _run(_update(label, *options), capsys)

    assert code == 0
    assert client.evaluators.updated == [fields]
    assert payload["next_actions"] == []


def test_expectation_update_refuses_to_suggest_a_test_label(
    client: StubClient, capsys: pytest.CaptureFixture[str]
) -> None:
    """Keep the person's test answer, which a hidden proposal would replace."""
    label = _expectation(uuid.uuid4(), passed=True, split=ExpectationSplit.TEST)
    client.evaluators.expectations = [label]

    code, _ = _run(_update(label, "--failed"), capsys)

    assert code != 0
    assert client.evaluators.updated == []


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


def test_calibration_get_flattens_the_chosen_set(
    client: StubClient, capsys: pytest.CaptureFixture[str]
) -> None:
    """Report the set's summary at the top level of the output."""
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
    assert item["difference"] == "inconclusive"
    assert item["labels_needed"] == 26
    assert [entry["summary"]["labeled"] for entry in item["versions"]] == [2, 2]
    assert "splits" not in item


def test_calibration_run_starts_jobs_for_one_set(
    client: StubClient, capsys: pytest.CaptureFixture[str]
) -> None:
    """Send the chosen set without waiting."""
    code, payload = _run(
        ["evaluator", "calibration", "run", "returns-policy@2", "--split", "train"],
        capsys,
    )

    assert code == 0
    version, request = client.evaluators.calibrate_calls[0]
    assert version == 2
    assert request.split == ExpectationSplit.TRAIN
    assert request.params == {}
    assert [job["status"] for job in payload["item"]["jobs"]] == ["pending"]
    assert payload["item"]["in_flight_jobs"] == []
    assert payload["warnings"] == []


def test_calibration_run_takes_no_params(
    client: StubClient, capsys: pytest.CaptureFixture[str]
) -> None:
    """Refuse params, which calibration cannot tell apart."""
    code, _ = _run(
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

    assert code != 0
    assert client.evaluators.calibrate_calls == []


def _job(status: JobStatus) -> JobResponse:
    """Build a job response with a status."""
    return JobResponse(
        id=uuid.uuid4(),
        owner_id=OWNER_ID,
        created=NOW,
        updated=NOW,
        kind=JobKind.EVALUATION,
        status=status,
    )


def _task(job: JobResponse, status: TaskStatus, error: str | None) -> TaskResponse:
    """Build an evaluator task response of a job."""
    return TaskResponse(
        id=uuid.uuid4(),
        created=NOW,
        updated=NOW,
        job_id=job.id,
        kind=TaskKind.EVALUATOR,
        status=status,
        on_failure=TaskOnFailure.CONTINUE,
        attempt=1,
        labels={},
        input_session_id=uuid.uuid4(),
        error=error,
        result=None,
    )


@pytest.mark.parametrize(
    ("status", "kind"),
    [
        (JobStatus.COMPLETED, None),
        (JobStatus.FAILED, "remote_failed"),
        (JobStatus.CANCELED, "remote_canceled"),
    ],
)
def test_calibration_run_wait_reports_settled_jobs(
    client: StubClient,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
    status: JobStatus,
    kind: str | None,
) -> None:
    """Return the settled jobs, and fail when one fails or is canceled."""
    pending = _job(JobStatus.PENDING)
    settled = pending.model_copy(update={"status": status})
    failed_task = _task(settled, TaskStatus.FAILED, "spec violation")

    async def calibrate_version(
        *args: Any, **kwargs: Any
    ) -> EvaluatorCalibrationRunResponse:
        return EvaluatorCalibrationRunResponse(jobs=[pending], in_flight_jobs=[])

    async def wait_for_terminal_tasks(
        api_client: Any, job_id: uuid.UUID, **kwargs: Any
    ) -> tuple[JobResponse, list[TaskResponse]]:
        assert job_id == pending.id
        return settled, [failed_task] if status is not JobStatus.COMPLETED else []

    monkeypatch.setattr(client.evaluators, "calibrate_version", calibrate_version)
    monkeypatch.setattr(receipts, "wait_for_terminal_tasks", wait_for_terminal_tasks)

    exit_code, payload = _run(
        [
            "evaluator",
            "calibration",
            "run",
            "returns-policy@2",
            "--split",
            "train",
            "--wait",
        ],
        capsys,
    )

    assert (exit_code == 0) == (kind is None), payload
    if kind is None:
        assert [job["status"] for job in payload["item"]["jobs"]] == ["completed"]
        return
    assert payload["error"]["kind"] == kind
    receipt = payload["error"]["details"]["receipt"]
    assert [job["status"] for job in receipt["jobs"]] == [status.value]
    assert receipt["failed_tasks"][0]["error"] == "spec violation"


@pytest.mark.parametrize(
    ("first_wait", "expected_timeouts", "kind"),
    [(6.0, [10.0, 4.0], None), (10.0, [10.0], "timeout")],
)
def test_calibration_run_wait_shares_one_deadline(
    client: StubClient,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
    first_wait: float,
    expected_timeouts: list[float],
    kind: str | None,
) -> None:
    """Give each job only the time left, and time out once it is used up."""
    jobs = [_job(JobStatus.PENDING), _job(JobStatus.PENDING)]
    now = [100.0]
    timeouts: list[float] = []

    async def calibrate_version(
        *args: Any, **kwargs: Any
    ) -> EvaluatorCalibrationRunResponse:
        return EvaluatorCalibrationRunResponse(jobs=jobs[:1], in_flight_jobs=jobs[1:])

    async def wait_for_terminal_tasks(
        api_client: Any, job_id: uuid.UUID, *, timeout: float, **kwargs: Any
    ) -> tuple[JobResponse, list[TaskResponse]]:
        timeouts.append(timeout)
        now[0] += first_wait
        job = next(job for job in jobs if job.id == job_id)
        return job.model_copy(update={"status": JobStatus.COMPLETED}), []

    monkeypatch.setattr(client.evaluators, "calibrate_version", calibrate_version)
    monkeypatch.setattr(receipts, "wait_for_terminal_tasks", wait_for_terminal_tasks)
    monkeypatch.setattr(evaluator_calibration.time, "monotonic", lambda: now[0])

    exit_code, payload = _run(
        [
            "evaluator",
            "calibration",
            "run",
            "returns-policy@2",
            "--split",
            "train",
            "--wait",
            "--timeout",
            "10",
        ],
        capsys,
    )

    assert timeouts == expected_timeouts
    assert (exit_code == 0) == (kind is None), payload
    if kind is not None:
        assert payload["error"]["kind"] == kind
        assert payload["error"]["details"]["job_id"] == str(jobs[1].id)


def test_calibration_run_wait_covers_jobs_already_in_flight(
    client: StubClient,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    """Wait on an earlier job, without failing on it, and warn of what is unscored."""
    in_flight = _job(JobStatus.RUNNING)
    waited: list[uuid.UUID] = []

    async def calibrate_version(
        *args: Any, **kwargs: Any
    ) -> EvaluatorCalibrationRunResponse:
        return EvaluatorCalibrationRunResponse(jobs=[], in_flight_jobs=[in_flight])

    async def wait_for_terminal_tasks(
        api_client: Any, job_id: uuid.UUID, **kwargs: Any
    ) -> tuple[JobResponse, list[TaskResponse]]:
        waited.append(job_id)
        return in_flight.model_copy(update={"status": JobStatus.FAILED}), []

    monkeypatch.setattr(client.evaluators, "calibrate_version", calibrate_version)
    monkeypatch.setattr(receipts, "wait_for_terminal_tasks", wait_for_terminal_tasks)

    code, payload = _run(
        [
            "evaluator",
            "calibration",
            "run",
            "returns-policy@2",
            "--split",
            "train",
            "--wait",
        ],
        capsys,
    )

    assert code == 0, payload
    assert waited == [in_flight.id]
    item = payload["item"]
    assert item["terminal"] is True
    assert item["jobs"] == []
    assert [job["status"] for job in item["in_flight_jobs"]] == ["failed"]
    [warning] = payload["warnings"]
    assert "1 confirmed expectation(s) in the train set" in warning


@pytest.mark.parametrize(("scored", "warned"), [(0, True), (1, False)])
def test_calibration_run_warns_when_nothing_scores_unscored_labels(
    client: StubClient,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
    scored: int,
    warned: bool,
) -> None:
    """Warn when no job starts or runs while confirmed labels stay unscored."""

    async def calibrate_version(
        *args: Any, **kwargs: Any
    ) -> EvaluatorCalibrationRunResponse:
        return EvaluatorCalibrationRunResponse(jobs=[], in_flight_jobs=[])

    calibration = _calibration(ExpectationSplit.TRAIN)
    calibration.splits[0].summary.scored = scored

    async def get_calibration(*args: Any, **kwargs: Any) -> Any:
        return calibration

    monkeypatch.setattr(client.evaluators, "calibrate_version", calibrate_version)
    monkeypatch.setattr(client.evaluators, "get_calibration", get_calibration)

    code, payload = _run(
        ["evaluator", "calibration", "run", "returns-policy@2", "--split", "train"],
        capsys,
    )

    assert code == 0, payload
    assert payload["item"] == {"jobs": [], "in_flight_jobs": []}
    assert bool(payload["warnings"]) is warned


@pytest.mark.parametrize("split", ["train", "validation"])
def test_calibration_local_scores_a_script_on_one_set(
    client: StubClient,
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
    split: str,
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
            split,
            "--params",
            '{"threshold": 2}',
        ],
        capsys,
    )

    assert code == 0, payload
    item = payload["item"]
    assert (item["matches"], item["compared"], item["errors"]) == (1, 2, 1)
    assert item["agreement"] == 0.5
    # Validation shows which sessions broke, never which labels were wrong.
    held_out = split == "validation"
    assert [row["agreement"] for row in item["rows"]] == (
        [None] if held_out else ["mismatch", None, "match"]
    )
    assert [row["error"] is not None for row in item["rows"]].count(True) == 1
    assert ("validation_mistakes_withheld" in item) is held_out
    filter_ = client.evaluators.list_params[0].filter.model_dump(
        mode="json", by_alias=True
    )
    assert {"field": "split", "op": "eq", "value": split} in filter_["and"]
    assert {"field": "status", "op": "eq", "value": "confirmed"} in filter_["and"]


@pytest.mark.parametrize("split", ["train", "validation"])
def test_calibration_get_hides_validation_mistakes(
    client: StubClient,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
    split: str,
) -> None:
    """Print the validation counts without the labels a version got wrong."""
    rows = [
        {"agreement": "mismatch"},
        {"agreement": None, "compared_agreement": "mismatch"},
        {"agreement": "match"},
    ]
    calibration = _calibration(ExpectationSplit(split)).model_copy(
        update={
            "rows": [
                SimpleNamespace(model_dump=lambda mode, row=row: row) for row in rows
            ]
        }
    )

    async def get_calibration(*args: Any, **kwargs: Any) -> Any:
        return calibration

    monkeypatch.setattr(client.evaluators, "get_calibration", get_calibration)

    code, payload = _run(
        ["evaluator", "calibration", "get", "returns-policy@2", "--split", split],
        capsys,
    )

    assert code == 0, payload
    held_out = split == "validation"
    withheld = [{"agreement": None, "compared_agreement": None}]
    assert payload["item"]["rows"] == (withheld if held_out else rows)
    assert payload["item"]["summary"]["labeled"] > 0
    assert ("validation_mistakes_withheld" in payload["item"]) is held_out


@pytest.mark.parametrize(
    "args",
    [
        ["evaluator", "expectation", "list", "returns-policy"],
        ["evaluator", "calibration", "get", "returns-policy@2"],
        [
            "evaluator",
            "calibration",
            "local",
            "returns-policy",
            "--script",
            "evaluator.py",
            "--entrypoint",
            "evaluate",
        ],
    ],
)
def test_test_set_reads_are_refused(
    client: StubClient, capsys: pytest.CaptureFixture[str], args: list[str]
) -> None:
    """Refuse every read of the test set's labels or results."""
    code, payload = _run([*args, "--split", "test"], capsys)

    assert code != 0
    assert payload["error"]["kind"] == "invalid_arguments"
    assert payload["error"]["message"] == TEST_RESULTS_IN_UI_ONLY
    assert client.evaluators.list_params == []


@pytest.mark.parametrize("wait", [False, True])
def test_calibration_run_on_test_prints_no_results(
    client: StubClient,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
    wait: bool,
) -> None:
    """Score the test set but leave its agreement to the UI."""
    pending = _job(JobStatus.PENDING)

    async def wait_for_terminal_tasks(
        api_client: Any, job_id: uuid.UUID, **kwargs: Any
    ) -> tuple[JobResponse, list[TaskResponse]]:
        return pending.model_copy(update={"status": JobStatus.COMPLETED}), []

    async def get_calibration(*args: Any, **kwargs: Any) -> Any:
        raise AssertionError("read the test set's calibration")

    monkeypatch.setattr(receipts, "wait_for_terminal_tasks", wait_for_terminal_tasks)
    monkeypatch.setattr(client.evaluators, "get_calibration", get_calibration)
    code, payload = _run(
        [
            "evaluator",
            "calibration",
            "run",
            "returns-policy@2",
            "--split",
            "test",
            *(["--wait"] if wait else []),
        ],
        capsys,
    )

    assert code == 0, payload
    assert client.evaluators.calibrate_calls[0][1].split is ExpectationSplit.TEST
    assert payload["warnings"] == [TEST_RESULTS_IN_UI_ONLY]
    assert not {"summary", "rows", "versions"} & set(payload["item"])
    assert "next_actions" not in payload or not payload["next_actions"]
