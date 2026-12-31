"""MCP evaluator expectation proposals and calibration reads and starts."""

import uuid
from datetime import UTC, datetime
from types import SimpleNamespace
from typing import Any, cast

import pytest
from pydantic import TypeAdapter, ValidationError

from kitaru.api_models.v1.evaluator_expectation import (
    CalibrationLabelChangeCounts,
    CalibrationRunResponse,
    EvaluatorCalibrationRunResponse,
    EvaluatorExpectationResponse,
    ExpectationSource,
    ExpectationSplit,
    ExpectationStatus,
)
from kitaru.mcp.errors import MCPToolError, success_result
from kitaru.mcp.lifecycle import MCPServerState
from kitaru.mcp.models.common import (
    EvaluatorsManageResult,
    RegistryReadResult,
    WorkflowStartResult,
)
from kitaru.mcp.models.evaluators import EvaluatorsManageRequest
from kitaru.mcp.models.registry import RegistryReadRequest
from kitaru.mcp.models.workflows import WorkflowStartRequest
from kitaru.mcp.settings import MCPSettings
from kitaru.mcp.tools.evaluators import handle_evaluators_manage
from kitaru.mcp.tools.registry import handle_registry_read
from kitaru.mcp.tools.workflow_start import handle_workflow_start
from kitaru.redaction import to_json_data

NOW = datetime(2026, 12, 8, tzinfo=UTC)
EVALUATOR_ID = uuid.uuid4()


def _get_state(client: object) -> MCPServerState:
    return MCPServerState(MCPSettings(), cast(Any, client))


async def test_create_expectation_is_always_an_agent_proposal() -> None:
    """Save the expectation as proposed by an agent, in a server-chosen set."""
    requests: list[Any] = []

    async def create_expectation(evaluator_id: uuid.UUID, request: Any) -> Any:
        requests.append(request)
        return EvaluatorExpectationResponse(
            id=uuid.uuid4(),
            owner_id=uuid.uuid4(),
            created=NOW,
            updated=NOW,
            evaluator_id=evaluator_id,
            session_id=request.session_id,
            name=request.name,
            passed=request.passed,
            status=request.status,
            source=request.source,
            split=ExpectationSplit.VALIDATION,
        )

    client = SimpleNamespace(
        evaluators=SimpleNamespace(create_expectation=create_expectation)
    )
    request = TypeAdapter(EvaluatorsManageRequest).validate_python(
        {
            "operation": "create_expectation",
            "evaluator_id": str(EVALUATOR_ID),
            "session_id": str(uuid.uuid4()),
            "name": "policy_compliant",
            "passed": False,
            "note": "Refunds a final-sale item that is not defective.",
        }
    )

    data = await handle_evaluators_manage(_get_state(client), request)

    sent = requests[0]
    assert sent.note == "Refunds a final-sale item that is not defective."
    assert sent.status == ExpectationStatus.PROPOSED
    assert sent.source == ExpectationSource.AGENT
    assert "split" not in sent.model_fields_set
    envelope = success_result(EvaluatorsManageResult, to_json_data(data))
    assert envelope.model_dump(mode="json")["data"]["expectation"]["passed"] is False


@pytest.mark.parametrize("field", ["status", "source"])
def test_create_expectation_rejects_status_and_source(field: str) -> None:
    """Leave no way for an agent to confirm its own proposal."""
    with pytest.raises(ValidationError):
        TypeAdapter(EvaluatorsManageRequest).validate_python(
            {
                "operation": "create_expectation",
                "evaluator_id": str(EVALUATOR_ID),
                "session_id": str(uuid.uuid4()),
                "name": "policy_compliant",
                "passed": True,
                field: "confirmed" if field == "status" else "person",
            }
        )


async def test_create_expectation_sends_the_named_set() -> None:
    """Forward the set an agent names, still as its own proposal."""
    requests: list[Any] = []

    async def create_expectation(evaluator_id: uuid.UUID, request: Any) -> Any:
        requests.append(request)
        return SimpleNamespace(model_dump=lambda mode: {})

    client = SimpleNamespace(
        evaluators=SimpleNamespace(create_expectation=create_expectation)
    )
    request = TypeAdapter(EvaluatorsManageRequest).validate_python(
        {
            "operation": "create_expectation",
            "evaluator_id": str(EVALUATOR_ID),
            "session_id": str(uuid.uuid4()),
            "name": "policy_compliant",
            "passed": True,
            "split": "validation",
        }
    )

    await handle_evaluators_manage(_get_state(client), request)

    assert requests[0].split is ExpectationSplit.VALIDATION
    assert requests[0].status is ExpectationStatus.PROPOSED


def test_create_expectation_refuses_the_test_set() -> None:
    """Keep agents from putting sessions in the set only people label."""
    with pytest.raises(ValidationError):
        TypeAdapter(EvaluatorsManageRequest).validate_python(
            {
                "operation": "create_expectation",
                "evaluator_id": str(EVALUATOR_ID),
                "session_id": str(uuid.uuid4()),
                "name": "policy_compliant",
                "passed": True,
                "split": "test",
            }
        )


async def test_get_calibration_reads_one_set() -> None:
    """Resolve the evaluator by name and ask for one set only."""
    calls: list[tuple[uuid.UUID, int, Any, int | None]] = []

    async def list_evaluators(params: Any) -> Any:
        return SimpleNamespace(
            items=[SimpleNamespace(id=EVALUATOR_ID, name="returns-policy")],
            next_cursor=None,
        )

    async def get_calibration(
        evaluator_id: uuid.UUID,
        version: int,
        split: Any = None,
        compare_to: int | None = None,
        **_: Any,
    ) -> Any:
        calls.append((evaluator_id, version, split, compare_to))
        return SimpleNamespace(model_dump=lambda mode: {"version": version})

    client = SimpleNamespace(
        evaluators=SimpleNamespace(
            list=list_evaluators, get_calibration=get_calibration
        )
    )
    request = TypeAdapter(RegistryReadRequest).validate_python(
        {
            "operation": "get_calibration",
            "evaluator_reference": "returns-policy",
            "version": 2,
            "split": "train",
            "compare_to": 1,
        }
    )

    data = await handle_registry_read(_get_state(client), request)

    assert calls == [(EVALUATOR_ID, 2, ExpectationSplit.TRAIN, 1)]
    envelope = success_result(RegistryReadResult, to_json_data(data))
    assert envelope.model_dump(mode="json")["data"] == {
        "calibration": {"version": 2, "test_results_withheld": True}
    }


async def test_get_calibration_withholds_test_set_summaries() -> None:
    """Drop the test set's summaries from every set and version list."""

    async def list_evaluators(params: Any) -> Any:
        return SimpleNamespace(
            items=[SimpleNamespace(id=EVALUATOR_ID, name="returns-policy")],
            next_cursor=None,
        )

    splits = [
        {"split": "train", "summary": {"agreement": 0.7}},
        {"split": "test", "summary": {"agreement": 0.9}},
    ]

    async def get_calibration(*_args: Any, **_kwargs: Any) -> Any:
        return SimpleNamespace(
            model_dump=lambda mode: {
                "splits": splits,
                "versions": [{"version": 1, "splits": splits}],
            }
        )

    client = SimpleNamespace(
        evaluators=SimpleNamespace(
            list=list_evaluators, get_calibration=get_calibration
        )
    )
    request = TypeAdapter(RegistryReadRequest).validate_python(
        {
            "operation": "get_calibration",
            "evaluator_reference": "returns-policy",
            "version": 2,
            "split": "train",
        }
    )

    data = await handle_registry_read(_get_state(client), request)

    envelope = success_result(RegistryReadResult, to_json_data(data))
    calibration = envelope.model_dump(mode="json")["data"]["calibration"]
    assert [item["split"] for item in calibration["splits"]] == ["train"]
    assert [item["split"] for item in calibration["versions"][0]["splits"]] == ["train"]
    assert calibration["test_results_withheld"] is True


@pytest.mark.parametrize("split", ["train", "validation"])
async def test_get_calibration_withholds_validation_mistakes(split: str) -> None:
    """Give an agent the validation counts but not which labels were wrong."""

    async def list_evaluators(params: Any) -> Any:
        return SimpleNamespace(
            items=[SimpleNamespace(id=EVALUATOR_ID, name="returns-policy")],
            next_cursor=None,
        )

    rows = [
        {"agreement": "mismatch"},
        {"agreement": None, "compared_agreement": "mismatch"},
        {"agreement": "match"},
    ]
    splits = [
        {
            "split": name,
            "summary": {"matches": 6, "label_counts": [{"expected": "late"}]},
            "root_causes": [{"title": "x"}],
        }
        for name in ("train", "validation")
    ]

    async def get_calibration(*_args: Any, **_kwargs: Any) -> Any:
        return SimpleNamespace(
            model_dump=lambda mode: {"rows": rows, "splits": splits, "versions": []}
        )

    client = SimpleNamespace(
        evaluators=SimpleNamespace(
            list=list_evaluators, get_calibration=get_calibration
        )
    )
    request = TypeAdapter(RegistryReadRequest).validate_python(
        {
            "operation": "get_calibration",
            "evaluator_reference": "returns-policy",
            "version": 2,
            "split": split,
        }
    )

    data = await handle_registry_read(_get_state(client), request)

    calibration = to_json_data(data)["calibration"]
    held_out = split == "validation"
    withheld = [{"agreement": None, "compared_agreement": None}]
    assert calibration["rows"] == (withheld if held_out else rows)
    assert ("validation_mistakes_withheld" in calibration) is held_out
    train, validation = calibration["splits"]
    assert train["root_causes"] == [{"title": "x"}]
    assert validation["root_causes"] == []
    assert train["summary"]["label_counts"] == [{"expected": "late"}]
    assert validation["summary"] == {"matches": 6, "label_counts": []}


def test_get_calibration_rejects_the_test_set() -> None:
    """Refuse to read the held-out set's calibration."""
    with pytest.raises(ValidationError):
        TypeAdapter(RegistryReadRequest).validate_python(
            {
                "operation": "get_calibration",
                "evaluator_reference": "returns-policy",
                "version": 2,
                "split": "test",
            }
        )


def test_list_expectations_rejects_the_test_set() -> None:
    """Keep the held-out expected results out of an agent's reach."""
    with pytest.raises(ValidationError):
        TypeAdapter(RegistryReadRequest).validate_python(
            {
                "operation": "list_expectations",
                "evaluator_reference": "returns-policy",
                "split": "test",
            }
        )


def test_calibration_start_takes_no_params() -> None:
    """Refuse params, which calibration cannot tell apart."""
    with pytest.raises(ValidationError):
        TypeAdapter(WorkflowStartRequest).validate_python(
            {
                "operation": "calibration",
                "evaluator_id": str(EVALUATOR_ID),
                "version": 2,
                "split": "train",
                "params": {"strict": True},
            }
        )


def test_get_calibration_requires_a_split() -> None:
    """Make choosing a set, and so reading the test set, deliberate."""
    with pytest.raises(ValidationError):
        TypeAdapter(RegistryReadRequest).validate_python(
            {
                "operation": "get_calibration",
                "evaluator_reference": "returns-policy",
                "version": 2,
            }
        )


async def test_calibration_start_queues_one_set() -> None:
    """Send the set and idempotency key and return created and in-flight jobs."""
    calls: list[tuple[int, Any, str | None]] = []
    now = NOW.isoformat()
    job = {
        "id": str(uuid.uuid4()),
        "owner_id": str(uuid.uuid4()),
        "kind": "evaluation",
        "status": "pending",
        "created": now,
        "updated": now,
    }
    in_flight = {**job, "id": str(uuid.uuid4()), "status": "running"}

    async def calibrate_version(
        evaluator_id: uuid.UUID,
        version: int,
        request: Any,
        idempotency_key: str | None = None,
    ) -> EvaluatorCalibrationRunResponse:
        calls.append((version, request, idempotency_key))
        return EvaluatorCalibrationRunResponse.model_validate(
            {"jobs": [job], "in_flight_jobs": [in_flight]}
        )

    client = SimpleNamespace(
        evaluators=SimpleNamespace(calibrate_version=calibrate_version)
    )
    request = TypeAdapter(WorkflowStartRequest).validate_python(
        {
            "operation": "calibration",
            "evaluator_id": str(EVALUATOR_ID),
            "version": 2,
            "split": "validation",
            "idempotency_key": "calibrate-v2",
        }
    )

    data = await handle_workflow_start(_get_state(client), request)

    version, sent, key = calls[0]
    assert (version, key) == (2, "calibrate-v2")
    assert sent.split == ExpectationSplit.VALIDATION
    assert sent.params == {}
    envelope = success_result(WorkflowStartResult, to_json_data(data))
    receipt = envelope.model_dump(mode="json")["data"]
    assert receipt["operation"] == "calibration"
    assert [item["id"] for item in receipt["result"]["jobs"]] == [job["id"]]
    assert [item["id"] for item in receipt["result"]["in_flight_jobs"]] == [
        in_flight["id"]
    ]


async def test_calibration_start_refuses_the_test_set() -> None:
    """Keep agents from scoring versions on the held-out test set."""
    from kitaru.mcp.errors import MCPToolError

    async def calibrate_version(*_args: Any, **_kwargs: Any) -> Any:
        raise AssertionError("a test calibration must not reach the server")

    client = SimpleNamespace(
        evaluators=SimpleNamespace(calibrate_version=calibrate_version)
    )
    request = TypeAdapter(WorkflowStartRequest).validate_python(
        {
            "operation": "calibration",
            "evaluator_id": str(EVALUATOR_ID),
            "version": 2,
            "split": "test",
        }
    )

    with pytest.raises(MCPToolError) as raised:
        await handle_workflow_start(_get_state(client), request)
    assert raised.value.code == "permission_denied"
    assert "Agents cannot score the test set" in raised.value.message


async def test_create_expectation_without_a_result_is_a_client_error() -> None:
    """Report a proposal with no verdict, label, or score as invalid arguments."""
    from kitaru.mcp.errors import MCPToolError

    async def create_expectation(*_args: Any) -> Any:
        raise AssertionError("an empty proposal must not reach the server")

    client = SimpleNamespace(
        evaluators=SimpleNamespace(create_expectation=create_expectation)
    )
    request = TypeAdapter(EvaluatorsManageRequest).validate_python(
        {
            "operation": "create_expectation",
            "evaluator_id": str(EVALUATOR_ID),
            "session_id": str(uuid.uuid4()),
            "name": "policy_compliant",
        }
    )

    with pytest.raises(MCPToolError) as raised:
        await handle_evaluators_manage(_get_state(client), request)
    assert raised.value.code == "invalid_arguments"


async def test_list_expectations_reads_one_set_with_filters() -> None:
    """Resolve the evaluator by name and filter one set by status and name."""
    calls: list[tuple[uuid.UUID, Any]] = []
    expectation = EvaluatorExpectationResponse(
        id=uuid.uuid4(),
        owner_id=uuid.uuid4(),
        created=NOW,
        updated=NOW,
        evaluator_id=EVALUATOR_ID,
        session_id=uuid.uuid4(),
        name="policy_compliant",
        passed=True,
        note="Matches the refund policy.",
        status=ExpectationStatus.PROPOSED,
        source=ExpectationSource.AGENT,
        split=ExpectationSplit.TRAIN,
    )

    async def list_evaluators(params: Any) -> Any:
        return SimpleNamespace(
            items=[SimpleNamespace(id=EVALUATOR_ID, name="returns-policy")],
            next_cursor=None,
        )

    async def list_expectations(evaluator_id: uuid.UUID, params: Any) -> Any:
        calls.append((evaluator_id, params))
        return SimpleNamespace(items=[expectation], next_cursor="next")

    client = SimpleNamespace(
        evaluators=SimpleNamespace(
            list=list_evaluators, list_expectations=list_expectations
        )
    )
    request = TypeAdapter(RegistryReadRequest).validate_python(
        {
            "operation": "list_expectations",
            "evaluator_reference": "returns-policy",
            "split": "train",
            "status": "proposed",
            "name": "policy_compliant",
            "size": 5,
        }
    )

    data = await handle_registry_read(_get_state(client), request)

    evaluator_id, params = calls[0]
    assert evaluator_id == EVALUATOR_ID
    assert params.size == 5
    conditions = {(item.field, item.value) for item in params.filter.and_}
    assert conditions == {
        ("split", "train"),
        ("status", "proposed"),
        ("name", "policy_compliant"),
    }
    envelope = success_result(RegistryReadResult, to_json_data(data))
    dumped = envelope.model_dump(mode="json")["data"]
    assert dumped["page"] == {"size": 5, "next_cursor": "next", "has_more": True}
    assert dumped["expectations"][0]["note"] == "Matches the refund policy."
    assert dumped["expectations"][0]["status"] == "proposed"


def test_list_expectations_requires_a_split() -> None:
    """Make reading the test set's expected results deliberate."""
    with pytest.raises(ValidationError):
        TypeAdapter(RegistryReadRequest).validate_python(
            {
                "operation": "list_expectations",
                "evaluator_reference": "returns-policy",
            }
        )


def _get_run_client(split: str) -> tuple[Any, list[Any]]:
    """Build a client serving one run on a set, recording list params."""
    run_id = uuid.uuid4()
    listed: list[Any] = []

    async def list_evaluators(params: Any) -> Any:
        return SimpleNamespace(
            items=[SimpleNamespace(id=EVALUATOR_ID, name="returns-policy")],
            next_cursor=None,
        )

    def dumped(value: dict[str, Any]) -> Any:
        return SimpleNamespace(model_dump=lambda mode: value, split=None)

    async def list_calibration_runs(evaluator_id: uuid.UUID, params: Any) -> Any:
        listed.append(params)
        run = CalibrationRunResponse.model_construct(
            id=run_id,
            split=ExpectationSplit(split),
            label_changes=CalibrationLabelChangeCounts(added=1, removed=0, changed=2),
        )
        return SimpleNamespace(items=[run], next_cursor="n")

    async def get_calibration_run(evaluator_id: uuid.UUID, run: uuid.UUID) -> Any:
        return SimpleNamespace(
            model_dump=lambda mode: {"id": str(run)}, split=ExpectationSplit(split)
        )

    async def get_calibration_run_calibration(*_: Any, **__: Any) -> Any:
        return dumped(
            {"rows": [{"expectation": {"passed": True}, "agreement": "mismatch"}]}
        )

    async def list_calibration_run_label_changes(*_: Any) -> Any:
        return dumped({"changes": [{"kind": "changed"}]})

    client = SimpleNamespace(
        evaluators=SimpleNamespace(
            list=list_evaluators,
            list_calibration_runs=list_calibration_runs,
            get_calibration_run=get_calibration_run,
            get_calibration_run_calibration=get_calibration_run_calibration,
            list_calibration_run_label_changes=list_calibration_run_label_changes,
        )
    )
    return client, listed


async def test_list_calibration_runs_reads_one_page() -> None:
    """List an evaluator's runs filtered by version."""
    client, listed = _get_run_client("train")
    request = TypeAdapter(RegistryReadRequest).validate_python(
        {
            "operation": "list_calibration_runs",
            "evaluator_reference": "returns-policy",
            "version": 2,
            "size": 5,
        }
    )

    data = await handle_registry_read(_get_state(client), request)

    assert (listed[0].version, listed[0].size) == (2, 5)
    envelope = success_result(RegistryReadResult, to_json_data(data))
    body = envelope.model_dump(mode="json")["data"]
    assert len(body["runs"]) == 1
    assert body["page"]["has_more"] is True


@pytest.mark.parametrize("split", ["train", "test"])
async def test_list_calibration_runs_withholds_test_label_changes(split: str) -> None:
    """Hide how a test run's held-out labels changed from agents."""
    client, _ = _get_run_client(split)
    request = TypeAdapter(RegistryReadRequest).validate_python(
        {"operation": "list_calibration_runs", "evaluator_reference": "returns-policy"}
    )

    data = await handle_registry_read(_get_state(client), request)

    [run] = to_json_data(data)["runs"]
    assert (run["label_changes"] is None) is (split == "test")


@pytest.mark.parametrize(("split", "rows"), [("train", 1), ("validation", 0)])
async def test_get_calibration_run_reads_a_run(split: str, rows: int) -> None:
    """Return a run's label changes, and its compared rows on train only."""
    client, _ = _get_run_client(split)
    request = TypeAdapter(RegistryReadRequest).validate_python(
        {
            "operation": "get_calibration_run",
            "evaluator_reference": "returns-policy",
            "run_id": str(uuid.uuid4()),
        }
    )

    data = await handle_registry_read(_get_state(client), request)

    envelope = success_result(RegistryReadResult, to_json_data(data))
    body = envelope.model_dump(mode="json")["data"]
    assert len(body["calibration"]["rows"]) == rows
    assert body["label_changes"]["changes"] == [{"kind": "changed"}]


async def test_get_calibration_run_refuses_a_test_run() -> None:
    """Refuse a test set run, whose results and labels are held out."""
    client, _ = _get_run_client("test")
    request = TypeAdapter(RegistryReadRequest).validate_python(
        {
            "operation": "get_calibration_run",
            "evaluator_reference": "returns-policy",
            "run_id": str(uuid.uuid4()),
        }
    )

    with pytest.raises(MCPToolError) as error:
        await handle_registry_read(_get_state(client), request)

    assert error.value.code == "permission_denied"
