"""MCP evaluator expectation proposals and calibration reads and starts."""

import uuid
from datetime import UTC, datetime
from types import SimpleNamespace
from typing import Any, cast

import pytest
from pydantic import TypeAdapter, ValidationError

from kitaru.api_models.v1.evaluator_expectation import (
    EvaluatorExpectationResponse,
    ExpectationSource,
    ExpectationSplit,
    ExpectationStatus,
)
from kitaru.mcp.errors import success_result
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
        }
    )

    data = await handle_evaluators_manage(_get_state(client), request)

    sent = requests[0]
    assert sent.status == ExpectationStatus.PROPOSED
    assert sent.source == ExpectationSource.AGENT
    assert "split" not in sent.model_fields_set
    envelope = success_result(EvaluatorsManageResult, to_json_data(data))
    assert envelope.model_dump(mode="json")["data"]["expectation"]["passed"] is False


@pytest.mark.parametrize("field", ["status", "source", "split"])
def test_create_expectation_rejects_status_source_and_split(field: str) -> None:
    """Leave no way for an agent to confirm or place its own proposal."""
    with pytest.raises(ValidationError):
        TypeAdapter(EvaluatorsManageRequest).validate_python(
            {
                "operation": "create_expectation",
                "evaluator_id": str(EVALUATOR_ID),
                "session_id": str(uuid.uuid4()),
                "name": "policy_compliant",
                "passed": True,
                field: "confirmed" if field == "status" else "train",
            }
        )


async def test_get_calibration_reads_one_set() -> None:
    """Resolve the evaluator by name and ask for one set only."""
    calls: list[tuple[uuid.UUID, int, Any]] = []

    async def list_evaluators(params: Any) -> Any:
        return SimpleNamespace(
            items=[SimpleNamespace(id=EVALUATOR_ID, name="returns-policy")],
            next_cursor=None,
        )

    async def get_calibration(
        evaluator_id: uuid.UUID, version: int, split: Any = None, **_: Any
    ) -> Any:
        calls.append((evaluator_id, version, split))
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
        }
    )

    data = await handle_registry_read(_get_state(client), request)

    assert calls == [(EVALUATOR_ID, 2, ExpectationSplit.TRAIN)]
    envelope = success_result(RegistryReadResult, to_json_data(data))
    assert envelope.model_dump(mode="json")["data"] == {"calibration": {"version": 2}}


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
    """Send the set, params, and idempotency key and return the jobs."""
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

    async def calibrate_version(
        evaluator_id: uuid.UUID,
        version: int,
        request: Any,
        idempotency_key: str | None = None,
    ) -> list[Any]:
        calls.append((version, request, idempotency_key))
        return [SimpleNamespace(model_dump=lambda mode: job)]

    client = SimpleNamespace(
        evaluators=SimpleNamespace(calibrate_version=calibrate_version)
    )
    request = TypeAdapter(WorkflowStartRequest).validate_python(
        {
            "operation": "calibration",
            "evaluator_id": str(EVALUATOR_ID),
            "version": 2,
            "split": "validation",
            "params": {"strict": True},
            "idempotency_key": "calibrate-v2",
        }
    )

    data = await handle_workflow_start(_get_state(client), request)

    version, sent, key = calls[0]
    assert (version, key) == (2, "calibrate-v2")
    assert sent.split == ExpectationSplit.VALIDATION
    assert sent.params == {"strict": True}
    envelope = success_result(WorkflowStartResult, to_json_data(data))
    receipt = envelope.model_dump(mode="json")["data"]
    assert receipt["operation"] == "calibration"
    assert [item["id"] for item in receipt["result"]] == [job["id"]]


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
