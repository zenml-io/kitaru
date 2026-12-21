"""MCP root cause writes and reads."""

import uuid
from datetime import UTC, datetime
from types import SimpleNamespace
from typing import Any, cast

import pytest
from pydantic import TypeAdapter, ValidationError

from kitaru.api_models.v1.base import Page
from kitaru.api_models.v1.calibration_root_cause import (
    CalibrationRootCauseAssignment,
    CalibrationRootCauseAssignmentsResponse,
    CalibrationRootCauseResponse,
    EvaluatorVersionChangeResponse,
    EvaluatorVersionChangesResponse,
)
from kitaru.api_models.v1.evaluator_expectation import ExpectationSource
from kitaru.mcp.errors import success_result
from kitaru.mcp.lifecycle import MCPServerState
from kitaru.mcp.models.common import EvaluatorsManageResult, RegistryReadResult
from kitaru.mcp.models.evaluators import EvaluatorsManageRequest
from kitaru.mcp.models.registry import RegistryReadRequest
from kitaru.mcp.settings import MCPSettings
from kitaru.mcp.tools.evaluators import handle_evaluators_manage
from kitaru.mcp.tools.registry import handle_registry_read
from kitaru.redaction import to_json_data

NOW = datetime(2026, 12, 21, tzinfo=UTC)
EVALUATOR_ID = uuid.uuid4()
RUN_ID = uuid.uuid4()
ROOT_CAUSE = CalibrationRootCauseResponse(
    id=uuid.uuid4(),
    owner_id=uuid.uuid4(),
    created=NOW,
    updated=NOW,
    evaluator_id=EVALUATOR_ID,
    title="Accepts any policy lookup",
    source=ExpectationSource.AGENT,
)


def _get_state(client: object) -> MCPServerState:
    return MCPServerState(MCPSettings(), cast(Any, client))


async def test_assign_root_causes_is_always_an_agent_write() -> None:
    """Send the batch as written by an agent and return the run's assignments."""
    sent: list[Any] = []
    expectation_id = uuid.uuid4()

    async def assign(evaluator_id: uuid.UUID, run_id: uuid.UUID, request: Any) -> Any:
        sent.append((evaluator_id, run_id, request))
        return CalibrationRootCauseAssignmentsResponse(
            run_id=run_id,
            assignments=[
                CalibrationRootCauseAssignment(
                    expectation_id=expectation_id, root_cause_id=ROOT_CAUSE.id
                )
            ],
            root_causes=[ROOT_CAUSE],
        )

    client = SimpleNamespace(root_causes=SimpleNamespace(assign=assign))
    request = TypeAdapter(EvaluatorsManageRequest).validate_python(
        {
            "operation": "assign_root_causes",
            "evaluator_id": str(EVALUATOR_ID),
            "run_id": str(RUN_ID),
            "root_causes": [
                {
                    "title": "Accepts any policy lookup",
                    "expectation_ids": [str(expectation_id)],
                }
            ],
            "replace": True,
        }
    )

    data = await handle_evaluators_manage(_get_state(client), request)

    evaluator_id, run_id, body = sent[0]
    assert (evaluator_id, run_id) == (EVALUATOR_ID, RUN_ID)
    assert body.source is ExpectationSource.AGENT
    assert body.replace is True
    assert body.root_causes[0].title == "Accepts any policy lookup"
    envelope = success_result(EvaluatorsManageResult, to_json_data(data))
    result = envelope.model_dump(mode="json")["data"]["result"]
    assert result["root_causes"][0]["id"] == str(ROOT_CAUSE.id)


async def test_set_version_changes_sends_clears_as_null() -> None:
    """Send a change line and an explicit clear for a draft."""
    sent: list[Any] = []

    async def update_version_changes(
        evaluator_id: uuid.UUID, version: int, request: Any
    ) -> Any:
        sent.append(request)
        return EvaluatorVersionChangesResponse(
            evaluator_id=evaluator_id,
            version=version,
            editable=True,
            changes=[
                EvaluatorVersionChangeResponse(
                    root_cause_id=ROOT_CAUSE.id,
                    root_cause_title=ROOT_CAUSE.title,
                    change="Checks the order's matched return policy",
                )
            ],
        )

    client = SimpleNamespace(
        root_causes=SimpleNamespace(update_version_changes=update_version_changes)
    )
    request = TypeAdapter(EvaluatorsManageRequest).validate_python(
        {
            "operation": "set_version_changes",
            "evaluator_id": str(EVALUATOR_ID),
            "version": 2,
            "changes": [
                {
                    "root_cause_id": str(ROOT_CAUSE.id),
                    "change": "Checks the order's matched return policy",
                },
                {"title": "Promises another action", "change": None},
            ],
        }
    )

    data = await handle_evaluators_manage(_get_state(client), request)

    body = sent[0]
    assert [item.change for item in body.changes] == [
        "Checks the order's matched return policy",
        None,
    ]
    assert body.changes[1].title == "Promises another action"
    envelope = success_result(EvaluatorsManageResult, to_json_data(data))
    assert envelope.model_dump(mode="json")["data"]["result"]["version"] == 2


@pytest.mark.parametrize(
    "payload",
    [
        {
            "operation": "assign_root_causes",
            "run_id": str(RUN_ID),
            "root_causes": [{"expectation_ids": []}],
        },
        {
            "operation": "set_version_changes",
            "version": 2,
            "changes": [
                {"title": "x", "root_cause_id": str(uuid.uuid4()), "change": "y"}
            ],
        },
        {"operation": "update_root_cause", "root_cause_id": str(uuid.uuid4())},
    ],
)
def test_root_cause_writes_need_one_reference_and_a_change(
    payload: dict[str, Any],
) -> None:
    """Reject a group or line naming no or two root causes, and empty updates."""
    with pytest.raises(ValidationError):
        TypeAdapter(EvaluatorsManageRequest).validate_python(
            {**payload, "evaluator_id": str(EVALUATOR_ID)}
        )


async def test_update_root_cause_can_clear_the_description() -> None:
    """Send an explicit null description when clearing it, as an agent edit."""
    sent: list[Any] = []

    async def update(
        evaluator_id: uuid.UUID, root_cause_id: uuid.UUID, request: Any
    ) -> Any:
        sent.append(request)
        return ROOT_CAUSE

    client = SimpleNamespace(root_causes=SimpleNamespace(update=update))
    request = TypeAdapter(EvaluatorsManageRequest).validate_python(
        {
            "operation": "update_root_cause",
            "evaluator_id": str(EVALUATOR_ID),
            "root_cause_id": str(ROOT_CAUSE.id),
            "title": "Accepts any policy lookup",
            "clear_description": True,
        }
    )

    await handle_evaluators_manage(_get_state(client), request)

    assert sent[0].model_dump(exclude_unset=True) == {
        "title": "Accepts any policy lookup",
        "description": None,
        "source": ExpectationSource.AGENT,
    }


async def test_registry_reads_root_causes_and_version_changes() -> None:
    """List root causes and read a version's change lines by evaluator name."""

    async def list_evaluators(params: Any) -> Any:
        return SimpleNamespace(
            items=[SimpleNamespace(id=EVALUATOR_ID, name="returns-policy")],
            next_cursor=None,
        )

    async def list_root_causes(evaluator_id: uuid.UUID, params: Any) -> Any:
        assert evaluator_id == EVALUATOR_ID
        return Page[CalibrationRootCauseResponse](items=[ROOT_CAUSE], next_cursor=None)

    async def list_version_changes(evaluator_id: uuid.UUID, version: int) -> Any:
        return EvaluatorVersionChangesResponse(
            evaluator_id=evaluator_id, version=version, editable=False, changes=[]
        )

    client = SimpleNamespace(
        evaluators=SimpleNamespace(list=list_evaluators),
        root_causes=SimpleNamespace(
            list=list_root_causes, list_version_changes=list_version_changes
        ),
    )
    listed = await handle_registry_read(
        _get_state(client),
        TypeAdapter(RegistryReadRequest).validate_python(
            {"operation": "list_root_causes", "evaluator_reference": "returns-policy"}
        ),
    )
    envelope = success_result(RegistryReadResult, to_json_data(listed))
    body = envelope.model_dump(mode="json")["data"]
    assert [item["title"] for item in body["root_causes"]] == [ROOT_CAUSE.title]
    assert body["page"]["has_more"] is False

    changes = await handle_registry_read(
        _get_state(client),
        TypeAdapter(RegistryReadRequest).validate_python(
            {
                "operation": "get_version_changes",
                "evaluator_reference": "returns-policy",
                "version": 2,
            }
        ),
    )
    envelope = success_result(RegistryReadResult, to_json_data(changes))
    assert envelope.model_dump(mode="json")["data"]["changes"]["editable"] is False
