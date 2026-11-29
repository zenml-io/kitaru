"""Validate trace structure and assemble evaluator-facing session views."""

import uuid
from collections.abc import Sequence
from datetime import UTC, datetime
from decimal import Decimal
from typing import Any

from kitaru.api_models.v1.session import SessionStatus, TokenUsage
from kitaru.api_models.v1.session_node import (
    NodeLink,
    NodeStatus,
    NodeType,
    SessionNodeResponse,
    SessionWithNodesResponse,
)
from kitaru.task.evaluator import SessionView

from .models import ExportError


def _require_dict(value: Any, path: str) -> dict[str, Any]:
    if not isinstance(value, dict):
        raise ExportError("invalid_trace", f"{path} must be an object.")
    return value


def _require_list(value: Any, path: str) -> list[Any]:
    if not isinstance(value, list):
        raise ExportError("invalid_trace", f"{path} must be an array.")
    return value


def _parse_datetime(value: Any, path: str) -> datetime | None:
    if value is None:
        return None
    if not isinstance(value, str):
        raise ExportError("invalid_trace", f"{path} must be an ISO 8601 timestamp.")
    try:
        return datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError as error:
        raise ExportError(
            "invalid_trace", f"{path} is not a valid timestamp."
        ) from error


def _parse_epoch(value: Any, path: str) -> datetime | None:
    if value is None:
        return None
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise ExportError("invalid_trace", f"{path} must be epoch seconds.")
    try:
        return datetime.fromtimestamp(float(value), tz=UTC)
    except (OverflowError, OSError, ValueError) as error:
        raise ExportError(
            "invalid_trace", f"{path} is not a valid timestamp."
        ) from error


def _node_id(session_id: uuid.UUID, index: int) -> uuid.UUID:
    return uuid.uuid5(session_id, f"export-trace-node:{index}")


def _require_parent(value: Any, path: str) -> int | None:
    if value is None:
        return None
    if isinstance(value, bool) or not isinstance(value, int):
        raise ExportError(
            "malformed_trace_parent", f"{path} must be an integer or null."
        )
    return value


def _validate_parent_references(
    *,
    node_index: int,
    parents: Sequence[int | None],
    indexes: set[int],
    maximum_index: int,
    path: str,
) -> None:
    declared = [parent for parent in parents if parent is not None]
    if len(declared) != len(set(declared)):
        raise ExportError("duplicate_trace_parent", f"{path} repeats the same parent.")
    for parent in declared:
        if parent < 0 or parent > maximum_index:
            raise ExportError(
                "trace_parent_out_of_range", f"{path} is outside the node index range."
            )
        if parent not in indexes:
            raise ExportError(
                "missing_trace_parent", f"{path} references a missing node."
            )
        if parent >= node_index:
            raise ExportError("forward_trace_parent", f"{path} must precede its child.")


def _make_node(
    context: SessionWithNodesResponse,
    nodes: Sequence[SessionNodeResponse],
    *,
    index: int,
    parent_index: int | None,
    secondary_parent_indexes: Sequence[int] = (),
    node_type: NodeType,
    name: str,
    inputs: Any,
    outputs: Any,
    status: NodeStatus = NodeStatus.COMPLETED,
    error: str | None = None,
    started_at: datetime | None = None,
    ended_at: datetime | None = None,
    external_id: str | None = None,
    reasoning: str | None = None,
    requested_model: str | None = None,
    model: str | None = None,
    tokens: TokenUsage | None = None,
    cost: Decimal | None = None,
    tool_name: str | None = None,
    attributes: Any = None,
    metadata: dict[str, Any] | None = None,
) -> SessionNodeResponse:
    session_id = context.session.id
    node_id = _node_id(session_id, index)
    reasoning_selectors: list[str] = []
    if reasoning:
        if isinstance(outputs, dict) and "reasoning_content" not in outputs:
            outputs = {**outputs, "reasoning_content": reasoning}
        else:
            outputs = {"result": outputs, "reasoning_content": reasoning}
        reasoning_selectors = ["/reasoning_content"]
    return SessionNodeResponse(
        id=node_id,
        session_id=session_id,
        external_id=external_id or str(node_id),
        parent_external_id=(
            nodes[parent_index].external_id if parent_index is not None else None
        ),
        links=[
            NodeLink(external_id=nodes[parent].external_id, kind="source_parent")
            for parent in secondary_parent_indexes
        ],
        node_type=node_type,
        name=name,
        status=status,
        error=error,
        started_at=started_at,
        ended_at=ended_at,
        reasoning_selectors=reasoning_selectors,
        inputs=inputs,
        outputs=outputs,
        requested_model=requested_model,
        model=model,
        tokens=tokens,
        cost=cost,
        tool_name=tool_name,
        attributes=attributes,
        metadata=metadata or {},
    )


def _build_view(
    context: SessionWithNodesResponse,
    nodes: list[SessionNodeResponse],
    *,
    outputs: Any,
    status: SessionStatus = SessionStatus.COMPLETED,
    error: str | None = None,
    started_at: datetime | None = None,
    ended_at: datetime | None = None,
    tokens: TokenUsage | None = None,
    cost: Decimal | None = None,
    llm_call_count: int | None = None,
    tool_call_count: int | None = None,
    metadata: dict[str, Any] | None = None,
) -> SessionView:
    if len(nodes) < 2:
        raise ExportError(
            "incomplete_trace", "A usable evaluator trace must contain multiple events."
        )
    session = context.session.model_copy(
        update={
            "status": status,
            "outputs": outputs,
            "error": error,
            "started_at": started_at,
            "ended_at": ended_at,
            "tokens": tokens,
            "cost": cost,
            "llm_call_count": llm_call_count
            if llm_call_count is not None
            else sum(node.node_type == NodeType.LLM_CALL for node in nodes),
            "tool_call_count": tool_call_count
            if tool_call_count is not None
            else sum(node.node_type == NodeType.TOOL_CALL for node in nodes),
            "metadata": {**context.session.metadata, **(metadata or {})},
        }
    )
    return SessionView(session=session, nodes=nodes)


def _content(value: Any, path: str) -> Any:
    if isinstance(value, str):
        return value
    if isinstance(value, list) and all(isinstance(part, dict) for part in value):
        return value
    raise ExportError("invalid_trace", f"{path} must be text or content parts.")


def _add_token_usage(values: Sequence[TokenUsage]) -> TokenUsage | None:
    if not values:
        return None

    def total(field: str) -> int | None:
        found = [
            getattr(value, field)
            for value in values
            if getattr(value, field) is not None
        ]
        return sum(found) if found else None

    return TokenUsage(
        input_tokens=total("input_tokens"),
        output_tokens=total("output_tokens"),
        cached_input_tokens=total("cached_input_tokens"),
        reasoning_tokens=total("reasoning_tokens"),
    )
