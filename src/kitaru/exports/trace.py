"""Convert supported exported traces into evaluator-facing Kitaru sessions."""

import json
from collections.abc import Iterable, Mapping, Sequence
from decimal import Decimal
from graphlib import CycleError, TopologicalSorter
from typing import Any, Literal

from pydantic import ValidationError

from kitaru.api_models.v1.session import SessionStatus, TokenUsage
from kitaru.api_models.v1.session_node import (
    NodeStatus,
    NodeType,
    SessionNodeResponse,
    SessionWithNodesResponse,
)
from kitaru.task.evaluator import SessionView

from ._trace_atif import _convert_atif_trace
from ._trace_common import (
    _add_token_usage,
    _build_view,
    _content,
    _make_node,
    _node_id,
    _parse_epoch,
    _require_dict,
    _require_list,
    _require_parent,
    _validate_parent_references,
)
from .models import ExportError

TraceFormat = Literal["kitaru", "atif", "verifiers-v1"]
_REDACTED = "[REDACTED]"


def redact_secret_values(value: Any, secret_values: Iterable[str]) -> Any:
    """Return nested JSON-like data with declared secret values replaced.

    Empty values are ignored because replacing the empty string would corrupt every
    persisted string.
    """
    secrets = tuple(secret for secret in secret_values if secret)
    if isinstance(value, str):
        for secret in secrets:
            value = value.replace(secret, _REDACTED)
        return value
    if isinstance(value, Mapping):
        return {key: redact_secret_values(item, secrets) for key, item in value.items()}
    if isinstance(value, list):
        return [redact_secret_values(item, secrets) for item in value]
    if isinstance(value, tuple):
        return tuple(redact_secret_values(item, secrets) for item in value)
    return value


def convert_trace(
    trace: Mapping[str, Any],
    *,
    format: TraceFormat,
    context: SessionWithNodesResponse,
    secret_values: Iterable[str] = (),
) -> SessionView:
    """Convert one declared trace format using the frozen cohort session as context.

    Args:
        trace: Serialized emitted or target-intercepted trace.
        format: Exact trace format declared by the generated target adapter.
        context: Frozen cohort session supplying identity, inputs, and metadata.
        secret_values: Runtime secret values that must not be persisted.

    Raises:
        ExportError: The trace is incomplete, malformed, or ambiguous.

    Returns:
        A real multi-node session view accepted by Kitaru evaluators.
    """
    redacted = redact_secret_values(dict(trace), secret_values)
    if format == "kitaru":
        return _convert_kitaru_trace(redacted, context)
    if format == "atif":
        return _convert_atif_trace(redacted, context)
    if format == "verifiers-v1":
        return _convert_verifiers_trace(redacted, context)
    raise ExportError("unsupported_trace_format", f"Unsupported trace format: {format}")


def _convert_kitaru_trace(
    trace: Mapping[str, Any], context: SessionWithNodesResponse
) -> SessionView:
    try:
        emitted = SessionWithNodesResponse.model_validate(trace)
    except ValidationError as error:
        raise ExportError(
            "invalid_trace", f"Invalid Kitaru full-session trace: {error}"
        ) from error
    if len(emitted.nodes) < 2:
        raise ExportError(
            "incomplete_trace",
            "A Kitaru full-session trace must contain multiple nodes.",
        )
    session = emitted.session
    if session.status == SessionStatus.IN_PROGRESS or any(
        node.status == NodeStatus.IN_PROGRESS for node in emitted.nodes
    ):
        raise ExportError(
            "incomplete_trace", "Kitaru sessions and nodes must be terminal."
        )
    if (session.status == SessionStatus.COMPLETED and session.error is not None) or (
        session.status == SessionStatus.FAILED and not session.error
    ):
        raise ExportError(
            "invalid_trace", "Kitaru terminal status and error do not agree."
        )
    source_nodes = {node.external_id: node for node in emitted.nodes}
    if len(source_nodes) != len(emitted.nodes):
        raise ExportError("invalid_trace", "Kitaru node external IDs must be unique.")
    ancestry: TopologicalSorter[str] = TopologicalSorter()
    nodes: list[SessionNodeResponse] = []
    for index, node in enumerate(emitted.nodes):
        if node.session_id != session.id:
            raise ExportError(
                "invalid_trace", "Every Kitaru node must belong to the emitted session."
            )
        parent = node.parent_external_id
        links = [(link.kind, link.external_id) for link in node.links]
        references = [external_id for _, external_id in links]
        if parent is not None:
            references.append(parent)
        if any(external_id not in source_nodes for external_id in references):
            raise ExportError(
                "missing_trace_parent",
                "Kitaru node references must exist in the trace.",
            )
        if node.external_id in references:
            raise ExportError(
                "malformed_trace_parent", "Kitaru nodes cannot reference themselves."
            )
        if len(links) != len(set(links)) or ("source_parent", parent) in links:
            raise ExportError(
                "duplicate_trace_parent", "Kitaru node references cannot be duplicated."
            )
        if parent is None:
            ancestry.add(node.external_id)
        else:
            ancestry.add(node.external_id, parent)
        if (node.status == NodeStatus.COMPLETED and node.error is not None) or (
            node.status == NodeStatus.FAILED and not node.error
        ):
            raise ExportError(
                "invalid_trace", "Kitaru node status and error do not agree."
            )
        nodes.append(
            node.model_copy(
                update={
                    "id": _node_id(context.session.id, index),
                    "session_id": context.session.id,
                }
            )
        )
    try:
        ancestry.prepare()
    except CycleError as error:
        raise ExportError(
            "malformed_trace_parent", "Kitaru node parents contain a cycle."
        ) from error
    return _build_view(
        context,
        nodes,
        outputs=session.outputs,
        status=session.status,
        error=session.error,
        started_at=session.started_at,
        ended_at=session.ended_at,
        tokens=session.tokens,
        cost=session.cost,
        llm_call_count=session.llm_call_count,
        tool_call_count=session.tool_call_count,
        metadata=session.metadata,
    )


def _verifiers_usage(value: Any, path: str) -> tuple[TokenUsage | None, Decimal | None]:
    if value is None:
        return None, None
    usage = _require_dict(value, path)
    try:
        prompt_tokens = usage.get("prompt_tokens")
        cached_input_tokens = usage.get("cached_input_tokens")
        if prompt_tokens is not None and cached_input_tokens is not None:
            input_tokens = prompt_tokens + cached_input_tokens
        else:
            input_tokens = prompt_tokens
        tokens = TokenUsage(
            input_tokens=input_tokens,
            output_tokens=usage.get("completion_tokens"),
            cached_input_tokens=cached_input_tokens,
            reasoning_tokens=usage.get("reasoning_tokens"),
        )
    except ValidationError as error:
        raise ExportError(
            "invalid_trace", f"{path} has invalid token usage."
        ) from error
    cost_value = usage.get("cost")
    if cost_value is None:
        return tokens, None
    if isinstance(cost_value, bool) or not isinstance(cost_value, (int, float)):
        raise ExportError("invalid_trace", f"{path}.cost must be numeric.")
    return tokens, Decimal(str(cost_value))


def _error_message(value: Any, path: str) -> str | None:
    if value is None:
        return None
    error = _require_dict(value, path)
    message = error.get("message")
    if not isinstance(message, str) or not message:
        raise ExportError("invalid_trace", f"{path}.message is required.")
    return message


def _error_record(value: Any, path: str) -> dict[str, Any]:
    error = _require_dict(value, path)
    message = _error_message(error, path)
    error_type = error.get("type")
    if not isinstance(error_type, str) or not error_type:
        raise ExportError("invalid_trace", f"{path}.type is required.")
    record: dict[str, Any] = {"type": error_type, "message": message}
    for field in ("status_code", "traceback"):
        if error.get(field) is not None:
            record[field] = error[field]
    return record


def _validate_verifiers_graph(raw_nodes: list[Any]) -> list[dict[str, Any]]:
    nodes = [
        _require_dict(raw_node, f"nodes[{position}]")
        for position, raw_node in enumerate(raw_nodes)
    ]
    indexes = set(range(len(nodes)))
    maximum_index = len(nodes) - 1
    roots = 0
    for position, node in enumerate(nodes):
        if "parent" not in node:
            raise ExportError(
                "missing_trace_parent", f"nodes[{position}].parent is required."
            )
        parent = _require_parent(node["parent"], f"nodes[{position}].parent")
        if parent is None:
            roots += 1
            if position != 0:
                raise ExportError(
                    "unsupported_trace_shape",
                    "Verifiers traces must contain one connected message graph.",
                )
            continue
        _validate_parent_references(
            node_index=position,
            parents=[parent],
            indexes=indexes,
            maximum_index=maximum_index,
            path=f"nodes[{position}].parent",
        )
    if roots != 1:
        raise ExportError(
            "unsupported_trace_shape",
            "Verifiers traces must contain one connected message graph.",
        )
    return nodes


def _verifiers_message_path(
    raw_nodes: Sequence[dict[str, Any]], parent: int | None
) -> list[dict[str, Any]]:
    indexes = _ancestor_indexes(raw_nodes, parent)
    return [dict(raw_nodes[index]["message"]) for index in indexes]


def _ancestor_indexes(
    raw_nodes: Sequence[dict[str, Any]], parent: int | None
) -> list[int]:
    indexes: list[int] = []
    while parent is not None:
        indexes.append(parent)
        parent = raw_nodes[parent]["parent"]
    indexes.reverse()
    return indexes


def _convert_verifiers_trace(
    trace: Mapping[str, Any], context: SessionWithNodesResponse
) -> SessionView:
    if trace.get("version") != 1:
        raise ExportError(
            "invalid_trace", "Verifiers traces must use schema version 1."
        )
    raw_nodes = _require_list(trace.get("nodes"), "nodes")
    if len(raw_nodes) < 2:
        raise ExportError(
            "incomplete_trace", "Verifiers trace contains too few messages."
        )
    if trace.get("is_completed") is not True:
        raise ExportError("incomplete_trace", "Verifiers trace did not complete.")
    if not isinstance(trace.get("ok"), bool):
        raise ExportError("invalid_trace", "Verifiers trace ok must be boolean.")
    source_nodes = _validate_verifiers_graph(raw_nodes)

    calls_raw = _require_list(trace.get("calls", []), "calls")
    calls: dict[int, dict[str, Any]] = {}
    uncommitted_calls: list[dict[str, Any]] = []
    usages: list[TokenUsage] = []
    costs: list[Decimal] = []
    for position, raw_call in enumerate(calls_raw):
        call = _require_dict(raw_call, f"calls[{position}]")
        node = call.get("node")
        tokens, cost = _verifiers_usage(call.get("usage"), f"calls[{position}].usage")
        if tokens is not None:
            usages.append(tokens)
        if cost is not None:
            costs.append(cost)
        call_error = _error_message(call.get("error"), f"calls[{position}].error")
        if node is None:
            if call_error is None:
                raise ExportError(
                    "unsupported_trace_shape",
                    "Uncommitted Verifiers model calls must record an error.",
                )
            uncommitted_calls.append(dict(call))
            continue
        if isinstance(node, bool) or not isinstance(node, int):
            raise ExportError(
                "invalid_trace", "Verifiers model call node must be an integer or null."
            )
        if node < 0 or node >= len(source_nodes):
            raise ExportError(
                "trace_parent_out_of_range",
                "Verifiers model call references a node outside the trace.",
            )
        if node in calls:
            raise ExportError(
                "invalid_trace", "Verifiers committed model calls must be unique."
            )
        target_message = _require_dict(
            source_nodes[node].get("message"), f"nodes[{node}].message"
        )
        if (
            target_message.get("role") != "assistant"
            or source_nodes[node].get("sampled") is not True
        ):
            raise ExportError(
                "unsupported_trace_shape",
                "Verifiers model calls must reference sampled assistant messages.",
            )
        if call_error is not None:
            raise ExportError(
                "unsupported_trace_shape",
                "Failed Verifiers model calls cannot reference committed messages.",
            )
        calls[node] = call

    nodes: list[SessionNodeResponse] = []
    known_tool_calls: dict[str, tuple[int, str, dict[str, Any]]] = {}
    resolved_tool_calls: set[str] = set()
    final_output: Any = None
    for position, source in enumerate(source_nodes):
        parent = source["parent"]
        message = _require_dict(source.get("message"), f"nodes[{position}].message")
        role = message.get("role")
        timestamp = _parse_epoch(
            source.get("timestamp"), f"nodes[{position}].timestamp"
        )
        if role in {"system", "user"}:
            if source.get("sampled") is True:
                raise ExportError(
                    "invalid_trace", "Verifiers prompt messages cannot be sampled."
                )
            content = _content(
                message.get("content"), f"nodes[{position}].message.content"
            )
            nodes.append(
                _make_node(
                    context,
                    nodes,
                    index=position,
                    parent_index=parent,
                    node_type=NodeType.SPAN,
                    name=f"{role}_message",
                    inputs={"role": role, "content": content},
                    outputs=None,
                    started_at=timestamp,
                    ended_at=timestamp,
                    attributes={"message": content},
                )
            )
            continue
        if role == "assistant":
            if source.get("sampled") is not True:
                raise ExportError(
                    "invalid_trace", "Assistant output must be target-sampled."
                )
            content = message.get("content")
            if content is not None:
                content = _content(content, f"nodes[{position}].message.content")
                final_output = content
            tool_calls_raw = message.get("tool_calls")
            tool_calls = (
                []
                if tool_calls_raw is None
                else _require_list(
                    tool_calls_raw, f"nodes[{position}].message.tool_calls"
                )
            )
            serialized_calls: list[dict[str, Any]] = []
            structured_output: dict[str, Any] | None = None
            for call_position, raw_tool_call in enumerate(tool_calls):
                tool_call = _require_dict(
                    raw_tool_call,
                    f"nodes[{position}].message.tool_calls[{call_position}]",
                )
                call_id = tool_call.get("id")
                name = tool_call.get("name")
                arguments = tool_call.get("arguments")
                if (
                    not isinstance(call_id, str)
                    or not call_id
                    or call_id in known_tool_calls
                    or not isinstance(name, str)
                    or not name
                    or not isinstance(arguments, str)
                ):
                    raise ExportError(
                        "invalid_trace",
                        "Verifiers tool call is incomplete or duplicated.",
                    )
                try:
                    parsed_arguments = json.loads(arguments)
                except json.JSONDecodeError as error:
                    raise ExportError(
                        "invalid_trace", "Verifiers tool arguments are not JSON."
                    ) from error
                if not isinstance(parsed_arguments, dict):
                    raise ExportError(
                        "invalid_trace",
                        "Verifiers tool arguments must be a JSON object.",
                    )
                is_terminal_output = (
                    len(tool_calls) == 1
                    and position == len(source_nodes) - 1
                    and name == "final_result"
                    and content is None
                )
                if is_terminal_output:
                    structured_output = parsed_arguments
                    final_output = parsed_arguments
                    continue
                known_tool_calls[call_id] = (position, name, parsed_arguments)
                serialized_calls.append(
                    {"id": call_id, "name": name, "arguments": arguments}
                )
            call = calls.get(position)
            if call is None:
                raise ExportError(
                    "missing_model_call",
                    "Every sampled Verifiers assistant message needs a model call.",
                )
            tokens, cost = _verifiers_usage(
                call.get("usage"), f"calls[node={position}].usage"
            )
            time = _require_dict(call.get("time", {}), f"calls[node={position}].time")
            start = (
                _parse_epoch(time.get("start"), f"calls[node={position}].time.start")
                or timestamp
            )
            end = (
                _parse_epoch(time.get("end"), f"calls[node={position}].time.end")
                or timestamp
            )
            nodes.append(
                _make_node(
                    context,
                    nodes,
                    index=position,
                    parent_index=parent,
                    node_type=NodeType.LLM_CALL,
                    name="model_call",
                    inputs={"messages": _verifiers_message_path(source_nodes, parent)},
                    outputs=(
                        structured_output
                        if structured_output is not None
                        else {
                            "message": content,
                            **(
                                {"tool_calls": serialized_calls}
                                if serialized_calls
                                else {}
                            ),
                        }
                    ),
                    started_at=start,
                    ended_at=end,
                    reasoning=message.get("reasoning_content"),
                    requested_model=call.get("model"),
                    model=call.get("model"),
                    tokens=tokens,
                    cost=cost,
                )
            )
            continue
        if role == "tool":
            if source.get("sampled") is True:
                raise ExportError(
                    "invalid_trace", "Verifiers tool results cannot be sampled."
                )
            call_id = message.get("tool_call_id")
            if not isinstance(call_id, str) or call_id not in known_tool_calls:
                raise ExportError(
                    "invalid_trace", "Verifiers tool result has no prior tool call."
                )
            if call_id in resolved_tool_calls:
                raise ExportError(
                    "invalid_trace", "Verifiers tool call has duplicate results."
                )
            call_node, name, arguments = known_tool_calls[call_id]
            ancestors = set(_ancestor_indexes(source_nodes, parent))
            if call_node not in ancestors:
                raise ExportError(
                    "unsupported_trace_shape",
                    "Verifiers tool results must descend from their tool call.",
                )
            resolved_tool_calls.add(call_id)
            declared_name = message.get("name")
            if declared_name is not None and declared_name != name:
                raise ExportError(
                    "invalid_trace",
                    "Verifiers tool result name does not match its call.",
                )
            content = _content(
                message.get("content"), f"nodes[{position}].message.content"
            )
            nodes.append(
                _make_node(
                    context,
                    nodes,
                    index=position,
                    parent_index=parent,
                    node_type=NodeType.TOOL_CALL,
                    name=name,
                    inputs=arguments,
                    outputs=content,
                    started_at=timestamp,
                    ended_at=timestamp,
                    external_id=call_id,
                    tool_name=name,
                )
            )
            continue
        raise ExportError(
            "invalid_trace", f"nodes[{position}].message.role is invalid."
        )
    if set(known_tool_calls) != resolved_tool_calls:
        raise ExportError(
            "missing_tool_result", "Verifiers trace has tool calls without results."
        )

    errors_raw = _require_list(trace.get("errors", []), "errors")
    errors = [
        _error_record(error, f"errors[{position}]")
        for position, error in enumerate(errors_raw)
    ]
    if trace["ok"] is False and not errors:
        raise ExportError(
            "invalid_trace", "Failed Verifiers trace has no recorded error."
        )
    status = SessionStatus.COMPLETED if trace["ok"] else SessionStatus.FAILED
    error = errors[-1]["message"] if errors and not trace["ok"] else None
    return _build_view(
        context,
        nodes,
        outputs=final_output,
        status=status,
        error=error,
        started_at=nodes[0].started_at,
        ended_at=nodes[-1].ended_at,
        tokens=_add_token_usage(usages),
        cost=sum(costs, Decimal(0)) if costs else None,
        llm_call_count=len(calls_raw),
        metadata={
            "trace_conversion": {
                "errors": errors,
                "uncommitted_model_calls": uncommitted_calls,
            }
        },
    )
