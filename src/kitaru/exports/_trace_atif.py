"""Convert Harbor ATIF traces into evaluator-facing Kitaru sessions."""

from collections.abc import Mapping
from decimal import Decimal
from typing import Any

from pydantic import ValidationError

from kitaru.api_models.v1.session import TokenUsage
from kitaru.api_models.v1.session_node import (
    NodeType,
    SessionNodeResponse,
    SessionWithNodesResponse,
)
from kitaru.task.evaluator import SessionView

from ._trace_common import (
    _add_token_usage,
    _build_view,
    _content,
    _make_node,
    _parse_datetime,
    _require_dict,
    _require_list,
)
from .models import ExportError


def _atif_usage(value: Any, path: str) -> tuple[TokenUsage | None, Decimal | None]:
    if value is None:
        return None, None
    metrics = _require_dict(value, path)
    fields = {
        "input_tokens": metrics.get("prompt_tokens"),
        "output_tokens": metrics.get("completion_tokens"),
        "cached_input_tokens": metrics.get("cached_tokens"),
    }
    try:
        tokens = TokenUsage.model_validate(fields)
    except ValidationError as error:
        raise ExportError(
            "invalid_trace", f"{path} has invalid token usage."
        ) from error
    cost_value = metrics.get("cost_usd")
    if cost_value is None:
        cost = None
    elif isinstance(cost_value, bool) or not isinstance(cost_value, (int, float)):
        raise ExportError("invalid_trace", f"{path}.cost_usd must be numeric.")
    else:
        cost = Decimal(str(cost_value))
    return tokens, cost


def _atif_final_usage(
    value: Any,
    fallback_tokens: TokenUsage | None,
    fallback_cost: Decimal | None,
) -> tuple[TokenUsage | None, Decimal | None]:
    if value is None:
        return fallback_tokens, fallback_cost
    metrics = _require_dict(value, "final_metrics")
    try:
        tokens = TokenUsage(
            input_tokens=metrics.get("total_prompt_tokens"),
            output_tokens=metrics.get("total_completion_tokens"),
            cached_input_tokens=metrics.get("total_cached_tokens"),
        )
    except ValidationError as error:
        raise ExportError(
            "invalid_trace", "final_metrics has invalid token usage."
        ) from error
    cost_value = metrics.get("total_cost_usd")
    if cost_value is None:
        cost = fallback_cost
    elif isinstance(cost_value, bool) or not isinstance(cost_value, (int, float)):
        raise ExportError(
            "invalid_trace", "final_metrics.total_cost_usd must be numeric."
        )
    else:
        cost = Decimal(str(cost_value))
    if all(
        value is None
        for value in (
            tokens.input_tokens,
            tokens.output_tokens,
            tokens.cached_input_tokens,
        )
    ):
        tokens = fallback_tokens
    return tokens, cost


def _convert_atif_trace(
    trace: Mapping[str, Any], context: SessionWithNodesResponse
) -> SessionView:
    if trace.get("schema_version") != "ATIF-v1.7":
        raise ExportError("invalid_trace", "Harbor traces must use ATIF-v1.7.")
    agent = _require_dict(trace.get("agent"), "agent")
    if not isinstance(agent.get("name"), str) or not isinstance(
        agent.get("version"), str
    ):
        raise ExportError("invalid_trace", "ATIF agent name and version are required.")
    steps = _require_list(trace.get("steps"), "steps")
    if not steps:
        raise ExportError("incomplete_trace", "ATIF trace contains no steps.")

    if trace.get("continued_trajectory_ref") is not None:
        raise ExportError(
            "incomplete_trace", "ATIF continuation traces are not terminal."
        )

    nodes: list[SessionNodeResponse] = []
    usages: list[TokenUsage] = []
    costs: list[Decimal] = []
    conversation: list[dict[str, Any]] = []
    final_output: Any = None
    pending_parents: list[int] = []
    declared_llm_calls = 0
    for position, raw_step in enumerate(steps, start=1):
        step = _require_dict(raw_step, f"steps[{position - 1}]")
        if step.get("step_id") != position:
            raise ExportError(
                "invalid_trace_order", "ATIF step IDs must be consecutive from one."
            )
        source = step.get("source")
        if source not in {"system", "user", "agent"}:
            raise ExportError(
                "invalid_trace", f"steps[{position - 1}].source is invalid."
            )
        message = _content(step.get("message"), f"steps[{position - 1}].message")
        timestamp = _parse_datetime(
            step.get("timestamp"), f"steps[{position - 1}].timestamp"
        )
        index = len(nodes)
        parent_index = pending_parents[0] if pending_parents else None
        secondary_parent_indexes = pending_parents[1:]
        if source != "agent":
            if step.get("llm_call_count") not in (None, 0):
                raise ExportError(
                    "unsupported_trace_shape",
                    "Only ATIF agent steps can declare model calls.",
                )
            nodes.append(
                _make_node(
                    context,
                    nodes,
                    index=index,
                    parent_index=parent_index,
                    secondary_parent_indexes=secondary_parent_indexes,
                    node_type=NodeType.SPAN,
                    name=f"{source}_message",
                    inputs={"role": source, "content": message},
                    outputs=step.get("observation"),
                    started_at=timestamp,
                    ended_at=timestamp,
                    attributes={
                        "message": message,
                        **(
                            {"extra": step["extra"]}
                            if step.get("extra") is not None
                            else {}
                        ),
                    },
                )
            )
            conversation.append({"role": source, "content": message})
            pending_parents = [index]
            continue

        tool_calls_raw = step.get("tool_calls")
        tool_calls = (
            []
            if tool_calls_raw is None
            else _require_list(tool_calls_raw, f"steps[{position - 1}].tool_calls")
        )
        serialized_calls: list[dict[str, Any]] = []
        call_ids: set[str] = set()
        for call_position, raw_call in enumerate(tool_calls):
            call = _require_dict(
                raw_call, f"steps[{position - 1}].tool_calls[{call_position}]"
            )
            call_id = call.get("tool_call_id")
            name = call.get("function_name")
            arguments = call.get("arguments")
            if (
                not isinstance(call_id, str)
                or not call_id
                or call_id in call_ids
                or not isinstance(name, str)
                or not name
                or not isinstance(arguments, dict)
            ):
                raise ExportError(
                    "invalid_trace", "ATIF tool call is incomplete or duplicated."
                )
            call_ids.add(call_id)
            serialized_calls.append(
                {"id": call_id, "name": name, "arguments": arguments}
            )
        declared_count_raw = step.get("llm_call_count")
        if declared_count_raw is None:
            declared_count = 1
        elif isinstance(declared_count_raw, bool) or not isinstance(
            declared_count_raw, int
        ):
            raise ExportError(
                "invalid_trace", "ATIF llm_call_count must be a non-negative integer."
            )
        else:
            declared_count = declared_count_raw
        if declared_count < 0:
            raise ExportError(
                "invalid_trace", "ATIF llm_call_count must be a non-negative integer."
            )
        if declared_count == 0 and (
            step.get("metrics") is not None or step.get("reasoning_content") is not None
        ):
            raise ExportError(
                "invalid_trace",
                "ATIF deterministic steps cannot carry model metrics or reasoning.",
            )
        declared_llm_calls += declared_count
        tokens, cost = _atif_usage(
            step.get("metrics"), f"steps[{position - 1}].metrics"
        )
        if tokens is not None:
            usages.append(tokens)
        if cost is not None:
            costs.append(cost)
        call_index = len(nodes)
        call_metadata: dict[str, Any] = {"declared_llm_call_count": declared_count}
        if declared_count > 1:
            call_metadata["conversion_warnings"] = [
                "ATIF aggregates multiple model calls in one step."
            ]
        node_type = NodeType.LLM_CALL if declared_count else NodeType.SPAN
        nodes.append(
            _make_node(
                context,
                nodes,
                index=call_index,
                parent_index=parent_index,
                secondary_parent_indexes=secondary_parent_indexes,
                node_type=node_type,
                name="model_call" if declared_count else "deterministic_agent_step",
                inputs={"messages": list(conversation)},
                outputs={
                    "message": message,
                    **({"tool_calls": serialized_calls} if serialized_calls else {}),
                },
                started_at=timestamp,
                ended_at=timestamp,
                reasoning=step.get("reasoning_content"),
                requested_model=step.get("model_name") or agent.get("model_name"),
                model=step.get("model_name") or agent.get("model_name"),
                tokens=tokens,
                cost=cost,
                attributes=step.get("extra"),
                metadata=call_metadata,
            )
        )
        final_output = message
        assistant_message: dict[str, Any] = {
            "role": "assistant",
            "content": message,
        }
        if step.get("reasoning_content") is not None:
            assistant_message["reasoning_content"] = step["reasoning_content"]
        if serialized_calls:
            assistant_message["tool_calls"] = serialized_calls
        conversation.append(assistant_message)
        observations: dict[str, Any] = {}
        unassociated_results: list[dict[str, Any]] = []
        observation = step.get("observation")
        if observation is not None:
            results = _require_list(
                _require_dict(observation, f"steps[{position - 1}].observation").get(
                    "results"
                ),
                f"steps[{position - 1}].observation.results",
            )
            for result_position, raw_result in enumerate(results):
                result = _require_dict(
                    raw_result,
                    f"steps[{position - 1}].observation.results[{result_position}]",
                )
                call_id = result.get("source_call_id")
                if call_id is None:
                    unassociated_results.append(result)
                    continue
                if not isinstance(call_id, str) or call_id not in call_ids:
                    raise ExportError(
                        "invalid_trace",
                        "ATIF observation does not match one tool call.",
                    )
                if call_id in observations:
                    raise ExportError(
                        "invalid_trace", "ATIF tool call has duplicate results."
                    )
                observations[call_id] = result.get("content")
        elif serialized_calls:
            raise ExportError(
                "missing_tool_result", "ATIF tool calls require observations."
            )
        tool_indexes: list[int] = []
        for serialized_call in serialized_calls:
            call_id = serialized_call["id"]
            if call_id not in observations:
                raise ExportError(
                    "missing_tool_result", f"ATIF tool call {call_id!r} has no result."
                )
            tool_index = len(nodes)
            nodes.append(
                _make_node(
                    context,
                    nodes,
                    index=tool_index,
                    parent_index=call_index,
                    node_type=NodeType.TOOL_CALL,
                    name=serialized_call["name"],
                    inputs=serialized_call["arguments"],
                    outputs=observations[call_id],
                    started_at=timestamp,
                    ended_at=timestamp,
                    external_id=call_id,
                    tool_name=serialized_call["name"],
                )
            )
            tool_indexes.append(tool_index)
            conversation.append(
                {
                    "role": "tool",
                    "tool_call_id": call_id,
                    "name": serialized_call["name"],
                    "content": observations[call_id],
                }
            )
        if unassociated_results:
            nodes[call_index] = nodes[call_index].model_copy(
                update={
                    "attributes": {
                        **(nodes[call_index].attributes or {}),
                        "observation_results": unassociated_results,
                    }
                }
            )
        pending_parents = tool_indexes or [call_index]

    tokens, cost = _atif_final_usage(
        trace.get("final_metrics"),
        _add_token_usage(usages),
        sum(costs, Decimal(0)) if costs else None,
    )
    return _build_view(
        context,
        nodes,
        outputs=final_output,
        started_at=nodes[0].started_at,
        ended_at=nodes[-1].ended_at,
        tokens=tokens,
        cost=cost,
        llm_call_count=declared_llm_calls,
    )
