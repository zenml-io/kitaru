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
"""Node and session builders for consolidated ATIF v2.0 trajectories."""

from dataclasses import dataclass, field
from decimal import Decimal
from typing import Any

from kitaru.api_models.v1.session import SessionStatus, TokenUsage
from kitaru.api_models.v1.session_node import NodeStatus, NodeType
from kitaru.task.importer import ImportedNode, ImportedSession

from ._common import (
    MAX_DEPTH,
    format_v2_external_id,
    get_argument_selector,
    get_node_key_prefix,
    get_node_key_segment,
    get_subagent_id,
    parse_harbor_result,
    parse_nonneg_int,
)
from ._v2_validation import (
    get_v1_compat_llm_count,
    validate_time_interval,
    validate_token_accounting,
)

_FAILED_TRAJECTORY_STATUSES = frozenset(
    {"failed", "cancelled", "max_steps", "context_limit"}
)
_FAILED_STOP_REASONS = frozenset({"errored", "timed_out", "cancelled", "refused"})


@dataclass
class V2TrajectoryBuffer:
    """Accumulated ATIF v2.0 trajectory record, steps, and extensions."""

    trajectory_id: str
    line: int
    session_id: str | None
    trajectory: dict[str, Any]
    order: int
    steps: list[tuple[int, dict[str, Any]]] = field(default_factory=list)
    seen_action_ids: set[str] = field(default_factory=set)
    extensions: list[dict[str, Any]] = field(default_factory=list)
    error: tuple[int, str] | None = None


def _get_error_message(info: dict[str, Any] | None, fallback: str) -> str:
    if info is not None:
        if isinstance(info.get("message"), str) and info["message"].strip():
            return info["message"]
        if isinstance(info.get("code"), str) and info["code"].strip():
            return info["code"]
    return fallback


def _get_first_text_selector(parts: list[dict[str, Any]], prefix: str) -> str | None:
    for index, part in enumerate(parts):
        if part.get("type") == "text" and isinstance(part.get("text"), str):
            return f"{prefix}/{index}/text"
    return None


def _get_reasoning_selectors(parts: list[dict[str, Any]], prefix: str) -> list[str]:
    selectors: list[str] = []
    for index, part in enumerate(parts):
        if part.get("type") == "reasoning":
            reasoning = part.get("reasoning")
            if isinstance(reasoning, dict) and isinstance(reasoning.get("text"), str):
                selectors.append(f"{prefix}/{index}/reasoning/text")
    return selectors


def _resolve_model_fields(
    step_model: dict[str, Any] | None, agent_model: dict[str, Any] | None
) -> tuple[str | None, str | None, dict[str, Any] | None]:
    """Resolve effective model name, provider, and parameters without misattribution."""
    if step_model is None and agent_model is None:
        return None, None, None
    step_name = step_model.get("name") if step_model else None
    agent_name = agent_model.get("name") if agent_model else None
    name = step_name or agent_name
    same_model = step_name is None or step_name == agent_name
    provider = step_model.get("provider") if step_model else None
    if provider is None and agent_model is not None and same_model:
        provider = agent_model.get("provider")
    params = step_model.get("parameters") if step_model else None
    if params is None and agent_model is not None and same_model:
        params = agent_model.get("parameters")
    return name, provider, params


def _resolve_trajectory_status(
    trajectory: dict[str, Any], harbor_error: str | None
) -> tuple[SessionStatus, str | None]:
    if harbor_error is not None:
        return SessionStatus.FAILED, harbor_error
    raw_status = trajectory.get("status")
    err_info = trajectory.get("error")
    if raw_status == "failed" or err_info is not None:
        return SessionStatus.FAILED, _get_error_message(
            err_info,
            f"ATIF trajectory reported status '{raw_status or 'failed'}'",
        )
    if raw_status in _FAILED_TRAJECTORY_STATUSES:
        return SessionStatus.FAILED, f"ATIF trajectory ended with status '{raw_status}'"
    if raw_status == "running":
        return SessionStatus.IN_PROGRESS, None
    return SessionStatus.COMPLETED, None


def _session_to_node_status(status: SessionStatus) -> NodeStatus:
    if status is SessionStatus.FAILED:
        return NodeStatus.FAILED
    if status is SessionStatus.IN_PROGRESS:
        return NodeStatus.IN_PROGRESS
    return NodeStatus.COMPLETED


def _resolve_step_status(step: dict[str, Any]) -> tuple[NodeStatus, str | None]:
    err_info = step.get("error")
    stop_reason = step.get("stop_reason")
    if err_info is not None:
        return NodeStatus.FAILED, _get_error_message(
            err_info, "ATIF step reported an error"
        )
    if stop_reason in _FAILED_STOP_REASONS:
        return NodeStatus.FAILED, f"ATIF step stopped with reason '{stop_reason}'"
    return NodeStatus.COMPLETED, None


def _resolve_action_status(
    action: dict[str, Any],
) -> tuple[NodeStatus, str | None, str]:
    err_info = action.get("error")
    if action.get("errored") is True or err_info is not None:
        return (
            NodeStatus.FAILED,
            _get_error_message(err_info, "ATIF action reported errored"),
            "action_error" if err_info is not None else "action_errored",
        )
    approval = action.get("approval")
    if isinstance(approval, dict) and approval.get("decision") in {
        "rejected",
        "timeout",
    }:
        decision = approval["decision"]
        reason = approval.get("reason")
        message = (
            reason
            if isinstance(reason, str) and reason.strip()
            else f"ATIF action approval {decision}"
        )
        return NodeStatus.FAILED, message, f"approval_{decision}"
    if (
        action.get("output") is not None
        or action.get("end_time") is not None
        or action.get("errored") is False
    ):
        return NodeStatus.COMPLETED, None, "action_completed"
    return NodeStatus.IN_PROGRESS, None, "missing_output"


def _step_is_llm_call(step: dict[str, Any], *, copied: bool) -> bool:
    """Match ATIF v2.0 normative total_llm_calls classification for steps."""
    if copied:
        return False
    v1_count = get_v1_compat_llm_count(step)
    if v1_count is not None:
        return step["source"] == "agent" and v1_count == 1
    if step.get("metrics") is not None:
        return True
    if step["source"] != "agent":
        return False
    content = step.get("content") or []
    if any(part.get("type") != "action" for part in content):
        return True
    return step.get("stop_reason") is not None


def _apply_final_cost_fallback(root: ImportedNode, buf: V2TrajectoryBuffer) -> None:
    """Use trajectory total_cost_usd when this trajectory's own nodes lack costs.

    In ATIF v2.0, Trajectory.final_metrics sums only that trajectory's serialized
    steps and tool-internal Action.metrics, excluding child subagent trajectories.
    """
    total_cost = (buf.trajectory.get("final_metrics") or {}).get("total_cost_usd")
    if total_cost is None:
        return
    if any(step.get("original_trajectory_id") is not None for _, step in buf.steps):
        return
    nodes = [root]
    while nodes:
        node = nodes.pop()
        if node.cost is not None:
            return
        for child in node.children:
            if child.node_type is not NodeType.SUBAGENT_CALL:
                nodes.append(child)
    root.cost = Decimal(str(total_cost))
    root.metadata.setdefault("normalization", {})["cost"] = (
        "final_metrics fallback on trajectory span, no per-step costs reported"
    )


def _build_action_node(
    action: dict[str, Any], step_key: str, *, copied: bool
) -> ImportedNode:
    action_id = action["action_id"]
    action_started, action_ended = validate_time_interval(
        action.get("start_time"), action.get("end_time"), "action"
    )
    act_status, act_error, status_source = _resolve_action_status(action)
    act_metrics = action.get("metrics")
    act_tokens = (
        validate_token_accounting(act_metrics, prefix="", label="action.metrics")
        if act_metrics is not None
        else {}
    )
    act_model_name = act_model_provider = act_model_params = None
    if action.get("model") is not None and not copied:
        act_model_name, act_model_provider, act_model_params = _resolve_model_fields(
            action.get("model"), None
        )
    arguments = action.get("arguments")
    act_output = action.get("output")
    is_tool = action.get("type") in {None, "tool"}
    action_key = f"{step_key}/action/{get_node_key_segment(action_id)}"
    act_cost = (
        Decimal(str(act_metrics["cost_usd"]))
        if act_metrics is not None
        and act_metrics.get("cost_usd") is not None
        and not copied
        else None
    )

    # ATIF v2.0 counts an Action carrying metrics as an internal LLM call.
    # Attach a dedicated child LLM_CALL node so Kitaru call counts stay aligned
    # without double-counting tokens or cost on the parent tool node.
    internal_llm_children: list[ImportedNode] = []
    has_internal_llm = act_metrics is not None and not copied
    if has_internal_llm:
        internal_llm_children.append(
            ImportedNode(
                external_id=f"{action_key}/llm",
                node_type=NodeType.LLM_CALL,
                name=f"{action['name']} model call",
                status=act_status,
                error=act_error,
                started_at=action_started,
                ended_at=action_ended,
                inputs=None,
                outputs=None,
                model=act_model_name,
                model_provider=act_model_provider,
                model_params=act_model_params,
                tokens=TokenUsage(**act_tokens) if act_tokens else None,
                cost=act_cost,
                attributes={},
                metadata={"atif": {"action_id": action_id, "metrics": act_metrics}},
            )
        )

    return ImportedNode(
        external_id=action_key,
        node_type=NodeType.TOOL_CALL if (is_tool and not copied) else NodeType.SPAN,
        name=action["name"],
        tool_name=action["name"] if is_tool else None,
        status=act_status,
        error=act_error,
        started_at=action_started,
        ended_at=action_ended,
        inputs=arguments,
        input_text_selector=get_argument_selector(arguments)
        if isinstance(arguments, dict)
        else None,
        outputs={"output": act_output} if act_output is not None else None,
        output_text_selector=_get_first_text_selector(act_output, "/output")
        if act_output is not None
        else None,
        model=None if has_internal_llm else act_model_name,
        model_provider=None if has_internal_llm else act_model_provider,
        model_params=None if has_internal_llm else act_model_params,
        tokens=None,
        cost=None,
        attributes={},
        metadata={
            "atif": {
                field_name: field_val
                for field_name, field_val in action.items()
                if field_name not in {"arguments", "output"}
            },
            "status_source": status_source,
            "is_copied_context": copied,
        },
        children=internal_llm_children,
    )


def _build_step_node(
    step: dict[str, Any],
    key: str,
    agent_model: dict[str, Any] | None,
    previous: dict[str, Any] | None,
    action_nodes_by_id: dict[str, tuple[ImportedNode, bool]],
) -> tuple[int, ImportedNode, bool]:
    step_id = parse_nonneg_int(step["step_id"], "step.step_id", allow_string=True)
    step_key = f"{key}/step/{step_id}"
    copied = step.get("original_trajectory_id") is not None
    is_model = _step_is_llm_call(step, copied=copied)
    v1_count = get_v1_compat_llm_count(step)

    step_started, step_ended = validate_time_interval(
        step.get("start_time"), step.get("end_time"), "step"
    )
    step_status, step_error = _resolve_step_status(step)
    content = step.get("content") or []
    actions = step.get("actions") or []
    raw_metrics = step.get("metrics")
    tokens_dict = (
        validate_token_accounting(raw_metrics, prefix="", label="step.metrics")
        if raw_metrics is not None
        else {}
    )
    model_name = model_provider = model_params = None
    if (is_model or step.get("model") is not None) and v1_count != 0 and not copied:
        model_name, model_provider, model_params = _resolve_model_fields(
            step.get("model"), agent_model
        )

    inputs: dict[str, Any] | None = (
        {
            "previous_step_id": parse_nonneg_int(
                previous["step_id"], "step.step_id", allow_string=True
            ),
            "content": previous.get("content") or [],
            **(
                {"actions": previous["actions"]}
                if previous.get("actions") is not None
                else {}
            ),
        }
        if previous is not None and step["source"] == "agent"
        else None
    )
    outputs: dict[str, Any] = {"content": content}
    if step.get("actions") is not None:
        # Action outputs live on their dedicated child action nodes; keep step
        # outputs to action invocations so large tool outputs are not stored 3x.
        outputs["actions"] = [
            {k: v for k, v in action.items() if k != "output"} for action in actions
        ]
    if step.get("citations") is not None:
        outputs["citations"] = step["citations"]
    if step.get("compaction") is not None:
        outputs["compaction"] = step["compaction"]

    step_metadata: dict[str, Any] = {
        "atif": {
            field_name: field_val
            for field_name, field_val in step.items()
            if field_name not in {"content", "actions"}
        }
    }
    if copied:
        step_metadata["normalization"] = {
            "execution": "copied context; not counted as new execution"
        }

    step_node = ImportedNode(
        external_id=step_key,
        node_type=NodeType.LLM_CALL if is_model else NodeType.SPAN,
        name=f"{step['source']} step {step_id}",
        status=step_status,
        error=step_error,
        started_at=step_started,
        ended_at=step_ended,
        inputs=inputs,
        input_text_selector=_get_first_text_selector(inputs["content"], "/content")
        if inputs
        else None,
        system_prompt_selector=(
            _get_first_text_selector(previous.get("content") or [], "/content")
            if inputs and previous and previous["source"] == "system"
            else None
        ),
        outputs=outputs,
        output_text_selector=_get_first_text_selector(content, "/content"),
        reasoning_selectors=_get_reasoning_selectors(content, "/content"),
        model=model_name,
        model_provider=model_provider,
        model_params=model_params,
        tokens=TokenUsage(**tokens_dict) if tokens_dict and not copied else None,
        cost=Decimal(str(raw_metrics["cost_usd"]))
        if raw_metrics is not None
        and raw_metrics.get("cost_usd") is not None
        and not copied
        else None,
        attributes={},
        metadata=step_metadata,
    )

    step_action_nodes: dict[str, ImportedNode] = {}
    action_order: list[tuple[dict[str, Any], ImportedNode]] = []
    for action in actions:
        act_node = _build_action_node(action, step_key, copied=copied)
        step_action_nodes[action["action_id"]] = act_node
        action_nodes_by_id[action["action_id"]] = (act_node, copied)
        action_order.append((action, act_node))

    for action, act_node in action_order:
        parent_act_id = action.get("parent_action_id")
        parent_node = (
            step_action_nodes.get(parent_act_id) if parent_act_id is not None else None
        )
        if parent_node is not None:
            parent_node.children.append(act_node)
        else:
            step_node.children.append(act_node)

    return step_id, step_node, copied


def _index_canonical_subagent_actions(
    buf: V2TrajectoryBuffer, action_nodes_by_id: dict[str, tuple[ImportedNode, bool]]
) -> dict[str, list[str]]:
    """Map canonical.subagent.trajectory_id -> non-copied action IDs on this parent."""
    matches: dict[str, list[str]] = {}
    for _, step in buf.steps:
        if step.get("original_trajectory_id") is not None:
            continue
        for action in step.get("actions") or []:
            canonical = action.get("canonical")
            if not isinstance(canonical, dict):
                continue
            subagent_payload = canonical.get("subagent")
            if not isinstance(subagent_payload, dict):
                continue
            target_id = subagent_payload.get("trajectory_id")
            if isinstance(target_id, str) and target_id.strip():
                action_id = action["action_id"]
                if action_id in action_nodes_by_id:
                    matches.setdefault(target_id, []).append(action_id)
    return matches


def build_v2_trajectory_node(
    buf: V2TrajectoryBuffer,
    key: str,
    children_by_parent: dict[str, list[V2TrajectoryBuffer]],
    *,
    depth: int = 0,
) -> ImportedNode:
    """Build the Kitaru ImportedNode tree for one ATIF v2.0 trajectory."""
    if depth > MAX_DEPTH:
        raise ValueError(f"subagent trajectory nesting exceeds {MAX_DEPTH} levels")
    trajectory = buf.trajectory
    agent = trajectory["agent"]
    started_at, ended_at = validate_time_interval(
        trajectory.get("start_time"), trajectory.get("end_time"), "trajectory"
    )
    session_status, traj_error = _resolve_trajectory_status(trajectory, None)
    root = ImportedNode(
        node_type=NodeType.SPAN,
        name=trajectory.get("title") or agent["name"],
        external_id=key,
        status=_session_to_node_status(session_status),
        error=traj_error,
        started_at=started_at,
        ended_at=ended_at,
        inputs=None,
        outputs=None,
        attributes={},
        metadata={
            "atif": {
                "trajectory_id": buf.trajectory_id,
                **(
                    {"session_id": buf.session_id} if buf.session_id is not None else {}
                ),
                "trajectory": trajectory,
                **({"extensions": buf.extensions} if buf.extensions else {}),
            }
        },
    )

    step_nodes_by_id: dict[int, tuple[ImportedNode, bool]] = {}
    action_nodes_by_id: dict[str, tuple[ImportedNode, bool]] = {}
    previous: dict[str, Any] | None = None
    for _, step in buf.steps:
        step_id, step_node, copied = _build_step_node(
            step, key, agent.get("model"), previous, action_nodes_by_id
        )
        step_nodes_by_id[step_id] = (step_node, copied)
        root.children.append(step_node)
        previous = step

    canonical_action_index = _index_canonical_subagent_actions(buf, action_nodes_by_id)
    attached_children = children_by_parent.get(buf.trajectory_id, [])
    attached_subagent_ids: set[str] = set()
    for child_index, child_buf in enumerate(attached_children):
        parent_action_id = child_buf.trajectory.get("parent_action_id")
        parent_step_raw = child_buf.trajectory.get("parent_step_id")
        parent_step_id = (
            parse_nonneg_int(
                parent_step_raw, "trajectory.parent_step_id", allow_string=True
            )
            if parent_step_raw is not None
            else None
        )
        anchor = root
        if parent_action_id is not None and parent_action_id in action_nodes_by_id:
            anchor_node, anchor_copied = action_nodes_by_id[parent_action_id]
            if not anchor_copied:
                anchor = anchor_node
        elif (
            parent_action_id is None
            and len(canonical_action_index.get(child_buf.trajectory_id, [])) == 1
        ):
            inferred_action_id = canonical_action_index[child_buf.trajectory_id][0]
            anchor_node, anchor_copied = action_nodes_by_id[inferred_action_id]
            if not anchor_copied:
                anchor = anchor_node
        elif parent_step_id is not None and parent_step_id in step_nodes_by_id:
            anchor_node, anchor_copied = step_nodes_by_id[parent_step_id]
            if not anchor_copied:
                anchor = anchor_node

        attached_subagent_ids.add(child_buf.trajectory_id)
        child_seg = get_node_key_segment(child_buf.trajectory_id)
        child_node = build_v2_trajectory_node(
            child_buf,
            f"{key}/trajectory/{child_seg}",
            children_by_parent,
            depth=depth + 1,
        )
        anchor.children.append(
            ImportedNode(
                external_id=(
                    f"{anchor.external_id}/subagent/{child_index}/{child_seg}"
                ),
                node_type=NodeType.SUBAGENT_CALL,
                name=child_buf.trajectory.get("title")
                or child_buf.trajectory["agent"]["name"],
                subagent_id=get_subagent_id(child_buf.trajectory_id),
                status=child_node.status,
                error=child_node.error,
                started_at=child_node.started_at,
                ended_at=child_node.ended_at,
                inputs=None,
                outputs=None,
                attributes={},
                metadata={
                    "atif": {
                        "trajectory_id": child_buf.trajectory_id,
                        "parent_reason": child_buf.trajectory.get("parent_reason"),
                        **(
                            {"parent_action_id": parent_action_id}
                            if parent_action_id is not None
                            else {}
                        ),
                        **(
                            {"parent_step_id": parent_step_id}
                            if parent_step_id is not None
                            else {}
                        ),
                    },
                    "resolution": "in_file",
                },
                children=[child_node],
            )
        )

    # Emit external/unresolved subagent calls only for IDs not already attached.
    for _, step in buf.steps:
        copied = step.get("original_trajectory_id") is not None
        for action in step.get("actions") or []:
            canonical = action.get("canonical")
            if not isinstance(canonical, dict):
                continue
            subagent_payload = canonical.get("subagent")
            if not isinstance(subagent_payload, dict):
                continue
            target_id = subagent_payload.get("trajectory_id")
            if isinstance(target_id, str) and target_id in attached_subagent_ids:
                continue
            anchor_node, _ = action_nodes_by_id[action["action_id"]]
            anchor_node.children.append(
                ImportedNode(
                    external_id=f"{anchor_node.external_id}/subagent/canonical",
                    node_type=NodeType.SPAN if copied else NodeType.SUBAGENT_CALL,
                    name=subagent_payload.get("agent_name")
                    if isinstance(subagent_payload.get("agent_name"), str)
                    and subagent_payload["agent_name"].strip()
                    else "Referenced subagent",
                    subagent_id=get_subagent_id(
                        target_id if isinstance(target_id, str) and target_id else None
                    ),
                    status=NodeStatus.COMPLETED,
                    inputs=None,
                    outputs=None,
                    attributes={},
                    metadata={
                        "atif": subagent_payload,
                        "resolution": "copied_context"
                        if copied
                        else "external_or_unresolved",
                    },
                )
            )

    _apply_final_cost_fallback(root, buf)
    return root


def build_v2_session(
    buf: V2TrajectoryBuffer,
    *,
    meta: dict[str, Any],
    sessions: dict[str, dict[str, Any]],
    session_extensions: dict[str, list[dict[str, Any]]],
    document_extensions: list[dict[str, Any]],
    children_by_parent: dict[str, list[V2TrajectoryBuffer]],
    source_id: str | None,
    harbor: dict[str, Any] | None,
    namespace: str | None,
) -> ImportedSession:
    """Build one Kitaru ImportedSession from a validated ATIF v2.0 trajectory buffer."""
    external_id = format_v2_external_id(
        buf.trajectory_id, source_id=source_id, namespace=namespace
    )
    root = build_v2_trajectory_node(
        buf, get_node_key_prefix(external_id), children_by_parent
    )

    trajectory = buf.trajectory
    messages: list[dict[str, Any]] = [
        {
            "step_id": parse_nonneg_int(
                step["step_id"], "step.step_id", allow_string=True
            ),
            "source": step["source"],
            "content": step.get("content") or [],
        }
        for _, step in buf.steps
        if step["source"] in {"user", "system"}
    ]
    input_selector = next(
        (
            selector
            for index, message in enumerate(messages)
            if message["source"] == "user"
            and (
                selector := _get_first_text_selector(
                    message["content"], f"/messages/{index}/content"
                )
            )
            is not None
        ),
        None,
    )
    last_agent = next(
        (step for _, step in reversed(buf.steps) if step["source"] == "agent"),
        None,
    )
    outputs = (
        {"content": last_agent.get("content") or []} if last_agent is not None else None
    )
    output_selector = (
        _get_first_text_selector(last_agent.get("content") or [], "/content")
        if last_agent is not None
        else None
    )

    # Apply trial-level Harbor exception and execution timing only to root
    # trajectories so discarded retries or forks retain their own status/times.
    is_root_trajectory = trajectory.get("parent_trajectory_id") is None
    harbor_started = harbor_ended = harbor_error = None
    if harbor is not None:
        parsed_start, parsed_end, parsed_error = parse_harbor_result(harbor)
        if is_root_trajectory:
            harbor_started, harbor_ended, harbor_error = (
                parsed_start,
                parsed_end,
                parsed_error,
            )

    traj_started, traj_ended = validate_time_interval(
        trajectory.get("start_time"), trajectory.get("end_time"), "trajectory"
    )
    started_at = harbor_started if harbor_started is not None else traj_started
    ended_at = harbor_ended if harbor_ended is not None else traj_ended
    if started_at is not None and ended_at is not None and ended_at < started_at:
        raise ValueError("session ended_at precedes started_at")

    session_status, session_error = _resolve_trajectory_status(trajectory, harbor_error)
    root.status = _session_to_node_status(session_status)
    root.error = session_error
    root.started_at = started_at
    root.ended_at = ended_at

    atif_meta: dict[str, Any] = {
        "schema_version": meta["schema_version"],
        "document_type": meta["document_type"],
        "trajectory_id": buf.trajectory_id,
        **({"session_id": buf.session_id} if buf.session_id is not None else {}),
        "trajectory": trajectory,
    }
    if meta.get("create_time") is not None:
        atif_meta["create_time"] = meta["create_time"]
    if meta.get("extensions") is not None:
        atif_meta["document_extensions_inline"] = meta["extensions"]
    if buf.session_id is not None and buf.session_id in sessions:
        atif_meta["session"] = sessions[buf.session_id]
    if buf.extensions:
        atif_meta["trajectory_extensions"] = buf.extensions
    if buf.session_id is not None and session_extensions.get(buf.session_id):
        atif_meta["session_extensions"] = session_extensions[buf.session_id]
    if document_extensions:
        atif_meta["document_extensions"] = document_extensions

    metadata: dict[str, Any] = {
        "atif": atif_meta,
        "normalization": {
            "status": (
                "ATIF v2.0 status mapped: failed/cancelled/max_steps/context_limit "
                "or root Harbor exception -> failed, running -> in_progress, "
                "completed/absent -> completed"
            ),
            "model_inputs": (
                "immediately preceding source step only; complete provider "
                "prompts are not reconstructed"
            ),
            "metrics": (
                "per-step and tool-internal reported usage; final cost fallback "
                "assigned to trajectory span only when this trajectory lacks own "
                "step/action costs and has no copied steps; all final_metrics "
                "retained as metadata"
            ),
            "timestamps": (
                "RFC 3339 aware timestamps from Harbor agent_execution on root "
                "trajectories when present, else trajectory/step/action timestamps"
            ),
            "media": (
                "references and blob digests preserved without opening files or URLs"
            ),
            "copied_context": (
                "steps with original_trajectory_id remain spans with raw usage in "
                "metadata; no new model, tool, or subagent execution is counted"
            ),
        },
    }
    if "normalization" in root.metadata:
        metadata["normalization"].update(root.metadata["normalization"])
    if source_id is not None:
        metadata["source_id"] = source_id
    if namespace is not None:
        metadata["namespace"] = namespace
    if harbor is not None:
        metadata["harbor_result"] = harbor

    return ImportedSession(
        external_id=external_id,
        name=trajectory.get("title") or trajectory["agent"]["name"],
        status=session_status,
        error=session_error,
        started_at=started_at,
        ended_at=ended_at,
        framework="harbor" if harbor is not None else None,
        inputs={"messages": messages},
        input_text_selector=input_selector,
        outputs=outputs,
        output_text_selector=output_selector,
        metadata=metadata,
        nodes=[root],
    )
