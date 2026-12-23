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
"""Shared evidence, timing, redaction, and lookup helpers for policy rules."""

import json
import re
from dataclasses import dataclass
from decimal import Decimal, InvalidOperation
from typing import Any, Literal

from kitaru.api_models.v1.evaluation import EvaluationResult
from kitaru.api_models.v1.session import SessionStatus
from kitaru.api_models.v1.session_node import NodeStatus, NodeType, SessionNodeResponse
from kitaru.task.evaluator import SessionView
from kitaru_evaluator.evidence import create_json_result, resolve_pointer

_DECIMAL_PATTERN = re.compile(
    r"[+-]?(?:[0-9]+(?:\.[0-9]*)?|\.[0-9]+)(?:[eE][+-]?[0-9]+)?"
)
_NUMBER_MAX_CHARACTERS = 1024
_REDACTED_MARKERS = frozenset(
    {"[redacted]", "redacted", "<redacted>", "[scrubbed]", "***"}
)
_SCRUBBED_PREFIX = "[scrubbed due to "
_TRUNCATED_MARKER = "[truncated]"
_TERMINAL_STATUSES = frozenset({SessionStatus.COMPLETED, SessionStatus.FAILED})


@dataclass(frozen=True)
class SessionToolContext:
    """Materialized tool nodes and session completeness flags."""

    tool_nodes: list[tuple[int, SessionNodeResponse]]
    unknown_tool_names: bool
    is_terminal: bool


@dataclass(frozen=True)
class LookupCollection:
    """Collected records and availability signals from lookup tool calls."""

    records: list[tuple[int, SessionNodeResponse, dict[str, Any]]]
    by_entity: dict[str, dict[str, Any]]
    conflicting_entities: set[str]
    saw_lookup: bool
    saw_unavailable: bool


def parse_decimal(value: Any) -> Decimal | None:
    """Parse a finite decimal without coercing booleans."""
    if isinstance(value, bool) or not isinstance(value, (int, float, str, Decimal)):
        return None
    text = str(value).strip()
    if not text or len(text) > _NUMBER_MAX_CHARACTERS:
        return None
    if not _DECIMAL_PATTERN.fullmatch(text):
        return None
    try:
        parsed = Decimal(text)
    except InvalidOperation:
        return None
    return parsed if parsed.is_finite() else None


def is_redacted_string(value: Any) -> bool:
    """Return whether value is a recognized redaction or scrubbing marker."""
    if not isinstance(value, str):
        return False
    lowered = value.strip().lower()
    return lowered in _REDACTED_MARKERS or (
        lowered.startswith(_SCRUBBED_PREFIX) and lowered.endswith("]")
    )


def is_truncated_string(value: Any) -> bool:
    """Return whether a recorded string carries a truncation marker."""
    return isinstance(value, str) and _TRUNCATED_MARKER in value.lower()


def is_missing_value(value: Any) -> bool:
    """Return whether an observed value is missing, blank, or redacted."""
    if value is None:
        return True
    if isinstance(value, str):
        stripped = value.strip()
        return not stripped or is_redacted_string(stripped)
    return False


def json_equals(observed: Any, expected: Any) -> bool:
    """Compare decoded JSON values without treating bool as int."""
    if isinstance(observed, bool) or isinstance(expected, bool):
        return type(observed) is type(expected) and observed == expected
    if isinstance(observed, dict) and isinstance(expected, dict):
        return observed.keys() == expected.keys() and all(
            json_equals(observed[k], expected[k]) for k in expected
        )
    if isinstance(observed, list) and isinstance(expected, list):
        return len(observed) == len(expected) and all(
            json_equals(a, b) for a, b in zip(observed, expected, strict=True)
        )
    return bool(observed == expected)


def is_completed_ok(node: SessionNodeResponse) -> bool:
    """Return whether a tool node completed without an error."""
    return node.status is NodeStatus.COMPLETED and node.error is None


def is_output_available(node: SessionNodeResponse) -> bool:
    """Return whether a tool node completed with non-empty recorded outputs."""
    if not is_completed_ok(node) or node.outputs is None:
        return False
    return not (isinstance(node.outputs, dict) and not node.outputs)


def finished_after_action_started(
    prior_node: SessionNodeResponse,
    action_node: SessionNodeResponse,
) -> bool:
    """Return whether timing proves prior_node finished after action_node began."""
    if prior_node.ended_at is not None and action_node.started_at is not None:
        return prior_node.ended_at > action_node.started_at
    if prior_node.started_at is not None and action_node.started_at is not None:
        return prior_node.started_at > action_node.started_at
    return False


def completed_before_action(
    prior_node: SessionNodeResponse,
    action_node: SessionNodeResponse,
) -> bool:
    """Return whether prior_node completed cleanly before action_node began."""
    return is_completed_ok(prior_node) and not finished_after_action_started(
        prior_node, action_node
    )


def build_tool_context(session: SessionView) -> SessionToolContext:
    """Build indexed tool-call nodes and session completeness flags."""
    tool_nodes = [
        (position, node)
        for position, node in enumerate(session.nodes)
        if node.node_type is NodeType.TOOL_CALL
    ]
    return SessionToolContext(
        tool_nodes=tool_nodes,
        unknown_tool_names=any(not node.tool_name for _, node in tool_nodes),
        is_terminal=session.session.status in _TERMINAL_STATUSES,
    )


def get_session_input_document(session: SessionView) -> Any:
    """Unwrap the latest turn inputs when an imported session wraps turns."""
    raw = session.session.inputs
    if isinstance(raw, dict) and isinstance(raw.get("turns"), list) and raw["turns"]:
        latest = raw["turns"][-1]
        if isinstance(latest, dict) and "inputs" in latest:
            return latest["inputs"]
    return raw


def iter_session_output_documents(session: SessionView) -> list[Any]:
    """Return all recorded turn output documents (or the single output document)."""
    raw = session.session.outputs
    if isinstance(raw, dict) and isinstance(raw.get("turns"), list) and raw["turns"]:
        turn_outputs = [
            turn["outputs"]
            for turn in raw["turns"]
            if isinstance(turn, dict) and "outputs" in turn
        ]
        if turn_outputs:
            return turn_outputs
    return [raw]


def matches_output_filter(
    node: SessionNodeResponse,
    pointer: str | None,
    expected: bool,
) -> tuple[bool, str | None]:
    """Check whether a node satisfies an optional boolean output filter."""
    if pointer is None:
        return True, None
    if not is_output_available(node):
        return False, f"{node.tool_name or 'tool'}.outputs{pointer}"
    found, observed = resolve_pointer(node.outputs, pointer)
    if not found or not isinstance(observed, bool):
        return False, f"{node.tool_name or 'tool'}.outputs{pointer}"
    return observed is expected, None


def build_policy_result(
    name: str,
    status: Literal["pass", "fail", "held", "not_applicable"],
    explanation: str,
    *,
    details: dict[str, Any] | None = None,
) -> EvaluationResult:
    """Build a structured 4-state EvaluationResult."""
    passed: bool | None
    if status == "pass":
        passed = True
    elif status == "fail":
        passed = False
    else:
        passed = None
    payload: dict[str, Any] = {"status": status}
    if details:
        payload.update(details)
    return create_json_result(name, payload, explanation, passed=passed)


def hold_if_incomplete_session(
    rule_name: str,
    ctx: SessionToolContext,
    *,
    check_unknown_tools: bool = True,
) -> EvaluationResult | None:
    """Return a held result when incomplete session metadata blocks a clean verdict."""
    missing: list[str] = []
    if not ctx.is_terminal:
        missing.append("session.status")
    if check_unknown_tools and ctx.unknown_tool_names:
        missing.append("session.tool_names")
    if not missing:
        return None
    return build_policy_result(
        rule_name,
        "held",
        f"Session metadata is incomplete ({missing}); cannot finalize verdict.",
        details={"triggered": True, "missing_fields": missing},
    )


def select_filtered_actions(
    tool_nodes: list[tuple[int, SessionNodeResponse]],
    action_tool: str,
    filter_pointer: str | None,
    filter_equals: bool,
    rule_name: str,
) -> tuple[
    list[tuple[int, SessionNodeResponse]],
    list[tuple[int, SessionNodeResponse]],
    EvaluationResult | None,
]:
    """Filter action tool calls without early-returning past later violations."""
    raw_actions = [
        (pos, node) for pos, node in tool_nodes if node.tool_name == action_tool
    ]
    kept: list[tuple[int, SessionNodeResponse]] = []
    first_held: EvaluationResult | None = None
    for pos, node in raw_actions:
        keep, missing_filter = matches_output_filter(
            node, filter_pointer, filter_equals
        )
        if missing_filter is not None:
            if first_held is None:
                first_held = build_policy_result(
                    rule_name,
                    "held",
                    f"Cannot verify {action_tool} filter {missing_filter}.",
                    details={"triggered": True, "missing_fields": [missing_filter]},
                )
            continue
        if keep:
            kept.append((pos, node))
    return raw_actions, kept, first_held


def collect_lookup_records(
    tool_nodes: list[tuple[int, SessionNodeResponse]],
    lookup_tool: str,
    records_pointer: str,
    entity_pointer: str | None = None,
    *,
    before_position: int | None = None,
    before_action: SessionNodeResponse | None = None,
) -> LookupCollection:
    """Collect prior lookup records and track unavailable or conflicting evidence."""
    records: list[tuple[int, SessionNodeResponse, dict[str, Any]]] = []
    by_entity: dict[str, dict[str, Any]] = {}
    conflicting_entities: set[str] = set()
    saw_lookup = False
    saw_unavailable = False

    for pos, node in tool_nodes:
        if before_position is not None and pos >= before_position:
            continue
        if node.tool_name != lookup_tool:
            continue
        if before_action is not None and finished_after_action_started(
            node, before_action
        ):
            continue
        saw_lookup = True
        if not is_output_available(node):
            saw_unavailable = True
            continue
        found, raw_records = resolve_pointer(node.outputs, records_pointer)
        if not found or not isinstance(raw_records, list):
            saw_unavailable = True
            continue
        seen_in_node: dict[str, dict[str, Any]] = {}
        for item in raw_records:
            if not isinstance(item, dict):
                saw_unavailable = True
                continue
            records.append((pos, node, item))
            if entity_pointer is not None:
                e_found, eid = resolve_pointer(item, entity_pointer)
                if (
                    not e_found
                    or is_missing_value(eid)
                    or isinstance(eid, (bool, dict, list))
                ):
                    saw_unavailable = True
                    continue
                key = str(eid)
                if key in seen_in_node and seen_in_node[key] != item:
                    conflicting_entities.add(key)
                seen_in_node[key] = item
                by_entity[key] = item

    return LookupCollection(
        records=records,
        by_entity=by_entity,
        conflicting_entities=conflicting_entities,
        saw_lookup=saw_lookup,
        saw_unavailable=saw_unavailable,
    )


def extract_result_status(result: EvaluationResult) -> str | None:
    """Decode the top-level status string from an EvaluationResult value."""
    if not isinstance(result.value, str):
        return None
    if result.value == "not_applicable":
        return "not_applicable"
    try:
        parsed = json.loads(result.value)
    except json.JSONDecodeError:
        return None
    if isinstance(parsed, dict) and isinstance(parsed.get("status"), str):
        return parsed["status"]
    return None
