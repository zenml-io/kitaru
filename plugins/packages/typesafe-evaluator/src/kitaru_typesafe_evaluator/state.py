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
"""Build the state jev judges from a recorded session."""

import json
import re
from datetime import date
from typing import Any

from kitaru.api_models.v1.session_node import NodeType, SessionNodeResponse
from kitaru.json_pointer import resolve_json_pointer
from kitaru.task.evaluator import SessionView
from kitaru_typesafe_evaluator.params import (
    ChoiceQuestion,
    JudgeParams,
    NoulQuestion,
    ScoreQuestion,
    WhenCondition,
)

_REDACTED_MARKERS = {"[REDACTED]", "REDACTED"}

_OUTCOME_FIELDS = ("request", "tool_calls", "final_answer")
# Questions name these fields in backticks, so renaming one silently degrades
# every question a user has already written.
VIEW_FIELDS: dict[str, tuple[str, ...]] = {
    "outcome": _OUTCOME_FIELDS,
    "full": (*_OUTCOME_FIELDS, "system_prompt", "model_messages"),
}
_BACKTICKED = re.compile(r"`([^`]+)`")
_FIRST_SEGMENT = re.compile(r"[A-Za-z_]+")


def _resolve_text(document: Any, pointer: str | None) -> Any:
    """Return the value a JSON pointer selects, or None when it selects nothing."""
    if pointer is None:
        return None
    found, value = resolve_json_pointer(document, pointer)
    return value if found else None


def _sort_nodes(nodes: list[SessionNodeResponse]) -> list[SessionNodeResponse]:
    """Order nodes by start time, nodes without one kept last in recorded order."""
    # Pair each timed node with its original index so the sort key never needs
    # to narrow `started_at` back from `datetime | None`, and ties break by
    # recorded order instead of relying on Python's stable-sort side effect.
    timed = sorted(
        (
            (node.started_at, index, node)
            for index, node in enumerate(nodes)
            if node.started_at is not None
        ),
        key=lambda item: item[:2],
    )
    return [node for _, _, node in timed] + [
        node for node in nodes if node.started_at is None
    ]


def _find_request(session: SessionView, nodes: list[SessionNodeResponse]) -> Any:
    """Find what the user asked for."""
    selected = _resolve_text(
        session.session.inputs, session.session.input_text_selector
    )
    if selected is not None:
        return selected
    # Imported sessions wrap their inputs together with their outputs, so the
    # first node's own input text is the cleanest statement of the request.
    for node in nodes:
        selected = _resolve_text(node.inputs, node.input_text_selector)
        if selected is not None:
            return selected
    return session.session.inputs


def _find_system_prompt(nodes: list[SessionNodeResponse]) -> Any:
    for node in nodes:
        selected = _resolve_text(node.inputs, node.system_prompt_selector)
        if selected is not None:
            return selected
    return None


def _to_json_safe(value: Any) -> str:
    """Render a value json cannot encode, keeping dates in ISO form."""
    return value.isoformat() if isinstance(value, date) else str(value)


def build_view_fields(session: SessionView) -> dict[str, Any]:
    """Build the full JSON-safe dictionary of all session view fields."""
    nodes = _sort_nodes(session.nodes)
    llm_calls = [n for n in nodes if n.node_type is NodeType.LLM_CALL]
    fields: dict[str, Any] = {
        "request": _find_request(session, nodes),
        "tool_calls": [
            {
                "tool": n.tool_name or n.name,
                "arguments": n.inputs,
                "result": n.outputs,
                "error": n.error,
            }
            for n in nodes
            if n.node_type is NodeType.TOOL_CALL
        ],
        "final_answer": session.session.outputs,
        "system_prompt": _find_system_prompt(llm_calls),
        "model_messages": [
            {"model": n.model, "input": n.inputs, "output": n.outputs}
            for n in llm_calls
        ],
    }
    # Recorded payloads can hold datetimes and decimals the SDK cannot serialize.
    return json.loads(json.dumps(fields, default=_to_json_safe))


def select_state_fields(fields: dict[str, Any], params: JudgeParams) -> dict[str, Any]:
    """Filter full view fields down to the view and include list sent to jev."""
    keep = params.include or VIEW_FIELDS[params.state]
    return {name: fields[name] for name in VIEW_FIELDS[params.state] if name in keep}


def build_state(session: SessionView, params: JudgeParams) -> dict[str, Any]:
    """Build the JSON state for the chosen view, narrowed by include."""
    return select_state_fields(build_view_fields(session), params)


def _get_question_texts(
    question: NoulQuestion | ChoiceQuestion | ScoreQuestion,
) -> list[str]:
    texts = [question.instructions]
    if isinstance(question, ChoiceQuestion):
        texts += [*question.criteria, *(d for d in question.criteria.values() if d)]
    if isinstance(question, ScoreQuestion):
        texts += question.criteria
    return texts


def check_params_against_view(params: JudgeParams) -> None:
    """Reject include names and question field references the state will not contain."""
    view_fields = VIEW_FIELDS[params.state]
    unknown = [name for name in params.include or [] if name not in view_fields]
    if unknown:
        raise ValueError(
            f"include names {unknown} are not fields of the '{params.state}' "
            f"view {list(view_fields)}"
        )
    sent = set(params.include or view_fields)
    known = set(VIEW_FIELDS["full"])
    for question_id, question in params.questions.items():
        for text in _get_question_texts(question):
            for reference in _BACKTICKED.findall(text):
                match = _FIRST_SEGMENT.match(reference)
                field = match.group(0) if match else None
                if field in known and field not in sent:
                    hint = (
                        "use the 'full' view"
                        if field not in view_fields
                        else "add it to include"
                    )
                    raise ValueError(
                        f"Question '{question_id}' refers to `{field}`, which is "
                        f"not sent to jev; {hint}."
                    )
    for pointer in params.require_evidence:
        if not pointer:
            continue
        top_field = pointer[1:].split("/", 1)[0].replace("~1", "/").replace("~0", "~")
        if top_field in known and top_field not in sent:
            hint = (
                "use the 'full' view"
                if top_field not in view_fields
                else "add it to include"
            )
            raise ValueError(
                f"require_evidence pointer '{pointer}' targets `{top_field}`, "
                f"which is not sent to jev; {hint}."
            )


def _is_missing_evidence(value: Any) -> bool:
    """Return whether an observed JSON value is empty, null, or redacted."""
    if value is None:
        return True
    if isinstance(value, str):
        stripped = value.strip()
        return not stripped or stripped in _REDACTED_MARKERS
    if isinstance(value, (list, dict)):
        return len(value) == 0
    return False


def find_missing_evidence(state: dict[str, Any], pointers: list[str]) -> list[str]:
    """Return required JSON pointers that are missing, empty, or redacted in state."""
    missing: list[str] = []
    for pointer in pointers:
        found, value = resolve_json_pointer(state, pointer)
        if not found or _is_missing_evidence(value):
            missing.append(pointer)
    return missing


def _json_equals(observed: Any, expected: Any) -> bool:
    """Compare decoded JSON values without treating bool as int."""
    if isinstance(observed, bool) or isinstance(expected, bool):
        return type(observed) is type(expected) and observed == expected
    if isinstance(observed, dict) and isinstance(expected, dict):
        return observed.keys() == expected.keys() and all(
            _json_equals(observed[k], expected[k]) for k in expected
        )
    if isinstance(observed, list) and isinstance(expected, list):
        return len(observed) == len(expected) and all(
            _json_equals(a, b) for a, b in zip(observed, expected, strict=True)
        )
    return bool(observed == expected)


def matches_when_condition(
    state: dict[str, Any], condition: WhenCondition
) -> tuple[bool, str | None]:
    """Evaluate a deterministic precondition over the built state before calling jev."""
    if condition.any_tool_called:
        calls = state.get("tool_calls")
        observed_tools = {
            str(item.get("tool"))
            for item in (calls if isinstance(calls, list) else [])
            if isinstance(item, dict) and item.get("tool")
        }
        if not observed_tools.intersection(condition.any_tool_called):
            return (
                False,
                f"none of required trigger tools {condition.any_tool_called} ran",
            )

    for pointer in condition.pointer_exists:
        found, value = resolve_json_pointer(state, pointer)
        if not found or _is_missing_evidence(value):
            return False, f"trigger pointer {pointer} is missing or empty"

    for pointer, expected in condition.pointer_equals.items():
        found, value = resolve_json_pointer(state, pointer)
        if not found or not _json_equals(value, expected):
            return False, f"trigger pointer {pointer} != {expected!r}"

    return True, None
