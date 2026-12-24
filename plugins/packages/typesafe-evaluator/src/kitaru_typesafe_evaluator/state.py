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
from collections.abc import Iterable
from datetime import date
from typing import Any, Literal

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

_REDACTED_MARKERS = frozenset(
    {"[redacted]", "redacted", "<redacted>", "[scrubbed]", "***"}
)
_SCRUBBED_PREFIX = "[scrubbed due to "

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


def _pointer_top_field(pointer: str) -> str | None:
    """Return the decoded first RFC 6901 segment, or None for the root pointer."""
    if not pointer:
        return None
    return pointer[1:].split("/", 1)[0].replace("~1", "/").replace("~0", "~")


def _needed_view_fields(params: JudgeParams) -> set[str]:
    """Return the minimal set of view fields needed for when and jev."""
    needed = set(params.include or VIEW_FIELDS[params.state])
    if params.when is not None:
        if params.when.any_tool_called:
            needed.add("tool_calls")
        for pointer in (*params.when.pointer_exists, *params.when.pointer_equals):
            top = _pointer_top_field(pointer)
            if top is None:
                needed.update(VIEW_FIELDS["full"])
            else:
                needed.add(top)
    return needed


def _build_raw_fields(session: SessionView, needed: set[str]) -> dict[str, Any]:
    """Construct only the requested raw session view fields before JSON encoding."""
    nodes = _sort_nodes(session.nodes)
    llm_calls = (
        [n for n in nodes if n.node_type is NodeType.LLM_CALL]
        if needed.intersection({"system_prompt", "model_messages"})
        else []
    )
    fields: dict[str, Any] = {}
    if "request" in needed:
        fields["request"] = _find_request(session, nodes)
    if "tool_calls" in needed:
        fields["tool_calls"] = [
            {
                "tool": n.tool_name or n.name,
                "arguments": n.inputs,
                "result": n.outputs,
                "error": n.error,
            }
            for n in nodes
            if n.node_type is NodeType.TOOL_CALL
        ]
    if "final_answer" in needed:
        fields["final_answer"] = session.session.outputs
    if "system_prompt" in needed:
        fields["system_prompt"] = _find_system_prompt(llm_calls)
    if "model_messages" in needed:
        fields["model_messages"] = [
            {"model": n.model, "input": n.inputs, "output": n.outputs}
            for n in llm_calls
        ]
    # Recorded payloads can hold datetimes and decimals the SDK cannot serialize.
    return json.loads(json.dumps(fields, default=_to_json_safe))


def build_view_fields(
    session: SessionView, params: JudgeParams | None = None
) -> dict[str, Any]:
    """Build JSON-safe session view fields (all fields, or only those params need)."""
    needed = (
        _needed_view_fields(params) if params is not None else set(VIEW_FIELDS["full"])
    )
    return _build_raw_fields(session, needed)


def select_state_fields(fields: dict[str, Any], params: JudgeParams) -> dict[str, Any]:
    """Filter built view fields down to the view and include list sent to jev."""
    keep = params.include or VIEW_FIELDS[params.state]
    return {name: fields[name] for name in VIEW_FIELDS[params.state] if name in keep}


def build_state(session: SessionView, params: JudgeParams) -> dict[str, Any]:
    """Build the JSON state for the chosen view, narrowed by include."""
    return select_state_fields(build_view_fields(session, params), params)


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
        top_field = _pointer_top_field(pointer)
        if top_field is None:
            raise ValueError(
                "require_evidence pointers must target a field and cannot be empty."
            )
        if top_field not in known:
            raise ValueError(
                f"require_evidence pointer '{pointer}' targets unknown field "
                f"`{top_field}`; valid fields are {list(VIEW_FIELDS['full'])}."
            )
        if top_field not in sent:
            hint = (
                "use the 'full' view"
                if top_field not in view_fields
                else "add it to include"
            )
            raise ValueError(
                f"require_evidence pointer '{pointer}' targets `{top_field}`, "
                f"which is not sent to jev; {hint}."
            )
    if params.when is not None:
        for pointer in (*params.when.pointer_exists, *params.when.pointer_equals):
            top_field = _pointer_top_field(pointer)
            if top_field is not None and top_field not in known:
                raise ValueError(
                    f"when pointer '{pointer}' targets unknown field `{top_field}`; "
                    f"valid fields are {list(VIEW_FIELDS['full'])}."
                )


def _safe_resolve_pointer(document: Any, pointer: str) -> tuple[bool, Any]:
    """Resolve an RFC 6901 pointer safely even when array indices are oversized."""
    if pointer == "":
        return True, document
    if not pointer.startswith("/"):
        return False, None
    current: Any = document
    for raw_token in pointer[1:].split("/"):
        token = raw_token.replace("~1", "/").replace("~0", "~")
        if isinstance(current, dict) and token in current:
            current = current[token]
        elif isinstance(current, list):
            if (
                not token.isascii()
                or not token.isdigit()
                or (token != "0" and token.startswith("0"))
                or len(token) > len(str(len(current)))
            ):
                return False, None
            index = int(token)
            if index >= len(current):
                return False, None
            current = current[index]
        else:
            return False, None
    return True, current


def _is_redacted_string(value: Any) -> bool:
    """Return whether value is a recognized redaction or scrubbing marker."""
    if not isinstance(value, str):
        return False
    lowered = value.strip().lower()
    return lowered in _REDACTED_MARKERS or (
        lowered.startswith(_SCRUBBED_PREFIX) and lowered.endswith("]")
    )


def _is_missing_evidence(value: Any) -> bool:
    """Return whether an observed JSON value is empty, null, or redacted."""
    if value is None:
        return True
    if isinstance(value, str):
        stripped = value.strip()
        return not stripped or _is_redacted_string(stripped)
    if isinstance(value, list):
        return not value or all(_is_missing_evidence(item) for item in value)
    if isinstance(value, dict):
        return not value or all(_is_missing_evidence(v) for v in value.values())
    return False


def find_missing_evidence(state: dict[str, Any], pointers: list[str]) -> list[str]:
    """Return required JSON pointers that are missing, empty, or redacted in state."""
    missing: list[str] = []
    for pointer in pointers:
        found, value = _safe_resolve_pointer(state, pointer)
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


WhenOutcome = Literal["matched", "not_applicable", "missing_evidence"]


def matches_when_condition(
    state: dict[str, Any],
    condition: WhenCondition,
    *,
    required_evidence: Iterable[str] = (),
) -> tuple[WhenOutcome, str | None]:
    """Evaluate a deterministic precondition over the built state before calling jev."""
    required_set = set(required_evidence)

    if condition.any_tool_called:
        calls = state.get("tool_calls")
        observed_tools = {
            str(item.get("tool"))
            for item in (calls if isinstance(calls, list) else [])
            if isinstance(item, dict) and item.get("tool")
        }
        if not observed_tools.intersection(condition.any_tool_called):
            return (
                "not_applicable",
                f"none of required trigger tools {condition.any_tool_called} ran",
            )

    for pointer in condition.pointer_exists:
        found, value = _safe_resolve_pointer(state, pointer)
        if found and _is_redacted_string(value):
            return "missing_evidence", f"trigger pointer {pointer} is redacted"
        if not found or _is_missing_evidence(value):
            if pointer in required_set:
                return (
                    "missing_evidence",
                    f"trigger pointer {pointer} is missing or empty",
                )
            return "not_applicable", f"trigger pointer {pointer} is missing or empty"

    for pointer, expected in condition.pointer_equals.items():
        found, value = _safe_resolve_pointer(state, pointer)
        if found and _is_redacted_string(value):
            return "missing_evidence", f"trigger pointer {pointer} is redacted"
        if not found:
            if pointer in required_set:
                return "missing_evidence", f"trigger pointer {pointer} is missing"
            return "not_applicable", f"trigger pointer {pointer} != {expected!r}"
        if not _json_equals(value, expected):
            return "not_applicable", f"trigger pointer {pointer} != {expected!r}"

    return "matched", None
