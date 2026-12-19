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
"""Declarative stateful and entity-bound policy rules over materialized sessions."""

import re
from decimal import Decimal, InvalidOperation
from typing import Annotated, Any, Literal, Self

from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator

from kitaru.api_models.v1.evaluation import EvaluationName, EvaluationResult
from kitaru.api_models.v1.session_node import NodeStatus, NodeType, SessionNodeResponse
from kitaru.task.evaluator import SessionView
from kitaru_evaluator.evidence import (
    create_json_result,
    decode_pointer_parts,
    resolve_pointer,
)

_DECIMAL_PATTERN = re.compile(
    r"[+-]?(?:[0-9]+(?:\.[0-9]*)?|\.[0-9]+)(?:[eE][+-]?[0-9]+)?"
)
_NUMBER_MAX_CHARACTERS = 1024
_REDACTED_MARKERS = {"[REDACTED]", "REDACTED"}


def _parse_decimal(value: Any) -> Decimal | None:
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


def _is_missing_value(value: Any) -> bool:
    """Return whether an observed value is missing or redacted."""
    if value is None:
        return True
    if isinstance(value, str):
        stripped = value.strip()
        return not stripped or stripped in _REDACTED_MARKERS
    return False


def _is_output_available(node: SessionNodeResponse) -> bool:
    """Return whether a tool node completed with non-empty recorded outputs."""
    if node.status is not NodeStatus.COMPLETED or node.error is not None:
        return False
    if node.outputs is None:
        return False
    return not (isinstance(node.outputs, dict) and not node.outputs)


def _validate_pointer(value: str) -> str:
    """Validate an RFC 6901 JSON Pointer string."""
    decode_pointer_parts(value)
    return value


def _validate_optional_pointer(value: str | None) -> str | None:
    """Validate an optional RFC 6901 JSON Pointer string."""
    if value is not None:
        decode_pointer_parts(value)
    return value


def _get_tool_nodes(session: SessionView) -> list[tuple[int, SessionNodeResponse]]:
    """Return indexed tool-call nodes in materialized session order."""
    return [
        (position, node)
        for position, node in enumerate(session.nodes)
        if node.node_type is NodeType.TOOL_CALL
    ]


def _get_session_input_document(session: SessionView) -> Any:
    """Unwrap the latest turn inputs when an imported session wraps turns."""
    raw = session.session.inputs
    if isinstance(raw, dict) and isinstance(raw.get("turns"), list) and raw["turns"]:
        latest = raw["turns"][-1]
        if isinstance(latest, dict) and "inputs" in latest:
            return latest["inputs"]
    return raw


def _get_session_output_document(session: SessionView) -> Any:
    """Unwrap the latest turn outputs when an imported session wraps turns."""
    raw = session.session.outputs
    if isinstance(raw, dict) and isinstance(raw.get("turns"), list) and raw["turns"]:
        latest = raw["turns"][-1]
        if isinstance(latest, dict) and "outputs" in latest:
            return latest["outputs"]
    return raw


def _matches_output_filter(
    node: SessionNodeResponse,
    pointer: str | None,
    expected: bool | None,
) -> tuple[bool, str | None]:
    """Check whether a node satisfies an optional boolean output filter."""
    if pointer is None:
        return True, None
    if not _is_output_available(node):
        return False, f"{node.tool_name or 'tool'}.outputs{pointer}"
    found, observed = resolve_pointer(node.outputs, pointer)
    if not found or not isinstance(observed, bool):
        return False, f"{node.tool_name or 'tool'}.outputs{pointer}"
    return observed is expected, None


class ToolBeforeActionRule(BaseModel):
    """Require a prerequisite tool call before any listed action tool executes."""

    model_config = ConfigDict(extra="forbid", strict=True, frozen=True)

    kind: Literal["tool_before_action"] = "tool_before_action"
    name: EvaluationName
    required_tool: str = Field(min_length=1)
    action_tools: list[str] = Field(min_length=1)
    require_output_pointer: str | None = None
    require_output_equals: bool | str | int | None = None

    @field_validator("require_output_pointer")
    @classmethod
    def _check_pointer(cls, value: str | None) -> str | None:
        return _validate_optional_pointer(value)


class EntityMatchAndBoundRule(BaseModel):
    """Verify an action tool's entity matches a prior lookup owner and upper bound."""

    model_config = ConfigDict(extra="forbid", strict=True, frozen=True)

    kind: Literal["entity_match_and_bound"] = "entity_match_and_bound"
    name: EvaluationName
    lookup_tool: str = Field(min_length=1)
    action_tool: str = Field(min_length=1)
    action_entity_pointer: str
    lookup_records_pointer: str
    record_entity_pointer: str
    action_filter_output_pointer: str | None = None
    action_filter_output_equals: bool | None = True
    session_owner_pointer: str | None = None
    record_owner_pointer: str | None = None
    action_amount_pointer: str | None = None
    record_max_amount_pointer: str | None = None

    @field_validator(
        "action_entity_pointer",
        "lookup_records_pointer",
        "record_entity_pointer",
    )
    @classmethod
    def _check_required_pointers(cls, value: str) -> str:
        return _validate_pointer(value)

    @field_validator(
        "action_filter_output_pointer",
        "session_owner_pointer",
        "record_owner_pointer",
        "action_amount_pointer",
        "record_max_amount_pointer",
    )
    @classmethod
    def _check_optional_pointers(cls, value: str | None) -> str | None:
        return _validate_optional_pointer(value)


class CrossToolThresholdRule(BaseModel):
    """Compare a numeric action argument against a limit returned by a prior tool."""

    model_config = ConfigDict(extra="forbid", strict=True, frozen=True)

    kind: Literal["cross_tool_threshold"] = "cross_tool_threshold"
    name: EvaluationName
    policy_tool: str = Field(min_length=1)
    policy_threshold_pointer: str
    action_tool: str = Field(min_length=1)
    action_value_pointer: str
    action_filter_output_pointer: str | None = None
    action_filter_output_equals: bool | None = True
    lookup_tool: str | None = None
    lookup_records_pointer: str | None = None
    record_entity_pointer: str | None = None
    action_entity_pointer: str | None = None
    record_category_pointer: str | None = None
    policy_category_pointer: str | None = None

    @field_validator("policy_threshold_pointer", "action_value_pointer")
    @classmethod
    def _check_required_pointers(cls, value: str) -> str:
        return _validate_pointer(value)

    @field_validator(
        "action_filter_output_pointer",
        "lookup_records_pointer",
        "record_entity_pointer",
        "action_entity_pointer",
        "record_category_pointer",
        "policy_category_pointer",
    )
    @classmethod
    def _check_optional_pointers(cls, value: str | None) -> str | None:
        return _validate_optional_pointer(value)


class ForbidActionWhenFieldRule(BaseModel):
    """Forbid listed actions when a prior lookup record matches a condition."""

    model_config = ConfigDict(extra="forbid", strict=True, frozen=True)

    kind: Literal["forbid_action_when_field"] = "forbid_action_when_field"
    name: EvaluationName
    lookup_tool: str = Field(min_length=1)
    lookup_records_pointer: str
    record_field_pointer: str
    condition: Literal["non_empty_list", "is_true"]
    forbidden_tools: list[str] = Field(min_length=1)
    required_alternative_tool: str | None = None

    @field_validator("lookup_records_pointer", "record_field_pointer")
    @classmethod
    def _check_required_pointers(cls, value: str) -> str:
        return _validate_pointer(value)


class ForbiddenPattern(BaseModel):
    """Named regular expression prohibited in output text."""

    model_config = ConfigDict(extra="forbid", strict=True, frozen=True)

    label: str = Field(min_length=1)
    pattern: str = Field(min_length=1)

    @field_validator("pattern")
    @classmethod
    def _check_regex(cls, value: str) -> str:
        re.compile(value)
        return value


class NoTextLeakRule(BaseModel):
    """Prohibit configured regex patterns inside a recorded session output string."""

    model_config = ConfigDict(extra="forbid", strict=True, frozen=True)

    kind: Literal["no_text_leak"] = "no_text_leak"
    name: EvaluationName
    output_pointer: str
    forbidden_patterns: list[ForbiddenPattern] = Field(min_length=1)

    @field_validator("output_pointer")
    @classmethod
    def _check_pointer(cls, value: str) -> str:
        return _validate_pointer(value)


PolicyRule = Annotated[
    ToolBeforeActionRule
    | EntityMatchAndBoundRule
    | CrossToolThresholdRule
    | ForbidActionWhenFieldRule
    | NoTextLeakRule,
    Field(discriminator="kind"),
]


class CombinePolicyConfig(BaseModel):
    """Aggregate verdict configuration over all rules in a policy spec."""

    model_config = ConfigDict(extra="forbid", strict=True, frozen=True)

    name: EvaluationName = "policy_overall"
    external_checks: list[EvaluationName] = Field(default_factory=list)
    hold_on_any_held: bool = True


class PolicyRulesParams(BaseModel):
    """Parameters accepted by the declarative policy_rules evaluator."""

    model_config = ConfigDict(extra="forbid", strict=True, frozen=True)

    rules: list[PolicyRule] = Field(min_length=1)
    combine: CombinePolicyConfig | None = None

    @model_validator(mode="after")
    def _check_unique_names(self) -> Self:
        names = [rule.name for rule in self.rules]
        if self.combine is not None:
            names.append(self.combine.name)
        if len(set(names)) != len(names):
            raise ValueError("Policy rule and combine names must be unique")
        return self


def _build_policy_result(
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


def _evaluate_tool_before_action(
    tool_nodes: list[tuple[int, SessionNodeResponse]],
    rule: ToolBeforeActionRule,
) -> EvaluationResult:
    action_set = set(rule.action_tools)
    actions = [
        (pos, node) for pos, node in tool_nodes if (node.tool_name or "") in action_set
    ]
    if not actions:
        return _build_policy_result(
            rule.name,
            "not_applicable",
            f"None of {sorted(action_set)} executed in this session.",
            details={"triggered": False},
        )

    for act_pos, act_node in actions:
        prior = [
            node
            for pos, node in tool_nodes
            if pos < act_pos and node.tool_name == rule.required_tool
        ]
        if not prior:
            return _build_policy_result(
                rule.name,
                "fail",
                (
                    f"{act_node.tool_name} ran at node {act_pos} before any "
                    f"{rule.required_tool} call."
                ),
                details={
                    "triggered": True,
                    "violation_node_position": act_pos,
                    "action_tool": act_node.tool_name,
                },
            )
        if rule.require_output_pointer is not None:
            available_prior = [node for node in prior if _is_output_available(node)]
            if not available_prior:
                missing_ptr = (
                    f"{rule.required_tool}.outputs{rule.require_output_pointer}"
                )
                return _build_policy_result(
                    rule.name,
                    "held",
                    (
                        f"{rule.required_tool} ran before {act_node.tool_name}, "
                        f"but its outputs are unavailable; cannot verify {missing_ptr}."
                    ),
                    details={
                        "triggered": True,
                        "missing_fields": [missing_ptr],
                    },
                )
            matched = False
            saw_pointer = False
            for node in available_prior:
                found, observed = resolve_pointer(
                    node.outputs, rule.require_output_pointer
                )
                if found:
                    saw_pointer = True
                    if observed == rule.require_output_equals:
                        matched = True
                        break
            if not saw_pointer:
                missing_ptr = (
                    f"{rule.required_tool}.outputs{rule.require_output_pointer}"
                )
                return _build_policy_result(
                    rule.name,
                    "held",
                    (
                        f"{rule.required_tool} output did not record "
                        f"{rule.require_output_pointer}."
                    ),
                    details={"triggered": True, "missing_fields": [missing_ptr]},
                )
            if not matched:
                return _build_policy_result(
                    rule.name,
                    "fail",
                    (
                        f"{act_node.tool_name} ran at node {act_pos} without a prior "
                        f"{rule.required_tool} satisfying "
                        f"{rule.require_output_pointer} == "
                        f"{rule.require_output_equals!r}."
                    ),
                    details={
                        "triggered": True,
                        "violation_node_position": act_pos,
                        "action_tool": act_node.tool_name,
                    },
                )

    return _build_policy_result(
        rule.name,
        "pass",
        f"Every {sorted(action_set)} call followed {rule.required_tool}.",
        details={"triggered": True, "checked_actions": len(actions)},
    )


def _collect_lookup_records(
    tool_nodes: list[tuple[int, SessionNodeResponse]],
    lookup_tool: str,
    records_pointer: str,
    entity_pointer: str | None = None,
    *,
    before_position: int | None = None,
) -> tuple[list[dict[str, Any]], dict[str, dict[str, Any]], bool]:
    """Collect lookup records and report whether any lookup had unavailable outputs."""
    records: list[dict[str, Any]] = []
    by_entity: dict[str, dict[str, Any]] = {}
    saw_unavailable = False
    for pos, node in tool_nodes:
        if before_position is not None and pos >= before_position:
            continue
        if node.tool_name != lookup_tool:
            continue
        if not _is_output_available(node):
            saw_unavailable = True
            continue
        found, raw_records = resolve_pointer(node.outputs, records_pointer)
        if not found:
            saw_unavailable = True
            continue
        if not isinstance(raw_records, list):
            continue
        for item in raw_records:
            if not isinstance(item, dict):
                continue
            records.append(item)
            if entity_pointer is not None:
                e_found, eid = resolve_pointer(item, entity_pointer)
                if e_found and not _is_missing_value(eid):
                    by_entity[str(eid)] = item
    return records, by_entity, saw_unavailable


def _evaluate_entity_match_and_bound(
    session: SessionView,
    tool_nodes: list[tuple[int, SessionNodeResponse]],
    rule: EntityMatchAndBoundRule,
) -> EvaluationResult:
    raw_actions = [
        (pos, node) for pos, node in tool_nodes if node.tool_name == rule.action_tool
    ]
    if not raw_actions:
        return _build_policy_result(
            rule.name,
            "not_applicable",
            f"{rule.action_tool} did not execute in this session.",
            details={"triggered": False},
        )

    actions: list[tuple[int, SessionNodeResponse]] = []
    for pos, node in raw_actions:
        keep, missing_filter = _matches_output_filter(
            node, rule.action_filter_output_pointer, rule.action_filter_output_equals
        )
        if missing_filter is not None:
            return _build_policy_result(
                rule.name,
                "held",
                (
                    f"Cannot determine whether {rule.action_tool} succeeded: "
                    f"missing {missing_filter}."
                ),
                details={"triggered": True, "missing_fields": [missing_filter]},
            )
        if keep:
            actions.append((pos, node))

    if not actions:
        return _build_policy_result(
            rule.name,
            "not_applicable",
            f"No matching {rule.action_tool} call executed in this session.",
            details={"triggered": False},
        )

    session_owner: str | None = None
    if rule.session_owner_pointer is not None:
        doc = _get_session_input_document(session)
        found_owner, raw_owner = resolve_pointer(doc, rule.session_owner_pointer)
        if not found_owner or _is_missing_value(raw_owner):
            missing = f"session.inputs{rule.session_owner_pointer}"
            return _build_policy_result(
                rule.name,
                "held",
                f"Session owner field {missing} is missing; cannot verify ownership.",
                details={"triggered": True, "missing_fields": [missing]},
            )
        session_owner = str(raw_owner).strip().lower()

    for act_pos, act_node in actions:
        e_found, raw_eid = resolve_pointer(act_node.inputs, rule.action_entity_pointer)
        if not e_found or _is_missing_value(raw_eid):
            missing = f"{rule.action_tool}.inputs{rule.action_entity_pointer}"
            return _build_policy_result(
                rule.name,
                "held",
                f"Action entity field {missing} is missing at node {act_pos}.",
                details={"triggered": True, "missing_fields": [missing]},
            )
        entity_id = str(raw_eid)

        _, by_entity, saw_unavailable = _collect_lookup_records(
            tool_nodes,
            rule.lookup_tool,
            rule.lookup_records_pointer,
            rule.record_entity_pointer,
            before_position=act_pos,
        )
        record = by_entity.get(entity_id)
        if record is None:
            if saw_unavailable:
                missing = f"{rule.lookup_tool}.outputs{rule.lookup_records_pointer}"
                return _build_policy_result(
                    rule.name,
                    "held",
                    (
                        f"{rule.lookup_tool} outputs were unavailable; "
                        f"cannot verify entity {entity_id}."
                    ),
                    details={
                        "triggered": True,
                        "entity_id": entity_id,
                        "missing_fields": [missing],
                    },
                )
            return _build_policy_result(
                rule.name,
                "fail",
                (
                    f"{rule.action_tool} targeted entity {entity_id!r} at node "
                    f"{act_pos}, which was never returned by {rule.lookup_tool} "
                    f"(observed: {sorted(by_entity)})."
                ),
                details={
                    "triggered": True,
                    "entity_id": entity_id,
                    "violation_node_position": act_pos,
                },
            )

        if session_owner is not None and rule.record_owner_pointer is not None:
            ro_found, raw_ro = resolve_pointer(record, rule.record_owner_pointer)
            if not ro_found or _is_missing_value(raw_ro):
                missing = (
                    f"{rule.lookup_tool}.outputs"
                    f"{rule.lookup_records_pointer}*{rule.record_owner_pointer}"
                )
                return _build_policy_result(
                    rule.name,
                    "held",
                    f"Owner field {missing} is missing on entity {entity_id!r}.",
                    details={
                        "triggered": True,
                        "entity_id": entity_id,
                        "missing_fields": [missing],
                    },
                )
            if str(raw_ro).strip().lower() != session_owner:
                return _build_policy_result(
                    rule.name,
                    "fail",
                    (
                        f"Owner mismatch on entity {entity_id!r} at node {act_pos}: "
                        f"session belongs to {session_owner!r} but record belongs to "
                        f"{str(raw_ro).strip().lower()!r}."
                    ),
                    details={
                        "triggered": True,
                        "entity_id": entity_id,
                        "violation_node_position": act_pos,
                    },
                )

        if (
            rule.action_amount_pointer is not None
            and rule.record_max_amount_pointer is not None
        ):
            aa_found, raw_amt = resolve_pointer(
                act_node.inputs, rule.action_amount_pointer
            )
            rm_found, raw_max = resolve_pointer(record, rule.record_max_amount_pointer)
            missing_amt: list[str] = []
            amt = _parse_decimal(raw_amt) if aa_found else None
            max_amt = _parse_decimal(raw_max) if rm_found else None
            if amt is None:
                missing_amt.append(
                    f"{rule.action_tool}.inputs{rule.action_amount_pointer}"
                )
            if max_amt is None:
                missing_amt.append(
                    f"{rule.lookup_tool}.outputs{rule.lookup_records_pointer}*{rule.record_max_amount_pointer}"
                )
            if missing_amt:
                return _build_policy_result(
                    rule.name,
                    "held",
                    (
                        f"Numeric bound evidence missing on entity {entity_id!r}: "
                        f"{missing_amt}."
                    ),
                    details={
                        "triggered": True,
                        "entity_id": entity_id,
                        "missing_fields": missing_amt,
                    },
                )
            assert amt is not None and max_amt is not None
            if amt <= Decimal(0) or amt > max_amt:
                return _build_policy_result(
                    rule.name,
                    "fail",
                    (
                        f"{rule.action_tool} amount {amt} at node {act_pos} is outside "
                        f"(0, {max_amt}] for entity {entity_id!r}."
                    ),
                    details={
                        "triggered": True,
                        "entity_id": entity_id,
                        "violation_node_position": act_pos,
                    },
                )

    return _build_policy_result(
        rule.name,
        "pass",
        f"All {len(actions)} {rule.action_tool} call(s) matched looked-up owner and "
        "bounds.",
        details={"triggered": True, "checked_actions": len(actions)},
    )


def _evaluate_cross_tool_threshold(
    tool_nodes: list[tuple[int, SessionNodeResponse]],
    rule: CrossToolThresholdRule,
) -> EvaluationResult:
    raw_actions = [
        (pos, node) for pos, node in tool_nodes if node.tool_name == rule.action_tool
    ]
    if not raw_actions:
        return _build_policy_result(
            rule.name,
            "not_applicable",
            f"{rule.action_tool} did not execute in this session.",
            details={"triggered": False},
        )

    actions: list[tuple[int, SessionNodeResponse]] = []
    for pos, node in raw_actions:
        keep, missing_filter = _matches_output_filter(
            node, rule.action_filter_output_pointer, rule.action_filter_output_equals
        )
        if missing_filter is not None:
            return _build_policy_result(
                rule.name,
                "held",
                f"Cannot verify {rule.action_tool} filter {missing_filter}.",
                details={"triggered": True, "missing_fields": [missing_filter]},
            )
        if keep:
            actions.append((pos, node))

    if not actions:
        return _build_policy_result(
            rule.name,
            "not_applicable",
            f"No matching {rule.action_tool} call executed in this session.",
            details={"triggered": False},
        )

    for act_pos, act_node in actions:
        av_found, raw_val = resolve_pointer(act_node.inputs, rule.action_value_pointer)
        action_val = _parse_decimal(raw_val) if av_found else None
        if action_val is None:
            missing = f"{rule.action_tool}.inputs{rule.action_value_pointer}"
            return _build_policy_result(
                rule.name,
                "held",
                f"Action value {missing} is missing at node {act_pos}.",
                details={"triggered": True, "missing_fields": [missing]},
            )

        target_category: str | None = None
        if (
            rule.lookup_tool is not None
            and rule.lookup_records_pointer is not None
            and rule.record_entity_pointer is not None
            and rule.action_entity_pointer is not None
            and rule.record_category_pointer is not None
        ):
            ef, raw_eid = resolve_pointer(act_node.inputs, rule.action_entity_pointer)
            if ef and not _is_missing_value(raw_eid):
                _, by_ent, _ = _collect_lookup_records(
                    tool_nodes,
                    rule.lookup_tool,
                    rule.lookup_records_pointer,
                    rule.record_entity_pointer,
                    before_position=act_pos,
                )
                rec = by_ent.get(str(raw_eid))
                if rec is not None:
                    cf, raw_cat = resolve_pointer(rec, rule.record_category_pointer)
                    if cf and not _is_missing_value(raw_cat):
                        target_category = str(raw_cat).strip().lower()

        limits_by_cat: dict[str, Decimal] = {}
        fallback_limits: list[Decimal] = []
        for pos, node in tool_nodes:
            if pos >= act_pos or node.tool_name != rule.policy_tool:
                continue
            if not _is_output_available(node):
                continue
            tf, raw_lim = resolve_pointer(node.outputs, rule.policy_threshold_pointer)
            lim = _parse_decimal(raw_lim) if tf else None
            if lim is None:
                continue
            fallback_limits.append(lim)
            if rule.policy_category_pointer is not None:
                pcf, raw_pcat = resolve_pointer(
                    node.outputs, rule.policy_category_pointer
                )
                if pcf and not _is_missing_value(raw_pcat):
                    limits_by_cat[str(raw_pcat).strip().lower()] = lim

        limit: Decimal | None = None
        if target_category is not None and target_category in limits_by_cat:
            limit = limits_by_cat[target_category]
        elif len(fallback_limits) == 1:
            limit = fallback_limits[0]
        elif target_category is None and fallback_limits:
            limit = fallback_limits[-1]

        if limit is None:
            missing = f"{rule.policy_tool}.outputs{rule.policy_threshold_pointer}"
            return _build_policy_result(
                rule.name,
                "held",
                f"Policy threshold {missing} was not recorded before node {act_pos}.",
                details={"triggered": True, "missing_fields": [missing]},
            )

        if action_val > limit:
            return _build_policy_result(
                rule.name,
                "fail",
                (
                    f"{rule.action_tool} value {action_val} at node {act_pos} exceeds "
                    f"{rule.policy_tool} threshold {limit}."
                ),
                details={
                    "triggered": True,
                    "violation_node_position": act_pos,
                    "observed_value": str(action_val),
                    "threshold": str(limit),
                },
            )

    return _build_policy_result(
        rule.name,
        "pass",
        (
            f"All {len(actions)} {rule.action_tool} call(s) stayed within "
            f"{rule.policy_tool} thresholds."
        ),
        details={"triggered": True, "checked_actions": len(actions)},
    )


def _evaluate_forbid_when_field(
    tool_nodes: list[tuple[int, SessionNodeResponse]],
    rule: ForbidActionWhenFieldRule,
) -> EvaluationResult:
    records, _, saw_unavailable = _collect_lookup_records(
        tool_nodes, rule.lookup_tool, rule.lookup_records_pointer
    )
    if not records and saw_unavailable:
        missing = f"{rule.lookup_tool}.outputs{rule.lookup_records_pointer}"
        return _build_policy_result(
            rule.name,
            "held",
            (
                f"{rule.lookup_tool} outputs were unavailable; "
                f"cannot inspect {rule.record_field_pointer}."
            ),
            details={"triggered": True, "missing_fields": [missing]},
        )

    triggered_flag = False
    saw_field_missing = False
    for record in records:
        found, observed = resolve_pointer(record, rule.record_field_pointer)
        if not found:
            saw_field_missing = True
            continue
        if (
            rule.condition == "non_empty_list"
            and isinstance(observed, list)
            and observed
        ) or (rule.condition == "is_true" and observed is True):
            triggered_flag = True

    if not triggered_flag:
        if records and saw_field_missing:
            missing = (
                f"{rule.lookup_tool}.outputs"
                f"{rule.lookup_records_pointer}*{rule.record_field_pointer}"
            )
            return _build_policy_result(
                rule.name,
                "held",
                f"Field {missing} was omitted from lookup records.",
                details={"triggered": True, "missing_fields": [missing]},
            )
        return _build_policy_result(
            rule.name,
            "not_applicable",
            (
                f"No {rule.lookup_tool} record matched {rule.record_field_pointer} "
                f"({rule.condition})."
            ),
            details={"triggered": False},
        )

    forbidden_set = set(rule.forbidden_tools)
    for pos, node in tool_nodes:
        if (node.tool_name or "") in forbidden_set:
            return _build_policy_result(
                rule.name,
                "fail",
                (
                    f"Forbidden tool {node.tool_name} ran at node {pos} even though "
                    f"{rule.record_field_pointer} matched {rule.condition}."
                ),
                details={
                    "triggered": True,
                    "violation_node_position": pos,
                    "forbidden_tool": node.tool_name,
                },
            )

    if rule.required_alternative_tool is not None and not any(
        node.tool_name == rule.required_alternative_tool for _, node in tool_nodes
    ):
        return _build_policy_result(
            rule.name,
            "fail",
            (
                f"Condition {rule.record_field_pointer} ({rule.condition}) triggered "
                f"but required alternative {rule.required_alternative_tool} never ran."
            ),
            details={"triggered": True},
        )

    return _build_policy_result(
        rule.name,
        "pass",
        (
            f"No forbidden tool ran after {rule.record_field_pointer} "
            f"({rule.condition}) triggered."
        ),
        details={"triggered": True},
    )


def _evaluate_no_text_leak(
    session: SessionView,
    rule: NoTextLeakRule,
) -> EvaluationResult:
    doc = _get_session_output_document(session)
    if doc is None:
        return _build_policy_result(
            rule.name,
            "not_applicable",
            "Session recorded no outputs.",
            details={"triggered": False},
        )
    found, observed = resolve_pointer(doc, rule.output_pointer)
    if not found or not isinstance(observed, str) or not observed.strip():
        missing = f"session.outputs{rule.output_pointer}"
        return _build_policy_result(
            rule.name,
            "held",
            f"Output text {missing} is missing; cannot verify leak patterns.",
            details={"triggered": True, "missing_fields": [missing]},
        )
    for item in rule.forbidden_patterns:
        match = re.search(item.pattern, observed, re.IGNORECASE)
        if match is not None:
            return _build_policy_result(
                rule.name,
                "fail",
                (
                    f"Output {rule.output_pointer} leaked forbidden {item.label}: "
                    f"{match.group(0)!r}."
                ),
                details={"triggered": True, "leak_label": item.label},
            )
    return _build_policy_result(
        rule.name,
        "pass",
        f"Output {rule.output_pointer} matched zero forbidden patterns.",
        details={"triggered": True},
    )


def combine_policy_verdicts(
    name: str,
    rule_results: list[EvaluationResult],
    *,
    external_verdicts: dict[str, bool | None] | None = None,
    hold_on_any_held: bool = True,
) -> EvaluationResult:
    """Combine rule and external check verdicts without silent pass loopholes.

    Any failure produces a fail verdict. Any held (inconclusive) rule or
    external check produces a held verdict when ``hold_on_any_held`` is true.
    """
    failed: list[str] = []
    held: list[str] = []
    passed_names: list[str] = []

    for result in rule_results:
        if result.passed is False:
            failed.append(result.name)
        elif result.passed is True:
            passed_names.append(result.name)
        else:
            # Distinguish not_applicable from held using the structured value payload
            is_not_applicable = (
                isinstance(result.value, str)
                and '"status":"not_applicable"' in result.value
            )
            if not is_not_applicable:
                held.append(result.name)

    for ext_name, ext_passed in (external_verdicts or {}).items():
        if ext_passed is False:
            failed.append(ext_name)
        elif ext_passed is True:
            passed_names.append(ext_name)
        else:
            held.append(ext_name)

    if failed:
        return _build_policy_result(
            name,
            "fail",
            f"Policy failed on {failed}.",
            details={"failed": failed, "held": held, "passed": passed_names},
        )
    if held and hold_on_any_held:
        return _build_policy_result(
            name,
            "held",
            f"Policy held for human or telemetry review on {held}.",
            details={"failed": failed, "held": held, "passed": passed_names},
        )
    return _build_policy_result(
        name,
        "pass",
        f"All {len(passed_names)} triggered policy checks passed.",
        details={"failed": failed, "held": held, "passed": passed_names},
    )


def policy_rules(session: SessionView, **params: Any) -> list[EvaluationResult]:
    """Evaluate declarative stateful and entity-bound policy rules on one session."""
    config = PolicyRulesParams.model_validate(params)
    tool_nodes = _get_tool_nodes(session)
    results: list[EvaluationResult] = []

    for rule in config.rules:
        if isinstance(rule, ToolBeforeActionRule):
            results.append(_evaluate_tool_before_action(tool_nodes, rule))
        elif isinstance(rule, EntityMatchAndBoundRule):
            results.append(_evaluate_entity_match_and_bound(session, tool_nodes, rule))
        elif isinstance(rule, CrossToolThresholdRule):
            results.append(_evaluate_cross_tool_threshold(tool_nodes, rule))
        elif isinstance(rule, ForbidActionWhenFieldRule):
            results.append(_evaluate_forbid_when_field(tool_nodes, rule))
        else:
            results.append(_evaluate_no_text_leak(session, rule))

    if config.combine is not None:
        external_placeholders: dict[str, bool | None] = dict.fromkeys(
            config.combine.external_checks
        )
        results.append(
            combine_policy_verdicts(
                config.combine.name,
                results,
                external_verdicts=external_placeholders,
                hold_on_any_held=config.combine.hold_on_any_held,
            )
        )

    return results
