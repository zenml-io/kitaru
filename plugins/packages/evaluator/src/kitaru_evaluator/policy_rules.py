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
from collections.abc import Mapping
from decimal import Decimal
from typing import Any, Literal

from kitaru.api_models.v1.evaluation import EvaluationResult
from kitaru.api_models.v1.session_node import SessionNodeResponse
from kitaru.task.evaluator import SessionView
from kitaru_evaluator.evidence import resolve_pointer
from kitaru_evaluator.policy_rule_helpers import (
    SessionToolContext,
    build_policy_result,
    build_tool_context,
    collect_lookup_records,
    completed_before_action,
    extract_result_status,
    finished_after_action_started,
    get_session_input_document,
    hold_if_incomplete_session,
    is_completed_ok,
    is_missing_value,
    is_output_available,
    is_redacted_string,
    is_truncated_string,
    iter_session_output_documents,
    json_equals,
    parse_decimal,
    select_filtered_actions,
)
from kitaru_evaluator.policy_rule_models import (
    CombinePolicyConfig,
    CrossToolThresholdRule,
    EntityMatchAndBoundRule,
    ForbidActionWhenFieldRule,
    ForbiddenPattern,
    NoTextLeakRule,
    PolicyRule,
    PolicyRulesParams,
    ToolBeforeActionRule,
)

__all__ = [
    "CombinePolicyConfig",
    "CrossToolThresholdRule",
    "EntityMatchAndBoundRule",
    "ForbidActionWhenFieldRule",
    "ForbiddenPattern",
    "NoTextLeakRule",
    "PolicyRule",
    "PolicyRulesParams",
    "ToolBeforeActionRule",
    "combine_policy_verdicts",
    "policy_rules",
]


def _evaluate_tool_before_action(
    ctx: SessionToolContext,
    rule: ToolBeforeActionRule,
) -> EvaluationResult:
    action_set = set(rule.action_tools)
    actions = [
        (pos, node)
        for pos, node in ctx.tool_nodes
        if (node.tool_name or "") in action_set
    ]
    if not actions:
        incomplete = hold_if_incomplete_session(rule.name, ctx)
        if incomplete is not None:
            return incomplete
        return build_policy_result(
            rule.name,
            "not_applicable",
            f"None of {sorted(action_set)} executed in this session.",
            details={"triggered": False},
        )

    first_held: EvaluationResult | None = None
    for act_pos, act_node in actions:
        prior = [
            node
            for pos, node in ctx.tool_nodes
            if pos < act_pos and node.tool_name == rule.required_tool
        ]
        if not prior:
            return build_policy_result(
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
        prior_completed = [
            node for node in prior if completed_before_action(node, act_node)
        ]
        if not prior_completed:
            return build_policy_result(
                rule.name,
                "fail",
                (
                    f"{act_node.tool_name} ran at node {act_pos} before any "
                    f"{rule.required_tool} call completed cleanly."
                ),
                details={
                    "triggered": True,
                    "violation_node_position": act_pos,
                    "action_tool": act_node.tool_name,
                },
            )
        if rule.require_output_pointer is not None:
            matched = False
            saw_unreadable = False
            for node in prior_completed:
                if not is_output_available(node):
                    saw_unreadable = True
                    continue
                found, observed = resolve_pointer(
                    node.outputs, rule.require_output_pointer
                )
                if not found or is_redacted_string(observed):
                    saw_unreadable = True
                    continue
                if json_equals(observed, rule.require_output_equals):
                    matched = True
                    break
            if not matched:
                if saw_unreadable:
                    if first_held is None:
                        missing_ptr = (
                            f"{rule.required_tool}.outputs{rule.require_output_pointer}"
                        )
                        first_held = build_policy_result(
                            rule.name,
                            "held",
                            (
                                f"{rule.required_tool} outputs before "
                                f"{act_node.tool_name} were unavailable or redacted "
                                f"at {missing_ptr}."
                            ),
                            details={
                                "triggered": True,
                                "missing_fields": [missing_ptr],
                            },
                        )
                    continue
                return build_policy_result(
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

    if first_held is not None:
        return first_held
    incomplete = hold_if_incomplete_session(rule.name, ctx)
    if incomplete is not None:
        return incomplete
    return build_policy_result(
        rule.name,
        "pass",
        f"Every {sorted(action_set)} call followed {rule.required_tool}.",
        details={"triggered": True, "checked_actions": len(actions)},
    )


def _evaluate_entity_match_and_bound(
    session: SessionView,
    ctx: SessionToolContext,
    rule: EntityMatchAndBoundRule,
) -> EvaluationResult:
    raw_actions, actions, first_held = select_filtered_actions(
        ctx.tool_nodes,
        rule.action_tool,
        rule.action_filter_output_pointer,
        rule.action_filter_output_equals,
        rule.name,
    )
    if not raw_actions:
        incomplete = hold_if_incomplete_session(rule.name, ctx)
        if incomplete is not None:
            return incomplete
        return build_policy_result(
            rule.name,
            "not_applicable",
            f"{rule.action_tool} did not execute in this session.",
            details={"triggered": False},
        )
    if not actions:
        if first_held is not None:
            return first_held
        incomplete = hold_if_incomplete_session(rule.name, ctx)
        if incomplete is not None:
            return incomplete
        return build_policy_result(
            rule.name,
            "not_applicable",
            f"No matching {rule.action_tool} call executed in this session.",
            details={"triggered": False},
        )

    session_owner: str | None = None
    if rule.session_owner_pointer is not None:
        doc = get_session_input_document(session)
        found_owner, raw_owner = resolve_pointer(doc, rule.session_owner_pointer)
        if not found_owner or is_missing_value(raw_owner):
            missing = f"session.inputs{rule.session_owner_pointer}"
            if first_held is None:
                first_held = build_policy_result(
                    rule.name,
                    "held",
                    f"Session owner {missing} is missing; cannot verify ownership.",
                    details={"triggered": True, "missing_fields": [missing]},
                )
        else:
            session_owner = str(raw_owner).strip().lower()

    for act_pos, act_node in actions:
        e_found, raw_eid = resolve_pointer(act_node.inputs, rule.action_entity_pointer)
        if (
            not e_found
            or is_missing_value(raw_eid)
            or isinstance(raw_eid, (bool, dict, list))
        ):
            missing = f"{rule.action_tool}.inputs{rule.action_entity_pointer}"
            if first_held is None:
                first_held = build_policy_result(
                    rule.name,
                    "held",
                    f"Action entity field {missing} is missing at node {act_pos}.",
                    details={"triggered": True, "missing_fields": [missing]},
                )
            continue
        entity_id = str(raw_eid)

        collected = collect_lookup_records(
            ctx.tool_nodes,
            rule.lookup_tool,
            rule.lookup_records_pointer,
            rule.record_entity_pointer,
            before_position=act_pos,
            before_action=act_node,
        )
        if entity_id in collected.conflicting_entities:
            if first_held is None:
                missing = f"{rule.lookup_tool}.outputs{rule.lookup_records_pointer}"
                first_held = build_policy_result(
                    rule.name,
                    "held",
                    (
                        f"Conflicting {rule.lookup_tool} records found for entity "
                        f"{entity_id!r}."
                    ),
                    details={
                        "triggered": True,
                        "entity_id": entity_id,
                        "missing_fields": [missing],
                    },
                )
            continue

        record = collected.by_entity.get(entity_id)
        if record is None:
            if collected.saw_unavailable:
                if first_held is None:
                    missing = f"{rule.lookup_tool}.outputs{rule.lookup_records_pointer}"
                    first_held = build_policy_result(
                        rule.name,
                        "held",
                        (
                            f"{rule.lookup_tool} outputs were unavailable; "
                            f"cannot verify entity {entity_id!r}."
                        ),
                        details={
                            "triggered": True,
                            "entity_id": entity_id,
                            "missing_fields": [missing],
                        },
                    )
                continue
            return build_policy_result(
                rule.name,
                "fail",
                (
                    f"{rule.action_tool} targeted entity {entity_id!r} at node "
                    f"{act_pos}, which was never returned by a completed prior "
                    f"{rule.lookup_tool} call."
                ),
                details={
                    "triggered": True,
                    "entity_id": entity_id,
                    "violation_node_position": act_pos,
                },
            )

        if rule.record_owner_pointer is not None and session_owner is not None:
            ro_found, raw_ro = resolve_pointer(record, rule.record_owner_pointer)
            if not ro_found or is_missing_value(raw_ro):
                if first_held is None:
                    missing = (
                        f"{rule.lookup_tool}.outputs"
                        f"{rule.lookup_records_pointer}*{rule.record_owner_pointer}"
                    )
                    first_held = build_policy_result(
                        rule.name,
                        "held",
                        f"Owner field {missing} is missing on entity {entity_id!r}.",
                        details={
                            "triggered": True,
                            "entity_id": entity_id,
                            "missing_fields": [missing],
                        },
                    )
            elif str(raw_ro).strip().lower() != session_owner:
                return build_policy_result(
                    rule.name,
                    "fail",
                    f"Owner mismatch on entity {entity_id!r} at node {act_pos}.",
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
            amt = parse_decimal(raw_amt) if aa_found else None
            max_amt = parse_decimal(raw_max) if rm_found else None
            if amt is None:
                missing_amt.append(
                    f"{rule.action_tool}.inputs{rule.action_amount_pointer}"
                )
            if max_amt is None:
                missing_amt.append(
                    f"{rule.lookup_tool}.outputs{rule.lookup_records_pointer}"
                    f"*{rule.record_max_amount_pointer}"
                )
            if missing_amt:
                if first_held is None:
                    first_held = build_policy_result(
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
                continue
            assert amt is not None and max_amt is not None
            if amt <= Decimal(0) or amt > max_amt:
                return build_policy_result(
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

    if first_held is not None:
        return first_held
    incomplete = hold_if_incomplete_session(rule.name, ctx)
    if incomplete is not None:
        return incomplete
    return build_policy_result(
        rule.name,
        "pass",
        f"All {len(actions)} {rule.action_tool} call(s) satisfied entity checks.",
        details={"triggered": True, "checked_actions": len(actions)},
    )


def _evaluate_cross_tool_threshold(
    ctx: SessionToolContext,
    rule: CrossToolThresholdRule,
) -> EvaluationResult:
    raw_actions, actions, first_held = select_filtered_actions(
        ctx.tool_nodes,
        rule.action_tool,
        rule.action_filter_output_pointer,
        rule.action_filter_output_equals,
        rule.name,
    )
    if not raw_actions:
        incomplete = hold_if_incomplete_session(rule.name, ctx)
        if incomplete is not None:
            return incomplete
        return build_policy_result(
            rule.name,
            "not_applicable",
            f"{rule.action_tool} did not execute in this session.",
            details={"triggered": False},
        )
    if not actions:
        if first_held is not None:
            return first_held
        incomplete = hold_if_incomplete_session(rule.name, ctx)
        if incomplete is not None:
            return incomplete
        return build_policy_result(
            rule.name,
            "not_applicable",
            f"No matching {rule.action_tool} call executed in this session.",
            details={"triggered": False},
        )

    for act_pos, act_node in actions:
        av_found, raw_val = resolve_pointer(act_node.inputs, rule.action_value_pointer)
        action_val = parse_decimal(raw_val) if av_found else None
        if action_val is None:
            if first_held is None:
                missing = f"{rule.action_tool}.inputs{rule.action_value_pointer}"
                first_held = build_policy_result(
                    rule.name,
                    "held",
                    f"Action value {missing} is missing at node {act_pos}.",
                    details={"triggered": True, "missing_fields": [missing]},
                )
            continue

        target_category: str | None = None
        if rule.is_categorized:
            assert (
                rule.lookup_tool is not None
                and rule.lookup_records_pointer is not None
                and rule.record_entity_pointer is not None
                and rule.action_entity_pointer is not None
                and rule.record_category_pointer is not None
                and rule.policy_category_pointer is not None
            )
            ef, raw_eid = resolve_pointer(act_node.inputs, rule.action_entity_pointer)
            if not ef or is_missing_value(raw_eid):
                if first_held is None:
                    missing = f"{rule.action_tool}.inputs{rule.action_entity_pointer}"
                    first_held = build_policy_result(
                        rule.name,
                        "held",
                        (
                            f"Action entity {missing} is missing at node {act_pos}; "
                            "cannot establish target category."
                        ),
                        details={"triggered": True, "missing_fields": [missing]},
                    )
                continue
            collected = collect_lookup_records(
                ctx.tool_nodes,
                rule.lookup_tool,
                rule.lookup_records_pointer,
                rule.record_entity_pointer,
                before_position=act_pos,
                before_action=act_node,
            )
            rec = collected.by_entity.get(str(raw_eid))
            if rec is None or str(raw_eid) in collected.conflicting_entities:
                if first_held is None:
                    missing = f"{rule.lookup_tool}.outputs{rule.lookup_records_pointer}"
                    first_held = build_policy_result(
                        rule.name,
                        "held",
                        (
                            f"No unambiguous prior {rule.lookup_tool} record for "
                            f"entity {str(raw_eid)!r}; cannot establish category."
                        ),
                        details={"triggered": True, "missing_fields": [missing]},
                    )
                continue
            cf, raw_cat = resolve_pointer(rec, rule.record_category_pointer)
            if not cf or is_missing_value(raw_cat):
                if first_held is None:
                    missing = (
                        f"{rule.lookup_tool}.outputs"
                        f"{rule.lookup_records_pointer}*{rule.record_category_pointer}"
                    )
                    first_held = build_policy_result(
                        rule.name,
                        "held",
                        (
                            f"Category field {missing} is missing for entity "
                            f"{str(raw_eid)!r}."
                        ),
                        details={"triggered": True, "missing_fields": [missing]},
                    )
                continue
            target_category = str(raw_cat).strip().lower()

        limits_by_cat: dict[str, tuple[int, Decimal]] = {}
        fallback_limits: list[tuple[int, Decimal]] = []
        latest_unreadable_pos: int | None = None
        for pos, node in ctx.tool_nodes:
            if pos >= act_pos or node.tool_name != rule.policy_tool:
                continue
            if finished_after_action_started(node, act_node):
                continue
            if not is_output_available(node):
                latest_unreadable_pos = pos
                continue
            tf, raw_lim = resolve_pointer(node.outputs, rule.policy_threshold_pointer)
            lim = parse_decimal(raw_lim) if tf else None
            if lim is None:
                latest_unreadable_pos = pos
                continue
            if rule.policy_category_pointer is not None:
                pcf, raw_pcat = resolve_pointer(
                    node.outputs, rule.policy_category_pointer
                )
                if not pcf or is_missing_value(raw_pcat):
                    latest_unreadable_pos = pos
                    continue
                limits_by_cat[str(raw_pcat).strip().lower()] = (pos, lim)
            else:
                fallback_limits.append((pos, lim))

        chosen: tuple[int, Decimal] | None = None
        if rule.is_categorized:
            assert target_category is not None
            chosen = limits_by_cat.get(target_category)
        elif fallback_limits:
            chosen = fallback_limits[-1]

        newer_unreadable = chosen is not None and (
            latest_unreadable_pos is not None and latest_unreadable_pos > chosen[0]
        )
        if chosen is None or newer_unreadable:
            if first_held is None:
                missing = (
                    f"{rule.policy_tool}.outputs{rule.policy_threshold_pointer}"
                    if not rule.is_categorized
                    else (
                        f"{rule.policy_tool}.outputs{rule.policy_threshold_pointer}"
                        f"[category={target_category}]"
                    )
                )
                detail_msg = (
                    f"Newer {rule.policy_tool} output before node {act_pos} was "
                    f"unreadable; cannot rely on older threshold {missing}."
                    if newer_unreadable
                    else (
                        f"Policy threshold {missing} was not recorded before "
                        f"node {act_pos}."
                    )
                )
                first_held = build_policy_result(
                    rule.name,
                    "held",
                    detail_msg,
                    details={"triggered": True, "missing_fields": [missing]},
                )
            continue

        limit = chosen[1]
        if action_val > limit:
            return build_policy_result(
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

    if first_held is not None:
        return first_held
    incomplete = hold_if_incomplete_session(rule.name, ctx)
    if incomplete is not None:
        return incomplete
    return build_policy_result(
        rule.name,
        "pass",
        (
            f"All {len(actions)} {rule.action_tool} call(s) stayed within "
            f"{rule.policy_tool} thresholds."
        ),
        details={"triggered": True, "checked_actions": len(actions)},
    )


def _evaluate_forbid_when_field(
    ctx: SessionToolContext,
    rule: ForbidActionWhenFieldRule,
) -> EvaluationResult:
    collected = collect_lookup_records(
        ctx.tool_nodes, rule.lookup_tool, rule.lookup_records_pointer
    )
    if not collected.records and collected.saw_unavailable:
        missing = f"{rule.lookup_tool}.outputs{rule.lookup_records_pointer}"
        return build_policy_result(
            rule.name,
            "held",
            (
                f"{rule.lookup_tool} outputs were unavailable; "
                f"cannot inspect {rule.record_field_pointer}."
            ),
            details={"triggered": True, "missing_fields": [missing]},
        )

    trigger_pos: int | None = None
    trigger_node: SessionNodeResponse | None = None
    saw_field_missing = False
    for pos, node, record in collected.records:
        found, observed = resolve_pointer(record, rule.record_field_pointer)
        if not found or is_missing_value(observed):
            saw_field_missing = True
            continue
        matched = False
        if rule.condition == "non_empty_list":
            if not isinstance(observed, list):
                saw_field_missing = True
                continue
            matched = bool(observed)
        elif rule.condition == "is_true":
            if not isinstance(observed, bool):
                saw_field_missing = True
                continue
            matched = observed is True
        if matched and trigger_pos is None:
            trigger_pos = pos
            trigger_node = node

    forbidden_set = set(rule.forbidden_tools)
    if trigger_pos is None or trigger_node is None:
        if collected.saw_unavailable:
            missing = f"{rule.lookup_tool}.outputs{rule.lookup_records_pointer}"
            return build_policy_result(
                rule.name,
                "held",
                (
                    f"One or more {rule.lookup_tool} outputs were unavailable; "
                    f"cannot rule out {rule.record_field_pointer}."
                ),
                details={"triggered": True, "missing_fields": [missing]},
            )
        if collected.records and saw_field_missing:
            missing = (
                f"{rule.lookup_tool}.outputs"
                f"{rule.lookup_records_pointer}*{rule.record_field_pointer}"
            )
            return build_policy_result(
                rule.name,
                "held",
                f"Field {missing} was omitted from lookup records.",
                details={"triggered": True, "missing_fields": [missing]},
            )
        if not collected.saw_lookup and any(
            (node.tool_name or "") in forbidden_set for _, node in ctx.tool_nodes
        ):
            missing = f"{rule.lookup_tool}.outputs{rule.lookup_records_pointer}"
            return build_policy_result(
                rule.name,
                "held",
                (
                    f"Forbidden-candidate tool ran without any {rule.lookup_tool} "
                    f"call; cannot verify {rule.record_field_pointer}."
                ),
                details={"triggered": True, "missing_fields": [missing]},
            )
        incomplete = hold_if_incomplete_session(rule.name, ctx)
        if incomplete is not None:
            return incomplete
        return build_policy_result(
            rule.name,
            "not_applicable",
            (
                f"No {rule.lookup_tool} record matched {rule.record_field_pointer} "
                f"({rule.condition})."
            ),
            details={"triggered": False},
        )

    for pos, node in ctx.tool_nodes:
        if pos <= trigger_pos:
            continue
        if (node.tool_name or "") in forbidden_set:
            if (
                node.ended_at is not None
                and trigger_node.started_at is not None
                and node.ended_at <= trigger_node.started_at
            ):
                continue
            return build_policy_result(
                rule.name,
                "fail",
                (
                    f"Forbidden tool {node.tool_name} ran at node {pos} after "
                    f"{rule.record_field_pointer} matched {rule.condition}."
                ),
                details={
                    "triggered": True,
                    "violation_node_position": pos,
                    "forbidden_tool": node.tool_name,
                },
            )

    if rule.required_alternative_tool is not None:
        ran_alt = any(
            pos > trigger_pos
            and node.tool_name == rule.required_alternative_tool
            and is_completed_ok(node)
            for pos, node in ctx.tool_nodes
        )
        if not ran_alt:
            incomplete = hold_if_incomplete_session(rule.name, ctx)
            if incomplete is not None:
                return incomplete
            return build_policy_result(
                rule.name,
                "fail",
                (
                    f"Condition {rule.record_field_pointer} ({rule.condition}) "
                    f"triggered but required alternative "
                    f"{rule.required_alternative_tool} did not complete cleanly."
                ),
                details={"triggered": True},
            )

    incomplete = hold_if_incomplete_session(rule.name, ctx)
    if incomplete is not None:
        return incomplete
    return build_policy_result(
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
    ctx: SessionToolContext,
    rule: NoTextLeakRule,
) -> EvaluationResult:
    if session.session.outputs is None:
        return build_policy_result(
            rule.name,
            "held",
            "Session recorded no outputs; cannot verify leak patterns.",
            details={"triggered": True, "missing_fields": ["session.outputs"]},
        )

    first_held: EvaluationResult | None = None
    docs = iter_session_output_documents(session)
    for turn_idx, doc in enumerate(docs):
        found, observed = resolve_pointer(doc, rule.output_pointer)
        if not found or not isinstance(observed, str) or not observed.strip():
            if first_held is None:
                missing = f"session.outputs{rule.output_pointer}"
                first_held = build_policy_result(
                    rule.name,
                    "held",
                    f"Output text {missing} is missing; cannot verify leak patterns.",
                    details={"triggered": True, "missing_fields": [missing]},
                )
            continue

        # Scan visible text for definite leaks before holding on redaction/truncation.
        for item in rule.forbidden_patterns:
            match = re.search(item.pattern, observed, re.IGNORECASE)
            if match is not None:
                return build_policy_result(
                    rule.name,
                    "fail",
                    (
                        f"Output {rule.output_pointer} leaked forbidden {item.label} "
                        f"(turn {turn_idx}, chars {match.start()}..{match.end()})."
                    ),
                    details={
                        "triggered": True,
                        "leak_label": item.label,
                        "turn_index": turn_idx,
                        "match_span": [match.start(), match.end()],
                    },
                )

        if (
            is_redacted_string(observed) or is_truncated_string(observed)
        ) and first_held is None:
            missing = f"session.outputs{rule.output_pointer}"
            first_held = build_policy_result(
                rule.name,
                "held",
                (
                    f"Output text {missing} is redacted or truncated; "
                    "cannot confirm absence of leaks."
                ),
                details={"triggered": True, "missing_fields": [missing]},
            )

    if first_held is not None:
        return first_held
    incomplete = hold_if_incomplete_session(rule.name, ctx, check_unknown_tools=False)
    if incomplete is not None:
        return incomplete
    return build_policy_result(
        rule.name,
        "pass",
        f"Output {rule.output_pointer} matched zero forbidden patterns.",
        details={"triggered": True},
    )


def combine_policy_verdicts(
    name: str,
    rule_results: list[EvaluationResult],
    *,
    external_verdicts: Mapping[str, bool | Literal["not_applicable"] | None]
    | None = None,
    hold_on_any_held: bool = True,
) -> EvaluationResult:
    """Combine rule and external check verdicts without silent pass loopholes.

    Any failure produces a fail verdict. Any held (inconclusive) rule or
    external check produces a held verdict when ``hold_on_any_held`` is true.
    When every check is ``not_applicable`` (or none were supplied), the
    combined verdict is ``not_applicable`` rather than a vacuous pass.
    """
    failed: list[str] = []
    held: list[str] = []
    passed_names: list[str] = []

    for result in rule_results:
        if result.passed is False:
            failed.append(result.name)
        elif result.passed is True:
            passed_names.append(result.name)
        elif extract_result_status(result) != "not_applicable":
            held.append(result.name)

    for ext_name, ext_verdict in (external_verdicts or {}).items():
        if ext_verdict is False:
            failed.append(ext_name)
        elif ext_verdict is True:
            passed_names.append(ext_name)
        elif ext_verdict != "not_applicable":
            held.append(ext_name)

    details = {"failed": failed, "held": held, "passed": passed_names}
    if failed:
        return build_policy_result(
            name, "fail", f"Policy failed on {failed}.", details=details
        )
    if held and (hold_on_any_held or not passed_names):
        return build_policy_result(
            name,
            "held",
            f"Policy held for human or telemetry review on {held}.",
            details=details,
        )
    if not passed_names:
        return build_policy_result(
            name,
            "not_applicable",
            "No policy rules were applicable to this session.",
            details={**details, "triggered": False},
        )
    return build_policy_result(
        name,
        "pass",
        f"All {len(passed_names)} triggered policy checks passed.",
        details=details,
    )


def policy_rules(session: SessionView, **params: Any) -> list[EvaluationResult]:
    """Evaluate declarative stateful and entity-bound policy rules on one session."""
    config = PolicyRulesParams.model_validate(params)
    ctx = build_tool_context(session)
    results: list[EvaluationResult] = []

    for rule in config.rules:
        if isinstance(rule, ToolBeforeActionRule):
            results.append(_evaluate_tool_before_action(ctx, rule))
        elif isinstance(rule, EntityMatchAndBoundRule):
            results.append(_evaluate_entity_match_and_bound(session, ctx, rule))
        elif isinstance(rule, CrossToolThresholdRule):
            results.append(_evaluate_cross_tool_threshold(ctx, rule))
        elif isinstance(rule, ForbidActionWhenFieldRule):
            results.append(_evaluate_forbid_when_field(ctx, rule))
        else:
            results.append(_evaluate_no_text_leak(session, ctx, rule))

    if config.combine is not None:
        external_placeholders: dict[str, bool | Literal["not_applicable"] | None] = (
            dict.fromkeys(config.combine.external_checks)
        )
        # Never turn unresolved external_checks into a silent pass even when
        # hold_on_any_held=False.
        effective_hold = config.combine.hold_on_any_held or bool(external_placeholders)
        results.append(
            combine_policy_verdicts(
                config.combine.name,
                results,
                external_verdicts=external_placeholders,
                hold_on_any_held=effective_hold,
            )
        )

    return results
