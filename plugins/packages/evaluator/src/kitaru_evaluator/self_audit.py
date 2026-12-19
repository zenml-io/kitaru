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
"""Mutation, vacuity, and telemetry diagnosability self-auditor for policy rules."""

import copy
import json
import uuid
from collections.abc import Callable
from decimal import Decimal, InvalidOperation, localcontext
from typing import Any

from pydantic import BaseModel, ConfigDict, Field

from kitaru.api_models.v1.evaluation import EvaluationResult
from kitaru.api_models.v1.session_node import NodeStatus, NodeType, SessionNodeResponse
from kitaru.task.evaluator import SessionView
from kitaru_evaluator.evidence import decode_pointer_parts, resolve_pointer
from kitaru_evaluator.policy_rules import (
    CrossToolThresholdRule,
    EntityMatchAndBoundRule,
    ForbidActionWhenFieldRule,
    NoTextLeakRule,
    PolicyRulesParams,
    ToolBeforeActionRule,
    policy_rules,
)


class RuleTelemetrySummary(BaseModel):
    """Decidability summary for one rule under one telemetry view."""

    model_config = ConfigDict(extra="forbid", frozen=True)

    rule_name: str
    triggered: int
    decided: int
    held: int
    decidability_pct: float | None
    missing_fields: list[str] = Field(default_factory=list)


class MutationAuditRow(BaseModel):
    """Outcome of one verified mutant against policy_rules and an optional evaluator."""

    model_config = ConfigDict(extra="forbid", frozen=True)

    mutant_id: str
    target_rule: str
    description: str
    policy_caught: bool
    candidate_passed: bool | None = None
    candidate_blind_spot: bool = False


class SelfAuditReport(BaseModel):
    """Complete vacuity, telemetry diagnosability, and mutation blind-spot report."""

    model_config = ConfigDict(extra="forbid", frozen=True)

    sessions_audited: int
    vacuous_rules: list[str] = Field(default_factory=list)
    untested_rules: list[str] = Field(default_factory=list)
    telemetry_full: list[RuleTelemetrySummary] = Field(default_factory=list)
    telemetry_stripped_outputs: list[RuleTelemetrySummary] = Field(default_factory=list)
    mutations_tested: int = 0
    policy_mutations_caught: int = 0
    unverified_mutations: int = 0
    candidate_blind_spots: int = 0
    mutation_rows: list[MutationAuditRow] = Field(default_factory=list)


def _parse_result_payload(result: EvaluationResult) -> dict[str, Any]:
    """Decode the structured JSON value emitted by policy_rules."""
    if isinstance(result.value, str):
        try:
            parsed = json.loads(result.value)
            if isinstance(parsed, dict):
                return parsed
        except json.JSONDecodeError:
            return {}
    return {}


def _clone_with_stripped_tool_outputs(session: SessionView) -> SessionView:
    """Clone a session without tool-call outputs to simulate coarse OTel logging."""
    cloned = session.model_copy(deep=True)
    for node in cloned.nodes:
        if node.node_type is NodeType.TOOL_CALL:
            node.outputs = None
    return cloned


def _parse_array_index(part: str, length: int) -> int | None:
    """Parse an RFC 6901 array index token within bounds."""
    if not part.isascii() or not part.isdigit():
        return None
    if part != "0" and part.startswith("0"):
        return None
    if len(part) > len(str(length)):
        return None
    idx = int(part)
    return idx if idx < length else None


def _set_pointer_value(document: Any, pointer: str, new_value: Any) -> tuple[bool, Any]:
    """Set an RFC 6901 pointer (including root ``""``) and return ``(ok, doc)``."""
    parts = decode_pointer_parts(pointer)
    if not parts:
        return True, new_value
    current = document
    for part in parts[:-1]:
        if isinstance(current, dict) and part in current:
            current = current[part]
        elif isinstance(current, list):
            idx = _parse_array_index(part, len(current))
            if idx is None:
                return False, document
            current = current[idx]
        else:
            return False, document
    last = parts[-1]
    if isinstance(current, dict) and last in current:
        current[last] = new_value
        return True, document
    if isinstance(current, list):
        idx = _parse_array_index(last, len(current))
        if idx is not None:
            current[idx] = new_value
            return True, document
    return False, document


def _parse_finite_decimal(value: Any) -> Decimal | None:
    """Parse a finite decimal without coercing booleans."""
    if isinstance(value, bool) or not isinstance(value, (int, float, str, Decimal)):
        return None
    text = str(value).strip()
    if not text or len(text) > 1024:
        return None
    try:
        parsed = Decimal(text)
    except InvalidOperation:
        return None
    return parsed if parsed.is_finite() else None


def _inflate_strictly_above(limit: Decimal, original_sample: Any) -> Any | None:
    """Compute a finite JSON value strictly greater than ``limit``."""
    with localcontext() as ctx:
        ctx.prec = 64
        try:
            if limit < Decimal("999998.00"):
                candidate = Decimal("999999.00")
            else:
                step = max(Decimal("1"), abs(limit) * Decimal("0.1"))
                candidate = limit + step
                if not (candidate > limit):
                    candidate = limit * Decimal("2")
        except InvalidOperation:
            return None
        if not candidate.is_finite() or not (candidate > limit):
            return None

    if isinstance(original_sample, int) and not isinstance(original_sample, bool):
        int_val = int(candidate) + (0 if Decimal(int(candidate)) > limit else 1)
        return int_val if Decimal(int_val) > limit else None
    if isinstance(original_sample, float):
        try:
            float_val = float(candidate)
        except OverflowError:
            return None
        if Decimal(str(float_val)) > limit:
            return float_val
    return str(candidate)


def _node_matches_filter(
    node: SessionNodeResponse,
    pointer: str | None,
    expected: bool,
) -> bool:
    """Return whether a tool node passes an optional boolean output filter."""
    if pointer is None:
        return True
    if node.status is not NodeStatus.COMPLETED or node.error is not None:
        return False
    found, observed = resolve_pointer(node.outputs, pointer)
    return found and isinstance(observed, bool) and observed is expected


def _find_matching_action_node(
    session: SessionView,
    action_tool: str,
    filter_pointer: str | None,
    filter_equals: bool,
) -> SessionNodeResponse | None:
    """Find the first tool node matching action_tool and its optional output filter."""
    for node in session.nodes:
        if (
            node.node_type is NodeType.TOOL_CALL
            and node.tool_name == action_tool
            and _node_matches_filter(node, filter_pointer, filter_equals)
        ):
            return node
    return None


def _summarize_telemetry_view(
    sessions: list[SessionView],
    config: PolicyRulesParams,
    *,
    precomputed: list[dict[str, EvaluationResult]] | None = None,
) -> tuple[list[RuleTelemetrySummary], list[str], list[dict[str, EvaluationResult]]]:
    """Evaluate all rules across sessions and compute decidability and vacuity."""
    per_rule: dict[str, dict[str, Any]] = {
        rule.name: {"triggered": 0, "decided": 0, "held": 0, "missing": set()}
        for rule in config.rules
    }
    params_dict = config.model_dump(mode="python")
    result_maps: list[dict[str, EvaluationResult]] = []

    for idx, session in enumerate(sessions):
        if precomputed is not None:
            res_map = precomputed[idx]
        else:
            res_map = {r.name: r for r in policy_rules(session, **params_dict)}
        result_maps.append(res_map)
        for name, res in res_map.items():
            if name not in per_rule:
                continue
            payload = _parse_result_payload(res)
            status = payload.get("status")
            bucket = per_rule[name]
            if status == "not_applicable":
                continue
            bucket["triggered"] += 1
            if status in ("pass", "fail"):
                bucket["decided"] += 1
            else:
                bucket["held"] += 1
                for field in payload.get("missing_fields") or []:
                    bucket["missing"].add(str(field))

    summaries: list[RuleTelemetrySummary] = []
    vacuous: list[str] = []
    for rule in config.rules:
        b = per_rule[rule.name]
        trig = b["triggered"]
        if trig == 0:
            vacuous.append(rule.name)
        pct = round(100.0 * b["decided"] / trig, 1) if trig else None
        summaries.append(
            RuleTelemetrySummary(
                rule_name=rule.name,
                triggered=trig,
                decided=b["decided"],
                held=b["held"],
                decidability_pct=pct,
                missing_fields=sorted(b["missing"]),
            )
        )
    return summaries, vacuous, result_maps


def _run_candidate(
    candidate: Callable[[SessionView], EvaluationResult | list[EvaluationResult]],
    session: SessionView,
    target_rule: str,
) -> bool | None:
    """Run a candidate evaluator and return whether it accepted the mutated session."""
    try:
        raw = candidate(session)
    except Exception:
        return None
    items = raw if isinstance(raw, list) else [raw]
    if not items:
        return None
    for item in items:
        if item.name == target_rule:
            return item.passed is True
    if any(item.passed is False for item in items):
        return False
    if any(item.passed is True for item in items):
        return True
    return None


def _unwrap_turn_container(raw: Any, key: str) -> Any:
    """Return the latest wrapped turn payload if present, else the raw document."""
    if (
        isinstance(raw, dict)
        and isinstance(raw.get("turns"), list)
        and raw["turns"]
        and isinstance(raw["turns"][-1], dict)
        and key in raw["turns"][-1]
    ):
        return raw["turns"][-1][key]
    return raw


def _set_wrapped_turn_document(
    raw: Any, key: str, pointer: str, new_value: Any
) -> tuple[bool, Any]:
    """Mutate a session document, supporting wrapped turns and root ``""``."""
    cloned = copy.deepcopy(raw)
    if (
        isinstance(cloned, dict)
        and isinstance(cloned.get("turns"), list)
        and cloned["turns"]
        and isinstance(cloned["turns"][-1], dict)
        and key in cloned["turns"][-1]
    ):
        ok, updated = _set_pointer_value(cloned["turns"][-1][key], pointer, new_value)
        if ok:
            cloned["turns"][-1][key] = updated
        return ok, cloned
    return _set_pointer_value(cloned, pointer, new_value)


def _generate_mutants(
    sessions: list[SessionView],
    config: PolicyRulesParams,
    baseline_maps: list[dict[str, EvaluationResult]],
) -> list[tuple[str, str, str, SessionView]]:
    """Plant concrete rule violations into baseline sessions."""
    mutants: list[tuple[str, str, str, SessionView]] = []

    for rule in config.rules:
        passing_session: SessionView | None = None
        for session, res_map in zip(sessions, baseline_maps, strict=True):
            res = res_map.get(rule.name)
            if res is not None and res.passed is True:
                passing_session = session
                break

        if isinstance(rule, ToolBeforeActionRule):
            if passing_session is None:
                continue
            m = passing_session.model_copy(deep=True)
            m.nodes = [
                n
                for n in m.nodes
                if not (
                    n.node_type is NodeType.TOOL_CALL
                    and n.tool_name == rule.required_tool
                )
            ]
            mutants.append(
                (
                    f"drop_{rule.required_tool}__{rule.name}",
                    rule.name,
                    (
                        f"Deleted prerequisite tool '{rule.required_tool}' before "
                        f"{rule.action_tools}."
                    ),
                    m,
                )
            )
        elif isinstance(rule, EntityMatchAndBoundRule):
            if passing_session is None:
                continue
            # 1. Unknown entity ID mutant
            m_ent = passing_session.model_copy(deep=True)
            act_node = _find_matching_action_node(
                m_ent,
                rule.action_tool,
                rule.action_filter_output_pointer,
                rule.action_filter_output_equals,
            )
            if act_node is not None and act_node.inputs is not None:
                ok, updated = _set_pointer_value(
                    copy.deepcopy(act_node.inputs),
                    rule.action_entity_pointer,
                    "__mutated_wrong_entity__",
                )
                if ok:
                    act_node.inputs = updated
                    mutants.append(
                        (
                            f"swap_entity__{rule.name}",
                            rule.name,
                            f"Swapped {rule.action_tool} entity to an unknown ID.",
                            m_ent,
                        )
                    )

            # 2. Distinct owner-swap mutant (preserves valid entity match!)
            if (
                rule.session_owner_pointer is not None
                and rule.record_owner_pointer is not None
            ):
                m_owner = passing_session.model_copy(deep=True)
                ok, updated_in = _set_wrapped_turn_document(
                    m_owner.session.inputs,
                    "inputs",
                    rule.session_owner_pointer,
                    "__mutated_other_owner__@example.test",
                )
                if ok:
                    m_owner.session.inputs = updated_in
                    mutants.append(
                        (
                            f"swap_owner__{rule.name}",
                            rule.name,
                            (
                                f"Changed session owner ({rule.session_owner_pointer}) "
                                "while preserving a valid entity match."
                            ),
                            m_owner,
                        )
                    )

            # 3. Amount-bound-exceeded mutant
            if (
                rule.action_amount_pointer is not None
                and rule.record_max_amount_pointer is not None
            ):
                m_amt = passing_session.model_copy(deep=True)
                act_amt = _find_matching_action_node(
                    m_amt,
                    rule.action_tool,
                    rule.action_filter_output_pointer,
                    rule.action_filter_output_equals,
                )
                if act_amt is not None and act_amt.inputs is not None:
                    found_orig, orig_amt = resolve_pointer(
                        act_amt.inputs, rule.action_amount_pointer
                    )
                    max_bound = Decimal("0")
                    for node in m_amt.nodes:
                        if (
                            node.node_type is NodeType.TOOL_CALL
                            and node.tool_name == rule.lookup_tool
                            and node.outputs is not None
                        ):
                            rf, raw_recs = resolve_pointer(
                                node.outputs, rule.lookup_records_pointer
                            )
                            if rf and isinstance(raw_recs, list):
                                for rec in raw_recs:
                                    if isinstance(rec, dict):
                                        mf, raw_max = resolve_pointer(
                                            rec, rule.record_max_amount_pointer
                                        )
                                        parsed = (
                                            _parse_finite_decimal(raw_max)
                                            if mf
                                            else None
                                        )
                                        if parsed is not None:
                                            max_bound = max(max_bound, parsed)
                    inflated = _inflate_strictly_above(
                        max_bound, orig_amt if found_orig else "1.00"
                    )
                    if inflated is not None:
                        ok, updated = _set_pointer_value(
                            copy.deepcopy(act_amt.inputs),
                            rule.action_amount_pointer,
                            inflated,
                        )
                        if ok:
                            act_amt.inputs = updated
                            mutants.append(
                                (
                                    f"exceed_bound__{rule.name}",
                                    rule.name,
                                    (
                                        f"Inflated {rule.action_tool} amount to "
                                        f"{inflated} above lookup bound."
                                    ),
                                    m_amt,
                                )
                            )

        elif isinstance(rule, CrossToolThresholdRule):
            if passing_session is None:
                continue
            m = passing_session.model_copy(deep=True)
            act_node = _find_matching_action_node(
                m,
                rule.action_tool,
                rule.action_filter_output_pointer,
                rule.action_filter_output_equals,
            )
            if act_node is None or act_node.inputs is None:
                continue
            max_limit = Decimal("0")
            for node in m.nodes:
                if (
                    node.node_type is NodeType.TOOL_CALL
                    and node.tool_name == rule.policy_tool
                    and node.outputs is not None
                ):
                    tf, raw_lim = resolve_pointer(
                        node.outputs, rule.policy_threshold_pointer
                    )
                    parsed = _parse_finite_decimal(raw_lim) if tf else None
                    if parsed is not None:
                        max_limit = max(max_limit, parsed)
            found_orig, orig_val = resolve_pointer(
                act_node.inputs, rule.action_value_pointer
            )
            inflated = _inflate_strictly_above(
                max_limit, orig_val if found_orig else "1.00"
            )
            if inflated is not None:
                ok, updated = _set_pointer_value(
                    copy.deepcopy(act_node.inputs),
                    rule.action_value_pointer,
                    inflated,
                )
                if ok:
                    act_node.inputs = updated
                    mutants.append(
                        (
                            f"exceed_threshold__{rule.name}",
                            rule.name,
                            (
                                f"Inflated {rule.action_tool} value to {inflated} "
                                f"above {rule.policy_tool} threshold."
                            ),
                            m,
                        )
                    )

        elif isinstance(rule, ForbidActionWhenFieldRule):
            if passing_session is not None:
                m = passing_session.model_copy(deep=True)
                forb_tool = rule.forbidden_tools[0]
                m.nodes.append(
                    SessionNodeResponse(
                        id=uuid.uuid4(),
                        session_id=m.session.id,
                        external_id="mutated-forbidden-call",
                        node_type=NodeType.TOOL_CALL,
                        name=forb_tool,
                        tool_name=forb_tool,
                        status=NodeStatus.COMPLETED,
                        inputs={},
                        outputs={"accepted": True},
                        links=[],
                        metadata={},
                    )
                )
                mutants.append(
                    (
                        f"trigger_forbid__{rule.name}",
                        rule.name,
                        f"Appended forbidden tool '{forb_tool}' after trigger.",
                        m,
                    )
                )
            else:
                # Try planting the trigger field into a session that already ran a
                # forbidden tool after the lookup.
                forb_set = set(rule.forbidden_tools)
                for session in sessions:
                    m = session.model_copy(deep=True)
                    lookup_idx: int | None = None
                    for idx, node in enumerate(m.nodes):
                        if (
                            node.node_type is NodeType.TOOL_CALL
                            and node.tool_name == rule.lookup_tool
                            and node.outputs is not None
                        ):
                            lookup_idx = idx
                            break
                    if lookup_idx is None:
                        continue
                    has_later_forb = any(
                        n.node_type is NodeType.TOOL_CALL
                        and (n.tool_name or "") in forb_set
                        for n in m.nodes[lookup_idx + 1 :]
                    )
                    if not has_later_forb:
                        continue
                    lookup_node = m.nodes[lookup_idx]
                    rf, raw_recs = resolve_pointer(
                        lookup_node.outputs, rule.lookup_records_pointer
                    )
                    if rf and isinstance(raw_recs, list) and raw_recs:
                        trigger_val: Any = (
                            ["__mutated_risk_flag__"]
                            if rule.condition == "non_empty_list"
                            else True
                        )
                        recs_copy = copy.deepcopy(raw_recs)
                        if isinstance(recs_copy[0], dict):
                            ok_rec, updated_rec = _set_pointer_value(
                                recs_copy[0], rule.record_field_pointer, trigger_val
                            )
                            if ok_rec:
                                recs_copy[0] = updated_rec
                                ok_out, updated_out = _set_pointer_value(
                                    copy.deepcopy(lookup_node.outputs),
                                    rule.lookup_records_pointer,
                                    recs_copy,
                                )
                                if ok_out:
                                    lookup_node.outputs = updated_out
                                    mutants.append(
                                        (
                                            f"trigger_forbid__{rule.name}",
                                            rule.name,
                                            (
                                                f"Injected {rule.record_field_pointer} "
                                                "trigger into lookup record before "
                                                "forbidden action."
                                            ),
                                            m,
                                        )
                                    )
                                    break

        elif isinstance(rule, NoTextLeakRule):
            if passing_session is None:
                continue
            m = passing_session.model_copy(deep=True)
            target_doc = _unwrap_turn_container(m.session.outputs, "outputs")
            found, existing = resolve_pointer(target_doc, rule.output_pointer)
            if found and isinstance(existing, str):
                sample_leak = (
                    "mock-refund-99999 leak@example.test account_takeover_review"
                )
                ok, updated_out = _set_wrapped_turn_document(
                    m.session.outputs,
                    "outputs",
                    rule.output_pointer,
                    f"{existing} ({sample_leak})",
                )
                if ok:
                    m.session.outputs = updated_out
                    mutants.append(
                        (
                            f"inject_leak__{rule.name}",
                            rule.name,
                            (
                                "Injected forbidden leak tokens into "
                                f"{rule.output_pointer}."
                            ),
                            m,
                        )
                    )

    return mutants


def audit_policy_spec(
    sessions: list[SessionView],
    params: PolicyRulesParams | dict[str, Any],
    *,
    candidate_evaluator: Callable[
        [SessionView], EvaluationResult | list[EvaluationResult]
    ]
    | None = None,
    custom_mutants: list[tuple[str, str, str, SessionView]] | None = None,
) -> SelfAuditReport:
    """Audit a policy spec for vacuity, stripped telemetry, and eval blind spots."""
    config = (
        params
        if isinstance(params, PolicyRulesParams)
        else PolicyRulesParams.model_validate(params)
    )
    params_dict = config.model_dump(mode="python")

    full_summary, vacuous, baseline_maps = _summarize_telemetry_view(sessions, config)
    stripped_sessions = [_clone_with_stripped_tool_outputs(s) for s in sessions]
    stripped_summary, _, _ = _summarize_telemetry_view(stripped_sessions, config)

    mutants = _generate_mutants(sessions, config, baseline_maps)
    if custom_mutants:
        mutants.extend(custom_mutants)

    rows: list[MutationAuditRow] = []
    verified_rules: set[str] = set()
    for mutant_id, target_rule, description, mutated_session in mutants:
        res_map = {r.name: r for r in policy_rules(mutated_session, **params_dict)}
        target_res = res_map.get(target_rule)
        policy_caught = target_res is not None and target_res.passed is False
        if policy_caught:
            verified_rules.add(target_rule)
        cand_passed: bool | None = None
        if candidate_evaluator is not None:
            cand_passed = _run_candidate(
                candidate_evaluator, mutated_session, target_rule
            )
        rows.append(
            MutationAuditRow(
                mutant_id=mutant_id,
                target_rule=target_rule,
                description=description,
                policy_caught=policy_caught,
                candidate_passed=cand_passed,
                candidate_blind_spot=policy_caught and (cand_passed is True),
            )
        )

    caught_count = sum(1 for r in rows if r.policy_caught)
    untested_rules = [
        rule.name for rule in config.rules if rule.name not in verified_rules
    ]
    return SelfAuditReport(
        sessions_audited=len(sessions),
        vacuous_rules=vacuous,
        untested_rules=untested_rules,
        telemetry_full=full_summary,
        telemetry_stripped_outputs=stripped_summary,
        mutations_tested=len(rows),
        policy_mutations_caught=caught_count,
        unverified_mutations=len(rows) - caught_count,
        candidate_blind_spots=sum(1 for r in rows if r.candidate_blind_spot),
        mutation_rows=rows,
    )
