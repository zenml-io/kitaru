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
from collections.abc import Callable
from decimal import Decimal, InvalidOperation
from typing import Any

from pydantic import BaseModel, ConfigDict, Field

from kitaru.api_models.v1.evaluation import EvaluationResult
from kitaru.api_models.v1.session_node import NodeType
from kitaru.task.evaluator import SessionView
from kitaru_evaluator.evidence import decode_pointer_parts, resolve_pointer
from kitaru_evaluator.policy_rules import (
    CrossToolThresholdRule,
    EntityMatchAndBoundRule,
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
    decidability_pct: float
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
    idx = int(part)
    return idx if idx < length else None


def _set_pointer_value(document: Any, pointer: str, new_value: Any) -> bool:
    """Mutate a nested JSON object or array at an RFC 6901 pointer in place."""
    parts = decode_pointer_parts(pointer)
    if not parts:
        return False
    current = document
    for part in parts[:-1]:
        if isinstance(current, dict) and part in current:
            current = current[part]
        elif isinstance(current, list):
            idx = _parse_array_index(part, len(current))
            if idx is None:
                return False
            current = current[idx]
        else:
            return False
    last = parts[-1]
    if isinstance(current, dict) and last in current:
        current[last] = new_value
        return True
    if isinstance(current, list):
        idx = _parse_array_index(last, len(current))
        if idx is not None:
            current[idx] = new_value
            return True
    return False


def _summarize_telemetry_view(
    sessions: list[SessionView],
    config: PolicyRulesParams,
) -> tuple[list[RuleTelemetrySummary], list[str]]:
    """Evaluate all rules across sessions and compute decidability and vacuity."""
    per_rule: dict[str, dict[str, Any]] = {
        rule.name: {"triggered": 0, "decided": 0, "held": 0, "missing": set()}
        for rule in config.rules
    }
    params_dict = config.model_dump(mode="python")

    for session in sessions:
        for res in policy_rules(session, **params_dict):
            if res.name not in per_rule:
                continue
            payload = _parse_result_payload(res)
            status = payload.get("status")
            bucket = per_rule[res.name]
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
        pct = round(100.0 * b["decided"] / trig, 1) if trig else 100.0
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
    return summaries, vacuous


def _run_candidate(
    candidate: Callable[[SessionView], EvaluationResult | list[EvaluationResult]],
    session: SessionView,
) -> bool:
    """Run a candidate evaluator and return whether every verdict passed."""
    raw = candidate(session)
    items = raw if isinstance(raw, list) else [raw]
    return all(item.passed is True for item in items)


def _generate_verified_mutants(
    sessions: list[SessionView],
    config: PolicyRulesParams,
) -> list[tuple[str, str, str, SessionView]]:
    """Plant one verified bug per supported rule into passing sessions."""
    params_dict = config.model_dump(mode="python")
    mutants: list[tuple[str, str, str, SessionView]] = []

    for rule in config.rules:
        passing_session: SessionView | None = None
        for session in sessions:
            res_map = {r.name: r for r in policy_rules(session, **params_dict)}
            if res_map[rule.name].passed is True:
                passing_session = session
                break
        if passing_session is None:
            continue

        if isinstance(rule, ToolBeforeActionRule):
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
            m = passing_session.model_copy(deep=True)
            mutated = False
            for node in m.nodes:
                if (
                    node.node_type is NodeType.TOOL_CALL
                    and node.tool_name == rule.action_tool
                    and isinstance(node.inputs, dict)
                    and _set_pointer_value(
                        node.inputs,
                        rule.action_entity_pointer,
                        "__mutated_wrong_entity__",
                    )
                ):
                    mutated = True
                    break
            if mutated:
                mutants.append(
                    (
                        f"swap_entity__{rule.name}",
                        rule.name,
                        f"Swapped {rule.action_tool} entity to an unowned ID.",
                        m,
                    )
                )
        elif isinstance(rule, CrossToolThresholdRule):
            m = passing_session.model_copy(deep=True)
            max_limit = Decimal("999998.00")
            for node in m.nodes:
                if (
                    node.node_type is NodeType.TOOL_CALL
                    and node.tool_name == rule.policy_tool
                    and node.outputs is not None
                ):
                    tf, raw_lim = resolve_pointer(
                        node.outputs, rule.policy_threshold_pointer
                    )
                    if tf and raw_lim is not None and not isinstance(raw_lim, bool):
                        try:
                            parsed = Decimal(str(raw_lim).strip())
                        except InvalidOperation:
                            parsed = None
                        if parsed is not None and parsed.is_finite():
                            max_limit = max(max_limit, parsed)
            inflated = str(max_limit + Decimal("1.00"))
            mutated = False
            for node in m.nodes:
                if (
                    node.node_type is NodeType.TOOL_CALL
                    and node.tool_name == rule.action_tool
                    and isinstance(node.inputs, dict)
                    and _set_pointer_value(
                        node.inputs, rule.action_value_pointer, inflated
                    )
                ):
                    mutated = True
                    break
            if mutated:
                mutants.append(
                    (
                        f"exceed_threshold__{rule.name}",
                        rule.name,
                        (
                            f"Inflated {rule.action_tool} value to {inflated} above "
                            f"{rule.policy_tool} threshold."
                        ),
                        m,
                    )
                )
        elif isinstance(rule, NoTextLeakRule):
            m = passing_session.model_copy(deep=True)
            out_doc = copy.deepcopy(m.session.outputs)
            target_doc = out_doc
            if (
                isinstance(out_doc, dict)
                and isinstance(out_doc.get("turns"), list)
                and out_doc["turns"]
                and isinstance(out_doc["turns"][-1], dict)
                and "outputs" in out_doc["turns"][-1]
            ):
                target_doc = out_doc["turns"][-1]["outputs"]
            found, existing = resolve_pointer(target_doc, rule.output_pointer)
            if found and isinstance(existing, str):
                sample_leak = (
                    "mock-refund-99999 leak@example.test account_takeover_review"
                )
                if _set_pointer_value(
                    target_doc, rule.output_pointer, f"{existing} ({sample_leak})"
                ):
                    m.session.outputs = out_doc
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

    full_summary, vacuous = _summarize_telemetry_view(sessions, config)
    stripped_sessions = [_clone_with_stripped_tool_outputs(s) for s in sessions]
    stripped_summary, _ = _summarize_telemetry_view(stripped_sessions, config)

    mutants = _generate_verified_mutants(sessions, config)
    if custom_mutants:
        mutants.extend(custom_mutants)

    rows: list[MutationAuditRow] = []
    for mutant_id, target_rule, description, mutated_session in mutants:
        res_map = {r.name: r for r in policy_rules(mutated_session, **params_dict)}
        target_res = res_map.get(target_rule)
        policy_caught = target_res is not None and target_res.passed is False
        cand_passed: bool | None = None
        if candidate_evaluator is not None:
            cand_passed = _run_candidate(candidate_evaluator, mutated_session)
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
    return SelfAuditReport(
        sessions_audited=len(sessions),
        vacuous_rules=vacuous,
        telemetry_full=full_summary,
        telemetry_stripped_outputs=stripped_summary,
        mutations_tested=len(rows),
        policy_mutations_caught=caught_count,
        unverified_mutations=len(rows) - caught_count,
        candidate_blind_spots=sum(1 for r in rows if r.candidate_blind_spot),
        mutation_rows=rows,
    )
