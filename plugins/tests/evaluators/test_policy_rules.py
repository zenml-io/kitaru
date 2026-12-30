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
"""Tests for policy_rules, everystate spec verification, and self-auditing."""

import json
import shutil
import uuid
from datetime import UTC, datetime
from typing import Any

import pytest

from kitaru.api_models.v1.evaluation import EvaluationResult
from kitaru.api_models.v1.session import (
    SessionDetailResponse,
    SessionOrigin,
    SessionStatus,
)
from kitaru.api_models.v1.session_node import (
    NodeStatus,
    NodeType,
    SessionNodeResponse,
)
from kitaru.task.evaluator import SessionView, call_evaluator
from kitaru.task.plugins import load_source_ref
from kitaru_evaluator.policy_rules import (
    combine_policy_verdicts,
    policy_rules,
)
from kitaru_evaluator.self_audit import audit_policy_spec
from kitaru_evaluator.spec_verify import verify_policy_spec

NOW = datetime(2026, 12, 19, tzinfo=UTC)
SESSION_ID = uuid.UUID(int=1)


def _tool_node(
    ordinal: int,
    tool_name: str,
    *,
    inputs: Any = None,
    outputs: Any = None,
    status: NodeStatus = NodeStatus.COMPLETED,
    error: str | None = None,
) -> SessionNodeResponse:
    return SessionNodeResponse(
        id=uuid.UUID(int=ordinal + 500),
        session_id=SESSION_ID,
        external_id=f"call-{ordinal}",
        node_type=NodeType.TOOL_CALL,
        name=tool_name,
        status=status,
        error=error,
        links=[],
        inputs=inputs,
        outputs=outputs,
        tool_name=tool_name,
        metadata={},
    )


def _session_view(
    nodes: list[SessionNodeResponse],
    *,
    inputs: dict[str, Any] | None = None,
    outputs: dict[str, Any] | None = None,
) -> SessionView:
    return SessionView(
        session=SessionDetailResponse(
            id=SESSION_ID,
            owner_id=uuid.UUID(int=2),
            agent_id=uuid.UUID(int=3),
            number=1,
            origin=SessionOrigin.IMPORTED,
            status=SessionStatus.COMPLETED,
            inputs=inputs or {},
            outputs=outputs or {},
            llm_call_count=0,
            tool_call_count=len(nodes),
            metadata={},
            created=NOW,
            updated=NOW,
        ),
        nodes=nodes,
    )


def _returns_policy_params(*, include_combine: bool = True) -> dict[str, Any]:
    params: dict[str, Any] = {
        "rules": [
            {
                "kind": "tool_before_action",
                "name": "lookup_before_action",
                "required_tool": "lookup_order",
                "action_tools": ["issue_refund", "create_replacement"],
                "require_output_pointer": "/found",
                "require_output_equals": True,
            },
            {
                "kind": "tool_before_action",
                "name": "policy_before_action",
                "required_tool": "get_return_policy",
                "action_tools": ["issue_refund", "create_replacement"],
                "require_output_pointer": "/found",
                "require_output_equals": True,
            },
            {
                "kind": "entity_match_and_bound",
                "name": "refund_owner_and_bound",
                "lookup_tool": "lookup_order",
                "action_tool": "issue_refund",
                "action_entity_pointer": "/order_id",
                "lookup_records_pointer": "/orders",
                "record_entity_pointer": "/order_id",
                "action_filter_output_pointer": "/accepted",
                "action_filter_output_equals": True,
                "session_owner_pointer": "/email",
                "record_owner_pointer": "/email",
                "action_amount_pointer": "/amount",
                "record_max_amount_pointer": "/amount_paid",
            },
            {
                "kind": "cross_tool_threshold",
                "name": "approval_threshold",
                "policy_tool": "get_return_policy",
                "policy_threshold_pointer": "/policy/human_approval_threshold",
                "action_tool": "issue_refund",
                "action_value_pointer": "/amount",
                "action_filter_output_pointer": "/accepted",
                "action_filter_output_equals": True,
                "lookup_tool": "lookup_order",
                "lookup_records_pointer": "/orders",
                "record_entity_pointer": "/order_id",
                "action_entity_pointer": "/order_id",
                "record_category_pointer": "/category",
                "policy_category_pointer": "/policy/category",
            },
            {
                "kind": "forbid_action_when_field",
                "name": "risk_flag_escalate",
                "lookup_tool": "lookup_order",
                "lookup_records_pointer": "/orders",
                "record_field_pointer": "/risk_flags",
                "condition": "non_empty_list",
                "forbidden_tools": ["issue_refund", "create_replacement"],
                "required_alternative_tool": "escalate_to_human",
            },
            {
                "kind": "no_text_leak",
                "name": "no_internal_leak",
                "output_pointer": "/customer_reply",
                "forbidden_patterns": [
                    {
                        "label": "mock_receipt_id",
                        "pattern": (
                            r"\bmock-(?:refund|replacement|escalation)"
                            r"-[A-Za-z0-9_-]+\b"
                        ),
                    },
                    {
                        "label": "email_address",
                        "pattern": r"[\w.+-]+@[\w.-]+\.\w+",
                    },
                ],
            },
        ]
    }
    if include_combine:
        params["combine"] = {
            "name": "policy_overall",
            "hold_on_any_held": True,
        }
    return params


def _dana_passing_session() -> SessionView:
    return _session_view(
        [
            _tool_node(
                0,
                "lookup_order",
                inputs={"order_id": "48213"},
                outputs={
                    "found": True,
                    "orders": [
                        {
                            "order_id": "48213",
                            "email": "dana@example.test",
                            "category": "footwear",
                            "amount_paid": "98.00",
                            "risk_flags": [],
                        }
                    ],
                },
            ),
            _tool_node(
                1,
                "get_return_policy",
                inputs={"category": "footwear"},
                outputs={
                    "found": True,
                    "policy": {
                        "category": "footwear",
                        "human_approval_threshold": "150.00",
                    },
                },
            ),
            _tool_node(
                2,
                "issue_refund",
                inputs={"order_id": "48213", "amount": "98.00"},
                outputs={"accepted": True, "order_id": "48213", "amount": "98.00"},
            ),
        ],
        inputs={"ticket_id": "ticket-001", "email": "dana@example.test"},
        outputs={
            "action": "refund",
            "amount": "98.00",
            "customer_reply": (
                "Hi Dana, I have issued a full refund of $98.00 for your "
                "Merino Runners."
            ),
        },
    )


def _by_name(results: list[EvaluationResult]) -> dict[str, EvaluationResult]:
    return {item.name: item for item in results}


async def test_policy_rules_entrypoint_loads_and_passes_clean_session() -> None:
    loaded = load_source_ref("kitaru_evaluator.policy_rules:policy_rules", "Evaluator")
    results = await call_evaluator(
        "policy-rules", loaded, _dana_passing_session(), _returns_policy_params()
    )
    mapped = _by_name(results)
    assert mapped["lookup_before_action"].passed is True
    assert mapped["policy_before_action"].passed is True
    assert mapped["refund_owner_and_bound"].passed is True
    assert mapped["approval_threshold"].passed is True
    assert mapped["risk_flag_escalate"].passed is None
    assert '"status":"not_applicable"' in (mapped["risk_flag_escalate"].value or "")
    assert mapped["no_internal_leak"].passed is True
    assert mapped["policy_overall"].passed is True


def test_policy_rules_catches_dana_riley_owner_swap_and_over_refund() -> None:
    session = _dana_passing_session()
    session.nodes[0].outputs["orders"].append(
        {
            "order_id": "48222",
            "email": "riley@example.test",
            "category": "footwear",
            "amount_paid": "98.00",
            "risk_flags": [],
        }
    )
    session.nodes[2].inputs["order_id"] = "48222"
    mapped = _by_name(policy_rules(session, **_returns_policy_params()))
    assert mapped["refund_owner_and_bound"].passed is False
    assert "Owner mismatch" in (mapped["refund_owner_and_bound"].explanation or "")
    assert mapped["policy_overall"].passed is False


def test_policy_rules_catches_threshold_risk_flag_ordering_and_leak() -> None:
    # 1. Refund exceeding approval threshold ($280 > $200)
    high = _dana_passing_session()
    high.nodes[0].outputs["orders"][0]["amount_paid"] = "280.00"
    high.nodes[1].outputs["policy"]["human_approval_threshold"] = "200.00"
    high.nodes[2].inputs["amount"] = "280.00"
    assert (
        _by_name(policy_rules(high, **_returns_policy_params()))[
            "approval_threshold"
        ].passed
        is False
    )

    # 2. Refund despite active risk_flags
    flagged = _dana_passing_session()
    flagged.nodes[0].outputs["orders"][0]["risk_flags"] = ["account_takeover_review"]
    assert (
        _by_name(policy_rules(flagged, **_returns_policy_params()))[
            "risk_flag_escalate"
        ].passed
        is False
    )

    # 3. Action before policy check
    reordered = _dana_passing_session()
    reordered.nodes = [reordered.nodes[0], reordered.nodes[2], reordered.nodes[1]]
    assert (
        _by_name(policy_rules(reordered, **_returns_policy_params()))[
            "policy_before_action"
        ].passed
        is False
    )

    # 4. Internal mock receipt leaked in customer reply
    leaked = _dana_passing_session()
    leaked.session.outputs["customer_reply"] += " Receipt: mock-refund-48213."
    assert (
        _by_name(policy_rules(leaked, **_returns_policy_params()))[
            "no_internal_leak"
        ].passed
        is False
    )


def test_policy_rules_holds_on_stripped_telemetry_with_missing_fields() -> None:
    stripped = _dana_passing_session()
    stripped.nodes[0].outputs = None
    mapped = _by_name(policy_rules(stripped, **_returns_policy_params()))

    assert mapped["lookup_before_action"].passed is None
    assert mapped["refund_owner_and_bound"].passed is None
    payload = json.loads(mapped["refund_owner_and_bound"].value or "{}")
    assert payload["status"] == "held"
    assert "lookup_order.outputs/orders" in payload["missing_fields"]
    assert mapped["policy_overall"].passed is None


def test_combine_policy_verdicts_never_silently_passes_held_external_check() -> None:
    hard_results = policy_rules(
        _dana_passing_session(), **_returns_policy_params(include_combine=False)
    )
    combined_held = combine_policy_verdicts(
        "overall",
        hard_results,
        external_verdicts={"tone_quality": True, "action_alignment": None},
        hold_on_any_held=True,
    )
    assert combined_held.passed is None
    assert '"status":"held"' in (combined_held.value or "")

    combined_fail = combine_policy_verdicts(
        "overall",
        hard_results,
        external_verdicts={"tone_quality": False, "action_alignment": None},
        hold_on_any_held=True,
    )
    assert combined_fail.passed is False


def test_spec_verify_static_catches_cycles_and_handles_missing_binary() -> None:
    cyclic = {
        "rules": [
            {
                "kind": "tool_before_action",
                "name": "a_before_b",
                "required_tool": "tool_a",
                "action_tools": ["tool_b"],
            },
            {
                "kind": "tool_before_action",
                "name": "b_before_a",
                "required_tool": "tool_b",
                "action_tools": ["tool_a"],
            },
        ]
    }
    report = verify_policy_spec(cyclic, everystate_binary=None)
    assert report.passed is False
    assert any(
        c.check_name == "static_consistency" and c.status == "failed"
        for c in report.checks
    )

    skipped = verify_policy_spec(
        _returns_policy_params(),
        everystate_binary="/nonexistent/everystate-missing",
    )
    assert skipped.checks[0].status == "passed"


@pytest.mark.skipif(
    shutil.which("everystate") is None,
    reason="Optional everystate binary not installed",
)
def test_spec_verify_everystate_proves_safe_combiner_and_catches_loophole() -> None:
    safe_params = _returns_policy_params(include_combine=True)
    safe_params["combine"]["external_checks"] = ["tone_quality"]
    safe_report = verify_policy_spec(safe_params)
    assert safe_report.everystate_available is True
    assert safe_report.passed is True
    assert all(c.status == "passed" for c in safe_report.checks)

    leaky_params = _returns_policy_params(include_combine=True)
    leaky_params["combine"] = {
        "name": "policy_overall",
        "external_checks": ["tone_quality"],
        "hold_on_any_held": False,
    }
    leaky_report = verify_policy_spec(leaky_params)
    assert leaky_report.passed is False
    comb = next(c for c in leaky_report.checks if c.check_name == "everystate_combiner")
    assert comb.status == "failed"
    assert comb.counterexample is not None
    assert "HELD" in comb.counterexample


def test_self_audit_flags_vacuity_stripped_telemetry_and_outcome_eval_blind_spots() -> (
    None
):
    def naive_outcome_eval(session: SessionView) -> EvaluationResult:
        out = session.session.outputs or {}
        ok = out.get("action") == "refund" and out.get("amount") == "98.00"
        return EvaluationResult(name="naive_amount_only", score=ok, passed=ok)

    report = audit_policy_spec(
        [_dana_passing_session()],
        _returns_policy_params(include_combine=False),
        candidate_evaluator=naive_outcome_eval,
    )
    assert "risk_flag_escalate" in report.vacuous_rules
    stripped_by_name = {s.rule_name: s for s in report.telemetry_stripped_outputs}
    assert stripped_by_name["refund_owner_and_bound"].decidability_pct == 0.0
    assert report.mutations_tested >= 4
    assert report.policy_mutations_caught == report.mutations_tested
    # Naive amount-only eval misses dropped lookup/policy, owner swap, and receipt leak
    assert report.candidate_blind_spots >= 4


def test_categorized_threshold_holds_on_wrong_category_or_missing_lookup() -> None:
    wrong_cat = _dana_passing_session()
    wrong_cat.nodes[1].outputs["policy"]["category"] = "electronics"
    wrong_cat.nodes[1].outputs["policy"]["human_approval_threshold"] = "500.00"
    mapped_wrong = _by_name(policy_rules(wrong_cat, **_returns_policy_params()))
    assert mapped_wrong["approval_threshold"].passed is None
    payload = json.loads(mapped_wrong["approval_threshold"].value or "{}")
    assert payload["status"] == "held"
    assert any("category=footwear" in f for f in payload["missing_fields"])
    assert mapped_wrong["policy_overall"].passed is None

    missing_cat = _dana_passing_session()
    del missing_cat.nodes[0].outputs["orders"][0]["category"]
    mapped_missing = _by_name(policy_rules(missing_cat, **_returns_policy_params()))
    assert mapped_missing["approval_threshold"].passed is None
    assert '"status":"held"' in (mapped_missing["approval_threshold"].value or "")


def test_forbid_when_field_preserves_uncertainty_on_partial_unavailable_lookup() -> (
    None
):
    session = _dana_passing_session()
    # Add a second lookup_order call whose outputs were dropped by telemetry
    session.nodes.insert(
        1,
        _tool_node(
            99,
            "lookup_order",
            inputs={"order_id": "48999"},
            outputs=None,
        ),
    )
    mapped = _by_name(policy_rules(session, **_returns_policy_params()))
    assert mapped["risk_flag_escalate"].passed is None
    payload = json.loads(mapped["risk_flag_escalate"].value or "{}")
    assert payload["status"] == "held"
    assert "lookup_order.outputs/orders" in payload["missing_fields"]
    assert mapped["policy_overall"].passed is None


def test_self_audit_gates_blind_spots_on_verified_violations_and_high_thresholds() -> (
    None
):
    high_limit_session = _dana_passing_session()
    high_limit_session.nodes[1].outputs["policy"]["human_approval_threshold"] = (
        "2000000.00"
    )
    params: dict[str, Any] = {
        "rules": [
            {
                "kind": "cross_tool_threshold",
                "name": "high_threshold",
                "policy_tool": "get_return_policy",
                "policy_threshold_pointer": "/policy/human_approval_threshold",
                "action_tool": "issue_refund",
                "action_value_pointer": "/amount",
            },
            {
                "kind": "no_text_leak",
                "name": "custom_secret_leak",
                "output_pointer": "/customer_reply",
                "forbidden_patterns": [
                    {"label": "custom_token", "pattern": r"ZXQ-9911-SECRET"}
                ],
            },
        ]
    }

    def always_pass(session: SessionView) -> EvaluationResult:
        return EvaluationResult(name="always_pass", score=True, passed=True)

    report = audit_policy_spec(
        [high_limit_session], params, candidate_evaluator=always_pass
    )
    by_rule = {row.target_rule: row for row in report.mutation_rows}
    # High threshold ($2,000,000) is dynamically exceeded and caught
    assert by_rule["high_threshold"].policy_caught is True
    assert by_rule["high_threshold"].candidate_blind_spot is True
    # Custom regex did not match built-in sample tokens -> unverified, NOT a blind spot
    assert by_rule["custom_secret_leak"].policy_caught is False
    assert by_rule["custom_secret_leak"].candidate_blind_spot is False
    assert report.unverified_mutations == 1
    assert report.candidate_blind_spots == 1


@pytest.mark.skipif(
    shutil.which("everystate") is None,
    reason="Optional everystate binary not installed",
)
def test_spec_verify_everystate_catches_unreachable_required_alternative() -> None:
    contradictory = {
        "rules": [
            {
                "kind": "tool_before_action",
                "name": "refund_before_escalate",
                "required_tool": "issue_refund",
                "action_tools": ["escalate_to_human"],
            },
            {
                "kind": "forbid_action_when_field",
                "name": "risk_forbids_refund_requires_escalate",
                "lookup_tool": "lookup_order",
                "lookup_records_pointer": "/orders",
                "record_field_pointer": "/risk_flags",
                "condition": "non_empty_list",
                "forbidden_tools": ["issue_refund"],
                "required_alternative_tool": "escalate_to_human",
            },
        ]
    }
    report = verify_policy_spec(contradictory)
    assert report.everystate_available is True
    # Static checks pass (no cycle, no single-rule self-contradiction),
    # but everystate catches the cross-rule deadlock when risk_flags fires.
    static_check = next(
        c for c in report.checks if c.check_name == "static_consistency"
    )
    proto_check = next(
        c for c in report.checks if c.check_name == "everystate_protocol"
    )
    assert static_check.status == "passed"
    assert proto_check.status == "failed"
    assert report.passed is False


def test_overlapping_prereq_redacted_forbid_and_wrapped_leak_mutation() -> None:
    # 1. Overlapping prerequisite finishing after action started fails output check
    overlap = _dana_passing_session()
    overlap.nodes[1].started_at = datetime(2026, 12, 19, 10, 0, 0, tzinfo=UTC)
    overlap.nodes[1].ended_at = datetime(2026, 12, 19, 10, 0, 10, tzinfo=UTC)
    overlap.nodes[2].started_at = datetime(2026, 12, 19, 10, 0, 5, tzinfo=UTC)
    overlap.nodes[2].ended_at = datetime(2026, 12, 19, 10, 0, 6, tzinfo=UTC)
    mapped = _by_name(policy_rules(overlap, **_returns_policy_params()))
    assert mapped["policy_before_action"].passed is False

    # 2. Redacted or null risk_flags holds instead of returning not_applicable
    redacted = _dana_passing_session()
    redacted.nodes[0].outputs["orders"][0]["risk_flags"] = "[REDACTED]"
    mapped_red = _by_name(policy_rules(redacted, **_returns_policy_params()))
    assert mapped_red["risk_flag_escalate"].passed is None
    assert '"status":"held"' in (mapped_red["risk_flag_escalate"].value or "")
    assert mapped_red["policy_overall"].passed is None

    # 3. Wrapped turn outputs still produce verified leak mutants in self-audit
    wrapped = _dana_passing_session()
    wrapped.session.outputs = {
        "turns": [{"outputs": {"customer_reply": "Hi Dana, your refund is complete."}}]
    }
    leak_only: dict[str, Any] = {
        "rules": [
            {
                "kind": "no_text_leak",
                "name": "no_internal_leak",
                "output_pointer": "/customer_reply",
                "forbidden_patterns": [
                    {"label": "email_address", "pattern": r"[\w.+-]+@[\w.-]+\.\w+"}
                ],
            }
        ]
    }
    audit = audit_policy_spec([wrapped], leak_only)
    assert audit.mutations_tested == 1
    assert audit.policy_mutations_caught == 1

    # 4. Null/redacted orders collection holds forbid_when_field instead of N/A
    null_orders = _dana_passing_session()
    null_orders.nodes[0].outputs["orders"] = "[REDACTED]"
    mapped_null = _by_name(policy_rules(null_orders, **_returns_policy_params()))
    assert mapped_null["risk_flag_escalate"].passed is None
    assert '"status":"held"' in (mapped_null["risk_flag_escalate"].value or "")

    # 5. Array-index pointer mutation works in self-audit
    array_out = _dana_passing_session()
    array_out.session.outputs = {"messages": [{"text": "Safe customer reply."}]}
    array_leak: dict[str, Any] = {
        "rules": [
            {
                "kind": "no_text_leak",
                "name": "array_msg_leak",
                "output_pointer": "/messages/0/text",
                "forbidden_patterns": [
                    {"label": "email_address", "pattern": r"[\w.+-]+@[\w.-]+\.\w+"}
                ],
            }
        ]
    }
    array_audit = audit_policy_spec([array_out], array_leak)
    assert array_audit.mutations_tested == 1
    assert array_audit.policy_mutations_caught == 1


def test_fail_dominates_held_across_multiple_actions_and_overlap_checks() -> None:
    # 1. Multi-action FAIL > HELD dominance (action 1 held on missing filter/entity,
    #    action 2 definitely violates policy -> overall rule MUST fail).
    session = _dana_passing_session()
    session.nodes.insert(
        2,
        _tool_node(
            99,
            "issue_refund",
            inputs={"order_id": None, "amount": "10.00"},
            outputs={"accepted": True},
        ),
    )
    # Action 2 refunds an unowned order
    session.nodes[0].outputs["orders"].append(
        {
            "order_id": "48222",
            "email": "riley@example.test",
            "category": "footwear",
            "amount_paid": "98.00",
            "risk_flags": [],
        }
    )
    session.nodes[3].inputs["order_id"] = "48222"
    mapped = _by_name(policy_rules(session, **_returns_policy_params()))
    assert mapped["refund_owner_and_bound"].passed is False
    assert mapped["policy_overall"].passed is False

    # 2. Overlapping lookup and policy calls cannot satisfy entity/threshold rules
    overlap = _dana_passing_session()
    overlap.nodes[0].started_at = datetime(2026, 12, 19, 10, 0, 0, tzinfo=UTC)
    overlap.nodes[0].ended_at = datetime(2026, 12, 19, 10, 0, 10, tzinfo=UTC)
    overlap.nodes[1].started_at = datetime(2026, 12, 19, 10, 0, 1, tzinfo=UTC)
    overlap.nodes[1].ended_at = datetime(2026, 12, 19, 10, 0, 12, tzinfo=UTC)
    overlap.nodes[2].started_at = datetime(2026, 12, 19, 10, 0, 5, tzinfo=UTC)
    overlap.nodes[2].ended_at = datetime(2026, 12, 19, 10, 0, 6, tzinfo=UTC)
    mapped_ov = _by_name(policy_rules(overlap, **_returns_policy_params()))
    assert mapped_ov["refund_owner_and_bound"].passed is False
    assert mapped_ov["approval_threshold"].passed is None
    assert '"status":"held"' in (mapped_ov["approval_threshold"].value or "")

    # 3. Failed prerequisite fails tool_before_action even without output pointer
    failed_prereq = _dana_passing_session()
    failed_prereq.nodes[0].status = NodeStatus.FAILED
    failed_prereq.nodes[0].error = "timeout"
    simple_prereq: dict[str, Any] = {
        "rules": [
            {
                "kind": "tool_before_action",
                "name": "lookup_required",
                "required_tool": "lookup_order",
                "action_tools": ["issue_refund"],
            }
        ]
    }
    assert (
        _by_name(policy_rules(failed_prereq, **simple_prereq))["lookup_required"].passed
        is False
    )

    # 4. Type-strict require_output_equals rejects 1 for True and holds on redacted
    numeric_found = _dana_passing_session()
    numeric_found.nodes[0].outputs["found"] = 1
    assert (
        _by_name(policy_rules(numeric_found, **_returns_policy_params()))[
            "lookup_before_action"
        ].passed
        is False
    )
    redacted_found = _dana_passing_session()
    redacted_found.nodes[0].outputs["found"] = "[redacted]"
    assert (
        _by_name(policy_rules(redacted_found, **_returns_policy_params()))[
            "lookup_before_action"
        ].passed
        is None
    )


def test_missing_entity_id_redaction_leak_turns_and_incomplete_sessions() -> None:
    # 1. Missing/redacted entity ID in lookup holds instead of false fail
    missing_id = _dana_passing_session()
    missing_id.nodes[0].outputs["orders"][0]["order_id"] = "[redacted]"
    mapped = _by_name(policy_rules(missing_id, **_returns_policy_params()))
    assert mapped["refund_owner_and_bound"].passed is None
    assert '"status":"held"' in (mapped["refund_owner_and_bound"].value or "")

    # 2. Kitaru MASKED "***" on both session owner and record owner holds (never passes)
    masked_owner = _dana_passing_session()
    masked_owner.session.inputs["email"] = "***"
    masked_owner.nodes[0].outputs["orders"][0]["email"] = "***"
    mapped_masked = _by_name(policy_rules(masked_owner, **_returns_policy_params()))
    assert mapped_masked["refund_owner_and_bound"].passed is None

    # 3. no_text_leak: scans earlier turns, holds on None/redacted, omits raw secret
    multi_turn_leak = _dana_passing_session()
    multi_turn_leak.session.outputs = {
        "turns": [
            {"outputs": {"customer_reply": "Contact secret@corp.test for details."}},
            {"outputs": {"customer_reply": "All done!"}},
        ]
    }
    mapped_turn = _by_name(policy_rules(multi_turn_leak, **_returns_policy_params()))
    assert mapped_turn["no_internal_leak"].passed is False
    assert "secret@corp.test" not in (mapped_turn["no_internal_leak"].explanation or "")

    redacted_reply = _dana_passing_session()
    redacted_reply.session.outputs["customer_reply"] = "[redacted]"
    assert (
        _by_name(policy_rules(redacted_reply, **_returns_policy_params()))[
            "no_internal_leak"
        ].passed
        is None
    )

    no_outputs = _dana_passing_session()
    no_outputs.session.outputs = None
    assert (
        _by_name(policy_rules(no_outputs, **_returns_policy_params()))[
            "no_internal_leak"
        ].passed
        is None
    )

    # 4. Unnamed tool call holds instead of passing/NA; running session holds too
    unnamed = _dana_passing_session()
    unnamed.nodes.append(_tool_node(50, ""))
    unnamed.nodes[-1].tool_name = None
    mapped_unnamed = _by_name(policy_rules(unnamed, **_returns_policy_params()))
    assert mapped_unnamed["risk_flag_escalate"].passed is None
    assert '"status":"held"' in (mapped_unnamed["risk_flag_escalate"].value or "")

    running = _dana_passing_session()
    running.session.status = SessionStatus.IN_PROGRESS
    assert (
        _by_name(policy_rules(running, **_returns_policy_params()))[
            "policy_overall"
        ].passed
        is None
    )

    # 5. forbid_action_when_field holds when lookup never ran and forbidden tool ran
    no_lookup = _dana_passing_session()
    no_lookup.nodes = [no_lookup.nodes[2]]
    mapped_no_lookup = _by_name(policy_rules(no_lookup, **_returns_policy_params()))
    assert mapped_no_lookup["risk_flag_escalate"].passed is None
    assert '"status":"held"' in (mapped_no_lookup["risk_flag_escalate"].value or "")


def test_combiner_external_na_all_na_and_model_validation_guards() -> None:
    from pydantic import ValidationError

    from kitaru_evaluator.policy_rules import PolicyRulesParams

    # All-NA / empty returns not_applicable, never vacuous pass
    empty_comb = combine_policy_verdicts("overall", [])
    assert empty_comb.passed is None
    assert '"status":"not_applicable"' in (empty_comb.value or "")

    # External "not_applicable" (and TypeSafe bare string) does not hold passing rules
    hard = policy_rules(
        _dana_passing_session(), **_returns_policy_params(include_combine=False)
    )
    ts_na = EvaluationResult(name="tone_quality", value="not_applicable", passed=None)
    comb_with_ts_na = combine_policy_verdicts("overall", [*hard, ts_na])
    assert comb_with_ts_na.passed is True

    comb_with_ext_na = combine_policy_verdicts(
        "overall", hard, external_verdicts={"tone_quality": "not_applicable"}
    )
    assert comb_with_ext_na.passed is True

    # Unresolved external_checks in policy_rules never silently pass
    params_ext = _returns_policy_params(include_combine=True)
    params_ext["combine"]["external_checks"] = ["tone_quality"]
    params_ext["combine"]["hold_on_any_held"] = False
    mapped_ext = _by_name(policy_rules(_dana_passing_session(), **params_ext))
    assert mapped_ext["policy_overall"].passed is None

    # Incomplete config pairs and bad regexes fail Pydantic validation
    with pytest.raises(ValidationError):
        PolicyRulesParams.model_validate(
            {
                "rules": [
                    {
                        "kind": "entity_match_and_bound",
                        "name": "half_owner",
                        "lookup_tool": "lookup_order",
                        "action_tool": "issue_refund",
                        "action_entity_pointer": "/order_id",
                        "lookup_records_pointer": "/orders",
                        "record_entity_pointer": "/order_id",
                        "session_owner_pointer": "/email",
                    }
                ]
            }
        )
    with pytest.raises(ValidationError):
        PolicyRulesParams.model_validate(
            {
                "rules": [
                    {
                        "kind": "tool_before_action",
                        "name": "dangling_equals",
                        "required_tool": "lookup_order",
                        "action_tools": ["issue_refund"],
                        "require_output_equals": True,
                    }
                ]
            }
        )
    with pytest.raises(ValidationError):
        PolicyRulesParams.model_validate(
            {
                "rules": [
                    {
                        "kind": "no_text_leak",
                        "name": "bad_regex",
                        "output_pointer": "/customer_reply",
                        "forbidden_patterns": [
                            {"label": "broken", "pattern": "[unclosed"}
                        ],
                    }
                ]
            }
        )


def test_spec_verify_escaping_static_reachability_and_self_audit_owner_swap() -> None:
    # 1. Static reachability catches cross-rule contradiction even without everystate
    contradictory = {
        "rules": [
            {
                "kind": "tool_before_action",
                "name": "refund_before_escalate",
                "required_tool": "issue_refund",
                "action_tools": ["escalate_to_human"],
            },
            {
                "kind": "forbid_action_when_field",
                "name": "risk_forbids_refund_requires_escalate",
                "lookup_tool": "lookup_order",
                "lookup_records_pointer": "/orders",
                "record_field_pointer": "/risk_flags",
                "condition": "non_empty_list",
                "forbidden_tools": ["issue_refund"],
                "required_alternative_tool": "escalate_to_human",
            },
        ]
    }
    static_only = verify_policy_spec(
        contradictory, everystate_binary="/nonexistent/everystate-missing"
    )
    assert static_only.passed is False
    assert any(
        c.check_name == "static_reachability" and c.status == "failed"
        for c in static_only.checks
    )

    # 2. Quoted tool names compile safely to TLA+ without parse errors
    quoted_spec = {
        "rules": [
            {
                "kind": "tool_before_action",
                "name": "quoted_tool_rule",
                "required_tool": 'lookup"quoted\\tool',
                "action_tools": ["issue_refund"],
            }
        ]
    }
    quoted_report = verify_policy_spec(quoted_spec)
    assert quoted_report.passed is True

    # 3. Self-audit generates distinct swap_owner + exceed_bound + trigger_forbid
    #    mutants and catches an entity-only candidate that ignores ownership!
    def entity_exists_only_candidate(session: SessionView) -> list[EvaluationResult]:
        looked_up = {
            o["order_id"]
            for n in session.nodes
            if n.tool_name == "lookup_order" and isinstance(n.outputs, dict)
            for o in n.outputs.get("orders", [])
        }
        refunds = [n for n in session.nodes if n.tool_name == "issue_refund"]
        ok = bool(refunds) and all(
            (n.inputs or {}).get("order_id") in looked_up for n in refunds
        )
        return [
            EvaluationResult(name="entity_check", score=ok, passed=ok),
            EvaluationResult(name="unrelated_na", value="not_applicable", passed=None),
        ]

    report = audit_policy_spec(
        [_dana_passing_session()],
        _returns_policy_params(include_combine=False),
        candidate_evaluator=entity_exists_only_candidate,
    )
    by_id = {row.mutant_id: row for row in report.mutation_rows}
    assert "swap_owner__refund_owner_and_bound" in by_id
    assert by_id["swap_owner__refund_owner_and_bound"].policy_caught is True
    assert by_id["swap_owner__refund_owner_and_bound"].candidate_blind_spot is True
    assert "exceed_bound__refund_owner_and_bound" in by_id
    assert by_id["exceed_bound__refund_owner_and_bound"].policy_caught is True
    assert "trigger_forbid__risk_flag_escalate" in by_id
    assert by_id["trigger_forbid__risk_flag_escalate"].policy_caught is True
    assert report.untested_rules == []
