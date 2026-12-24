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
"""Tests for require_evidence, when preconditions, and ChoiceQuestion decisive_at."""

import uuid
from datetime import UTC, datetime
from typing import Any

import pytest
from pydantic import ValidationError
from typesafe_sdk import ChoiceAnswer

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
from kitaru.task.evaluator import SessionView
from kitaru_typesafe_evaluator import judge as judge_module
from kitaru_typesafe_evaluator.params import ChoiceQuestion, JudgeParams
from kitaru_typesafe_evaluator.results import build_result

NOW = datetime(2026, 12, 19, tzinfo=UTC)
SESSION_ID = uuid.UUID(int=9)


def _make_session(
    *,
    tool_calls: list[tuple[str, dict[str, Any], Any]] | None = None,
    outputs: dict[str, Any] | None = None,
) -> SessionView:
    nodes = [
        SessionNodeResponse(
            id=uuid.UUID(int=idx + 10),
            session_id=SESSION_ID,
            external_id=f"tool-{idx}",
            node_type=NodeType.TOOL_CALL,
            name=name,
            tool_name=name,
            status=NodeStatus.COMPLETED,
            inputs=args,
            outputs=res,
            links=[],
            metadata={},
        )
        for idx, (name, args, res) in enumerate(tool_calls or [])
    ]
    return SessionView(
        session=SessionDetailResponse(
            id=SESSION_ID,
            owner_id=uuid.UUID(int=2),
            agent_id=uuid.UUID(int=3),
            number=1,
            origin=SessionOrigin.IMPORTED,
            status=SessionStatus.COMPLETED,
            inputs={"body": "The item is not for me."},
            outputs=outputs or {},
            llm_call_count=0,
            tool_call_count=len(nodes),
            metadata={},
            created=NOW,
            updated=NOW,
        ),
        nodes=nodes,
    )


def _tone_question(*, decisive_at: float = 0.85) -> dict[str, Any]:
    return {
        "tone": {
            "type": "choice",
            "instructions": "Judge the tone of `final_answer`.",
            "criteria": {
                "polite": "Polite and helpful reply",
                "rude": "Hostile or blaming reply",
            },
            "pass_when": ["polite"],
            "decisive_at": decisive_at,
        }
    }


def test_require_evidence_holds_without_calling_typesafe(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    def _fail_if_called() -> Any:
        raise AssertionError(
            "TypeSafe client must not be built when evidence is missing"
        )

    monkeypatch.setattr(judge_module, "_build_client", _fail_if_called)

    # Missing customer_reply
    session = _make_session(outputs={"action": "refund"})
    results = judge_module.judge(
        session,
        require_evidence=["/final_answer/customer_reply"],
        questions=_tone_question(),
    )
    assert len(results) == 1
    assert results[0].passed is None
    assert results[0].value == "missing_evidence"
    assert "/final_answer/customer_reply" in (results[0].explanation or "")

    # Redacted customer_reply
    redacted = _make_session(
        outputs={"action": "refund", "customer_reply": "[REDACTED]"}
    )
    redacted_results = judge_module.judge(
        redacted,
        require_evidence=["/final_answer/customer_reply"],
        questions=_tone_question(),
    )
    assert redacted_results[0].passed is None
    assert redacted_results[0].value == "missing_evidence"


def test_when_precondition_skips_without_calling_typesafe(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    def _fail_if_called() -> Any:
        raise AssertionError(
            "TypeSafe client must not be built when precondition fails"
        )

    monkeypatch.setattr(judge_module, "_build_client", _fail_if_called)

    escalated = _make_session(
        tool_calls=[("escalate_to_human", {"reason": "risk"}, {"accepted": True})],
        outputs={"action": "escalate", "customer_reply": "Escalated to specialist."},
    )
    results = judge_module.judge(
        escalated,
        when={
            "any_tool_called": ["issue_refund"],
            "pointer_equals": {"/final_answer/action": "refund"},
        },
        questions=_tone_question(),
    )
    assert len(results) == 1
    assert results[0].passed is None
    assert results[0].value == "not_applicable"
    assert "issue_refund" in (results[0].explanation or "")


def test_choice_decisive_at_routes_three_zones() -> None:
    question = ChoiceQuestion(
        type="choice",
        instructions="Judge tone",
        criteria={"polite": "Warm", "rude": "Hostile"},
        pass_when=["polite"],
        decisive_at=0.85,
    )

    confident_pass = build_result(
        "tone",
        question,
        ChoiceAnswer(
            choice="polite",
            confidence=0.92,
            probabilities={"polite": 0.92, "rude": 0.08},
        ),
        "jev-1.16.0",
    )
    assert confident_pass.passed is True

    confident_fail = build_result(
        "tone",
        question,
        ChoiceAnswer(
            choice="rude",
            confidence=0.88,
            probabilities={"polite": 0.12, "rude": 0.88},
        ),
        "jev-1.16.0",
    )
    assert confident_fail.passed is False

    borderline_held = build_result(
        "tone",
        question,
        ChoiceAnswer(
            choice="polite",
            confidence=0.72,
            probabilities={"polite": 0.72, "rude": 0.28},
        ),
        "jev-1.16.0",
    )
    assert borderline_held.passed is None
    assert "held: below 0.85" in (borderline_held.explanation or "")

    # Exact threshold passes; immediately below threshold holds (no 9-digit rounding)
    exact_pass = build_result(
        "tone",
        question,
        ChoiceAnswer(
            choice="polite",
            confidence=0.85,
            probabilities={"polite": 0.85, "rude": 0.15},
        ),
        "jev-1.16.0",
    )
    assert exact_pass.passed is True

    just_below = build_result(
        "tone",
        question,
        ChoiceAnswer(
            choice="polite",
            confidence=0.8499999996,
            probabilities={"polite": 0.8499999996, "rude": 0.1500000004},
        ),
        "jev-1.16.0",
    )
    assert just_below.passed is None
    assert "0.85 · held: below 0.85" not in (just_below.explanation or "")

    near_below = build_result(
        "tone",
        question,
        ChoiceAnswer(
            choice="polite",
            confidence=0.849,
            probabilities={"polite": 0.849, "rude": 0.151},
        ),
        "jev-1.16.0",
    )
    assert near_below.passed is None
    assert "0.849" in (near_below.explanation or "")
    assert "below 0.85" in (near_below.explanation or "")


def test_invalid_json_pointers_rejected_in_params() -> None:
    with pytest.raises(ValidationError):
        JudgeParams.model_validate(
            {
                "require_evidence": ["not_a_pointer"],
                "questions": _tone_question(),
            }
        )
    with pytest.raises(ValidationError):
        JudgeParams.model_validate(
            {
                "when": {"pointer_equals": {"no_leading_slash": "refund"}},
                "questions": _tone_question(),
            }
        )
    with pytest.raises(ValidationError):
        JudgeParams.model_validate({"when": {}, "questions": _tone_question()})
    with pytest.raises(ValidationError):
        JudgeParams.model_validate({"questions": _tone_question(decisive_at=0.25)})


def test_when_checks_full_fields_while_include_narrows_state_and_validates_evidence(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    captured_states: list[dict[str, Any]] = []

    class _FakeResponse:
        def __init__(self) -> None:
            self.model = "jev-1.16.0"
            self.answers = {
                "tone": ChoiceAnswer(
                    choice="polite",
                    confidence=0.96,
                    probabilities={"polite": 0.96, "rude": 0.04},
                )
            }

    class _FakeClient:
        def __enter__(self) -> "_FakeClient":
            return self

        def __exit__(self, *args: object) -> None:
            return None

        def system_one(
            self, *, state: dict[str, Any], questions: Any, model: str | None
        ) -> _FakeResponse:
            captured_states.append(state)
            return _FakeResponse()

    monkeypatch.setattr(judge_module, "_build_client", lambda: _FakeClient())

    refund_session = _make_session(
        tool_calls=[("issue_refund", {"amount": "98.00"}, {"accepted": True})],
        outputs={"action": "refund", "customer_reply": "Refund issued!", "count": 1},
    )
    results = judge_module.judge(
        refund_session,
        include=["final_answer"],
        when={
            "any_tool_called": ["issue_refund"],
            "pointer_equals": {"/final_answer/count": 1},
        },
        require_evidence=["/final_answer/customer_reply"],
        questions=_tone_question(),
    )
    assert len(results) == 1
    assert results[0].passed is True
    assert captured_states == [
        {
            "final_answer": {
                "action": "refund",
                "customer_reply": "Refund issued!",
                "count": 1,
            }
        }
    ]

    # bool != int guard in pointer_equals (both scalar and nested dicts/lists)
    skipped = judge_module.judge(
        refund_session,
        include=["final_answer"],
        when={"pointer_equals": {"/final_answer/count": True}},
        questions=_tone_question(),
    )
    assert skipped[0].value == "not_applicable"

    nested_skipped = judge_module.judge(
        refund_session,
        include=["final_answer"],
        when={
            "pointer_equals": {
                "/final_answer": {
                    "action": "refund",
                    "customer_reply": "Refund issued!",
                    "count": True,
                }
            }
        },
        questions=_tone_question(),
    )
    assert nested_skipped[0].value == "not_applicable"

    # require_evidence referencing excluded field fails fast
    with pytest.raises(ValueError, match="require_evidence"):
        judge_module.judge(
            refund_session,
            include=["final_answer"],
            require_evidence=["/tool_calls"],
            questions=_tone_question(),
        )

    # Unknown top-level field in require_evidence or when fails fast
    with pytest.raises(ValueError, match="unknown field"):
        judge_module.judge(
            refund_session,
            require_evidence=["/unknown_field/customer_reply"],
            questions=_tone_question(),
        )
    with pytest.raises(ValueError, match="unknown field"):
        judge_module.judge(
            refund_session,
            when={"pointer_equals": {"/unknown_field/action": "refund"}},
            questions=_tone_question(),
        )
    with pytest.raises(ValidationError):
        JudgeParams.model_validate(
            {"require_evidence": [""], "questions": _tone_question()}
        )


def test_redacted_triggers_and_markers_hold_instead_of_skipping_or_passing(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    def _fail_if_called() -> Any:
        raise AssertionError("TypeSafe client must not be called")

    monkeypatch.setattr(judge_module, "_build_client", _fail_if_called)

    # Redacted trigger in when.pointer_equals holds as missing_evidence (not skipped)
    for marker in (
        "[redacted]",
        "[REDACTED]",
        "[Scrubbed]",
        "[Scrubbed due to 'email']",
        "***",
    ):
        session = _make_session(
            outputs={"action": marker, "customer_reply": "Refund issued!"}
        )
        res = judge_module.judge(
            session,
            when={"pointer_equals": {"/final_answer/action": "refund"}},
            require_evidence=["/final_answer/customer_reply"],
            questions=_tone_question(),
        )
        assert res[0].passed is None
        assert res[0].value == "missing_evidence"

        # Same markers in require_evidence hold without calling jev
        ev_session = _make_session(
            outputs={"action": "refund", "customer_reply": marker}
        )
        ev_res = judge_module.judge(
            ev_session,
            require_evidence=["/final_answer/customer_reply"],
            questions=_tone_question(),
        )
        assert ev_res[0].passed is None
        assert ev_res[0].value == "missing_evidence"

    # Missing pointer listed in both when and require_evidence holds (never drops out)
    missing_both = _make_session(outputs={"customer_reply": "Refund issued!"})
    both_res = judge_module.judge(
        missing_both,
        when={"pointer_equals": {"/final_answer/action": "refund"}},
        require_evidence=["/final_answer/action"],
        questions=_tone_question(),
    )
    assert both_res[0].value == "missing_evidence"

    # Container whose leaves are all redacted/null holds as missing_evidence
    all_redacted_container = _make_session(
        outputs={"customer_reply": "[redacted]", "note": None}
    )
    container_res = judge_module.judge(
        all_redacted_container,
        require_evidence=["/final_answer"],
        questions=_tone_question(),
    )
    assert container_res[0].value == "missing_evidence"

    # Oversized array index pointer does not raise ValueError
    huge_index = "/" + "/".join(["tool_calls", "9" * 5000, "result"])
    indexed = _make_session(
        tool_calls=[("issue_refund", {"amount": "10"}, {"ok": True})],
        outputs={"customer_reply": "Done."},
    )
    huge_ev = judge_module.judge(
        indexed,
        require_evidence=[huge_index],
        questions=_tone_question(),
    )
    assert huge_ev[0].value == "missing_evidence"


def test_narrow_evaluation_skips_unneeded_field_serialization(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    class _ExplodingObject:
        def __str__(self) -> str:
            raise AssertionError("Unselected model_messages must not be serialized")

    llm_node = SessionNodeResponse(
        id=uuid.UUID(int=99),
        session_id=SESSION_ID,
        external_id="llm-1",
        node_type=NodeType.LLM_CALL,
        name="llm",
        status=NodeStatus.COMPLETED,
        inputs={"bad": _ExplodingObject()},
        outputs={"ok": True},
        links=[],
        metadata={},
    )
    session = _make_session(
        outputs={"customer_reply": "Thanks!", "zero": 0, "ok": False}
    )
    session.nodes.append(llm_node)

    class _FakeResponse:
        def __init__(self) -> None:
            self.model = "jev-1.16.0"
            self.answers = {
                "tone": ChoiceAnswer(
                    choice="polite",
                    confidence=0.95,
                    probabilities={"polite": 0.95, "rude": 0.05},
                )
            }

    class _FakeClient:
        def __enter__(self) -> "_FakeClient":
            return self

        def __exit__(self, *args: object) -> None:
            return None

        def system_one(self, **kwargs: Any) -> _FakeResponse:
            return _FakeResponse()

    monkeypatch.setattr(judge_module, "_build_client", lambda: _FakeClient())
    res = judge_module.judge(
        session,
        include=["final_answer"],
        require_evidence=["/final_answer/zero", "/final_answer/ok"],
        questions=_tone_question(),
    )
    assert res[0].passed is True
