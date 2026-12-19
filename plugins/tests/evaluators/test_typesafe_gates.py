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
    assert "held: confidence=0.72 is below 0.85" in (borderline_held.explanation or "")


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
