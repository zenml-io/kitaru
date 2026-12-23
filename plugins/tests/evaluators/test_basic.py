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
"""Tests for the starting-point evaluator plugins."""

import uuid
from datetime import UTC, datetime, timedelta
from decimal import Decimal, localcontext
from typing import Any

import pytest

from kitaru.api_models.v1.evaluation import EvaluationDataType
from kitaru.api_models.v1.session import (
    SessionDetailResponse,
    SessionStatus,
    TokenUsage,
)
from kitaru.api_models.v1.session_node import NodeType, SessionNodeResponse
from kitaru.task.evaluator import SessionView
from kitaru_evaluator.basic import cost, latency, tool_call_patterns


def _view(**session_fields: Any) -> SessionView:
    return SessionView(
        session=SessionDetailResponse.model_construct(**session_fields),
        nodes=[],
    )


def test_latency_reports_elapsed_seconds() -> None:
    """Use session timestamps for the latency signal."""
    started_at = datetime(2026, 8, 4, tzinfo=UTC)
    result = latency(
        _view(started_at=started_at, ended_at=started_at + timedelta(seconds=2.5))
    )

    assert result.name == "latency_seconds"
    assert result.score == 2.5
    assert result.min_score == 0.0
    assert result.max_score is None


def test_cost_reports_session_rollup() -> None:
    """Use the session cost rollup for the cost signal."""
    result = cost(_view(cost=Decimal("0.0125")))

    assert result.name == "cost"
    assert result.score == 0.0125
    assert result.min_score == 0.0
    assert result.max_score is None


def test_cost_uses_root_span_when_llm_cost_is_missing() -> None:
    """Use an explicit aggregate root cost when call costs are unavailable."""
    root_id = uuid.uuid4()
    view = _view(cost=Decimal("0.02"))
    view.nodes = [
        SessionNodeResponse.model_construct(
            id=root_id,
            node_type=NodeType.SPAN,
            parent_external_id=None,
            name="agent run",
            cost=Decimal("0.0125"),
        ),
        SessionNodeResponse.model_construct(
            node_type=NodeType.LLM_CALL,
            parent_external_id="root_id",
            name="model request",
            cost=None,
        ),
    ]

    result = cost(view)

    assert result.score == 0.0125


def test_cost_prefers_call_costs_over_aggregate_root() -> None:
    """Do not count a root aggregate in addition to complete call costs."""
    root_id = uuid.uuid4()
    view = _view(cost=Decimal("0.065"))
    view.nodes = [
        SessionNodeResponse.model_construct(
            id=root_id,
            node_type=NodeType.SPAN,
            parent_external_id=None,
            name="agent run",
            cost=Decimal("0.04"),
        ),
        SessionNodeResponse.model_construct(
            node_type=NodeType.LLM_CALL,
            parent_external_id="root_id",
            name="first model request",
            cost=Decimal("0.01"),
        ),
        SessionNodeResponse.model_construct(
            node_type=NodeType.LLM_CALL,
            parent_external_id="root_id",
            name="second model request",
            cost=Decimal("0.015"),
        ),
    ]

    result = cost(view)

    assert result.score == 0.025


def test_cost_includes_priced_tool_calls_with_complete_llm_costs() -> None:
    """Include direct tool costs without double-counting the root aggregate."""
    root_id = uuid.uuid4()
    view = _view(cost=Decimal("0.08"))
    view.nodes = [
        SessionNodeResponse.model_construct(
            id=root_id,
            node_type=NodeType.SPAN,
            parent_external_id=None,
            name="agent run",
            cost=Decimal("0.05"),
        ),
        SessionNodeResponse.model_construct(
            node_type=NodeType.LLM_CALL,
            parent_external_id="root_id",
            name="model request",
            cost=Decimal("0.01"),
        ),
        SessionNodeResponse.model_construct(
            node_type=NodeType.TOOL_CALL,
            parent_external_id="root_id",
            name="paid search",
            cost=Decimal("0.02"),
        ),
    ]

    result = cost(view)

    assert result.score == 0.03


def test_cost_includes_priced_child_spans_with_complete_llm_costs() -> None:
    """Include child spans without double-counting the root aggregate."""
    root_id = uuid.uuid4()
    view = _view(cost=Decimal("0.08"))
    view.nodes = [
        SessionNodeResponse.model_construct(
            id=root_id,
            node_type=NodeType.SPAN,
            parent_external_id=None,
            name="agent run",
            cost=Decimal("0.05"),
        ),
        SessionNodeResponse.model_construct(
            node_type=NodeType.LLM_CALL,
            parent_external_id="root_id",
            name="model request",
            cost=Decimal("0.01"),
        ),
        SessionNodeResponse.model_construct(
            node_type=NodeType.SPAN,
            parent_external_id="root_id",
            name="paid child operation",
            cost=Decimal("0.02"),
        ),
    ]

    result = cost(view)

    assert result.score == 0.03


def test_cost_reports_tool_only_session_cost() -> None:
    """Report direct costs when a session has no LLM calls."""
    view = _view(cost=Decimal("0.02"))
    view.nodes = [
        SessionNodeResponse.model_construct(
            node_type=NodeType.TOOL_CALL,
            name="paid search",
            cost=Decimal("0.02"),
        )
    ]

    result = cost(view)

    assert result.score == 0.02


def test_cost_uses_root_aggregate_when_tool_cost_is_missing() -> None:
    """Prefer the complete root aggregate to an incomplete direct total."""
    root_id = uuid.uuid4()
    view = _view(cost=Decimal("0.04"))
    view.nodes = [
        SessionNodeResponse.model_construct(
            id=root_id,
            node_type=NodeType.SPAN,
            name="agent run",
            cost=Decimal("0.03"),
        ),
        SessionNodeResponse.model_construct(
            node_type=NodeType.LLM_CALL,
            parent_external_id="root_id",
            name="model request",
            cost=Decimal("0.01"),
        ),
        SessionNodeResponse.model_construct(
            node_type=NodeType.TOOL_CALL,
            parent_external_id="root_id",
            name="paid search",
            cost=None,
        ),
    ]

    result = cost(view)

    assert result.score == 0.03


def test_cost_reports_priced_calls_with_costless_tool() -> None:
    """Include paid tools while ignoring absent tool cost metadata."""
    view = _view(cost=Decimal("0.03"))
    view.nodes = [
        SessionNodeResponse.model_construct(
            node_type=NodeType.LLM_CALL,
            name="model request",
            cost=Decimal("0.01"),
        ),
        SessionNodeResponse.model_construct(
            node_type=NodeType.TOOL_CALL,
            name="paid search",
            cost=Decimal("0.02"),
        ),
        SessionNodeResponse.model_construct(
            node_type=NodeType.TOOL_CALL,
            name="ordinary tool",
            cost=None,
        ),
    ]

    assert cost(view).score == 0.03


def test_cost_sums_priced_calls_when_aggregate_is_missing() -> None:
    """Do not let a costless tool hide complete priced calls."""
    view = _view(cost=None)
    view.nodes = [
        SessionNodeResponse.model_construct(
            node_type=NodeType.LLM_CALL,
            name="model request",
            cost=Decimal("0.01"),
        ),
        SessionNodeResponse.model_construct(
            node_type=NodeType.TOOL_CALL,
            name="ordinary tool",
            cost=None,
        ),
    ]

    assert cost(view).score == 0.01


def test_cost_excludes_multiple_root_span_aggregates() -> None:
    """Sum direct calls instead of duplicate aggregate costs from each trace."""
    first_root_id = uuid.uuid4()
    second_root_id = uuid.uuid4()
    view = _view(cost=Decimal("0.06"))
    view.nodes = [
        SessionNodeResponse.model_construct(
            id=first_root_id,
            node_type=NodeType.SPAN,
            name="first trace",
            cost=Decimal("0.01"),
        ),
        SessionNodeResponse.model_construct(
            id=second_root_id,
            node_type=NodeType.SPAN,
            name="second trace",
            cost=Decimal("0.02"),
        ),
        SessionNodeResponse.model_construct(
            node_type=NodeType.LLM_CALL,
            parent_external_id="first_root_id",
            name="first model request",
            cost=Decimal("0.01"),
        ),
        SessionNodeResponse.model_construct(
            node_type=NodeType.LLM_CALL,
            parent_external_id="second_root_id",
            name="second model request",
            cost=Decimal("0.02"),
        ),
    ]

    result = cost(view)

    assert result.score == 0.03


def test_cost_uses_multiple_root_span_aggregates_when_llm_costs_are_missing() -> None:
    """Use each trace aggregate when no direct LLM cost was recorded."""
    first_root_id = uuid.uuid4()
    second_root_id = uuid.uuid4()
    view = _view(cost=Decimal("0.03"))
    view.nodes = [
        SessionNodeResponse.model_construct(
            id=first_root_id,
            node_type=NodeType.SPAN,
            name="first trace",
            cost=Decimal("0.01"),
        ),
        SessionNodeResponse.model_construct(
            id=second_root_id,
            node_type=NodeType.SPAN,
            name="second trace",
            cost=Decimal("0.02"),
        ),
        SessionNodeResponse.model_construct(
            node_type=NodeType.LLM_CALL,
            parent_external_id="first_root_id",
            name="first model request",
            cost=None,
        ),
        SessionNodeResponse.model_construct(
            node_type=NodeType.LLM_CALL,
            parent_external_id="second_root_id",
            name="second model request",
            cost=None,
        ),
    ]

    result = cost(view)

    assert result.score == 0.03


def test_cost_sums_direct_costs_without_ambient_decimal_rounding() -> None:
    """Keep direct cost totals exact when an evaluator runs at low precision."""
    root_id = uuid.uuid4()
    view = _view(cost=Decimal("1.234"))
    view.nodes = [
        SessionNodeResponse.model_construct(
            id=root_id,
            node_type=NodeType.SPAN,
            name="agent run",
            cost=Decimal("2"),
        ),
        SessionNodeResponse.model_construct(
            node_type=NodeType.LLM_CALL,
            parent_external_id="root_id",
            name="first model request",
            cost=Decimal("1.23"),
        ),
        SessionNodeResponse.model_construct(
            node_type=NodeType.TOOL_CALL,
            parent_external_id="root_id",
            name="paid search",
            cost=Decimal("0.004"),
        ),
    ]

    with localcontext() as context:
        context.prec = 2
        result = cost(view)

    assert result.score == 1.234


def test_cost_sums_root_aggregates_without_ambient_decimal_rounding() -> None:
    """Keep aggregate fallback totals exact when an evaluator runs at low precision."""
    first_root_id = uuid.uuid4()
    second_root_id = uuid.uuid4()
    view = _view(cost=Decimal("1.234"))
    view.nodes = [
        SessionNodeResponse.model_construct(
            id=first_root_id,
            node_type=NodeType.SPAN,
            name="first trace",
            cost=Decimal("1.23"),
        ),
        SessionNodeResponse.model_construct(
            id=second_root_id,
            node_type=NodeType.SPAN,
            name="second trace",
            cost=Decimal("0.004"),
        ),
        SessionNodeResponse.model_construct(
            node_type=NodeType.LLM_CALL,
            parent_external_id="first_root_id",
            name="missing model request",
            cost=None,
        ),
    ]

    with localcontext() as context:
        context.prec = 2
        result = cost(view)

    assert result.score == 1.234


def test_cost_uses_root_span_when_call_rollup_is_partial() -> None:
    """Prefer a complete root aggregate to a partial call rollup."""
    root_id = uuid.uuid4()
    view = _view(cost=Decimal("0.04"))
    view.nodes = [
        SessionNodeResponse.model_construct(
            id=root_id,
            node_type=NodeType.SPAN,
            parent_external_id=None,
            name="agent run",
            cost=Decimal("0.03"),
        ),
        SessionNodeResponse.model_construct(
            node_type=NodeType.LLM_CALL,
            parent_external_id="root_id",
            name="recorded model request",
            cost=Decimal("0.01"),
        ),
        SessionNodeResponse.model_construct(
            node_type=NodeType.LLM_CALL,
            parent_external_id="root_id",
            name="missing model request",
            cost=None,
        ),
    ]

    result = cost(view)

    assert result.score == 0.03


def test_cost_uses_session_aggregate_when_all_llm_costs_are_missing() -> None:
    """Use a positive session aggregate when no call-level cost was recorded."""
    view = _view(cost=Decimal("0.0125"))
    view.nodes = [
        SessionNodeResponse.model_construct(
            node_type=NodeType.LLM_CALL,
            name="model request",
            cost=None,
        )
    ]

    result = cost(view)

    assert result.score == 0.0125


def test_cost_reports_unavailable_when_llm_cost_is_missing() -> None:
    """Do not present an unrecorded replay cost as a real zero."""
    view = _view(cost=Decimal("0"))
    view.nodes = [
        SessionNodeResponse.model_construct(
            node_type=NodeType.LLM_CALL,
            name="model_request",
            cost=None,
        )
    ]

    result = cost(view)

    assert result.score is None
    assert result.value == "unavailable"


def test_cost_reports_unavailable_for_partial_call_rollup() -> None:
    """Do not present a partial session rollup as an aggregate cost."""
    view = _view(cost=Decimal("0.01"))
    view.nodes = [
        SessionNodeResponse.model_construct(
            node_type=NodeType.LLM_CALL,
            name="recorded model request",
            cost=Decimal("0.01"),
        ),
        SessionNodeResponse.model_construct(
            node_type=NodeType.LLM_CALL,
            name="missing model request",
            cost=None,
        ),
    ]

    result = cost(view)

    assert result.score is None
    assert result.value == "unavailable"


def test_cost_reports_unavailable_for_zero_root_rollup() -> None:
    """Do not present an ambiguous zero root rollup as a real total."""
    view = _view(cost=Decimal("0"))
    view.nodes = [
        SessionNodeResponse.model_construct(
            node_type=NodeType.SPAN,
            parent_external_id=None,
            name="agent run",
            cost=Decimal("0"),
        ),
        SessionNodeResponse.model_construct(
            node_type=NodeType.LLM_CALL,
            name="model request",
            cost=None,
        ),
    ]

    result = cost(view)

    assert result.score is None
    assert result.value == "unavailable"


def test_cost_reports_unavailable_for_partial_root_rollup() -> None:
    """Do not present a subset of root costs as the session total."""
    view = _view(cost=Decimal("0.01"))
    view.nodes = [
        SessionNodeResponse.model_construct(
            node_type=NodeType.SPAN,
            parent_external_id=None,
            name="recorded agent run",
            cost=Decimal("0.01"),
        ),
        SessionNodeResponse.model_construct(
            node_type=NodeType.SPAN,
            parent_external_id=None,
            name="missing agent run",
            cost=None,
        ),
        SessionNodeResponse.model_construct(
            node_type=NodeType.LLM_CALL,
            name="model request",
            cost=None,
        ),
    ]

    result = cost(view)

    assert result.score is None
    assert result.value == "unavailable"


def test_cost_reports_unavailable_for_nested_span_rollup() -> None:
    """Do not present a nested span's partial rollup as a session total."""
    view = _view(cost=Decimal("0.01"))
    view.nodes = [
        SessionNodeResponse.model_construct(
            node_type=NodeType.SPAN,
            parent_external_id="nested-parent",
            name="nested operation",
            cost=Decimal("0.01"),
        ),
        SessionNodeResponse.model_construct(
            node_type=NodeType.LLM_CALL,
            name="model request",
            cost=None,
        ),
    ]

    result = cost(view)

    assert result.score is None
    assert result.value == "unavailable"


def test_cost_reports_unavailable_for_unpriced_sibling_root() -> None:
    """Do not let a priced root span hide an unpriced sibling tree."""
    view = _view(cost=Decimal("0.01"))
    view.nodes = [
        SessionNodeResponse.model_construct(
            node_type=NodeType.SPAN,
            parent_external_id=None,
            name="recorded agent run",
            cost=Decimal("0.01"),
        ),
        SessionNodeResponse.model_construct(
            node_type=NodeType.LLM_CALL,
            parent_external_id=None,
            name="unpriced root call",
            cost=None,
        ),
    ]

    result = cost(view)

    assert result.score is None
    assert result.value == "unavailable"


@pytest.mark.parametrize(
    "bad_cost",
    [
        Decimal("-1"),
        Decimal("Infinity"),
        Decimal("-Infinity"),
        Decimal("NaN"),
        Decimal("sNaN"),
    ],
)
def test_cost_reports_unavailable_when_any_node_cost_is_invalid(
    bad_cost: Decimal,
) -> None:
    """Reject sessions containing malformed negative or non-finite node costs."""
    root_id = uuid.uuid4()
    invalid_tool = _view(cost=Decimal("0.05"))
    invalid_tool.nodes = [
        SessionNodeResponse.model_construct(
            id=root_id,
            node_type=NodeType.SPAN,
            parent_external_id=None,
            name="agent run",
            cost=Decimal("0.05"),
        ),
        SessionNodeResponse.model_construct(
            node_type=NodeType.LLM_CALL,
            parent_external_id=str(root_id),
            name="model request",
            cost=Decimal("0.01"),
        ),
        SessionNodeResponse.model_construct(
            node_type=NodeType.TOOL_CALL,
            parent_external_id=str(root_id),
            name="corrupt tool",
            cost=bad_cost,
        ),
    ]
    invalid_root = _view(cost=Decimal("0.01"))
    invalid_root.nodes = [
        SessionNodeResponse.model_construct(
            id=root_id,
            node_type=NodeType.SPAN,
            parent_external_id=None,
            name="corrupt root",
            cost=bad_cost,
        ),
        SessionNodeResponse.model_construct(
            node_type=NodeType.LLM_CALL,
            parent_external_id=str(root_id),
            name="model request",
            cost=Decimal("0.01"),
        ),
    ]

    for view in (invalid_tool, invalid_root):
        result = cost(view)
        assert result.score is None
        assert result.value == "unavailable"


def test_cost_reports_zero_for_tool_only_session_with_zero_rollup() -> None:
    """Report zero when there are no unpriced LLM calls, with or without a zero root."""
    rollup_only = _view(cost=Decimal("0"))
    rollup_only.nodes = [
        SessionNodeResponse.model_construct(
            node_type=NodeType.TOOL_CALL,
            name="ordinary tool",
            cost=None,
        )
    ]
    root_id = uuid.uuid4()
    zero_root = _view(cost=Decimal("0"))
    zero_root.nodes = [
        SessionNodeResponse.model_construct(
            id=root_id,
            node_type=NodeType.SPAN,
            parent_external_id=None,
            name="agent run",
            cost=Decimal("0"),
        ),
        SessionNodeResponse.model_construct(
            node_type=NodeType.TOOL_CALL,
            parent_external_id=str(root_id),
            name="ordinary tool",
            cost=None,
        ),
    ]

    for view in (rollup_only, zero_root):
        result = cost(view)
        assert result.score == 0.0
        assert result.value is None


@pytest.mark.parametrize(
    "case",
    ["root_span_only", "span_and_tool", "explicit_zero_tokens"],
)
def test_cost_reports_zero_for_zero_llm_call_session_with_null_rollup(
    case: str,
) -> None:
    """Report numeric zero for completed zero-LLM sessions with recorded nodes."""
    root_id = uuid.uuid4()
    root_span = SessionNodeResponse.model_construct(
        id=root_id,
        node_type=NodeType.SPAN,
        parent_external_id=None,
        name="acl_check",
        cost=None,
    )
    if case == "root_span_only":
        view = _view(cost=None, status=SessionStatus.COMPLETED)
        view.nodes = [root_span]
    elif case == "span_and_tool":
        view = _view(cost=None, status=SessionStatus.COMPLETED)
        view.nodes = [
            root_span,
            SessionNodeResponse.model_construct(
                node_type=NodeType.TOOL_CALL,
                parent_external_id=str(root_id),
                name="check_acl",
                cost=None,
            ),
        ]
    else:
        view = _view(
            cost=None,
            status=SessionStatus.COMPLETED,
            tokens=TokenUsage(input_tokens=0, output_tokens=0),
        )
        view.nodes = [root_span]

    result = cost(view)
    assert result.data_type is EvaluationDataType.FLOAT
    assert result.score == 0.0
    assert result.value is None
    assert result.min_score == 0.0
    assert result.explanation is not None
    assert "no LLM calls" in result.explanation


def test_cost_reports_unavailable_when_completed_session_has_no_nodes() -> None:
    """Keep cost unavailable when a session has no recorded nodes at all."""
    result = cost(_view(cost=None, status=SessionStatus.COMPLETED))

    assert result.data_type is EvaluationDataType.STR
    assert result.score is None
    assert result.value == "unavailable"


@pytest.mark.parametrize(
    "status",
    [SessionStatus.FAILED, SessionStatus.IN_PROGRESS, None],
)
def test_cost_reports_unavailable_for_non_completed_session_with_null_cost(
    status: SessionStatus | None,
) -> None:
    """Keep cost unavailable when a failed or in-progress run has only a root span."""
    view = _view(cost=None, status=status)
    view.nodes = [
        SessionNodeResponse.model_construct(
            node_type=NodeType.SPAN,
            parent_external_id=None,
            name="run",
            cost=None,
        )
    ]

    result = cost(view)
    assert result.data_type is EvaluationDataType.STR
    assert result.score is None
    assert result.value == "unavailable"


@pytest.mark.parametrize(
    "node_type",
    [NodeType.LLM_CALL, NodeType.SUBAGENT_CALL],
)
def test_cost_reports_unavailable_when_llm_or_subagent_call_has_null_costs(
    node_type: NodeType,
) -> None:
    """Keep cost unavailable when an LLM or subagent call has no recorded cost."""
    root_id = uuid.uuid4()
    view = _view(cost=None, status=SessionStatus.COMPLETED)
    view.nodes = [
        SessionNodeResponse.model_construct(
            id=root_id,
            node_type=NodeType.SPAN,
            parent_external_id=None,
            name="run",
            cost=None,
        ),
        SessionNodeResponse.model_construct(
            node_type=node_type,
            parent_external_id=str(root_id),
            name="unpriced_work",
            cost=None,
        ),
    ]

    result = cost(view)
    assert result.data_type is EvaluationDataType.STR
    assert result.score is None
    assert result.value == "unavailable"


def test_cost_keeps_priced_llm_total_when_subagent_call_is_unpriced() -> None:
    """Do not let an unpriced subagent handoff hide priced LLM calls."""
    root_id = uuid.uuid4()
    view = _view(cost=Decimal("0.01"), status=SessionStatus.COMPLETED)
    view.nodes = [
        SessionNodeResponse.model_construct(
            id=root_id,
            node_type=NodeType.SPAN,
            parent_external_id=None,
            name="run",
            cost=None,
        ),
        SessionNodeResponse.model_construct(
            node_type=NodeType.LLM_CALL,
            parent_external_id=str(root_id),
            name="model",
            cost=Decimal("0.01"),
        ),
        SessionNodeResponse.model_construct(
            node_type=NodeType.SUBAGENT_CALL,
            parent_external_id=str(root_id),
            name="handoff",
            cost=None,
        ),
    ]

    result = cost(view)
    assert result.data_type is EvaluationDataType.FLOAT
    assert result.score == 0.01
    assert result.value is None


@pytest.mark.parametrize(
    "tokens",
    [
        pytest.param(TokenUsage(input_tokens=120, output_tokens=40), id="io"),
        pytest.param(TokenUsage(cached_input_tokens=64), id="cache_read"),
        pytest.param(TokenUsage(cache_write_input_tokens=32), id="cache_write"),
        pytest.param(TokenUsage(reasoning_tokens=50), id="reasoning"),
    ],
)
def test_cost_reports_unavailable_when_tokens_exist_without_cost(
    tokens: TokenUsage,
) -> None:
    """Keep cost unavailable when token usage shows unpriced model work."""
    session_tokens_only = _view(
        cost=None,
        status=SessionStatus.COMPLETED,
        tokens=tokens,
    )
    session_tokens_only.nodes = [
        SessionNodeResponse.model_construct(
            node_type=NodeType.SPAN,
            parent_external_id=None,
            name="run",
            cost=None,
        )
    ]
    node_tokens_only = _view(cost=None, status=SessionStatus.COMPLETED)
    node_tokens_only.nodes = [
        SessionNodeResponse.model_construct(
            node_type=NodeType.SPAN,
            parent_external_id=None,
            name="imported_trace",
            cost=None,
            tokens=tokens,
        )
    ]

    for view in (session_tokens_only, node_tokens_only):
        result = cost(view)
        assert result.data_type is EvaluationDataType.STR
        assert result.score is None
        assert result.value == "unavailable"


@pytest.mark.parametrize(
    ("model", "requested_model", "model_provider"),
    [
        pytest.param("gpt-4.1-mini", None, None, id="model"),
        pytest.param(None, "gpt-4.1-mini", None, id="requested_model"),
        pytest.param(None, None, "openai", id="model_provider"),
    ],
)
def test_cost_reports_unavailable_when_span_carries_model_metadata(
    model: str | None,
    requested_model: str | None,
    model_provider: str | None,
) -> None:
    """Keep cost unavailable when an imported span records model metadata."""
    view = _view(cost=None, status=SessionStatus.COMPLETED)
    view.nodes = [
        SessionNodeResponse.model_construct(
            node_type=NodeType.SPAN,
            parent_external_id=None,
            name="imported_model_span",
            cost=None,
            model=model,
            requested_model=requested_model,
            model_provider=model_provider,
        )
    ]

    result = cost(view)
    assert result.data_type is EvaluationDataType.STR
    assert result.score is None
    assert result.value == "unavailable"


def test_cost_handles_legacy_token_usage_without_cache_write_field() -> None:
    """Avoid AttributeError when running against kitaru 0.27.0-0.27.6 TokenUsage."""

    class LegacyTokenUsage:
        def model_dump(self) -> dict[str, int | None]:
            return {
                "input_tokens": 0,
                "output_tokens": 0,
                "cached_input_tokens": None,
                "reasoning_tokens": None,
            }

    view = _view(
        cost=None,
        status=SessionStatus.COMPLETED,
        tokens=LegacyTokenUsage(),
    )
    view.nodes = [
        SessionNodeResponse.model_construct(
            node_type=NodeType.SPAN,
            parent_external_id=None,
            name="run",
            cost=None,
        )
    ]

    result = cost(view)
    assert result.data_type is EvaluationDataType.FLOAT
    assert result.score == 0.0


@pytest.mark.parametrize(
    "bad_session_cost",
    [
        Decimal("-0.01"),
        Decimal("Infinity"),
        Decimal("-Infinity"),
        Decimal("NaN"),
        Decimal("sNaN"),
    ],
)
def test_cost_reports_unavailable_for_invalid_session_cost_without_nodes(
    bad_session_cost: Decimal,
) -> None:
    """Do not coerce invalid session-level cost totals to zero."""
    empty = _view(cost=bad_session_cost, status=SessionStatus.COMPLETED)
    with_span = _view(cost=bad_session_cost, status=SessionStatus.COMPLETED)
    with_span.nodes = [
        SessionNodeResponse.model_construct(
            node_type=NodeType.SPAN,
            parent_external_id=None,
            name="run",
            cost=None,
        )
    ]

    for view in (empty, with_span):
        result = cost(view)
        assert result.data_type is EvaluationDataType.STR
        assert result.score is None
        assert result.value == "unavailable"


def test_tool_call_patterns_counts_repeated_tools() -> None:
    """Label sessions that call the same tool more than once."""
    view = _view()
    view.nodes = [
        SessionNodeResponse.model_construct(
            node_type=NodeType.TOOL_CALL, tool_name="search", name="search"
        ),
        SessionNodeResponse.model_construct(
            node_type=NodeType.TOOL_CALL, tool_name="search", name="search"
        ),
        SessionNodeResponse.model_construct(
            node_type=NodeType.TOOL_CALL, tool_name="fetch", name="fetch"
        ),
    ]

    result = tool_call_patterns(view)

    assert result.name == "tool_call_pattern"
    assert result.score == 1.0
    assert result.value is None
    assert result.min_score == 0.0
    assert result.max_score == 3.0
