"""Basic deterministic evaluators."""

from collections import Counter

from kitaru.api_models.v1.evaluation import EvaluationResult
from kitaru.api_models.v1.session import SessionStatus, TokenUsage
from kitaru.api_models.v1.session_node import NodeType, SessionNodeResponse
from kitaru.task.evaluator import SessionView
from kitaru_evaluator.deterministic import sum_decimals


def _has_nonzero_tokens(tokens: TokenUsage | None) -> bool:
    """Check whether recorded token usage contains any non-zero count."""
    if tokens is None:
        return False
    return any(
        isinstance(count, int) and not isinstance(count, bool) and count != 0
        for count in tokens.model_dump().values()
    )


def _has_model_evidence(node: SessionNodeResponse) -> bool:
    """Check whether a node indicates model or subagent work even without a cost."""
    return node.node_type in {NodeType.LLM_CALL, NodeType.SUBAGENT_CALL} or bool(
        node.model or node.requested_model or node.model_provider
    )


def cost(session: SessionView) -> EvaluationResult:
    """Report the total recorded cost of a session."""
    if any(
        node.cost is not None and (not node.cost.is_finite() or node.cost < 0)
        for node in session.nodes
    ):
        return EvaluationResult(
            name="cost",
            value="unavailable",
            explanation="The session has invalid node cost information.",
        )
    root_nodes = [node for node in session.nodes if node.parent_external_id is None]
    direct_nodes = [
        node
        for node in session.nodes
        if node.node_type is not NodeType.SPAN or node.parent_external_id is not None
    ]
    llm_costs_are_complete = all(
        node.cost is not None
        for node in session.nodes
        if node.node_type is NodeType.LLM_CALL
    )
    if (
        direct_nodes
        and llm_costs_are_complete
        and all(node.cost is not None for node in direct_nodes)
    ):
        recorded_cost = sum_decimals(
            [node.cost for node in direct_nodes if node.cost is not None]
        )
    else:
        session_cost = session.session.cost
        no_priced_direct = not any(node.cost is not None for node in direct_nodes)
        no_priced_nodes = not any(node.cost is not None for node in session.nodes)
        if (
            root_nodes
            and all(node.node_type is NodeType.SPAN for node in root_nodes)
            and all(
                node.cost is not None
                and (node.cost > 0 or (llm_costs_are_complete and no_priced_direct))
                for node in root_nodes
            )
        ):
            recorded_cost = sum_decimals(
                [node.cost for node in root_nodes if node.cost is not None]
            )
        elif (
            no_priced_nodes
            and session_cost is not None
            and session_cost.is_finite()
            and session_cost >= 0
            and (llm_costs_are_complete or session_cost > 0)
        ):
            recorded_cost = session_cost
        elif (
            llm_costs_are_complete
            and not any(
                node.node_type is NodeType.SPAN and node.cost is not None
                for node in root_nodes
            )
            and not no_priced_direct
        ):
            recorded_cost = sum_decimals(
                [node.cost for node in direct_nodes if node.cost is not None]
            )
        elif (
            session_cost is None
            and no_priced_nodes
            and session.nodes
            and session.session.status == SessionStatus.COMPLETED
            and not any(_has_model_evidence(node) for node in session.nodes)
            and not _has_nonzero_tokens(session.session.tokens)
            and not any(_has_nonzero_tokens(node.tokens) for node in session.nodes)
        ):
            return EvaluationResult(
                name="cost",
                score=0.0,
                min_score=0.0,
                explanation="The session recorded no LLM calls or billable costs.",
            )
        else:
            recorded_cost = None
    if recorded_cost is None:
        return EvaluationResult(
            name="cost",
            value="unavailable",
            explanation="The session has incomplete LLM cost information.",
        )
    return EvaluationResult(
        name="cost",
        score=float(recorded_cost),
        min_score=0.0,
        explanation=f"The session recorded a total cost of {recorded_cost}.",
    )


def latency(session: SessionView) -> EvaluationResult:
    """Measure the wall-clock duration of a session in seconds."""
    started_at = session.session.started_at
    ended_at = session.session.ended_at
    if started_at is None or ended_at is None:
        return EvaluationResult(
            name="latency_seconds",
            score=0.0,
            min_score=0.0,
            explanation="The session has no complete timing information.",
        )
    duration = max((ended_at - started_at).total_seconds(), 0.0)
    return EvaluationResult(
        name="latency_seconds",
        score=duration,
        min_score=0.0,
        explanation=f"The session ran for {duration:.3f} seconds.",
    )


def tool_call_patterns(session: SessionView) -> EvaluationResult:
    """Classify whether a session repeats calls to the same tool."""
    tool_names = [
        node.tool_name or node.name
        for node in session.nodes
        if node.node_type is NodeType.TOOL_CALL
    ]
    counts = Counter(tool_names)
    repeated_calls = sum(count - 1 for count in counts.values() if count > 1)
    return EvaluationResult(
        name="tool_call_pattern",
        score=float(repeated_calls),
        min_score=0.0,
        max_score=float(len(tool_names)),
        explanation=(
            f"Found {len(tool_names)} tool calls and {repeated_calls} repeated calls."
        ),
    )
