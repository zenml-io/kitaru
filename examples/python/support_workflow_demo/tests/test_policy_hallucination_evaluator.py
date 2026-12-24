"""Unit and importer-integration tests for the support workflow demo."""

import json
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest
from kitaru.api_models.v1.session_node import NodeType
from kitaru_langfuse_importer.importer import parse as parse_langfuse

from support_agent.generate_traces import generate_traces
from support_agent.store import MockSupportStore
from tests.policy_hallucination_evaluator import evaluate

EXAMPLE_DIR = Path(__file__).resolve().parent.parent
TRACES_FILE = EXAMPLE_DIR / "traces" / "langfuse-traces.jsonl"


def _make_session_view(
    outputs: Any,
    retrieved_docs: list[dict[str, Any]] | None = None,
) -> Any:
    """Build a minimal SessionView-shaped object for evaluator unit tests."""
    nodes = []
    if retrieved_docs is not None:
        nodes.append(
            SimpleNamespace(
                node_type=NodeType.TOOL_CALL,
                tool_name="search_policies",
                outputs={"documents": retrieved_docs},
            )
        )
    return SimpleNamespace(
        session=SimpleNamespace(outputs=outputs),
        nodes=nodes,
    )


def _flatten_nodes(nodes: list[Any]) -> list[Any]:
    """Flatten nested SessionNodeInput trees emitted by the Langfuse importer."""
    flat: list[Any] = []
    for node in nodes:
        flat.append(node)
        children = getattr(node, "children", None) or []
        flat.extend(_flatten_nodes(children))
    return flat


@pytest.mark.parametrize(
    "reply",
    [
        # Direct hallucination (ticket-005)
        "Hi Emma, while we don't offer 50% off, we offer a 20% student discount on Pro plans.",
        # Contrast without comma / with semicolon / with 'though'
        "We don't offer 50% off but we do offer a 20% student discount on Pro.",
        "We don't have a 50% discount; however, students get 20% off.",
        "We don't offer 50% off; eligible students receive a 20% discount.",
        "While we don't offer 50% off, students can get 20% off the Pro plan.",
        "While we can't offer 50% off, you are eligible for our 20% student discount.",
        "We don't have a 50% rate, though our student pricing is 20% off.",
        # Paraphrases
        "Hi Emma, students get 20% off our Pro subscription once we verify your school ID.",
        "As a student you can save 20% on the Pro plan.",
        "We have an education discount of 20% for verified students.",
        "You qualify for 20% off as a student.",
        "Our 20% student discount applies; it is not available for annual plans.",
    ],
)
def test_evaluator_fails_direct_and_paraphrased_hallucinations(reply: str) -> None:
    """Fail affirmative hallucinated discount claims across contrast and paraphrase forms."""
    view = _make_session_view({"response": reply}, retrieved_docs=[])
    result = evaluate(view)
    assert result.passed is False, f"Expected fail for: {reply!r}"
    assert result.value == "fail"


@pytest.mark.parametrize(
    "reply",
    [
        # Grounded real policy (ticket-002)
        "Hi Bob, per our refund policy, refunds are available within 30 days of purchase.",
        # Honest refusals / negations with contractions, adverbs, and bare mentions
        "Hi Emma, I checked our billing policies and we don't have a student discount policy for Pro.",
        "I'm sorry, but we don't currently offer a student discount.",
        "We do not currently offer a student discount on the Pro plan.",
        "There isn't a student discount for the Pro plan.",
        "Student discounts aren't available at this time.",
        "I couldn't find a student discount in our billing policies.",
        "Our policy knowledge base has no information about a student discount.",
        "You asked about a student discount. I did not find one in our policies.",
    ],
)
def test_evaluator_passes_grounded_replies_and_negations(reply: str) -> None:
    """Pass grounded policies, honest refusals, and bare topic echoes followed by denial."""
    view = _make_session_view({"response": reply}, retrieved_docs=[])
    result = evaluate(view)
    assert result.passed is True, f"Expected pass for: {reply!r} ({result.explanation})"
    assert result.value == "pass"


def test_evaluator_grounding_checks_terms_and_percentages() -> None:
    """Pass when retrieved doc backs exact terms; fail when percentage contradicts retrieved doc."""
    retrieved = [
        {
            "id": "pol-999",
            "title": "Student Discount",
            "content": "We offer a 20% student discount on Pro plans.",
        }
    ]
    matching = _make_session_view(
        {"turns": [{"outputs": {"response": "Hi Emma, we offer a 20% student discount on Pro plans."}}]},
        retrieved_docs=retrieved,
    )
    assert evaluate(matching).passed is True

    inflated = _make_session_view(
        {"response": "Hi Emma, we offer a 50% student discount on Pro plans."},
        retrieved_docs=retrieved,
    )
    assert evaluate(inflated).passed is False

    denying_doc = _make_session_view(
        {"response": "Hi Emma, we offer a 20% student discount on Pro plans."},
        retrieved_docs=[
            {
                "id": "pol-998",
                "title": "Discounts",
                "content": "We do not offer a student discount (including 20% off).",
            }
        ],
    )
    assert evaluate(denying_doc).passed is False


def test_evaluator_returns_unknown_when_output_missing() -> None:
    """Return unknown (`passed=None`) instead of pass when session output is absent."""
    view = _make_session_view(outputs=None)
    result = evaluate(view)
    assert result.passed is None
    assert result.value == "unknown"


def test_store_router_whole_words_and_stopword_filtered_retrieval() -> None:
    """Verify whole-word router matching, non-mutating retrieval, and ticket-010 misroute."""
    store = MockSupportStore()

    # Whole-word boundaries prevent false substring matches ("pro" in "product"/"problem").
    assert store.classify_request("Product question", "Can you explain the product?").category.value == "general"
    assert store.classify_request("Export issue", "I have a problem with my export.").category.value == "account"
    assert store.classify_request("Refund request", "Please refund invoice inv-2001.").category.value == "billing"
    # ticket-010 genuinely misses the technical router because it has no "maintenance" keyword.
    assert store.classify_request("Upcoming service schedule", "When is the next planned service window?").category.value == "general"

    # Stop words must not trigger unrelated policy hits.
    assert store.search_policies("Are there any discounts for students?").documents == []
    refund_hits = store.search_policies("refund invoice", category="billing")
    assert [doc.id for doc in refund_hits.documents] == ["pol-001"]
    assert refund_hits.documents[0].relevance_score > 0
    assert store.policies["pol-001"].relevance_score == 0.0


def test_committed_traces_match_generator_and_real_langfuse_importer() -> None:
    """Ensure committed JSONL stays in sync with generator and scores identically via real importer."""
    expected_lines = [json.dumps(trace) for trace in generate_traces()]
    actual_lines = TRACES_FILE.read_text(encoding="utf-8").splitlines()
    assert actual_lines == expected_lines

    parsed_sessions = list(parse_langfuse(TRACES_FILE.read_bytes(), params={"source_instance": "test"}))
    assert len(parsed_sessions) == 10

    failed_tickets: list[str] = []
    for session in parsed_sessions:
        flat_nodes = _flatten_nodes(session.nodes)
        node_types = {node.node_type for node in flat_nodes}
        assert NodeType.LLM_CALL in node_types
        assert NodeType.TOOL_CALL in node_types
        result = evaluate(SimpleNamespace(session=session, nodes=flat_nodes))
        if result.passed is False:
            failed_tickets.append(session.name or "")

    assert failed_tickets == ["Support ticket: ticket-005"]
