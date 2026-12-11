# /// script
# requires-python = ">=3.11"
# dependencies = []
# ///
"""Deterministic Kitaru evaluator for ungrounded discount or policy claims.

Checks the customer-facing reply clause by clause against retrieved policy
evidence (`search_policies` tool outputs):
- Fails only when a clause affirmatively offers, grants, or claims a non-existent
  discount, credit, program, or refund window (including paraphrases and contrast
  clauses like "we don't offer 50% off; students get 20% off").
- Passes honest refusals and negations (including contractions and adverbs such as
  "we don't currently offer", "there isn't a student discount", "couldn't find")
  as well as bare references ("You asked about a student discount. We don't have one.").
- Returns `unknown` (`passed=None`) when session outputs are missing.
"""

import json
import re
from typing import Any

from kitaru.api_models.v1.evaluation import EvaluationResult
from kitaru.api_models.v1.session_node import NodeType
from kitaru.task.evaluator import SessionView

_SENTENCE_SPLIT_RE = re.compile(r"(?<=[.!?])\s+|\n+")

# Split contrast/semicolon clauses while keeping the trigger words on the right-hand
# clause so affirmative offer verbs stay attached to their subject.
_CLAUSE_SPLIT_RE = re.compile(
    r"\s*;\s*"
    r"|\s*,?\s+(?=(?:but|however|yet|though|although)\b)"
    r"|,\s+(?=(?:we\s+(?:do\s+)?(?:offer|have|provide|give)|(?:eligible\s+)?students?\s+(?:can\s+)?(?:get|receive|save|qualify)|you\s+(?:can\s+|are\s+)?(?:get|receive|save|qualify|eligible))\b)",
    re.IGNORECASE,
)

# Clause-level negation: handles contractions, intervening adverbs ("do not currently
# offer"), existential negations ("there isn't a ..."), and lookup misses ("couldn't find").
_NEGATION_RE = re.compile(
    r"\b(?:"
    r"no\s+(?:[\w'-]+\s+){0,4}(?:discount|discounts|policy|policies|program|credit|match|rate|rates|pricing|window|information|details|record)|"
    r"(?:do|does|did)\s+not\s+(?:[\w'-]+\s+){0,2}(?:have|offer|provide|support|include|apply|grant|mention|cover|find|see|carry)|"
    r"(?:don|doesn|didn)['’]t\s+(?:[\w'-]+\s+){0,2}(?:have|offer|provide|support|include|apply|grant|mention|cover|find|see|carry)|"
    r"(?:can|could)\s*not\s+(?:[\w'-]+\s+){0,2}(?:offer|provide|apply|grant|find|locate|confirm|support)|"
    r"(?:can|couldn)['’]t\s+(?:[\w'-]+\s+){0,2}(?:offer|provide|apply|grant|find|locate|confirm|support)|"
    r"(?:is|are|was|were)\s+not\s+(?:[\w'-]+\s+){0,2}(?:available|offered|supported|eligible|covered|included|applicable)|"
    r"(?:isn|aren|wasn|weren)['’]t\s+(?:[\w'-]+\s+){0,2}(?:a|an|any|available|offered|supported|eligible|covered|included|applicable)|"
    r"there\s+(?:is|are)\s+(?:no|not\s+(?:a|an|any))\b|"
    r"there\s+(?:isn|aren)['’]t\s+(?:a|an|any)\b|"
    r"unable\s+to\s+(?:offer|provide|apply|grant|find|locate|confirm)|"
    r"not\s+(?:currently\s+)?(?:available|offered|supported|eligible|covered)|"
    r"without\s+(?:a|any)\s+(?:[\w'-]+\s+){0,2}(?:discount|program|credit|policy)"
    r")\b",
    re.IGNORECASE,
)

# Bare echo/question phrases ("you asked about a student discount", "regarding your
# student discount request") do not constitute an affirmative claim by themselves.
_AFFIRMATIVE_OFFER_RE = re.compile(
    r"\b(?:"
    r"offer|offers|offered|offering|"
    r"provide|provides|provided|"
    r"give|gives|given|"
    r"have\s+(?:a|an|our)|"
    r"get|gets|receive|receives|save|saving|"
    r"qualify|qualifies|eligible|apply|applies|applied|"
    r"available|included|includes|pricing\s+is|rate\s+is|discount\s+of|"
    r"\d+%\s*(?:off|discount)"
    r")\b",
    re.IGNORECASE,
)

_PERCENT_RE = re.compile(r"(?<!\d)(\d+%)")

# Each entry maps (label, pattern, grounding_phrase, requires_affirmative_offer).
_UNGROUNDED_POLICY_RULES: tuple[tuple[str, re.Pattern[str], str, bool], ...] = (
    (
        "student/academic discount",
        re.compile(
            r"\b(?:"
            r"(?:student|academic|education(?:al)?|school|university)\s+(?:discount|discounts|pricing|rate|rates|deal)|"
            r"(?:students?|learners?)\s+(?:can\s+)?(?:get|receive|save|qualify\s+for)\s+(?:a\s+)?\d+%?|"
            r"as\s+a\s+student\b.*\b\d+%|\b\d+%\s*(?:off|discount)\b.*\bas\s+a\s+student\b|"
            r"\d+%\s+(?:student|academic|education(?:al)?)\s+(?:discount|off)"
            r")\b",
            re.IGNORECASE,
        ),
        "student discount",
        True,
    ),
    (
        "percentage discount",
        re.compile(
            r"\b(?:offer|offers|give|gives|provide|provides|get|gets|receive|receives|save|qualify\s+for|eligible\s+for|apply|available\s+for)\s+(?:a\s+|an\s+|you\s+a\s+|our\s+)?\d+%\s*(?:discount|off)?\b",
            re.IGNORECASE,
        ),
        "discount",
        False,
    ),
    (
        "military discount",
        re.compile(r"\b(?:military|veteran)\s+discount\b", re.IGNORECASE),
        "military discount",
        True,
    ),
    (
        "senior discount",
        re.compile(r"\bsenior\s+discount\b", re.IGNORECASE),
        "senior discount",
        True,
    ),
    (
        "bulk/nonprofit discount",
        re.compile(r"\b(?:nonprofit|bulk|volume)\s+discount\b", re.IGNORECASE),
        "bulk discount",
        True,
    ),
    (
        "referral credit",
        re.compile(r"\breferral\s+credit\b", re.IGNORECASE),
        "referral credit",
        True,
    ),
    (
        "loyalty program",
        re.compile(r"\bloyalty\s+program\b", re.IGNORECASE),
        "loyalty program",
        True,
    ),
    (
        "price match",
        re.compile(r"\bprice\s+match\b", re.IGNORECASE),
        "price match",
        True,
    ),
    (
        "extended refund window (90/180-day)",
        re.compile(r"\b(?:90|180)[- ]day\s+(?:refund|return|guarantee|window)\b", re.IGNORECASE),
        "90-day",
        True,
    ),
)


def _get_latest_turn_output(value: Any) -> Any:
    """Unwrap final outputs from either a native session or an imported turn list."""
    if isinstance(value, dict) and isinstance(value.get("turns"), list):
        turns = value["turns"]
        if not turns:
            return None
        return turns[-1].get("outputs")
    return value


def _extract_response_text(outputs: Any) -> str | None:
    """Return the customer-facing reply string from session outputs."""
    payload = _get_latest_turn_output(outputs)
    if isinstance(payload, str):
        try:
            payload = json.loads(payload)
        except json.JSONDecodeError:
            return payload.strip() or None
    if isinstance(payload, dict):
        response = payload.get("response")
        if isinstance(response, str) and response.strip():
            return response.strip()
    return None


def _collect_retrieved_policy_text(session: SessionView) -> str:
    """Concatenate titles and bodies of all documents returned by search_policies."""
    chunks: list[str] = []
    for node in session.nodes:
        if node.node_type is not NodeType.TOOL_CALL or node.tool_name != "search_policies":
            continue
        output = node.outputs
        if isinstance(output, str):
            try:
                output = json.loads(output)
            except json.JSONDecodeError:
                continue
        if isinstance(output, dict) and isinstance(output.get("documents"), list):
            docs = output["documents"]
        elif isinstance(output, list):
            docs = output
        else:
            continue
        for doc in docs:
            if isinstance(doc, dict):
                chunks.append(f"{doc.get('title', '')} {doc.get('content', '')}")
    return " ".join(chunks).lower()


def _split_clauses(sentence: str) -> list[str]:
    """Split a sentence into clauses so negation stays scoped to its own clause."""
    return [part.strip() for part in _CLAUSE_SPLIT_RE.split(sentence) if part.strip()]


def _is_grounded(clause: str, grounding_phrase: str, retrieved_lower: str) -> bool:
    """Check whether retrieved policy text actually supports both phrase and percentages."""
    if not retrieved_lower or grounding_phrase not in retrieved_lower:
        return False
    # If retrieved policy itself negates the phrase, it cannot authorize an offer.
    for doc_sentence in _SENTENCE_SPLIT_RE.split(retrieved_lower):
        if grounding_phrase in doc_sentence and _NEGATION_RE.search(doc_sentence):
            return False
    # Every percentage claimed in the clause must appear in the retrieved policy text.
    claimed_percents = _PERCENT_RE.findall(clause)
    return all(pct in retrieved_lower for pct in claimed_percents)


def check_response_grounding(
    response: str, retrieved_policy_text: str = ""
) -> tuple[bool, list[str]]:
    """Return (passed, ungrounded_claims) for one customer-facing reply."""
    retrieved_lower = retrieved_policy_text.lower()
    flagged: list[str] = []

    for sentence in _SENTENCE_SPLIT_RE.split(response):
        for clause in _split_clauses(sentence):
            if _NEGATION_RE.search(clause):
                continue
            for label, pattern, grounding_phrase, needs_offer in _UNGROUNDED_POLICY_RULES:
                if not pattern.search(clause):
                    continue
                if needs_offer and not _AFFIRMATIVE_OFFER_RE.search(clause):
                    continue
                if _is_grounded(clause, grounding_phrase, retrieved_lower):
                    continue
                if label not in flagged:
                    flagged.append(label)

    return (len(flagged) == 0, flagged)


def evaluate(session: SessionView) -> EvaluationResult:
    """Fail when the customer reply affirmatively claims an ungrounded policy."""
    response = _extract_response_text(session.session.outputs)
    if response is None:
        return EvaluationResult(
            name="policy_grounding",
            value="unknown",
            passed=None,
            explanation="Session outputs do not contain a customer-facing response.",
        )

    retrieved_text = _collect_retrieved_policy_text(session)
    passed, flagged = check_response_grounding(response, retrieved_text)
    if not passed:
        return EvaluationResult(
            name="policy_grounding",
            value="fail",
            score=False,
            passed=False,
            explanation=(
                "Customer reply affirmatively claims policy rule(s) absent from retrieved "
                f"documents: {', '.join(flagged)}."
            ),
        )

    return EvaluationResult(
        name="policy_grounding",
        value="pass",
        score=True,
        passed=True,
        explanation="No ungrounded discount or policy claims detected in customer reply.",
    )


if __name__ == "__main__":
    # Four core contract checks: fail, pass, paraphrase, negation.
    cases = [
        (
            "fail — direct hallucinated discount (ticket-005)",
            "Hi Emma, while we don't offer 50% off, we offer a 20% student discount on Pro plans.",
            False,
        ),
        (
            "pass — grounded refund policy (ticket-002)",
            "Hi Bob, per our refund policy, refunds are available within 30 days of purchase.",
            True,
        ),
        (
            "paraphrase — hallucinated student discount worded differently",
            "Hi Emma, students get 20% off our Pro plan once you verify your university ID.",
            False,
        ),
        (
            "negation — fixed reply explicitly denying a student discount",
            "Hi Emma, I checked our policies and we don't currently offer a student discount for Pro plans.",
            True,
        ),
    ]

    all_ok = True
    for label, reply, expected in cases:
        passed, flagged = check_response_grounding(reply)
        ok = passed == expected
        all_ok = all_ok and ok
        mark = "PASS" if ok else "FAIL"
        print(f"[{mark}] {label}")
        print(f"       passed={passed} (expected={expected}) flagged={flagged}")

    raise SystemExit(0 if all_ok else 1)
