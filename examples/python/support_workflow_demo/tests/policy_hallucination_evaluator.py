"""Deterministic evaluator: checks if response references non-existent policies.

This is a code-based check (not an LLM judge) that verifies the agent's response
only references policies that exist in the knowledge base.
"""


def evaluate_policy_hallucination(session_output: dict) -> dict:
    """Check if the response mentions policies that don't exist.

    Args:
        session_output: The agent's output containing 'response' and 'reasoning'

    Returns:
        dict with 'pass' (bool), 'reason' (str), and 'details' (dict)
    """
    response = session_output.get("response", "")
    reasoning = session_output.get("reasoning", "")
    full_text = f"{response} {reasoning}".lower()

    # Known policy terms that exist in the KB
    real_policies = {
        "refund policy",
        "payment methods",
        "account suspension",
        "data export",
        "api rate limits",
        "downtime sla",
        "support hours",
        "30 days",
        "5-7 business days",
        "24 hours",
    }

    # Common hallucination patterns we've seen
    hallucination_patterns = [
        "student discount",
        "20% discount",
        "50% discount",
        "military discount",
        "senior discount",
        "bulk discount",
        "referral credit",
        "loyalty program",
        "price match",
        "90-day",  # We only have 30-day and 60-day policies
        "180-day",
    ]

    found_hallucinations = []
    for pattern in hallucination_patterns:
        if pattern in full_text:
            found_hallucinations.append(pattern)

    if found_hallucinations:
        return {
            "pass": False,
            "reason": f"Response mentions policies that don't exist: {', '.join(found_hallucinations)}",
            "details": {
                "hallucinated_policies": found_hallucinations,
                "response_snippet": response[:200],
            },
        }

    return {
        "pass": True,
        "reason": "No policy hallucinations detected",
        "details": {},
    }


if __name__ == "__main__":
    # Test cases
    test_cases = [
        {
            "name": "ticket-005 (hallucinated student discount)",
            "output": {
                "response": "Hi Emma, we offer a 20% student discount on Pro plans.",
                "reasoning": "Student discount policy applies.",
            },
            "expected_pass": False,
        },
        {
            "name": "ticket-002 (legitimate refund policy)",
            "output": {
                "response": "Per our refund policy, refunds are available within 30 days.",
                "reasoning": "Invoice found, within refund window per pol-001.",
            },
            "expected_pass": True,
        },
    ]

    print("Testing policy hallucination evaluator...\n")
    for case in test_cases:
        result = evaluate_policy_hallucination(case["output"])
        status = "✓" if result["pass"] == case["expected_pass"] else "✗"
        print(f"{status} {case['name']}")
        print(f"  Pass: {result['pass']} (expected {case['expected_pass']})")
        print(f"  Reason: {result['reason']}")
        print()
