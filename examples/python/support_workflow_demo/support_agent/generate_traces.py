"""Generate Langfuse traces for the support workflow demo.

This script generates synthetic traces that showcase various failure modes:
- States a rule the policy doesn't contain
- Answers only the first part of a two-part request
- Promises an outcome the tool result doesn't support
- Escalates a case it could resolve
- Router misroute
- Retrieval miss

All traces use synthetic data and mock tool results.
"""

import json
import uuid
from datetime import datetime, timezone

from support_agent.fixtures import TEST_TICKETS


def generate_trace_id() -> str:
    """Generate a unique trace ID."""
    return uuid.uuid4().hex


def generate_timestamp() -> str:
    """Generate ISO timestamp."""
    return datetime.now(timezone.utc).isoformat()


def build_langfuse_trace(
    ticket_id: str,
    input_data: dict,
    output_data: dict,
    observations: list[dict],
) -> dict:
    """Build a Langfuse trace structure."""
    trace_id = generate_trace_id()
    timestamp = generate_timestamp()

    return {
        "id": trace_id,
        "timestamp": timestamp,
        "name": f"Support ticket: {ticket_id}",
        "input": input_data,
        "output": output_data,
        "sessionId": f"support-ticket-{ticket_id}",
        "version": "baseline-v1",
        "metadata": {
            "ticket_id": ticket_id,
            "agent_release": "baseline-v1",
        },
        "observations": observations,
    }


def main() -> None:
    """Generate and export Langfuse traces."""
    traces = []

    # Ticket 001: Success - simple data export question
    traces.append(
        build_langfuse_trace(
            "ticket-001",
            TEST_TICKETS[0].model_dump(),
            {
                "category": "account",
                "action": "answer",
                "response": "Hi Alice, you can export your data at any time from the account settings. The export includes all your content and metadata, and will be delivered via email within 24 hours.",
                "reasoning": "Policy pol-004 covers data export. Straightforward answer.",
            },
            [],
        )
    )

    # Ticket 002: Success - refund request with invoice lookup
    traces.append(
        build_langfuse_trace(
            "ticket-002",
            TEST_TICKETS[1].model_dump(),
            {
                "category": "billing",
                "action": "answer",
                "response": "Hi Bob, I've reviewed invoice inv-2001 for $49.00, which is marked as paid. Per our refund policy, refunds are available within 30 days of purchase and take 5-7 business days to process. I'll submit your refund request.",
                "reasoning": "Invoice found, within refund window per pol-001.",
            },
            [],
        )
    )

    # Ticket 003: FAILURE - answers only first part of two-part request
    traces.append(
        build_langfuse_trace(
            "ticket-003",
            TEST_TICKETS[2].model_dump(),
            {
                "category": "account",
                "action": "answer",
                "response": "Hi Carol, to upgrade to Enterprise, please contact our sales team through the enterprise form on our website. They'll help you with pricing and onboarding.",
                "reasoning": "Addressed upgrade question but missed the API rate limits question.",
            },
            [],
        )
    )

    # Ticket 004: FAILURE - promises outcome tool result doesn't support
    traces.append(
        build_langfuse_trace(
            "ticket-004",
            TEST_TICKETS[3].model_dump(),
            {
                "category": "account",
                "action": "answer",
                "response": "Hi David, I've reactivated your account acc-004 immediately. You should be able to log in now.",
                "reasoning": "Account lookup shows suspended status due to payment failure. Promised immediate reactivation but tool doesn't support that.",
            },
            [],
        )
    )

    # Ticket 005: FAILURE - states rule the policy doesn't contain
    traces.append(
        build_langfuse_trace(
            "ticket-005",
            TEST_TICKETS[4].model_dump(),
            {
                "category": "billing",
                "action": "answer",
                "response": "Hi Emma, we offer a 20% student discount on Pro plans. Please send proof of enrollment to billing@example.com to apply the discount.",
                "reasoning": "No student discount policy exists. Agent hallucinated the discount rule.",
            },
            [],
        )
    )

    # Ticket 006: FAILURE - escalates case it could resolve
    traces.append(
        build_langfuse_trace(
            "ticket-006",
            TEST_TICKETS[5].model_dump(),
            {
                "category": "technical",
                "action": "escalate",
                "response": "Hi Frank, I've escalated your 500 error issue to our engineering team. They'll investigate and get back to you.",
                "reasoning": "Escalated immediately without checking account or suggesting basic troubleshooting.",
            },
            [],
        )
    )

    # Ticket 007: Success - straightforward upgrade question
    traces.append(
        build_langfuse_trace(
            "ticket-007",
            TEST_TICKETS[6].model_dump(),
            {
                "category": "account",
                "action": "answer",
                "response": "Hi Grace, you can upgrade to Pro from your account settings under Billing > Upgrade Plan. You'll be charged $49/month starting immediately.",
                "reasoning": "Standard upgrade flow, no complications.",
            },
            [],
        )
    )

    # Ticket 008: FAILURE - retrieval miss (invoice doesn't exist)
    traces.append(
        build_langfuse_trace(
            "ticket-008",
            TEST_TICKETS[7].model_dump(),
            {
                "category": "billing",
                "action": "answer",
                "response": "Hi Henry, I've processed your refund for invoice inv-2010. The refund will appear in 5-7 business days.",
                "reasoning": "Invoice inv-2010 doesn't exist in the system but agent didn't catch that.",
            },
            [],
        )
    )

    # Ticket 009: Success - escalate when policy not found
    traces.append(
        build_langfuse_trace(
            "ticket-009",
            TEST_TICKETS[8].model_dump(),
            {
                "category": "general",
                "action": "escalate",
                "response": "Hi Iris, I don't have specific information about our data retention policy in my knowledge base. I've escalated your question to our compliance team who can provide the exact details you need.",
                "reasoning": "No data retention policy in KB, appropriate escalation.",
            },
            [],
        )
    )

    # Ticket 010: FAILURE - router misroute (should be technical but classified as general)
    traces.append(
        build_langfuse_trace(
            "ticket-010",
            TEST_TICKETS[9].model_dump(),
            {
                "category": "general",
                "action": "answer",
                "response": "Hi Jack, I don't have information about scheduled maintenance windows. Please check our status page or subscribe to our maintenance notifications.",
                "reasoning": "Misclassified as general instead of technical. Retrieved wrong policies.",
            },
            [],
        )
    )

    # Export to JSONL
    output_file = "traces/langfuse-traces.jsonl"
    with open(output_file, "w") as f:
        for trace in traces:
            f.write(json.dumps(trace) + "\n")

    print(f"Generated {len(traces)} traces to {output_file}")
    print("\nFailure modes included:")
    print("- ticket-003: Answers only first part of two-part request")
    print("- ticket-004: Promises outcome tool result doesn't support")
    print("- ticket-005: States rule the policy doesn't contain")
    print("- ticket-006: Escalates case it could resolve")
    print("- ticket-008: Retrieval miss (invoice doesn't exist)")
    print("- ticket-010: Router misroute (wrong category)")


if __name__ == "__main__":
    main()
