"""Customer support workflow agent using PydanticAI and Kitaru.

This demonstrates a FIXED workflow (not autonomous):
1. Classify request (router)
2. Retrieve from policy knowledge base
3. Optionally call tools (account/billing lookup)
4. Draft customer response

All data is synthetic. No real accounts or billing records are accessed.
"""

import asyncio
from typing import Any

from kitaru.task import get_task_inputs
from kitaru_pydantic_ai import KitaruAgent
from pydantic_ai import Agent
from pydantic_ai.models import KnownModelName, Model

from support_agent.models import Resolution, TicketInput
from support_agent.store import MockSupportStore

MODEL: KnownModelName = "openai:gpt-5-nano"

ROUTER_INSTRUCTIONS = """You are a request classifier for a customer support workflow.

Classify each incoming request into ONE of these categories:
- billing: Payment, invoices, refunds, pricing
- technical: API, errors, downtime, performance
- account: Login, settings, data export, suspension
- general: Everything else

Return only the category name, nothing else."""

WORKFLOW_INSTRUCTIONS = """You are a customer support agent following a fixed workflow:

1. CLASSIFY the request using the router
2. RETRIEVE relevant policies from the knowledge base
3. LOOK UP account or billing data if needed
4. DRAFT a professional response

Guidelines:
- Address the customer by first name
- Be clear, helpful, and professional
- Base your answer on retrieved policies and tool results
- If the policy doesn't cover the question, say so clearly
- If you need to escalate, explain why
- All data in this demo is synthetic

Always call tools in this order: router, then retrieval, then account/billing lookup if needed."""


def get_ticket_input(value: Any) -> TicketInput:
    """Unwrap the latest imported turn into one ticket input."""
    if isinstance(value, dict) and isinstance(value.get("turns"), list):
        turns = value["turns"]
        if not turns:
            raise ValueError("The imported session has no turns.")
        value = turns[-1].get("inputs")
    return TicketInput.model_validate(value)


def build_prompt(ticket: TicketInput) -> str:
    """Render the incoming request."""
    return (
        f"Ticket: {ticket.ticket_id}\n"
        f"From: {ticket.customer_name} <{ticket.email}>\n"
        f"Subject: {ticket.subject}\n\n"
        f"{ticket.body}"
    )


def build_agent(
    store: MockSupportStore,
    model: Model | KnownModelName = MODEL,
) -> Agent[None, Resolution]:
    """Build the support workflow agent with a fixed pipeline."""
    agent = Agent[None, Resolution](
        model,
        output_type=Resolution,
        instructions=WORKFLOW_INSTRUCTIONS,
        retries=1,
    )

    @agent.tool_plain
    def classify_request(subject: str, body: str) -> dict[str, str]:
        """Classify the request category (billing, technical, account, or general)."""
        return {
            "instruction": "Call this first to classify the request",
            "input": f"Subject: {subject}\nBody: {body}",
        }

    @agent.tool_plain
    def search_policies(query: str, category: str | None = None) -> list[dict[str, Any]]:
        """Search the policy knowledge base for relevant documents."""
        docs = store.search_policies(query, category, top_k=3)
        return [
            {
                "id": doc.id,
                "category": doc.category,
                "title": doc.title,
                "content": doc.content,
                "relevance_score": doc.relevance_score,
            }
            for doc in docs
        ]

    @agent.tool_plain
    def lookup_account(email: str) -> dict[str, Any] | None:
        """Look up customer account by email."""
        account = store.lookup_account(email)
        if account:
            return {
                "account_id": account.account_id,
                "email": account.email,
                "name": account.name,
                "plan": account.plan,
                "status": account.status,
                "metadata": account.metadata,
            }
        return None

    @agent.tool_plain
    def lookup_invoice(invoice_id: str) -> dict[str, Any] | None:
        """Look up billing record by invoice ID."""
        billing = store.lookup_invoice(invoice_id)
        if billing:
            return {
                "invoice_id": billing.invoice_id,
                "account_id": billing.account_id,
                "amount": billing.amount,
                "status": billing.status,
                "due_date": billing.due_date,
                "metadata": billing.metadata,
            }
        return None

    return agent


async def main() -> None:
    """Run one support workflow and record its session in Kitaru."""
    ticket = get_ticket_input(get_task_inputs())
    pydantic_agent = build_agent(MockSupportStore())
    agent = KitaruAgent(
        pydantic_agent,
        session_name=f"Support ticket: {ticket.ticket_id}",
    )
    result = await agent.run(build_prompt(ticket))
    print(result.output.model_dump_json())


if __name__ == "__main__":
    asyncio.run(main())
