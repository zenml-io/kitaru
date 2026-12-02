"""Customer support workflow agent using PydanticAI and Kitaru.

This demonstrates a fixed customer-support workflow:
1. Classify request (router)
2. Retrieve from the policy knowledge base
3. Optionally look up account or invoice records
4. Draft the customer response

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

WORKFLOW_INSTRUCTIONS = """You are a customer support agent following a fixed workflow:

1. CLASSIFY the request by calling classify_request.
2. RETRIEVE relevant policies by calling search_policies.
3. LOOK UP account or billing records (lookup_account / lookup_invoice) when relevant.
4. DRAFT a clear, helpful response addressed to the customer by first name.

Guidelines:
- Call tools in order: classify_request, then search_policies, then lookup tools if needed.
- Prioritize a concise, helpful resolution for the customer.
- Escalate only when you cannot resolve the ticket directly.
- All accounts, invoices, and policies in this example are synthetic."""


def get_ticket_input(value: Any) -> TicketInput:
    """Unwrap the latest imported turn into one ticket input."""
    if isinstance(value, dict) and isinstance(value.get("turns"), list):
        turns = value["turns"]
        if not turns:
            raise ValueError("The imported session has no turns.")
        value = turns[-1].get("inputs")
    return TicketInput.model_validate(value)


def build_prompt(ticket: TicketInput) -> str:
    """Render the incoming customer support ticket."""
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
    """Build the support workflow agent around an isolated in-memory store."""
    agent = Agent[None, Resolution](
        model,
        output_type=Resolution,
        instructions=WORKFLOW_INSTRUCTIONS,
        retries=1,
    )

    @agent.tool_plain
    def classify_request(subject: str, body: str) -> dict[str, Any]:
        """Classify the request into billing, technical, account, or general."""
        return store.classify_request(subject, body).model_dump(mode="json")

    @agent.tool_plain
    def search_policies(
        query: str, category: str | None = None
    ) -> dict[str, Any]:
        """Search the policy knowledge base and return matching chunks with scores."""
        return store.search_policies(query, category, top_k=3).model_dump(mode="json")

    @agent.tool_plain
    def lookup_account(email: str) -> dict[str, Any]:
        """Look up a customer account by email address."""
        account = store.lookup_account(email)
        if account is None:
            return {"found": False, "email": email, "error": "account_not_found"}
        return {"found": True, **account.model_dump(mode="json")}

    @agent.tool_plain
    def lookup_invoice(invoice_id: str) -> dict[str, Any]:
        """Look up a billing invoice by invoice ID."""
        billing = store.lookup_invoice(invoice_id)
        if billing is None:
            return {
                "found": False,
                "invoice_id": invoice_id,
                "error": "invoice_not_found",
            }
        return {"found": True, **billing.model_dump(mode="json")}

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
