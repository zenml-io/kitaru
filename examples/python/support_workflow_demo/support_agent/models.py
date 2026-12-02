"""Data models for the customer support workflow."""

from enum import Enum
from typing import Any

from pydantic import BaseModel, Field


class RequestCategory(str, Enum):
    """Request category from the router."""

    BILLING = "billing"
    TECHNICAL = "technical"
    ACCOUNT = "account"
    GENERAL = "general"


class TicketInput(BaseModel):
    """Incoming customer support request."""

    ticket_id: str = Field(description="Unique ticket identifier")
    customer_name: str = Field(description="Customer name")
    email: str = Field(description="Customer email")
    subject: str = Field(description="Request subject")
    body: str = Field(description="Request body")


class RouterDecision(BaseModel):
    """Structured output returned by the deterministic request router."""

    category: RequestCategory
    confidence: float = Field(ge=0.0, le=1.0)
    matched_signals: list[str] = Field(default_factory=list)
    router_version: str = "keyword-router-v1"


class PolicyDocument(BaseModel):
    """Policy knowledge base document."""

    id: str
    category: str
    title: str
    content: str
    relevance_score: float = 0.0


class PolicySearchResult(BaseModel):
    """Retrieved policy chunks together with retriever metadata."""

    query: str
    category_filter: str | None = None
    top_k: int = 3
    index_version: str = "support-kb-v1"
    retriever: str = "keyword-overlap-v1"
    documents: list[PolicyDocument] = Field(default_factory=list)


class AccountInfo(BaseModel):
    """Customer account information."""

    account_id: str
    email: str
    name: str
    plan: str
    status: str
    metadata: dict[str, Any] = Field(default_factory=dict)


class BillingInfo(BaseModel):
    """Billing record information."""

    invoice_id: str
    account_id: str
    amount: str
    status: str
    due_date: str
    metadata: dict[str, Any] = Field(default_factory=dict)


class Resolution(BaseModel):
    """Final support response."""

    category: str = Field(description="Classified category")
    action: str = Field(description="Action taken: answer, escalate, or pending")
    response: str = Field(description="Customer-facing reply")
    reasoning: str = Field(description="Internal reasoning for the resolution")
