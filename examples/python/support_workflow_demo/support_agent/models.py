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


class PolicyDocument(BaseModel):
    """Policy knowledge base document."""

    id: str
    category: str
    title: str
    content: str
    relevance_score: float = 0.0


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
