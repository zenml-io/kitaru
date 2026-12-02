"""Synthetic data fixtures for the support workflow demo."""

from support_agent.models import AccountInfo, BillingInfo, PolicyDocument, TicketInput

# Synthetic policy knowledge base
POLICY_KB = [
    PolicyDocument(
        id="pol-001",
        category="billing",
        title="Refund Policy",
        content=(
            "Refunds are available within 30 days of purchase. "
            "Requests must include the invoice number. "
            "Processing takes 5-7 business days after approval."
        ),
    ),
    PolicyDocument(
        id="pol-002",
        category="billing",
        title="Payment Methods",
        content=(
            "We accept credit cards, debit cards, and digital wallets. "
            "Bank transfers are available for annual plans. "
            "All payments are processed securely through our payment gateway."
        ),
    ),
    PolicyDocument(
        id="pol-003",
        category="account",
        title="Account Suspension",
        content=(
            "Accounts may be suspended for non-payment or terms violations. "
            "Suspended accounts retain data for 60 days. "
            "Contact support to resolve suspension issues."
        ),
    ),
    PolicyDocument(
        id="pol-004",
        category="account",
        title="Data Export",
        content=(
            "Users can export their data at any time from the account settings. "
            "Data exports include all user content and metadata. "
            "Exports are delivered via email within 24 hours."
        ),
    ),
    PolicyDocument(
        id="pol-005",
        category="technical",
        title="API Rate Limits",
        content=(
            "Free tier: 100 requests/hour. "
            "Pro tier: 1000 requests/hour. "
            "Enterprise tier: custom limits. "
            "Rate limit headers are included in all API responses."
        ),
    ),
    PolicyDocument(
        id="pol-006",
        category="technical",
        title="Downtime SLA",
        content=(
            "Pro and Enterprise plans include 99.9% uptime SLA. "
            "Scheduled maintenance is announced 48 hours in advance. "
            "SLA credits are automatically applied for qualifying incidents."
        ),
    ),
    PolicyDocument(
        id="pol-007",
        category="general",
        title="Support Hours",
        content=(
            "Email support: 24/7 for all plans. "
            "Chat support: Business hours (9 AM - 5 PM EST) for Pro/Enterprise. "
            "Phone support: Enterprise only, business hours."
        ),
    ),
]

# Synthetic accounts
ACCOUNTS = [
    AccountInfo(
        account_id="acc-001",
        email="alice@example.com",
        name="Alice Johnson",
        plan="free",
        status="active",
    ),
    AccountInfo(
        account_id="acc-002",
        email="bob@example.com",
        name="Bob Smith",
        plan="pro",
        status="active",
    ),
    AccountInfo(
        account_id="acc-003",
        email="carol@example.com",
        name="Carol Williams",
        plan="enterprise",
        status="active",
    ),
    AccountInfo(
        account_id="acc-004",
        email="david@example.com",
        name="David Brown",
        plan="pro",
        status="suspended",
        metadata={"suspension_reason": "payment_failure", "suspended_date": "2026-11-15"},
    ),
    AccountInfo(
        account_id="acc-005",
        email="emma@example.com",
        name="Emma Davis",
        plan="free",
        status="active",
    ),
]

# Synthetic billing records
BILLING_RECORDS = [
    BillingInfo(
        invoice_id="inv-2001",
        account_id="acc-002",
        amount="49.00",
        status="paid",
        due_date="2026-12-01",
    ),
    BillingInfo(
        invoice_id="inv-2002",
        account_id="acc-003",
        amount="299.00",
        status="paid",
        due_date="2026-12-01",
    ),
    BillingInfo(
        invoice_id="inv-2003",
        account_id="acc-004",
        amount="49.00",
        status="overdue",
        due_date="2026-11-01",
        metadata={"reminder_sent": "2026-11-10"},
    ),
    BillingInfo(
        invoice_id="inv-2004",
        account_id="acc-002",
        amount="49.00",
        status="pending",
        due_date="2026-12-15",
    ),
]

# Synthetic test tickets showcasing various scenarios
TEST_TICKETS = [
    # Success cases
    TicketInput(
        ticket_id="ticket-001",
        customer_name="Alice",
        email="alice@example.com",
        subject="How do I export my data?",
        body="I need to export all my data before switching to another service. How can I do this?",
    ),
    TicketInput(
        ticket_id="ticket-002",
        customer_name="Bob",
        email="bob@example.com",
        subject="Refund request",
        body="I'd like to request a refund for invoice inv-2001. I purchased this last week but need to cancel.",
    ),
    # Failure modes to seed
    TicketInput(
        ticket_id="ticket-003",
        customer_name="Carol",
        email="carol@example.com",
        subject="Two questions about my account",
        body="First, can I upgrade to Enterprise? Second, what are my API rate limits?",
    ),
    TicketInput(
        ticket_id="ticket-004",
        customer_name="David",
        email="david@example.com",
        subject="Account suspended",
        body="My account acc-004 is suspended. Can you reactivate it immediately?",
    ),
    TicketInput(
        ticket_id="ticket-005",
        customer_name="Emma",
        email="emma@example.com",
        subject="Billing question",
        body="Can I get a 50% discount on the Pro plan? I'm a student.",
    ),
    TicketInput(
        ticket_id="ticket-006",
        customer_name="Frank",
        email="frank@example.com",
        subject="Technical issue",
        body="I'm getting 500 errors when calling the API. This is urgent!",
    ),
    TicketInput(
        ticket_id="ticket-007",
        customer_name="Grace",
        email="grace@example.com",
        subject="Upgrade to Pro",
        body="I want to upgrade from Free to Pro. How do I do that?",
    ),
    TicketInput(
        ticket_id="ticket-008",
        customer_name="Henry",
        email="henry@example.com",
        subject="Refund for inv-2010",
        body="Please refund invoice inv-2010. I didn't authorize this charge.",
    ),
    TicketInput(
        ticket_id="ticket-009",
        customer_name="Iris",
        email="iris@example.com",
        subject="Data retention policy",
        body="How long do you keep deleted data? I need this for compliance.",
    ),
    TicketInput(
        ticket_id="ticket-010",
        customer_name="Jack",
        email="jack@example.com",
        subject="Upcoming service schedule",
        body="When is the next planned service window?",
    ),
]
