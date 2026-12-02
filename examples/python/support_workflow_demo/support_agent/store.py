"""Mock data store for the support workflow demo."""

from support_agent.fixtures import ACCOUNTS, BILLING_RECORDS, POLICY_KB
from support_agent.models import AccountInfo, BillingInfo, PolicyDocument


class MockSupportStore:
    """In-memory store for support workflow data."""

    def __init__(self) -> None:
        """Initialize the mock store with synthetic data."""
        self.policies = {doc.id: doc for doc in POLICY_KB}
        self.accounts = {acc.email: acc for acc in ACCOUNTS}
        self.billing = {bill.invoice_id: bill for bill in BILLING_RECORDS}

    def search_policies(
        self, query: str, category: str | None = None, top_k: int = 3
    ) -> list[PolicyDocument]:
        """Simple keyword-based policy search."""
        query_lower = query.lower()
        candidates = list(self.policies.values())

        if category:
            candidates = [doc for doc in candidates if doc.category == category]

        scored = []
        for doc in candidates:
            score = 0.0
            searchable = (doc.title + " " + doc.content).lower()

            for word in query_lower.split():
                if len(word) > 3 and word in searchable:
                    score += 1.0

            if score > 0:
                doc.relevance_score = score
                scored.append(doc)

        scored.sort(key=lambda d: d.relevance_score, reverse=True)
        return scored[:top_k]

    def lookup_account(self, email: str) -> AccountInfo | None:
        """Look up account by email."""
        return self.accounts.get(email)

    def lookup_invoice(self, invoice_id: str) -> BillingInfo | None:
        """Look up billing record by invoice ID."""
        return self.billing.get(invoice_id)
