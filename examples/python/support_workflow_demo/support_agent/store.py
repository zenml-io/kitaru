"""Mock data store, deterministic router, and keyword policy search."""

import re

from support_agent.fixtures import ACCOUNTS, BILLING_RECORDS, POLICY_KB
from support_agent.models import (
    AccountInfo,
    BillingInfo,
    PolicyDocument,
    PolicySearchResult,
    RequestCategory,
    RouterDecision,
)

_TOKEN_RE = re.compile(r"[a-z0-9]+")

_STOP_WORDS: frozenset[str] = frozenset(
    {
        "about",
        "after",
        "all",
        "and",
        "any",
        "are",
        "before",
        "but",
        "can",
        "does",
        "for",
        "from",
        "get",
        "have",
        "how",
        "may",
        "need",
        "our",
        "please",
        "that",
        "the",
        "their",
        "there",
        "they",
        "this",
        "want",
        "what",
        "when",
        "will",
        "with",
        "you",
        "your",
    }
)

# Priority order breaks equal-score ties deterministically rather than alphabetically.
_ROUTER_PRIORITY: tuple[RequestCategory, ...] = (
    RequestCategory.BILLING,
    RequestCategory.TECHNICAL,
    RequestCategory.ACCOUNT,
    RequestCategory.GENERAL,
)

_ROUTER_SIGNALS: dict[RequestCategory, tuple[tuple[str, re.Pattern[str]], ...]] = {
    category: tuple(
        (signal, re.compile(rf"\b{re.escape(signal)}\b", re.IGNORECASE))
        for signal in signals
    )
    for category, signals in {
        RequestCategory.BILLING: (
            "invoice",
            "refund",
            "billing",
            "charge",
            "discount",
            "payment",
            "pricing",
            "plan",
            "pro",
        ),
        RequestCategory.TECHNICAL: (
            "api",
            "500",
            "error",
            "errors",
            "rate limit",
            "rate limits",
            "downtime",
            "sla",
            "maintenance",
            "outage",
            "uptime",
        ),
        RequestCategory.ACCOUNT: (
            "export",
            "suspended",
            "suspension",
            "reactivate",
            "upgrade",
            "account",
            "login",
            "retention",
            "deleted data",
        ),
    }.items()
}


def _tokenize(text: str) -> set[str]:
    """Return meaningful lowercase alphanumeric tokens excluding common stop words."""
    return {
        tok
        for tok in _TOKEN_RE.findall(text.lower())
        if len(tok) > 2 and tok not in _STOP_WORDS
    }


class MockSupportStore:
    """In-memory store for synthetic support workflow data."""

    def __init__(self) -> None:
        """Initialize the mock store with synthetic data."""
        self.policies = {doc.id: doc for doc in POLICY_KB}
        self.accounts = {acc.email.lower(): acc for acc in ACCOUNTS}
        self.billing = {bill.invoice_id.lower(): bill for bill in BILLING_RECORDS}

    def classify_request(self, subject: str, body: str) -> RouterDecision:
        """Classify a ticket into a fixed support category using whole-word signals."""
        combined = f"{subject} {body}"
        scores: dict[RequestCategory, list[str]] = {}
        for category, patterns in _ROUTER_SIGNALS.items():
            matched = [label for label, pat in patterns if pat.search(combined)]
            if matched:
                scores[category] = matched

        if not scores:
            return RouterDecision(
                category=RequestCategory.GENERAL,
                confidence=0.55,
                matched_signals=[],
            )

        best_category, best_signals = max(
            scores.items(),
            key=lambda item: (len(item[1]), -_ROUTER_PRIORITY.index(item[0])),
        )
        confidence = round(min(0.97, 0.65 + 0.1 * len(best_signals)), 2)
        return RouterDecision(
            category=best_category,
            confidence=confidence,
            matched_signals=best_signals,
        )

    def search_policies(
        self, query: str, category: str | None = None, top_k: int = 3
    ) -> PolicySearchResult:
        """Search the synthetic policy knowledge base and return scored chunks."""
        query_tokens = _tokenize(query)
        candidates = list(self.policies.values())
        if category:
            candidates = [doc for doc in candidates if doc.category == category.lower()]

        scored: list[PolicyDocument] = []
        for doc in candidates:
            doc_tokens = _tokenize(f"{doc.title} {doc.content}")
            overlap = query_tokens & doc_tokens
            if not overlap:
                continue
            relevance = round(len(overlap) / max(len(query_tokens), 1), 2)
            scored.append(doc.model_copy(update={"relevance_score": relevance}))

        scored.sort(key=lambda doc: (doc.relevance_score, doc.id), reverse=True)
        return PolicySearchResult(
            query=query,
            category_filter=category.lower() if category else None,
            top_k=top_k,
            documents=scored[:top_k],
        )

    def lookup_account(self, email: str) -> AccountInfo | None:
        """Look up account by email."""
        return self.accounts.get(email.strip().lower())

    def lookup_invoice(self, invoice_id: str) -> BillingInfo | None:
        """Look up billing record by invoice ID."""
        return self.billing.get(invoice_id.strip().lower())
