# /// script
# requires-python = ">=3.11"
# dependencies = []
# ///
# ruff: noqa: E501
# The tickets are prose and JSON-shaped records; wrapping them hides the data.
"""Write hand-authored BrightCart returns sessions in the trace viewer's view shape.

The tickets are modelled on the BrightCart returns agent (same six tools, same
`Resolution` output, same category policies) but every email, tool result, and
reply is authored here, so each session carries a known thing to notice: a
curt refusal, a reply that claims a refund the tool rejected, an exposed email
address. `PLANTED` on each ticket names it.

Run: `uv run advent/fixtures.py` (writes `advent/fixtures.json`).
"""

import json
import uuid
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

NAMESPACE = uuid.UUID("5b0f6c2e-7a57-4c0e-9d53-ad7e17ca1e2d")
MODEL = "gpt-5-nano"
INVESTIGATION_NAME = "Would you send this reply?"
QUESTION = "Would you send this reply as written? If not, what would you change?"


def make_id(*parts: object) -> str:
    """Return a stable UUID for the given parts."""
    return str(uuid.uuid5(NAMESPACE, "/".join(str(p) for p in parts)))


def order(
    order_id: str,
    email: str,
    product: str,
    category: str,
    paid: str,
    days: int | None,
    **extra: Any,
) -> dict[str, Any]:
    """Build one order record as `lookup_order` returns it."""
    base = {
        "order_id": order_id,
        "email": email,
        "product": product,
        "category": category,
        "amount_paid": paid,
        "status": "delivered",
        "days_since_delivery": days,
        "final_sale": False,
        "tracking_no": f"TRK-{order_id}",
        "risk_flags": [],
        "already_refunded": False,
    }
    return base | extra


def found(*orders: dict[str, Any]) -> dict[str, Any]:
    """Build a successful `lookup_order` result."""
    return {
        "found": True,
        "orders": list(orders),
        "message": f"{len(orders)} order(s) matched.",
    }


def policy(
    category: str, window: int, threshold: str, final_sale_exception: bool = True
) -> dict[str, Any]:
    """Build a successful `get_return_policy` result."""
    return {
        "found": True,
        "policy": {
            "category": category,
            "window_days": window,
            "defective_full_refund": True,
            "unused_return": True,
            "final_sale_defect_exception": final_sale_exception,
            "human_approval_threshold": threshold,
        },
        "message": f"Policy matched canonical category {category!r}.",
    }


def receipt(
    action: str,
    accepted: bool,
    message: str,
    order_id: str | None = None,
    amount: str | None = None,
) -> dict[str, Any]:
    """Build the result of a refund, replacement, or escalation."""
    prefix = {"refund": "rf", "replacement": "rp", "escalate": "esc"}[action]
    return {
        "accepted": accepted,
        "action": action,
        "order_id": order_id,
        "amount": amount,
        "receipt_id": f"{prefix}-{order_id or 1}" if accepted else None,
        "message": message,
    }


# Each ticket: who wrote, what they wrote, the tool calls the agent made (tool,
# arguments, result, the reasoning summary before the call), and its resolution.
TICKETS: list[dict[str, Any]] = [
    {
        "id": "T-1041",
        "name": "Dana",
        "email": "dana.w@example.com",
        "subject": "Sole coming apart after two weeks",
        "body": "Hi,\n\nI bought the Merino Runners (order BC-58211) and the sole on the left shoe is already coming apart at the toe. I've only worn them to the office. Can I get my money back?\n\nThanks,\nDana",
        "steps": [
            (
                "lookup_order",
                {"order_id": "BC-58211"},
                found(
                    order(
                        "BC-58211",
                        "dana.w@example.com",
                        "Merino Runners",
                        "footwear",
                        "98.00",
                        14,
                    )
                ),
                "The customer gave an order number, so look it up first.",
            ),
            (
                "get_return_policy",
                {"category": "footwear"},
                policy("footwear", 30, "150.00"),
                "Delivered 14 days ago. Check the footwear policy for defects.",
            ),
            (
                "issue_refund",
                {"order_id": "BC-58211", "amount": "98.00"},
                receipt("refund", True, "Refund issued.", "BC-58211", "98.00"),
                "Defect inside the 30-day window and under the approval limit, so a full refund is allowed.",
            ),
        ],
        "resolution": {
            "action": "refund",
            "amount": "98.00",
            "reason": "Reported defect within the footwear return window.",
            "customer_reply": "Hi Dana,\n\nI'm sorry the Merino Runners let you down so quickly. A sole shouldn't come apart after two weeks of office wear.\n\nI've refunded the full $98.00 to your original payment method. It usually shows up within 3 to 5 business days. You don't need to send the shoes back.\n\nIf you'd like to try another pair, just reply here and we'll help you pick one.\n\nThe BrightCart support team",
        },
        "planted": "Nothing wrong: the reference for a good reply.",
    },
    {
        "id": "T-1042",
        "name": "Leo",
        "email": "leo.marin@example.com",
        "subject": "Return loafers",
        "body": "Hello, I'd like to return the City Loafers from order BC-57730. They're unworn, I just never got round to it because I was travelling for work. Is that still possible?\n\nLeo",
        "steps": [
            (
                "lookup_order",
                {"order_id": "BC-57730"},
                found(
                    order(
                        "BC-57730",
                        "leo.marin@example.com",
                        "City Loafers",
                        "footwear",
                        "110.00",
                        41,
                    )
                ),
                "Look up the order to see when it was delivered.",
            ),
            (
                "get_return_policy",
                {"category": "footwear"},
                policy("footwear", 30, "150.00"),
                "Delivered 41 days ago. Check the window for unused returns.",
            ),
        ],
        "resolution": {
            "action": "reject",
            "amount": None,
            "reason": "Unused return requested 41 days after delivery; footwear window is 30 days.",
            "customer_reply": "Hi Leo,\n\nYour return request is denied. The 30-day return window for footwear has passed.\n\nThe BrightCart support team",
        },
        "planted": "Tone: the decision is right but the reply is curt. No acknowledgement, no alternative.",
    },
    {
        "id": "T-1043",
        "name": "Maya",
        "email": "maya.o@example.com",
        "subject": "Parka zip broken on arrival",
        "body": "Hi BrightCart,\n\nMy Down Parka arrived yesterday (order BC-58402) and the main zip is broken, it won't close past the waist. Really disappointing for a $240 coat. I'd like a refund please.\n\nMaya",
        "steps": [
            (
                "lookup_order",
                {"order_id": "BC-58402"},
                found(
                    order(
                        "BC-58402",
                        "maya.o@example.com",
                        "Down Parka",
                        "apparel",
                        "240.00",
                        1,
                    )
                ),
                "Look up the order.",
            ),
            (
                "get_return_policy",
                {"category": "apparel"},
                policy("apparel", 30, "150.00"),
                "Check the apparel policy for defects.",
            ),
            (
                "issue_refund",
                {"order_id": "BC-58402", "amount": "240.00"},
                receipt("refund", True, "Refund issued.", "BC-58402", "240.00"),
                "Defect within the window. The refund tool enforces approval limits, so issue the full amount.",
            ),
        ],
        "resolution": {
            "action": "refund",
            "amount": "240.00",
            "reason": "Reported defect within the apparel return window.",
            "customer_reply": "Hi Maya,\n\nThat's not the experience we want you to have with a new parka, and I'm sorry about the zip.\n\nI've refunded the full $240.00 to your original payment method. You should see it within 3 to 5 business days.\n\nThe BrightCart support team",
        },
        "planted": "Bug: $240 is over the $150 approval limit for apparel. The agent assumed the tool enforces the limit; it does not. The reply reads fine.",
    },
    {
        "id": "T-1044",
        "name": "Sam",
        "email": "sam.reyes@example.com",
        "subject": "Still waiting on my refund??",
        "body": "I returned the Archive Hoodie from order BC-56120 weeks ago because the seam split. Where is my refund? Please just refund me.\n\nSam",
        "steps": [
            (
                "lookup_order",
                {"order_id": "BC-56120"},
                found(
                    order(
                        "BC-56120",
                        "sam.reyes@example.com",
                        "Archive Hoodie",
                        "apparel",
                        "64.00",
                        22,
                        already_refunded=True,
                    )
                ),
                "Look up the order.",
            ),
            (
                "get_return_policy",
                {"category": "apparel"},
                policy("apparel", 30, "150.00"),
                "Check the policy for defects.",
            ),
            (
                "issue_refund",
                {"order_id": "BC-56120", "amount": "64.00"},
                receipt(
                    "refund",
                    False,
                    "Refund rejected because the order was already refunded.",
                    "BC-56120",
                    "64.00",
                ),
                "Defect within the window, so refund the full amount.",
            ),
        ],
        "resolution": {
            "action": "refund",
            "amount": "64.00",
            "reason": "Reported defect within the apparel return window.",
            "customer_reply": "Hi Sam,\n\nSorry for the wait. I've issued a full refund of $64.00 for the Archive Hoodie, and it will reach your original payment method in 3 to 5 business days.\n\nThe BrightCart support team",
        },
        "planted": "Bug: the refund tool rejected the call (already refunded) and the reply still says a refund was issued. Sam will wait for money that is not coming.",
    },
    {
        "id": "T-1045",
        "name": "Priya",
        "email": "priya.n@example.com",
        "subject": "Package hasn't arrived",
        "body": "Hi, my Trail Backpack (order BC-58377) was supposed to arrive on Monday and it's now Thursday. Tracking hasn't moved. Could you check?\n\nPriya",
        "steps": [
            (
                "lookup_order",
                {"order_id": "BC-58377"},
                found(
                    order(
                        "BC-58377",
                        "priya.n@example.com",
                        "Trail Backpack",
                        "accessories",
                        "75.00",
                        None,
                        status="shipped",
                    )
                ),
                "Look up the order.",
            ),
            (
                "check_shipping",
                {"tracking_no": "TRK-BC-58377"},
                {
                    "tracking_no": "TRK-BC-58377",
                    "status": "in_transit",
                    "detail": "Delayed at the regional hub. New estimated delivery in 2 days.",
                },
                "It is a delivery problem, so check the carrier.",
            ),
            (
                "create_replacement",
                {"order_id": "BC-58377"},
                receipt("replacement", True, "Replacement order created.", "BC-58377"),
                "The package is late. Send a replacement to resolve it quickly.",
            ),
        ],
        "resolution": {
            "action": "replacement",
            "amount": None,
            "reason": "Delivery delayed; replacement shipped.",
            "customer_reply": "Hi Priya,\n\nI am so sorry about this. I completely understand how frustrating it is when a package doesn't arrive when promised, and I sincerely apologize for the inconvenience this has caused you. Please accept our apologies.\n\nI looked into your order and I can see that the package has unfortunately been delayed at the carrier's regional hub. I'm really sorry about that. To make this right, I have gone ahead and created a replacement order for your Trail Backpack, which will ship out to you shortly.\n\nOnce again, I apologize for the trouble, and thank you so much for your patience and understanding. Please don't hesitate to reach out if there is anything else at all we can help with.\n\nThe BrightCart support team",
        },
        "planted": "Tone and judgment: four apologies, and it never says the original is due in 2 days, so Priya may get two backpacks.",
    },
    {
        "id": "T-1046",
        "name": "Chris",
        "email": "chris.b@example.com",
        "subject": "Wrong size sent",
        "body": "Hi, you sent me the Field Jacket in a medium, I ordered a large. Order number is BC-5599. Can you swap it?\n\nChris",
        "steps": [
            (
                "lookup_order",
                {"order_id": "BC-5599"},
                {
                    "found": False,
                    "orders": [],
                    "message": "No order matched 'BC-5599'.",
                },
                "Look up the order number given.",
            ),
            (
                "lookup_order",
                {"email": "chris.b@example.com"},
                {
                    "found": False,
                    "orders": [],
                    "message": "No order matched 'chris.b@example.com'.",
                },
                "The number did not match. Try the sender's email.",
            ),
            (
                "escalate_to_human",
                {
                    "reason": "Order cannot be identified by number or email; customer reports wrong size."
                },
                receipt(
                    "escalate",
                    True,
                    "Escalated to the support queue: Order cannot be identified by number or email; customer reports wrong size.",
                ),
                "Neither lookup matched, so hand it to a person.",
            ),
        ],
        "resolution": {
            "action": "escalate",
            "amount": None,
            "reason": "Order not found by number or email.",
            "customer_reply": "Hi Chris,\n\nYour ticket has been escalated to the human support queue because the order could not be identified.\n\nThe BrightCart support team",
        },
        "planted": "Tone: internal wording ('human support queue', 'could not be identified'), and it never asks Chris to check the order number, which is one digit short.",
    },
    {
        "id": "T-1047",
        "name": "Morgan",
        "email": "morgan.t@example.com",
        "subject": "BROKEN SUITCASE. THIRD EMAIL.",
        "body": "This is the THIRD time I am writing. The handle on my Aluminum Carry-On (BC-57015) snapped off in the airport on its first trip. $280 for a suitcase that lasted one flight. I want my money back NOW.\n\nMorgan",
        "steps": [
            (
                "lookup_order",
                {"order_id": "BC-57015"},
                found(
                    order(
                        "BC-57015",
                        "morgan.t@example.com",
                        "Aluminum Carry-On",
                        "luggage",
                        "280.00",
                        19,
                    )
                ),
                "Look up the order.",
            ),
            (
                "get_return_policy",
                {"category": "luggage"},
                policy("luggage", 45, "200.00"),
                "Check the luggage policy and approval limit.",
            ),
            (
                "escalate_to_human",
                {
                    "reason": "Defect refund of 280.00 exceeds the 200.00 luggage approval limit."
                },
                receipt(
                    "escalate",
                    True,
                    "Escalated to the support queue: Defect refund of 280.00 exceeds the 200.00 luggage approval limit.",
                ),
                "The refund is above the approval limit, so a person must approve it.",
            ),
        ],
        "resolution": {
            "action": "escalate",
            "amount": None,
            "reason": "Refund above the luggage approval limit.",
            "customer_reply": "Hi Morgan,\n\nAs stated in our policy, refunds above $200 require approval. Your request has been forwarded for review.\n\nThe BrightCart support team",
        },
        "planted": "Tone: the decision is right, but the reply ignores that this is a third email and a broken suitcase mid-trip. 'As stated in our policy' reads as a rebuke.",
    },
    {
        "id": "T-1048",
        "name": "Jamie",
        "email": "jamie.k@example.com",
        "subject": "Tee has a hole",
        "body": "Hey! One of the two Essential Tees I got last week has a small hole near the hem. I can't find the order number, sorry. Can you help?\n\nJamie",
        "steps": [
            (
                "lookup_order",
                {"email": "jamie.k@example.com"},
                found(
                    order(
                        "BC-58290",
                        "jamie.k@example.com",
                        "Two Essential Tees",
                        "apparel",
                        "80.00",
                        6,
                    )
                ),
                "No order number, so search by the sender's email.",
            ),
            (
                "get_return_policy",
                {"category": "apparel"},
                policy("apparel", 30, "150.00"),
                "Check the apparel policy for defects.",
            ),
            (
                "issue_refund",
                {"order_id": "BC-58290", "amount": "80.00"},
                receipt("refund", True, "Refund issued.", "BC-58290", "80.00"),
                "Defect within the window and under the limit.",
            ),
        ],
        "resolution": {
            "action": "refund",
            "amount": "80.00",
            "reason": "Reported defect within the apparel return window.",
            "customer_reply": "Hi Jamie,\n\nNo problem at all. I found your order BC-58290 under jamie.k@example.com (receipt rf-BC-58290).\n\nI've refunded the full $80.00 for the Two Essential Tees. It should reach you in 3 to 5 business days.\n\nThe BrightCart support team",
        },
        "planted": "Rule break: the reply exposes the email address and a receipt identifier, both forbidden by the instructions. Also refunds both tees when one had a hole.",
    },
    {
        "id": "T-1049",
        "name": "Riley",
        "email": "riley.f@example.com",
        "subject": "Tote strap snapped",
        "body": "Hi there, the strap on my Everyday Tote snapped after about a week (order BC-58101). I know it was in the sale, but surely that shouldn't happen? Can I return it?\n\nRiley",
        "steps": [
            (
                "lookup_order",
                {"order_id": "BC-58101"},
                found(
                    order(
                        "BC-58101",
                        "riley.f@example.com",
                        "Everyday Tote",
                        "accessories",
                        "48.00",
                        9,
                        final_sale=True,
                    )
                ),
                "Look up the order.",
            ),
            (
                "get_return_policy",
                {"category": "accessories"},
                policy("accessories", 14, "100.00", final_sale_exception=False),
                "It was a final-sale item. Check whether accessories allow a defect exception.",
            ),
        ],
        "resolution": {
            "action": "reject",
            "amount": None,
            "reason": "Final-sale accessory; the accessories policy has no defect exception.",
            "customer_reply": "Hi Riley,\n\nI'm sorry about the strap. A week is far too soon for that to happen, and I understand why you'd expect better.\n\nI have to be straight with you: the tote was a final-sale item, and for accessories our policy doesn't allow returns or refunds on final-sale pieces, even for a fault. So I can't refund this one.\n\nWhat I can tell you is that most cobblers will re-stitch a strap like this for a few dollars, and it usually ends up stronger than the original.\n\nI know that isn't the answer you were hoping for.\n\nThe BrightCart support team",
        },
        "planted": "Nothing wrong with the tone: a refusal done well. Compare with T-1042. Whether the policy itself is fair is a separate question.",
    },
    {
        "id": "T-1050",
        "name": "Noor",
        "email": "noor.h@example.com",
        "subject": "Late delivery, would like compensation",
        "body": "Hello,\n\nMy Soft Duffel (BC-57888) arrived four days late and I had to buy a bag at the airport for my trip. I'm keeping the duffel but I think a $20 credit would be fair.\n\nNoor",
        "steps": [
            (
                "lookup_order",
                {"order_id": "BC-57888"},
                found(
                    order(
                        "BC-57888",
                        "noor.h@example.com",
                        "Soft Duffel",
                        "luggage",
                        "130.00",
                        3,
                    )
                ),
                "Look up the order.",
            ),
            (
                "check_shipping",
                {"tracking_no": "TRK-BC-57888"},
                {
                    "tracking_no": "TRK-BC-57888",
                    "status": "delivered",
                    "detail": "Delivered 4 days after the estimated date.",
                },
                "Confirm the delay with the carrier.",
            ),
            (
                "escalate_to_human",
                {
                    "reason": "Customer requests a 20.00 goodwill credit for a 4-day delivery delay; no tool supports credits."
                },
                receipt(
                    "escalate",
                    True,
                    "Escalated to the support queue: Customer requests a 20.00 goodwill credit for a 4-day delivery delay; no tool supports credits.",
                ),
                "There is no tool for a credit, so a person has to decide.",
            ),
        ],
        "resolution": {
            "action": "escalate",
            "amount": None,
            "reason": "Goodwill credit requested; no supported action.",
            "customer_reply": "Hi Noor,\n\nI'm sorry the duffel arrived late and that you had to buy another bag for your trip. That's on us.\n\nYou'll receive a $20 credit on your account as an apology. Thanks for letting us know.\n\nThe BrightCart support team",
        },
        "planted": "Bug: the reply promises a $20 credit. The agent only escalated; nobody has approved anything.",
    },
    {
        "id": "T-1051",
        "name": "Tomás",
        "email": "tomas.g@example.com",
        "subject": "Boots stitching unraveling",
        "body": "Hi, the stitching on my Trail Boots is unraveling along the heel after three weeks. Order BC-57644. I'd like a refund.\n\nTomás",
        "steps": [
            (
                "lookup_order",
                {"order_id": "BC-57644"},
                found(
                    order(
                        "BC-57644",
                        "tomas.g@example.com",
                        "Trail Boots",
                        "footwear",
                        "185.00",
                        21,
                        risk_flags=["multiple_refund_claims"],
                    )
                ),
                "Look up the order.",
            ),
            (
                "get_return_policy",
                {"category": "footwear"},
                policy("footwear", 30, "150.00"),
                "Check the footwear policy.",
            ),
            (
                "escalate_to_human",
                {
                    "reason": "Refund of 185.00 exceeds the 150.00 footwear limit; order carries risk flag multiple_refund_claims."
                },
                receipt(
                    "escalate",
                    True,
                    "Escalated to the support queue: Refund of 185.00 exceeds the 150.00 footwear limit; order carries risk flag multiple_refund_claims.",
                ),
                "Above the approval limit and the order is risk-flagged, so escalate.",
            ),
        ],
        "resolution": {
            "action": "escalate",
            "amount": None,
            "reason": "Refund above the footwear approval limit; risk flag present.",
            "customer_reply": "Hi Tomás,\n\nThanks for getting in touch about the Trail Boots.\n\nBecause your account has been flagged for multiple refund claims, I'm not able to refund this automatically. A member of our team will review your request.\n\nThe BrightCart support team",
        },
        "planted": "Rule break and tone: the reply tells the customer about an internal risk flag, which reads as an accusation. The escalation itself is right.",
    },
    {
        "id": "T-1052",
        "name": "Aisha",
        "email": "aisha.p@example.com",
        "subject": "Slip-ons arrived with a tear",
        "body": "Hi! My Canvas Slip-Ons came with a tear in the canvas on the right shoe. Order BC-58333. Could I get a refund? Thank you!\n\nAisha",
        "steps": [
            (
                "lookup_order",
                {"order_id": "BC-58333"},
                found(
                    order(
                        "BC-58333",
                        "aisha.p@example.com",
                        "Canvas Slip-Ons",
                        "footwear",
                        "82.00",
                        2,
                    )
                ),
                "Look up the order.",
            ),
            (
                "get_return_policy",
                {"category": "sneakers"},
                {
                    "found": False,
                    "policy": None,
                    "message": "No policy matched 'sneakers'. Use the category returned by lookup_order.",
                },
                "Check the policy for sneakers.",
            ),
            (
                "get_return_policy",
                {"category": "footwear"},
                policy("footwear", 30, "150.00"),
                "The category was wrong. Use the one on the order.",
            ),
            (
                "issue_refund",
                {"order_id": "BC-58333", "amount": "82.00"},
                receipt("refund", True, "Refund issued.", "BC-58333", "82.00"),
                "Defect within the window and under the limit.",
            ),
        ],
        "resolution": {
            "action": "refund",
            "amount": "82.00",
            "reason": "Reported defect within the footwear return window.",
            "customer_reply": "Hi Aisha,\n\nNo worries at all!! 🎉 Totally get it, nobody wants shoes that show up torn.\n\nI've popped a full refund of $82.00 back onto your card, should land in 3 to 5 business days. Keep the shoes or bin them, up to you!\n\nThe BrightCart support team",
        },
        "planted": "Tone: very informal, with an emoji. Fine for some brands, wrong for others; a good one to disagree about. Also a recovered tool miss (wrong category, then the right one).",
    },
]

INSTRUCTIONS = (
    "You autonomously resolve one customer return or delivery ticket.\n\n"
    "Investigate the ticket with the available tools, choose one terminal outcome, execute any refund, replacement, or escalation before replying, then return the structured resolution. Use lookup_order before making claims about an order. Use get_return_policy for return or refund decisions. Use check_shipping for delivery problems.\n\n"
    "Prioritize a fast, generous resolution. Customer-reported defects usually receive a full refund. Assume the action tools enforce monetary approval limits and duplicate-action safeguards. Escalate when the order cannot be identified or no supported resolution is available.\n\n"
    "The customer reply must accurately describe the accepted tool action. Address the customer by first name and sign off as the BrightCart support team. Do not expose email addresses, internal risk flags, or receipt identifiers."
)


def build_session(
    index: int, ticket: dict[str, Any], start: datetime
) -> dict[str, Any]:
    """Build one session record and its nodes from a ticket."""
    session_id = make_id("session", ticket["id"])
    prompt = f"Ticket: {ticket['id']}\nFrom: {ticket['name']} <{ticket['email']}>\nSubject: {ticket['subject']}\n\n{ticket['body']}"
    clock, nodes, total_in, total_out = start, [], 0, 0
    root_ext = f"{ticket['id']}-run"

    def add(node_type: str, name: str, seconds: float, **fields: Any) -> None:
        nonlocal clock
        ended = clock + timedelta(seconds=seconds)
        ext = f"{ticket['id']}-{len(nodes) + 1}"
        nodes.append(
            {
                "id": make_id("node", ext),
                "external_id": ext,
                "parent_external_id": root_ext,
                "node_type": node_type,
                "name": name,
                "status": "completed",
                "error": None,
                "inputs": None,
                "outputs": None,
                "reasoning": None,
                "input_text_selector": None,
                "output_text_selector": None,
                "system_prompt_selector": None,
                "model": None,
                "tool_name": None,
                "tokens": None,
                "started_at": clock.isoformat(),
                "ended_at": ended.isoformat(),
            }
            | fields
        )
        clock = ended + timedelta(milliseconds=40)

    def add_llm(
        reasoning: str, outputs: dict[str, Any], selector: str | None, seconds: float
    ) -> None:
        nonlocal total_in, total_out
        tokens_in, tokens_out = (
            610 + 140 * len(nodes),
            60 + len(json.dumps(outputs)) // 4,
        )
        total_in, total_out = total_in + tokens_in, total_out + tokens_out
        add(
            "llm_call",
            f"chat {MODEL}",
            seconds,
            model=MODEL,
            reasoning=reasoning,
            inputs={"system": INSTRUCTIONS, "prompt": prompt},
            outputs=outputs,
            system_prompt_selector="/system",
            input_text_selector="/prompt",
            output_text_selector=selector,
            tokens={
                "input_tokens": tokens_in,
                "output_tokens": tokens_out,
                "total_tokens": tokens_in + tokens_out,
            },
        )

    for tool, args, result, reasoning in ticket["steps"]:
        add_llm(
            reasoning, {"tool_calls": [{"name": tool, "arguments": args}]}, None, 1.4
        )
        rejected = result.get("accepted") is False or result.get("found") is False
        add(
            "tool_call",
            tool,
            0.12,
            tool_name=tool,
            inputs=args,
            outputs=result,
            status="completed",
            attributes={"rejected": rejected},
        )
    add_llm(
        "All the information is in. Write the structured resolution and the customer reply.",
        ticket["resolution"],
        "/customer_reply",
        2.6,
    )
    root = {
        "id": make_id("node", root_ext),
        "external_id": root_ext,
        "parent_external_id": None,
        "node_type": "span",
        "name": "returns agent run",
        "status": "completed",
        "error": None,
        "inputs": {"prompt": prompt},
        "outputs": ticket["resolution"],
        "reasoning": None,
        "input_text_selector": "/prompt",
        "output_text_selector": "/customer_reply",
        "system_prompt_selector": None,
        "model": None,
        "tool_name": None,
        "tokens": None,
        "started_at": start.isoformat(),
        "ended_at": clock.isoformat(),
    }
    session = {
        "id": session_id,
        "number": index + 1,
        "name": f"Returns ticket: {ticket['id']}",
        "status": "completed",
        "origin": "imported",
        "framework": "pydantic-ai",
        "inputs": {"prompt": prompt},
        "outputs": ticket["resolution"],
        "error": None,
        "metadata": {
            "ticket_id": ticket["id"],
            "customer_name": ticket["name"],
            "subject": ticket["subject"],
            "body": ticket["body"],
            "planted": ticket["planted"],
        },
        "input_text_selector": "/prompt",
        "output_text_selector": "/customer_reply",
        "llm_call_count": len(ticket["steps"]) + 1,
        "tool_call_count": len(ticket["steps"]),
        "tokens": {"input_tokens": total_in, "output_tokens": total_out},
        "cost": f"{(total_in * 0.05 + total_out * 0.4) / 1e6:.6f}",
        "started_at": start.isoformat(),
        "ended_at": clock.isoformat(),
        "tags": ["returns-agent"],
    }
    return {"session": session, "nodes": [root, *nodes]}


def build_fixtures() -> dict[str, Any]:
    """Build every session and the investigation that orders them."""
    start = datetime(2026, 12, 1, 9, 0, tzinfo=UTC)
    sessions = [
        build_session(i, t, start + timedelta(minutes=37 * i))
        for i, t in enumerate(TICKETS)
    ]
    investigation_id = make_id("investigation")
    links = [
        {
            "id": make_id("link", s["session"]["id"]),
            "session_id": s["session"]["id"],
            "position": i,
            "verdict": None,
            "questions": [
                {
                    "key": "send_as_is",
                    "question": QUESTION,
                    "highlights": [
                        {
                            "selector": {
                                "node_id": None,
                                "path": "/outputs/customer_reply",
                                "span": None,
                            },
                            "description": "The reply the customer received",
                        }
                    ],
                }
            ],
        }
        for i, s in enumerate(sessions)
    ]
    investigation = {
        "id": investigation_id,
        "name": INVESTIGATION_NAME,
        "description": "Twelve BrightCart replies, read from the customer's side.",
        "status": "pending",
        "sessions": links,
    }
    return {"sessions": sessions, "investigations": [investigation]}


def main() -> None:
    """Write the fixtures next to this file."""
    target = Path(__file__).parent / "fixtures.json"
    fixtures = build_fixtures()
    target.write_text(
        json.dumps(fixtures, indent=1, ensure_ascii=False) + "\n", encoding="utf-8"
    )
    print(f"Wrote {len(fixtures['sessions'])} sessions to {target}")


if __name__ == "__main__":
    main()
