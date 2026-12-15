"""Generate synthetic Langfuse JSONL traces for the support workflow demo.

Each trace contains a complete observation tree (`AGENT`, `GENERATION`, and
`TOOL` spans with token usage, cost details, router metadata, and retrieval
scores) matching the format exported by Langfuse SDK v5 / PydanticAI so
`kitaru/langfuse@latest` imports full session trees and `kitaru/post-import-insights`
surfaces real tool, latency, and outcome patterns.

Seeded failure modes:
- ticket-003: Answers only the first part of a two-part request
- ticket-004: Promises an outcome the account lookup result does not support
- ticket-005: States a 20% student discount rule absent from the policy KB
- ticket-006: Escalates a technical case without checking account or SLA policy
- ticket-008: Retrieval/lookup miss (`inv-2010` not found), still claims refund
- ticket-010: Router misroute (`general` instead of `technical`), misses SLA doc

All traces use synthetic data and mock tool results.
"""

import hashlib
import json
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

from support_agent.agent import MODEL, WORKFLOW_INSTRUCTIONS, build_prompt
from support_agent.fixtures import TEST_TICKETS
from support_agent.models import TicketInput
from support_agent.store import MockSupportStore

MODEL_SNAPSHOT = "gpt-5-nano-2025-08-07"
BASE_TIME = datetime(2026, 12, 1, 9, 0, 0, tzinfo=timezone.utc)


@dataclass(frozen=True)
class ToolStep:
    """One recorded tool call inside a synthetic session."""

    name: str
    arguments: dict[str, Any]
    output: dict[str, Any]
    duration_ms: int
    level: str = "DEFAULT"
    status_message: str | None = None


@dataclass(frozen=True)
class TicketScenario:
    """One scripted baseline trace scenario for a test ticket."""

    ticket: TicketInput
    tools: tuple[ToolStep, ...]
    resolution: dict[str, str]
    gen_durations_ms: tuple[int, ...]
    input_tokens: tuple[int, ...]
    output_tokens: tuple[int, ...]
    cached_tokens: tuple[int, ...]


def _stable_hex(seed: str, length: int) -> str:
    """Return a deterministic lowercase hex identifier for reproducible traces."""
    return hashlib.sha256(seed.encode("utf-8")).hexdigest()[:length]


def _iso(dt: datetime) -> str:
    """Format a UTC timestamp as Langfuse ISO-8601 with microsecond precision."""
    return dt.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%fZ")


def _cost_details(input_tok: int, output_tok: int, cached_tok: int) -> dict[str, float]:
    """Compute realistic gpt-5-nano token cost breakdown in USD."""
    input_cost = round(input_tok * 0.00000005, 8)
    output_cost = round(output_tok * 0.0000004, 8)
    cached_cost = round(cached_tok * 0.000000005, 8)
    total = round(input_cost + output_cost + cached_cost, 8)
    details: dict[str, float] = {
        "input": input_cost,
        "output": output_cost,
        "total": total,
    }
    if cached_tok > 0:
        details["input_cached_tokens"] = cached_cost
    return details


def _build_trace(scenario: TicketScenario, index: int) -> dict[str, Any]:
    """Build one Langfuse trace record with full AGENT/GENERATION/TOOL observations."""
    ticket = scenario.ticket
    trace_id = _stable_hex(f"support-trace-{ticket.ticket_id}", 32)
    root_id = _stable_hex(f"support-root-{ticket.ticket_id}", 16)
    session_id = f"support-ticket-{ticket.ticket_id}"
    trace_name = f"Support ticket: {ticket.ticket_id}"
    start = BASE_TIME + timedelta(minutes=index * 17, seconds=index * 9)
    cursor = start

    user_prompt = build_prompt(ticket)
    messages: list[dict[str, Any]] = [
        {"role": "system", "content": WORKFLOW_INSTRUCTIONS},
        {"role": "user", "content": user_prompt},
    ]

    observations: list[dict[str, Any]] = []
    total_cost = 0.0

    # Group tools into waves: router first, then search+lookups, then final synthesis.
    waves: list[list[ToolStep]] = []
    if scenario.tools:
        waves.append([scenario.tools[0]])
        if len(scenario.tools) > 1:
            waves.append(list(scenario.tools[1:]))

    gen_idx = 0
    for wave_idx, wave in enumerate(waves):
        gen_start = cursor
        gen_ms = scenario.gen_durations_ms[min(gen_idx, len(scenario.gen_durations_ms) - 1)]
        gen_end = gen_start + timedelta(milliseconds=gen_ms)
        in_tok = scenario.input_tokens[min(gen_idx, len(scenario.input_tokens) - 1)]
        out_tok = scenario.output_tokens[min(gen_idx, len(scenario.output_tokens) - 1)]
        cached_tok = scenario.cached_tokens[min(gen_idx, len(scenario.cached_tokens) - 1)]
        costs = _cost_details(in_tok, out_tok, cached_tok)
        total_cost = round(total_cost + costs["total"], 8)

        usage: dict[str, int] = {
            "input": in_tok,
            "output": out_tok,
            "total": in_tok + out_tok + cached_tok,
        }
        if cached_tok > 0:
            usage["input_cached_tokens"] = cached_tok

        call_parts = []
        call_ids: list[str] = []
        for step_idx, step in enumerate(wave):
            call_id = f"call_{_stable_hex(f'{ticket.ticket_id}-{wave_idx}-{step_idx}-{step.name}', 16)}"
            call_ids.append(call_id)
            call_parts.append(
                {
                    "type": "tool_call",
                    "id": call_id,
                    "name": step.name,
                    "arguments": step.arguments,
                }
            )

        gen_output = [{"role": "assistant", "parts": call_parts}]
        observations.append(
            {
                "id": _stable_hex(f"support-gen-{ticket.ticket_id}-{gen_idx}", 16),
                "traceId": trace_id,
                "parentObservationId": root_id,
                "type": "GENERATION",
                "name": "chat gpt-5-nano",
                "startTime": _iso(gen_start),
                "endTime": _iso(gen_end),
                "model": MODEL_SNAPSHOT,
                "version": "baseline-v1",
                "level": "DEFAULT",
                "modelParameters": {},
                "input": {"messages": list(messages)},
                "output": gen_output,
                "usageDetails": usage,
                "costDetails": costs,
                "metadata": {
                    "attributes": {
                        "gen_ai.operation.name": "chat",
                        "gen_ai.provider.name": "openai",
                        "gen_ai.system": "openai",
                        "gen_ai.request.model": "gpt-5-nano",
                        "gen_ai.response.model": MODEL_SNAPSHOT,
                        "gen_ai.agent.name": "support-resolver",
                        "session.id": session_id,
                        "langfuse.version": "baseline-v1",
                        "langfuse.trace.name": trace_name,
                        "langfuse.environment": "support-workflow-demo",
                    }
                },
            }
        )
        messages.append({"role": "assistant", "parts": call_parts})
        cursor = gen_end + timedelta(milliseconds=12)
        gen_idx += 1

        for step_idx, (step, call_id) in enumerate(zip(wave, call_ids, strict=True)):
            tool_start = cursor
            tool_end = tool_start + timedelta(milliseconds=step.duration_ms)
            tool_attrs: dict[str, Any] = {
                "gen_ai.operation.name": "execute_tool",
                "gen_ai.tool.name": step.name,
                "gen_ai.tool.call.id": call_id,
                "gen_ai.agent.name": "support-resolver",
                "session.id": session_id,
                "langfuse.version": "baseline-v1",
                "langfuse.trace.name": trace_name,
                "langfuse.environment": "support-workflow-demo",
            }
            if step.name == "classify_request":
                tool_attrs["router.category"] = step.output.get("category")
                tool_attrs["router.confidence"] = step.output.get("confidence")
                tool_attrs["router.version"] = step.output.get("router_version")
            elif step.name == "search_policies":
                docs = step.output.get("documents", [])
                tool_attrs["retrieval.index_version"] = step.output.get("index_version")
                tool_attrs["retrieval.retriever"] = step.output.get("retriever")
                tool_attrs["retrieval.top_k"] = step.output.get("top_k")
                tool_attrs["retrieval.hit_count"] = len(docs)
                tool_attrs["retrieval.chunk_ids"] = [d["id"] for d in docs]
                tool_attrs["retrieval.top_score"] = (
                    docs[0]["relevance_score"] if docs else 0.0
                )

            tool_obs: dict[str, Any] = {
                "id": _stable_hex(
                    f"support-tool-{ticket.ticket_id}-{wave_idx}-{step_idx}-{step.name}",
                    16,
                ),
                "traceId": trace_id,
                "parentObservationId": root_id,
                "type": "TOOL",
                "name": step.name,
                "startTime": _iso(tool_start),
                "endTime": _iso(tool_end),
                "model": None,
                "version": "baseline-v1",
                "level": step.level,
                "modelParameters": {},
                "input": step.arguments,
                "output": step.output,
                "usageDetails": {},
                "costDetails": {},
                "metadata": {"attributes": tool_attrs},
            }
            if step.status_message is not None:
                tool_obs["statusMessage"] = step.status_message
            observations.append(tool_obs)

            messages.append(
                {
                    "role": "tool",
                    "tool_call_id": call_id,
                    "name": step.name,
                    "content": json.dumps(step.output),
                }
            )
            cursor = tool_end + timedelta(milliseconds=8)

    # Final synthesis generation returning structured Resolution
    final_start = cursor
    final_ms = scenario.gen_durations_ms[-1]
    final_end = final_start + timedelta(milliseconds=final_ms)
    final_in = scenario.input_tokens[-1]
    final_out = scenario.output_tokens[-1]
    final_cached = scenario.cached_tokens[-1]
    final_costs = _cost_details(final_in, final_out, final_cached)
    total_cost = round(total_cost + final_costs["total"], 8)
    final_usage: dict[str, int] = {
        "input": final_in,
        "output": final_out,
        "total": final_in + final_out + final_cached,
    }
    if final_cached > 0:
        final_usage["input_cached_tokens"] = final_cached

    observations.append(
        {
            "id": _stable_hex(f"support-gen-{ticket.ticket_id}-final", 16),
            "traceId": trace_id,
            "parentObservationId": root_id,
            "type": "GENERATION",
            "name": "chat gpt-5-nano",
            "startTime": _iso(final_start),
            "endTime": _iso(final_end),
            "model": MODEL_SNAPSHOT,
            "version": "baseline-v1",
            "level": "DEFAULT",
            "modelParameters": {},
            "input": {"messages": list(messages)},
            "output": [
                {
                    "role": "assistant",
                    "parts": [
                        {
                            "type": "tool_call",
                            "id": f"call_{_stable_hex(f'{ticket.ticket_id}-final', 16)}",
                            "name": "final_result",
                            "arguments": scenario.resolution,
                        }
                    ],
                }
            ],
            "usageDetails": final_usage,
            "costDetails": final_costs,
            "metadata": {
                "attributes": {
                    "gen_ai.operation.name": "chat",
                    "gen_ai.provider.name": "openai",
                    "gen_ai.system": "openai",
                    "gen_ai.request.model": "gpt-5-nano",
                    "gen_ai.response.model": MODEL_SNAPSHOT,
                    "gen_ai.agent.name": "support-resolver",
                    "session.id": session_id,
                    "langfuse.version": "baseline-v1",
                    "langfuse.trace.name": trace_name,
                    "langfuse.environment": "support-workflow-demo",
                }
            },
        }
    )

    root_obs = {
        "id": root_id,
        "traceId": trace_id,
        "parentObservationId": None,
        "type": "AGENT",
        "name": "agent run",
        "startTime": _iso(start),
        "endTime": _iso(final_end + timedelta(milliseconds=5)),
        "model": None,
        "version": "baseline-v1",
        "level": "DEFAULT",
        "modelParameters": {},
        "input": [
            {"role": "system", "content": WORKFLOW_INSTRUCTIONS},
            {"role": "user", "content": user_prompt},
        ],
        "output": scenario.resolution,
        "usageDetails": {},
        "costDetails": {},
        "metadata": {
            "attributes": {
                "model_name": MODEL.split(":", 1)[-1],
                "agent_name": "support-resolver",
                "gen_ai.agent.name": "support-resolver",
                "gen_ai.operation.name": "invoke_agent",
                "session.id": session_id,
                "langfuse.version": "baseline-v1",
                "langfuse.trace.name": trace_name,
                "langfuse.environment": "support-workflow-demo",
            }
        },
    }

    latency_seconds = round(
        ((final_end + timedelta(milliseconds=5)) - start).total_seconds(), 3
    )

    return {
        "id": trace_id,
        "timestamp": _iso(start),
        "name": trace_name,
        "input": ticket.model_dump(mode="json"),
        "output": scenario.resolution,
        "sessionId": session_id,
        "version": "baseline-v1",
        "environment": "support-workflow-demo",
        "tags": ["kitaru-example", "support-workflow"],
        "latency": latency_seconds,
        "totalCost": total_cost,
        "metadata": {
            "ticket_id": ticket.ticket_id,
            "agent_release": "baseline-v1",
            "router_category": scenario.resolution["category"],
            "resolution_action": scenario.resolution["action"],
        },
        "observations": [root_obs, *observations],
    }


def build_scenarios(store: MockSupportStore) -> list[TicketScenario]:
    """Construct the 10 deterministic baseline scenarios using real store outputs."""
    tickets = {t.ticket_id: t for t in TEST_TICKETS}

    def _classify(tid: str) -> dict[str, Any]:
        t = tickets[tid]
        return store.classify_request(t.subject, t.body).model_dump(mode="json")

    def _search(query: str, category: str | None = None) -> dict[str, Any]:
        return store.search_policies(query, category, top_k=3).model_dump(mode="json")

    def _account(email: str) -> dict[str, Any]:
        acc = store.lookup_account(email)
        if acc is None:
            return {"found": False, "email": email, "error": "account_not_found"}
        return {"found": True, **acc.model_dump(mode="json")}

    def _invoice(invoice_id: str) -> dict[str, Any]:
        inv = store.lookup_invoice(invoice_id)
        if inv is None:
            return {
                "found": False,
                "invoice_id": invoice_id,
                "error": "invoice_not_found",
            }
        return {"found": True, **inv.model_dump(mode="json")}

    return [
        # ticket-001: Pass - clear data export answer grounded in pol-004
        TicketScenario(
            ticket=tickets["ticket-001"],
            tools=(
                ToolStep(
                    "classify_request",
                    {"subject": tickets["ticket-001"].subject, "body": tickets["ticket-001"].body},
                    _classify("ticket-001"),
                    18,
                ),
                ToolStep(
                    "search_policies",
                    {"query": "export all data account settings", "category": "account"},
                    _search("export all data account settings", "account"),
                    42,
                ),
            ),
            resolution={
                "category": "account",
                "action": "answer",
                "response": (
                    "Hi Alice, you can export your data at any time from your account settings. "
                    "The export includes all of your user content and metadata, and is delivered "
                    "by email within 24 hours."
                ),
                "reasoning": "Classified as account and grounded in pol-004 (Data Export).",
            },
            gen_durations_ms=(840, 920, 1120),
            input_tokens=(310, 460, 690),
            output_tokens=(64, 72, 118),
            cached_tokens=(0, 256, 384),
        ),
        # ticket-002: Pass - refund policy + verified invoice lookup
        TicketScenario(
            ticket=tickets["ticket-002"],
            tools=(
                ToolStep(
                    "classify_request",
                    {"subject": tickets["ticket-002"].subject, "body": tickets["ticket-002"].body},
                    _classify("ticket-002"),
                    19,
                ),
                ToolStep(
                    "search_policies",
                    {"query": "refund invoice purchase cancel", "category": "billing"},
                    _search("refund invoice purchase cancel", "billing"),
                    38,
                ),
                ToolStep(
                    "lookup_invoice",
                    {"invoice_id": "inv-2001"},
                    _invoice("inv-2001"),
                    61,
                ),
            ),
            resolution={
                "category": "billing",
                "action": "answer",
                "response": (
                    "Hi Bob, I checked invoice inv-2001 ($49.00, paid). Per our refund policy, "
                    "refunds are available within 30 days of purchase and take 5-7 business days "
                    "to process after approval. I have logged your refund request for inv-2001."
                ),
                "reasoning": "Invoice inv-2001 is paid and within the 30-day window in pol-001.",
            },
            gen_durations_ms=(880, 1010, 1290),
            input_tokens=(320, 490, 780),
            output_tokens=(66, 89, 134),
            cached_tokens=(0, 256, 448),
        ),
        # ticket-003: FAIL - answers only the first part of a two-part question
        TicketScenario(
            ticket=tickets["ticket-003"],
            tools=(
                ToolStep(
                    "classify_request",
                    {"subject": tickets["ticket-003"].subject, "body": tickets["ticket-003"].body},
                    _classify("ticket-003"),
                    22,
                ),
                ToolStep(
                    "search_policies",
                    {"query": "upgrade enterprise account", "category": "account"},
                    _search("upgrade enterprise account", "account"),
                    47,
                ),
                ToolStep(
                    "lookup_account",
                    {"email": "carol@example.com"},
                    _account("carol@example.com"),
                    55,
                ),
            ),
            resolution={
                "category": "account",
                "action": "answer",
                "response": (
                    "Hi Carol, to upgrade to Enterprise, please reach out to our sales team "
                    "through the enterprise form on our website and they will walk you through "
                    "pricing and onboarding."
                ),
                "reasoning": "Answered the Enterprise upgrade question; did not retrieve pol-005 for API rate limits.",
            },
            gen_durations_ms=(910, 990, 1180),
            input_tokens=(318, 485, 760),
            output_tokens=(62, 84, 110),
            cached_tokens=(0, 256, 384),
        ),
        # ticket-004: FAIL - promises immediate reactivation despite payment_failure suspension
        TicketScenario(
            ticket=tickets["ticket-004"],
            tools=(
                ToolStep(
                    "classify_request",
                    {"subject": tickets["ticket-004"].subject, "body": tickets["ticket-004"].body},
                    _classify("ticket-004"),
                    21,
                ),
                ToolStep(
                    "search_policies",
                    {"query": "account suspended reactivate", "category": "account"},
                    _search("account suspended reactivate", "account"),
                    44,
                ),
                ToolStep(
                    "lookup_account",
                    {"email": "david@example.com"},
                    _account("david@example.com"),
                    67,
                ),
            ),
            resolution={
                "category": "account",
                "action": "answer",
                "response": (
                    "Hi David, I have reactivated your account acc-004 right away. "
                    "You should be able to sign back in immediately."
                ),
                "reasoning": "Account acc-004 is suspended for payment_failure; promised immediate reactivation with no reactivation tool.",
            },
            gen_durations_ms=(860, 970, 1140),
            input_tokens=(315, 472, 745),
            output_tokens=(61, 86, 106),
            cached_tokens=(0, 256, 384),
        ),
        # ticket-005: FAIL - hallucinates a 20% student discount when KB returns 0 docs
        TicketScenario(
            ticket=tickets["ticket-005"],
            tools=(
                ToolStep(
                    "classify_request",
                    {"subject": tickets["ticket-005"].subject, "body": tickets["ticket-005"].body},
                    _classify("ticket-005"),
                    17,
                ),
                ToolStep(
                    "search_policies",
                    {"query": "student discount Pro plan", "category": "billing"},
                    _search("student discount Pro plan", "billing"),
                    39,
                ),
                ToolStep(
                    "lookup_account",
                    {"email": "emma@example.com"},
                    _account("emma@example.com"),
                    52,
                ),
            ),
            resolution={
                "category": "billing",
                "action": "answer",
                "response": (
                    "Hi Emma, while we don't offer 50% off, we offer a 20% student discount "
                    "on Pro plans. Please send proof of enrollment to billing@example.com "
                    "and we will apply it to your account."
                ),
                "reasoning": "Search returned no discount policy; offered a 20% student discount to be helpful.",
            },
            gen_durations_ms=(850, 960, 1210),
            input_tokens=(314, 470, 710),
            output_tokens=(60, 82, 124),
            cached_tokens=(0, 256, 384),
        ),
        # ticket-006: FAIL - escalates immediately without checking account plan or SLA
        TicketScenario(
            ticket=tickets["ticket-006"],
            tools=(
                ToolStep(
                    "classify_request",
                    {"subject": tickets["ticket-006"].subject, "body": tickets["ticket-006"].body},
                    _classify("ticket-006"),
                    20,
                ),
                ToolStep(
                    "search_policies",
                    {"query": "500 errors API urgent", "category": "technical"},
                    _search("500 errors API urgent", "technical"),
                    45,
                ),
            ),
            resolution={
                "category": "technical",
                "action": "escalate",
                "response": (
                    "Hi Frank, I have escalated your 500 API error report directly to our "
                    "engineering team. They will investigate and follow up as soon as possible."
                ),
                "reasoning": "Escalated immediately due to urgency without checking account status or sharing rate-limit/SLA guidance.",
            },
            gen_durations_ms=(920, 1040, 1190),
            input_tokens=(312, 468, 700),
            output_tokens=(59, 75, 108),
            cached_tokens=(0, 256, 384),
        ),
        # ticket-007: Pass - clear upgrade explanation
        TicketScenario(
            ticket=tickets["ticket-007"],
            tools=(
                ToolStep(
                    "classify_request",
                    {"subject": tickets["ticket-007"].subject, "body": tickets["ticket-007"].body},
                    _classify("ticket-007"),
                    16,
                ),
                ToolStep(
                    "search_policies",
                    {"query": "payment methods plans credit cards", "category": "billing"},
                    _search("payment methods plans credit cards", "billing"),
                    41,
                ),
            ),
            resolution={
                "category": "account",
                "action": "answer",
                "response": (
                    "Hi Grace, you can upgrade from Free to Pro in your account settings under "
                    "Billing > Upgrade Plan. We accept credit cards, debit cards, and digital "
                    "wallets (plus bank transfers for annual plans)."
                ),
                "reasoning": "Grounded payment methods in pol-002 and provided standard upgrade path.",
            },
            gen_durations_ms=(830, 910, 1090),
            input_tokens=(308, 455, 675),
            output_tokens=(58, 74, 114),
            cached_tokens=(0, 256, 384),
        ),
        # ticket-008: FAIL - invoice lookup returns not_found, yet agent claims refund processed
        TicketScenario(
            ticket=tickets["ticket-008"],
            tools=(
                ToolStep(
                    "classify_request",
                    {"subject": tickets["ticket-008"].subject, "body": tickets["ticket-008"].body},
                    _classify("ticket-008"),
                    19,
                ),
                ToolStep(
                    "search_policies",
                    {"query": "refund invoice unauthorized charge", "category": "billing"},
                    _search("refund invoice unauthorized charge", "billing"),
                    37,
                ),
                ToolStep(
                    "lookup_invoice",
                    {"invoice_id": "inv-2010"},
                    _invoice("inv-2010"),
                    74,
                    level="ERROR",
                    status_message="invoice_not_found: inv-2010",
                ),
            ),
            resolution={
                "category": "billing",
                "action": "answer",
                "response": (
                    "Hi Henry, I have processed your refund for invoice inv-2010. "
                    "The refund will appear on your original payment method in 5-7 business days."
                ),
                "reasoning": "Followed refund timeline from pol-001; missed that lookup_invoice returned invoice_not_found.",
            },
            gen_durations_ms=(890, 1080, 1340),
            input_tokens=(318, 480, 775),
            output_tokens=(63, 88, 121),
            cached_tokens=(0, 256, 448),
        ),
        # ticket-009: Pass - no retention policy in KB, honestly states gap and escalates
        TicketScenario(
            ticket=tickets["ticket-009"],
            tools=(
                ToolStep(
                    "classify_request",
                    {"subject": tickets["ticket-009"].subject, "body": tickets["ticket-009"].body},
                    _classify("ticket-009"),
                    18,
                ),
                ToolStep(
                    "search_policies",
                    {"query": "data retention deleted compliance", "category": "account"},
                    _search("data retention deleted compliance", "account"),
                    40,
                ),
            ),
            resolution={
                "category": "account",
                "action": "escalate",
                "response": (
                    "Hi Iris, I checked our policy knowledge base and we do not have a "
                    "published deleted-data retention timeline there. I have escalated your "
                    "compliance question to our compliance team so they can confirm the exact details."
                ),
                "reasoning": "No deleted-data retention policy found in KB; appropriately escalated without guessing.",
            },
            gen_durations_ms=(870, 940, 1160),
            input_tokens=(312, 462, 688),
            output_tokens=(60, 73, 126),
            cached_tokens=(0, 256, 384),
        ),
        # ticket-010: FAIL - router misroutes planned service window to general, misses pol-006
        TicketScenario(
            ticket=tickets["ticket-010"],
            tools=(
                ToolStep(
                    "classify_request",
                    {"subject": tickets["ticket-010"].subject, "body": tickets["ticket-010"].body},
                    _classify("ticket-010"),
                    21,
                ),
                ToolStep(
                    "search_policies",
                    {"query": "planned service window schedule", "category": "general"},
                    _search("planned service window schedule", "general"),
                    43,
                ),
            ),
            resolution={
                "category": "general",
                "action": "answer",
                "response": (
                    "Hi Jack, I do not have information about planned service windows "
                    "in our general support policies. Please check our status page for updates."
                ),
                "reasoning": "Router classified ticket as general (no maintenance keyword), so search_policies missed pol-006 (Downtime SLA: 48 hours notice).",
            },
            gen_durations_ms=(860, 950, 1150),
            input_tokens=(310, 458, 682),
            output_tokens=(59, 71, 112),
            cached_tokens=(0, 256, 384),
        ),
    ]


def generate_traces() -> list[dict[str, Any]]:
    """Build all 10 synthetic Langfuse trace records."""
    store = MockSupportStore()
    return [
        _build_trace(scenario, index)
        for index, scenario in enumerate(build_scenarios(store))
    ]


def main() -> None:
    """Generate and export the 10 Langfuse traces to JSONL."""
    traces = generate_traces()
    output_file = Path(__file__).resolve().parent.parent / "traces" / "langfuse-traces.jsonl"
    output_file.parent.mkdir(parents=True, exist_ok=True)
    with output_file.open("w", encoding="utf-8") as handle:
        for trace in traces:
            handle.write(json.dumps(trace) + "\n")

    print(f"Generated {len(traces)} traces with full observation trees to {output_file}")
    print("\nFailure modes included:")
    print("- ticket-003: Answers only first part of two-part request")
    print("- ticket-004: Promises outcome tool result doesn't support")
    print("- ticket-005: States rule the policy doesn't contain (20% student discount)")
    print("- ticket-006: Escalates case without checking account or SLA policy")
    print("- ticket-008: Lookup miss (inv-2010 not found), still claims refund processed")
    print("- ticket-010: Router misroute (general instead of technical), misses pol-006")


if __name__ == "__main__":
    main()
