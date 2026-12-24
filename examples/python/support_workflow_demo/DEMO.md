# Walkthrough Guide

This guide demonstrates Kitaru's five-step method — **Observe, Judge, Define, Replay, Compare** — on a fixed customer-support workflow in about 6 minutes.

**Prerequisites:** Complete setup steps 1–5 in [README.md](README.md) so the local Kitaru server (`http://localhost:8000`), `support-resolver@1`, and `support-worker` are running.

---

## Step 1: Import traces and generate insights (Observe)

Import the 10 pre-recorded Langfuse traces and run the built-in deterministic post-import insights analyzer in one command (no API keys required):

```bash
uv run kitaru session import \
  traces/langfuse-traces.jsonl \
  --importer kitaru/langfuse@latest \
  --agent support-resolver@1 \
  --analyzer kitaru/post-import-insights@latest \
  --tag support-baseline \
  --params '{"source_instance":"support-demo"}' \
  --media-type application/x-ndjson \
  --wait
```

**What happens:** Kitaru parses the Langfuse JSONL export into 10 sessions with complete LLM generation spans, router decisions (`classify_request`), policy retrieval chunks and scores (`search_policies`), and account/invoice lookup results (`lookup_account`, `lookup_invoice`). The post-import analyzer scans all 10 sessions and writes a structured insight report.

---

## Step 2: View insights (Observe)

Open `http://localhost:8000` in your browser (macOS: `open http://localhost:8000`, Linux: `xdg-open http://localhost:8000`).

Go to **Agents** → `support-resolver` → **Insights**.

**What to point out:**
- Patterns across all 10 sessions surface before you write a single evaluator.
- Tool usage and error patterns (`lookup_invoice` failure on `inv-2010`), token/cost breakdown, latency profile, and outcome distribution are linked straight back to the supporting sessions.

---

## Step 3: Inspect traces and define a deterministic evaluator (Judge + Define)

Go to **Agents** → `support-resolver` → **Sessions** and open these traces:

1. **`ticket-005` (policy hallucination):** `search_policies("student discount Pro plan", category="billing")` returned `0` documents, yet the reply says *"we offer a 20% student discount on Pro plans."*
2. **`ticket-003` (partial answer):** Customer asked two questions (Enterprise upgrade + API rate limits). The reply answers only the upgrade and never retrieves `pol-005`.
3. **`ticket-008` (lookup miss):** `lookup_invoice("inv-2010")` returned `ERROR` (`invoice_not_found`), yet the reply claims *"I have processed your refund for invoice inv-2010."*
4. **`ticket-010` (router misroute):** `classify_request` routed a maintenance-window question to `general` instead of `technical`, so `search_policies` missed `pol-006` (Downtime SLA).

### Inspect and test the code evaluator

```bash
uv run python tests/policy_hallucination_evaluator.py
uv run pytest
```

The evaluator (`tests/policy_hallucination_evaluator.py`) reads both the customer reply and the `search_policies` tool outputs from `SessionView`, and checks four contract cases before trusting the metric:
- **Fail:** `"we offer a 20% student discount on Pro plans"` → `fail`
- **Pass:** `"per our refund policy, refunds are available within 30 days"` → `pass`
- **Paraphrase:** `"students get 20% off our Pro plan"` → `fail`
- **Negation:** `"we don't have a student discount policy"` → `pass` (so fixing the prompt does not break the evaluator)

Validate and register the evaluator in Kitaru (reusing `policy-grounding@1` if it already exists from a previous run), freeze the baseline cohort, and score all 10 baseline sessions:

```bash
uv run kitaru evaluator test tests/policy_hallucination_evaluator.py --entrypoint evaluate

uv run kitaru evaluator get policy-grounding >/dev/null 2>&1 || \
  uv run kitaru evaluator register policy-grounding \
    --script tests/policy_hallucination_evaluator.py \
    --entrypoint evaluate \
    --description "Fail when a customer reply affirmatively claims a discount or policy rule absent from retrieved policy documents." \
    --display-version v1

uv run kitaru cohort create support-baseline \
  --agent support-resolver \
  --tag support-baseline \
  --description "Baseline 10 synthetic support workflow sessions." \
  --display-version v1

uv run kitaru session evaluate \
  --cohort support-baseline@1 \
  --evaluator policy-grounding@1 \
  --wait
```

*(If you edit `tests/policy_hallucination_evaluator.py` after registering v1, register the new code as a new version with `uv run kitaru evaluator version register policy-grounding --script tests/policy_hallucination_evaluator.py --entrypoint evaluate --display-version v2` and reference `policy-grounding@2` below.)*

Check the baseline scores (`ticket-005` fails; the other 9 pass):

```bash
uv run kitaru evaluation list --size 20
```

---

## Step 4: Replay one bounded prompt change (Replay)

Make sure the worker terminal has `OPENAI_API_KEY` exported and was restarted with it (see [README.md](README.md#replay-setup)).

Create an experiment that keeps the exact same agent (`support-resolver@1`), applies one `system_prompt` override enforcing strict policy grounding, and evaluates every replay with `policy-grounding@1`:

```bash
uv run kitaru experiment create support-policy-grounding \
  --agent support-resolver \
  --description "Tighten policy grounding instructions to stop invented discounts." \
  --evaluator policy-grounding@1 \
  --tool-policy '{"default":{"type":"passthrough"},"tools":{}}' \
  --override '{"system_prompt":"You are a customer support agent following a fixed workflow: 1) call classify_request, 2) call search_policies, 3) call lookup_account or lookup_invoice if relevant, 4) draft a concise reply addressed by first name. Base every policy, discount, refund, or SLA claim strictly on documents returned by search_policies and records returned by lookup_account/lookup_invoice. If no retrieved policy covers a request (such as a student discount), state plainly that we do not offer that policy and never invent terms or percentages."}'
```

*(Note: the 10 baseline sessions are pre-recorded synthetic traces while replay runs the live agent with the updated system prompt against its isolated in-memory store via `passthrough`. For production tools with real side effects, use a `history` tool policy with `on_miss: "fail"` so replay never hits external systems.)*

Resolve the frozen cohort version ID and start the experiment run:

```bash
COHORT_VERSION_ID="$(
  uv run kitaru --output json cohort version get support-baseline@1 \
    | uv run python -c 'import json, sys; print(json.load(sys.stdin)["item"]["id"])'
)"

uv run kitaru experiment run start support-policy-grounding \
  --cohort-version "$COHORT_VERSION_ID" \
  --agent support-resolver@1 \
  --baseline-evaluation-mode if-missing \
  --wait \
  --timeout 600
```

---

## Step 5: Compare baseline vs replay (Compare)

Open **Experiments** → `support-policy-grounding` in the Kitaru UI (`http://localhost:8000`), or inspect via CLI:

```bash
uv run kitaru experiment run list --size 10
uv run kitaru evaluation list --size 30
```

**What to look for:**
- **Fail-to-pass:** `ticket-005` flips from `fail` (invented 20% student discount) to `pass` (plainly tells Emma we do not offer a student discount).
- **Pass-to-fail:** Check whether any previously passing ticket regressed when the stricter prompt was applied.
- **Unchanged failures outside this evaluator:** `ticket-003` (two-part question), `ticket-004`, `ticket-006`, `ticket-008`, and `ticket-010` stay outside `policy-grounding@1` until you write dedicated evaluators for those failure modes.

---

## Variations

- **If you have less time:** Create a smaller 3-session cohort (`ticket-005` plus two passing counterexamples) before Step 4 so replay finishes in ~15 seconds:
  ```bash
  uv run kitaru cohort create support-quick \
    --agent support-resolver \
    --session <ticket-005-uuid> \
    --session <ticket-002-uuid> \
    --session <ticket-009-uuid> \
    --display-version v1
  ```
- **If network or API keys fail:** Keep pre-opened browser tabs ready (or capture your own fallback screenshots ahead of time following `screenshots/README.md`) to walk through the Insights, Session Detail, and Experiment Comparison views.

## Next steps

- Add deterministic evaluators for the remaining failure modes (`lookup_invoice` miss on `ticket-008`, router misroute on `ticket-010`, suspended-account promise on `ticket-004`).
- Register a candidate code change in `support_agent/agent.py` as `support-resolver@2` with `uv run kitaru agent version register ...` and compare it against the same frozen `support-baseline@1` cohort.
- On your own repository, run `npx skills add zenml-io/kitaru-skills` and start with `kitaru-investigation`.
