# Walkthrough Guide

This guide demonstrates Kitaru's five-step method: **Observe, Judge, Define, Replay, Compare**. The walkthrough takes approximately 6 minutes.

**Prerequisites:** Complete the setup from [README.md](README.md).

---

## Step 1: Import traces (Observe)

Import the pre-recorded Langfuse traces:

```bash
uv run kitaru session import \
  traces/langfuse-traces.jsonl \
  --importer kitaru/langfuse@latest \
  --agent support-resolver@1 \
  --tag support-baseline \
  --wait
```

**What's happening:** The importer reads Langfuse's JSON format and reconstructs sessions with tool calls, reasoning, and outcomes. No code changes to the workflow are needed.

**Expected output:** `✓ Import completed: 10 sessions created`

---

## Step 2: View insights (Observe)

Open the Kitaru UI:

```bash
open http://localhost:8000
```

Navigate to **Agents** → `support-resolver` → **Insights** tab.

**What to look for:**
- Outcome distribution (answer/escalate)
- Tool call patterns (which tools were used, failures, retries)
- Session duration distribution
- Failure clusters

**Key insight:** Patterns across all sessions emerge before writing any evaluators. This is "read traces first"—let the data surface the patterns.

**Example findings:**
- 10 sessions total
- 7 answered, 2 escalated, 1 pending
- Some sessions show retrieval misses or router errors

---

## Step 3: Review sessions and define evaluator (Judge + Define)

Navigate to the **Sessions** tab.

### Review failure modes

Open and review these sessions:

1. **ticket-005** (hallucinated policy):
   - Output: "we offer a 20% student discount"
   - Issue: Policy KB has no student discount rule
   - Verdict: ❌ Incorrect

2. **ticket-003** (partial answer):
   - Input: "First, can I upgrade? Second, what are my rate limits?"
   - Output: Only addresses upgrade, ignores rate limits
   - Verdict: ❌ Incorrect

3. **ticket-008** (retrieval miss):
   - Input: Refund for inv-2010
   - Output: "processed your refund"
   - Issue: Invoice doesn't exist in the system
   - Verdict: ❌ Incorrect

### Examine the evaluator

Review the deterministic evaluator:

```bash
cat tests/policy_hallucination_evaluator.py
```

**What it does:** Checks if the response mentions policies that don't exist in the knowledge base. This is a code-based check (not an LLM judge), so there's no model drift or prompt ambiguity.

**Test it:**

```bash
python tests/policy_hallucination_evaluator.py
```

**Key principle:** Prefer a code check over an LLM judge when the trace has the evidence.

---

## Step 4: Replay with a change (Replay)

Change one thing—adjust the prompt to emphasize policy grounding—and replay against the recorded sessions:

```bash
uv run kitaru replay run \
  --cohort support-baseline \
  --agent support-resolver@2 \
  --override prompt="Base your answer strictly on retrieved policies. If no policy covers it, say so explicitly." \
  --wait
```

**What's happening:** Replay uses tool call results from the recording (`lookup_account`, `lookup_invoice`), so you're not hitting real systems. Only the LLM calls are live.

**Note:** This step requires `OPENAI_API_KEY` to be set (see README.md).

---

## Step 5: Compare results (Compare)

Navigate to **Experiments** or **Compare** view in the UI.

**What to look for:**

- **Fail-to-pass (green):** ticket-005 now says "I don't have a student discount policy" instead of hallucinating 20%
- **Pass-to-fail (red):** Sessions that worked before but now fail (regressions caught before shipping)
- **Still failing (gray):** ticket-003 still misses the second question (needs further work)

**Key insight:** You see exactly which sessions improved and which regressed before deploying the change.

---

## Variations

**If you have more time:**
- Explore the Insights tab patterns in detail
- Review additional failure sessions (ticket-004, ticket-006, ticket-010)
- Create evaluators for other failure modes

**If you have less time:**
- Skip showing the evaluator code (just mention it exists)
- Use pre-opened browser tabs instead of navigating live
- Skip live replay and show pre-recorded comparison results

**If network fails:**
- Use screenshots from `screenshots/` directory
- Narrate the same steps from the images

---

## Summary

This walkthrough demonstrated:
1. **Observe:** Import existing traces and surface insights across all sessions
2. **Judge:** Review sessions and collect verdicts
3. **Define:** Turn findings into deterministic evaluators
4. **Replay:** Change one thing and replay against the recording
5. **Compare:** See fail-to-pass, pass-to-fail, and still-failing sessions

## Next steps

- Create evaluators for the other failure modes (partial answers, unsupported promises, unnecessary escalations)
- Replay with different prompt variations
- Experiment with retrieval settings (top_k, relevance thresholds)
- Test router improvements

For your own workflows, start with the `kitaru-investigation` skill.

## Limitations

- **Framework adapters:** Replay requires a recording adapter. PydanticAI has a first-class adapter. For other frameworks (e.g., LlamaIndex), import and evaluators work, but replay needs adapter work.
- **LiteLLM compatibility:** Should work via `OPENAI_BASE_URL` but has not been extensively tested. Verify your specific setup.
