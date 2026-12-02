# Demo Run Sheet (~6 minutes)

This run sheet maps to the talk "Evals you can trust" and demonstrates Kitaru's five-step method: **Observe, Judge, Define, Replay, Compare**.

**Prerequisites:** Complete the one-time setup from [README.md](README.md) the night before.

---

## Demo Flow

### 0:00–0:30 | Introduce the example

**On screen:** Terminal in `kitaru/examples/python/support_workflow_demo`

**Say:**
> "This is a fixed customer-support workflow: classify the request, retrieve from the policy KB, optionally call a tool, then draft the response. The traces come from a Langfuse export—same format you're already using."

---

### 0:30–1:30 | Import traces (Observe)

**Type:**

```bash
uv run kitaru session import \
  traces/langfuse-traces.jsonl \
  --importer kitaru/langfuse@latest \
  --agent support-resolver@1 \
  --tag support-baseline \
  --wait
```

**Say:**
> "Import works on traces you already have. No code changes to your workflow. The importer reads Langfuse's JSON format and reconstructs the sessions with tool calls, reasoning, and outcomes."

**Wait for:** Import completes. You'll see `✓ Import completed: 10 sessions created`.

---

### 1:30–2:30 | Insights across sessions (Observe)

**Type:**

```bash
# Open Kitaru UI
open http://localhost:8000
```

**Navigate:**
1. **Agents** → `support-resolver`
2. Click **Insights** tab

**On screen:** Insights view showing:
- Outcome distribution (answer/escalate)
- Tool call patterns (which tools were used)
- Session duration distribution
- Failure clusters

**Say:**
> "Before writing a single eval, Kitaru shows patterns across every session. Here's how outcomes split, which tools failed or were repeated, and where retrieval missed. This is what 'read traces first' means—let the data surface the patterns."

**Point out:**
- 10 sessions total
- 7 answered, 2 escalated, 1 pending
- Highlight any clustering or anomalies

---

### 2:30–4:00 | Review sessions and define an evaluator (Judge + Define)

**Navigate:** Click **Sessions** tab

**Say:**
> "Now let's review a few sessions and collect verdicts."

**Review 2-3 sessions with failure modes:**

1. **ticket-005** (states rule that doesn't exist):
   - Open session
   - Show output: "we offer a 20% student discount"
   - Show reasoning: mentions discount policy
   - Say: "Policy KB has no student discount rule. The agent hallucinated it."
   - **Verdict:** ❌ Incorrect

2. **ticket-003** (answers only first part):
   - Show input: "First, can I upgrade? Second, what are my rate limits?"
   - Show output: only addresses upgrade, ignores rate limits
   - Say: "Two-part question, one-part answer. Classic failure mode."
   - **Verdict:** ❌ Incorrect

3. **ticket-008** (retrieval miss):
   - Show input: refund for inv-2010
   - Show output: "processed your refund"
   - Say: "Invoice doesn't exist. The agent should have caught that."
   - **Verdict:** ❌ Incorrect

**Say:**
> "These verdicts become training data. Now let's turn one finding into a deterministic evaluator."

**Talk point:** "Prefer a code check over an LLM judge when the trace has the evidence."

**Show evaluator (pre-written):**

```bash
cat tests/policy_hallucination_evaluator.py
```

**On screen:** Simple evaluator that checks if response mentions policies that don't exist in the KB.

**Say:**
> "This evaluator is deterministic code—no model calls, no prompt drift. It checks whether the response references a policy that exists in our knowledge base."

---

### 4:00–5:30 | Replay and compare (Replay + Compare)

**Say:**
> "Now we change one thing—adjust the prompt to remind the agent to check the KB—and replay against the recorded sessions."

**Type:**

```bash
# Show the prompt change (optional, can skip if tight on time)
# Original: "Be clear, helpful, and professional"
# New: "Base your answer strictly on retrieved policies. If no policy covers it, say so."

# Replay with the new prompt (this would trigger actual model calls)
uv run kitaru replay run \
  --cohort support-baseline \
  --agent support-resolver@2 \
  --override prompt="Base your answer strictly on retrieved policies. If no policy covers it, say so explicitly." \
  --wait
```

**Say:**
> "Replay answers tool calls from the recording—lookup_account, lookup_invoice—so we're not hitting real systems. Only the LLM calls are live."

**Wait for:** Replay completes (or switch to pre-recorded results if network/model is slow).

**Navigate:** Back to UI → **Experiments** or **Compare** view

**On screen:** Side-by-side comparison:
- **Fail-to-pass:** ticket-005 now says "I don't have a student discount policy" instead of hallucinating 20%
- **Pass-to-fail:** (if any—e.g. a session that now over-escalates)
- **Still failing:** ticket-003 still misses second question

**Say:**
> "Here's the compare view. Green means fail-to-pass. Red means pass-to-fail—regressions we caught before shipping. Gray means still failing. We fixed the hallucination issue but the two-part question still needs work."

---

### 5:30–6:00 | Wrap up and next steps

**Back to slides.**

**Say:**
> "That's the loop from the last slide: import the traces you already have, surface insights before you write evals, turn findings into deterministic checks, change one thing, replay against the recording, and read fail-to-pass and pass-to-fail."

**Mention:**
- Import works today for Langfuse (what you use)
- Replay needs a PydanticAI adapter or similar framework support
- For LlamaIndex workflows, you'd need adapter work (or stay at import + insights + evals)
- Happy to go deeper separately on your own traces

---

## Timing Notes

- **If ahead:** Spend more time in Insights (show specific patterns) or review a 4th session
- **If behind:** Skip showing the evaluator code (just mention it exists) or use pre-recorded replay results
- **If network fails:** Use pre-opened tabs from the night-before run; skip live replay and show stored comparison screenshots

---

## Pre-recorded Fallback

If live demo fails:

1. Use pre-recorded screenshots in `screenshots/` folder
2. Walk through the same 6 steps from the images
3. Narrate: "This is from a local run this morning—same workflow, same results"
4. Offer to send the full recording after the talk

---

## Screenshots to capture (for fallback)

1. Import output (terminal)
2. Insights view (outcome distribution, tool patterns)
3. Session detail for ticket-005 (hallucinated policy)
4. Session detail for ticket-003 (partial answer)
5. Evaluator code (optional)
6. Compare view (fail-to-pass, pass-to-fail)

Store in `screenshots/` directory with descriptive names.
