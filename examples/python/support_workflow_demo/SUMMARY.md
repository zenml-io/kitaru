# Support Workflow Demo - Build Summary

**Created:** December 2, 2026
**For:** Hamza Tahir's talk "Evals you can trust" at yoummday Workshop Days (Thu Dec 3, 2026, 9:15 Berlin)
**Repo:** `examples/python/support_workflow_demo/` (new)

---

## What Was Built

A self-contained Kitaru demo showcasing a **fixed customer-support workflow** (not an autonomous agent) built with PydanticAI. Demonstrates Kitaru's five-step method: **Observe, Judge, Define, Replay, Compare**.

### Workflow Pipeline

Fixed steps (not autonomous):
1. **Classify** request → router determines category (billing/technical/account/general)
2. **Retrieve** from policy KB → keyword search over synthetic policies
3. **Call tools** → lookup_account, lookup_invoice if needed
4. **Draft** response → customer-facing reply

### Components Created

```
support_workflow_demo/
├── README.md                           # Setup instructions (macOS, one-time setup)
├── DEMO.md                            # 6-minute run sheet with timing and talk points
├── VERIFICATION.md                    # What's tested vs. what needs verification
├── SUMMARY.md                         # This file
├── reset.sh                           # Reset script (delete agent and sessions)
├── pyproject.toml                     # Dependencies (Kitaru, PydanticAI, Langfuse)
├── .gitignore                         # Standard Python + Kitaru ignores
├── support_agent/
│   ├── __init__.py
│   ├── agent.py                       # Main workflow agent (PydanticAI + Kitaru)
│   ├── models.py                      # Pydantic models (TicketInput, Resolution, etc.)
│   ├── fixtures.py                    # Synthetic data (policies, accounts, billing)
│   ├── store.py                       # Mock data store with keyword search
│   └── generate_traces.py             # Script to generate Langfuse traces
├── traces/
│   └── langfuse-traces.jsonl          # 10 pre-recorded sessions (Langfuse format)
├── tests/
│   ├── __init__.py
│   └── policy_hallucination_evaluator.py  # Deterministic evaluator (code check)
└── screenshots/
    └── README.md                      # Instructions for capturing fallback screenshots
```

### Pre-recorded Sessions (10 total)

All synthetic data. Includes these failure modes:

| Ticket | Failure Mode | Description |
|--------|--------------|-------------|
| ticket-003 | Partial answer | Answers only first of two-part question |
| ticket-004 | Unsupported promise | Promises reactivation but tool doesn't support it |
| ticket-005 | Policy hallucination | States 20% student discount that doesn't exist |
| ticket-006 | Unnecessary escalation | Escalates technical issue without trying to resolve |
| ticket-008 | Retrieval miss | Processes refund for non-existent invoice |
| ticket-010 | Router misroute | Classifies maintenance question as general instead of technical |

Plus 4 success cases for baseline comparison.

---

## What's Verified ✅

### Code
- ✅ Agent code implements fixed workflow
- ✅ Models define all data structures
- ✅ Fixtures provide synthetic policies, accounts, billing records
- ✅ Store implements keyword-based policy search and lookups
- ✅ Evaluator runs and detects hallucinations correctly

### Traces
- ✅ 10 Langfuse-format traces created with all required failure modes
- ✅ Traces follow Langfuse v5 export structure (observations API format)

### Documentation
- ✅ README.md: Complete macOS setup instructions
- ✅ DEMO.md: 6-minute run sheet tied to talk points
- ✅ Evaluator code documented and tested
- ✅ reset.sh created and executable

---

## What Needs Verification ⚠️

**Not tested in this environment (requires uv + Kitaru):**

1. **Full setup flow** (README steps 1-9)
   - uv sync --frozen
   - kitaru login --local
   - Agent registration
   - Worker startup
   - Import command
   - Session list verification

2. **UI navigation**
   - Insights tab (outcome distribution, tool patterns)
   - Session details view
   - Opening individual sessions
   - Recording verdicts

3. **Replay and compare**
   - Replay run with prompt override
   - Tool calls from recording (not live systems)
   - Compare view (fail-to-pass, pass-to-fail)

4. **LiteLLM proxy**
   - Not verified; should work but needs explicit test
   - Requires model mapping in LiteLLM config

5. **Screenshots**
   - None captured yet (requires full end-to-end run)

**Recommendation:** Hamza should run through the full setup on his laptop the night before the talk, capture the 6 screenshots, and keep the working state open in browser tabs.

---

## Gotchas and Known Issues

### 1. LiteLLM Proxy Compatibility

**Status:** Documented but not verified.

**How it should work:**
```bash
export OPENAI_API_KEY="your-key"
export OPENAI_BASE_URL="http://localhost:4000/v1"  # LiteLLM proxy
```

**Requirements:**
- LiteLLM proxy must route `openai:gpt-5-nano` to an available provider
- Configure model mapping in LiteLLM config file

**Recommendation:** Test this explicitly before the demo, or add a note in the talk: "LiteLLM proxy should work via OPENAI_BASE_URL but verify your specific setup."

### 2. LlamaIndex Support

**Reality:** Kitaru has no LlamaIndex adapter.

**What works today:**
- Import Langfuse traces from LlamaIndex workflows ✅
- Insights and evaluators ✅

**What doesn't work:**
- Replay with tool policies (requires adapter)

**What to say in the talk:**
- "Import works for any Langfuse trace, including from LlamaIndex"
- "Replay needs a framework adapter—PydanticAI has one, LlamaIndex would need adapter work"
- "So for your current stack, it's import + insights + evals now, replay after adapter work"

### 3. Multi-turn Limitations

The demo uses single-turn requests. For the audience's hour-long customer calls:

**What to say:**
- "Importers group a conversation's traces into one session"
- "Replay runs one turn at a time—it can't invent what the user would have said next"
- "So for multi-turn calls, you replay turn by turn or test cohorts of similar first turns"

### 4. Timing Sensitivity

The 6-minute slot is tight:

**Faster paths:**
- Use pre-opened browser tabs from night-before run
- Skip showing evaluator code (just mention it exists)
- Use pre-recorded replay results instead of live model calls

**Slower paths:**
- Network latency on import
- Model latency on replay (30-60s depending on provider)

**Fallback:** Use screenshots if anything fails.

### 5. Environment Setup

The demo requires:
- uv (not pip)
- Docker Desktop or OrbStack
- Node.js (for skills)
- OpenAI-compatible API key (for replay only)

**Night-before checklist:**
- Run full setup
- Verify all dependencies installed
- Test one replay run
- Capture all screenshots
- Keep working state open

---

## What to Tell the Audience

### Generic (Safe for Public Repo)

**Do:**
- "This is a fixed workflow using PydanticAI and Kitaru"
- "Same Langfuse export format you're using"
- "Deterministic evaluator, not an LLM judge"
- "Tool calls from the recording, so no live systems"
- "Import works today; replay needs adapter support for your framework"

**Don't:**
- Mention yoummday, the venue, or any customer names
- Quote pricing ($39/month, etc.)
- Reference "Kaizen" or "AI engineers" (say "hosted layer" if needed)
- Show marketing numbers (1,824 sessions, 3× cheaper, etc.)
- Promise features that don't exist

### Private Context (From uploaded files)

**Their stack:**
- Langfuse (self-hosted) ✅ Import works
- LlamaIndex ⚠️ No adapter; import + evals only
- LiteLLM gateway ⚠️ Should work but not verified
- PydanticAI under consideration ✅ First-class adapter

**Positioning:**
- Knowledge-sharing, not a sales pitch
- "Same method, your own tools or Kitaru"
- "Happy to go deeper on your own traces separately"

---

## Exact Setup Commands (Night Before)

```bash
# 1. Install dependencies (macOS)
brew install git uv node

# 2. Clone and prepare
git clone https://github.com/zenml-io/kitaru.git
cd kitaru/examples/python/support_workflow_demo
uv sync --frozen

# 3. Start local server
uv run kitaru login --local
uv run kitaru status  # Verify healthy

# 4. Install skills (optional)
npx skills add zenml-io/kitaru-skills

# 5. Register agent
uv run kitaru agent register \
  support-resolver \
  --command "python -m support_agent.agent" \
  --description "Resolve one synthetic customer support request." \
  --display-version baseline-v1 \
  --working-dir . \
  --timeout-seconds 180 \
  --tool classify_request \
  --tool search_policies \
  --tool lookup_account \
  --tool lookup_invoice

# 6. Start worker (second terminal)
uv run kitaru worker start --name support-worker --concurrency 5

# 7. Import sessions (first terminal)
uv run kitaru session import \
  traces/langfuse-traces.jsonl \
  --importer kitaru/langfuse@latest \
  --agent support-resolver@1 \
  --tag support-baseline \
  --params '{"source_instance":"support-demo"}' \
  --media-type application/x-ndjson \
  --wait

# 8. Verify sessions
uv run kitaru session list --tag support-baseline --size 15

# 9. Open UI
open http://localhost:8000

# 10. Test evaluator
python tests/policy_hallucination_evaluator.py

# 11. Test replay (optional, requires API key)
export OPENAI_API_KEY="sk-..."
uv run kitaru replay run \
  --cohort support-baseline \
  --agent support-resolver@2 \
  --override prompt="Base answer strictly on retrieved policies." \
  --wait

# 12. Capture screenshots (see screenshots/README.md)
```

---

## Timed Run Sheet (6 minutes)

See [DEMO.md](DEMO.md) for the complete run sheet with timing and talk points.

**High-level flow:**
1. **0:00–0:30** | Introduce the example
2. **0:30–1:30** | Import traces (Observe)
3. **1:30–2:30** | Insights across sessions (Observe)
4. **2:30–4:00** | Review sessions + define evaluator (Judge + Define)
5. **4:00–5:30** | Replay and compare (Replay + Compare)
6. **5:30–6:00** | Wrap up and next steps

**Timing tips:**
- If ahead: Show more insights patterns or review 4th session
- If behind: Skip evaluator code, use pre-recorded replay
- If anything fails: Use screenshots fallback

---

## Final Checklist

### Before Opening PR
- ✅ All code files created
- ✅ All documentation written
- ✅ Traces file with 10 sessions
- ✅ Evaluator tested
- ✅ reset.sh executable
- ✅ .gitignore added
- ⚠️ Screenshots (requires manual demo run)
- ⚠️ Full end-to-end test (requires Kitaru environment)

### Before the Talk (Night Before)
- [ ] Run full setup on demo laptop
- [ ] Verify all 10 sessions import
- [ ] Navigate UI tabs (Agents, Sessions, Insights)
- [ ] Open 2-3 sessions and verify details
- [ ] Test evaluator: `python tests/policy_hallucination_evaluator.py`
- [ ] Test one replay run with API key
- [ ] Capture all 6 screenshots
- [ ] Test reset.sh and re-import
- [ ] Keep working state open in browser tabs
- [ ] Close all unrelated browser tabs and apps
- [ ] Turn off notifications
- [ ] Charge laptop fully

### Day of Talk
- [ ] Arrive early to test projector/screen
- [ ] Verify network connection (or plan to use pre-opened tabs)
- [ ] Have screenshots ready in Preview/image viewer
- [ ] Terminal sized for readability
- [ ] Browser zoom comfortable for audience

---

## PR Link

(To be added after PR is opened)

---

## Questions for Hamza

1. **LiteLLM verification:** Can you test replay through your LiteLLM proxy before the talk?
2. **Model availability:** Confirm `gpt-5-nano` is routable in your setup, or adjust MODEL in agent.py
3. **Talk positioning:** Comfortable with "knowledge-sharing not sales pitch" framing?
4. **Fallback preference:** Screenshots in Preview, or pre-record a 6-minute screen capture?
5. **Skills installation:** Optional npx skills command or skip for the demo?

---

## Success Criteria

**Demo is successful if:**
- Import completes and shows 10 sessions
- Insights view loads and shows patterns
- 2-3 session details open and display inputs/outputs
- Evaluator concept is clear (code check vs. LLM judge)
- Replay comparison shows at least one fail-to-pass example
- Timing stays within 6 minutes
- Audience understands the five-step method

**Bonus:**
- Live replay works without stalling
- Compare view shows both fail-to-pass and pass-to-fail
- Q&A surfaces interest in trying it on their own traces

---

## Conclusion

**Ready:** Code, traces, documentation, evaluator.

**Needs verification:** Everything that requires a live Kitaru environment.

**Next step:** Hamza runs through full setup on his laptop the night before, captures screenshots, and confirms all steps work end to end.

**Risk mitigation:** Screenshots fallback if live demo fails; keep working state open in pre-loaded browser tabs.
