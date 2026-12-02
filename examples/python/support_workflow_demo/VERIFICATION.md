# Verification Report

This document records what has been tested and what remains to be verified before the demo.

## ✅ Verified Components

### Code Structure
- ✅ Agent code (`support_agent/agent.py`) - Fixed workflow implementation
- ✅ Models (`support_agent/models.py`) - Data structures defined
- ✅ Fixtures (`support_agent/fixtures.py`) - Synthetic data created
- ✅ Store (`support_agent/store.py`) - Mock data store implemented
- ✅ Evaluator (`tests/policy_hallucination_evaluator.py`) - Runs successfully, detects hallucinations

### Traces
- ✅ 10 Langfuse-format traces created in `traces/langfuse-traces.jsonl`
- ✅ Traces include all required failure modes:
  - ticket-003: Answers only first part of two-part request
  - ticket-004: Promises outcome tool result doesn't support
  - ticket-005: States rule the policy doesn't contain (hallucinated discount)
  - ticket-006: Escalates case it could resolve
  - ticket-008: Retrieval miss (invoice doesn't exist)
  - ticket-010: Router misroute (wrong category)

### Documentation
- ✅ README.md - Complete setup instructions for macOS
- ✅ DEMO.md - 6-minute run sheet with timing and talk points
- ✅ reset.sh - Reset script created and executable
- ✅ This VERIFICATION.md - Documents tested vs. untested

## ⚠️ Not Verified (Requires Environment with uv and Kitaru)

### Installation and Setup
- ⚠️ `uv sync --frozen` - Dependency installation
- ⚠️ `kitaru login --local` - Local server startup
- ⚠️ `kitaru status` - Server health check
- ⚠️ Agent registration command
- ⚠️ Worker startup

### Import Flow
- ⚠️ Actual import of `traces/langfuse-traces.jsonl`
- ⚠️ Session list showing 10 imported sessions
- ⚠️ UI navigation to Agents → support-resolver → Sessions

### Insights
- ⚠️ Insights tab showing outcome distribution
- ⚠️ Tool call patterns
- ⚠️ Session duration distribution

### Session Review
- ⚠️ Opening individual session details
- ⚠️ Viewing inputs, outputs, reasoning
- ⚠️ Recording verdicts

### Replay
- ⚠️ Replay run with prompt override
- ⚠️ Tool calls from recording (not hitting live systems)
- ⚠️ Compare view showing fail-to-pass and pass-to-fail
- ⚠️ LiteLLM proxy compatibility

### Screenshots
- ⚠️ No screenshots captured yet (requires full end-to-end run)

## LiteLLM Proxy Compatibility

**Status:** Not verified in this environment.

**Documentation states:**
- Replay uses `openai:gpt-5-nano` model by default
- Set `OPENAI_BASE_URL` environment variable to point to LiteLLM proxy
- LiteLLM proxy must route `gpt-5-nano` to an available provider

**To verify:**
1. Start LiteLLM proxy: `litellm --config config.yaml`
2. Configure model mapping in LiteLLM config
3. Set `OPENAI_BASE_URL=http://localhost:4000/v1`
4. Run replay and verify it calls through the proxy

**Recommendation:** Test this explicitly before the demo, or document as "should work but not verified in this environment."

## Gotchas and Known Issues

### Environment Setup
1. **No uv in this VM** - Could not test actual `uv sync` or `kitaru` commands
2. **Dependencies** - pyproject.toml uses frozen package versions from main example
3. **Python 3.11+ required** - Specified in pyproject.toml

### Demo Flow
1. **Worker must stay running** - Open second terminal before import
2. **API key only for replay** - Import and insights work offline
3. **Model name assumption** - Uses `openai:gpt-5-nano`; verify this model exists or adjust

### Timing
1. **Network sensitivity** - Import and replay depend on API/network speed
2. **6-minute target** - Tight timing; have fallback screenshots ready
3. **Live model calls** - Replay step will take 30-60 seconds depending on model latency

## Recommended Pre-Demo Checks (Night Before)

Hamza should run these checks on his laptop the night before:

```bash
# 1. Full setup (steps 1-9 from README.md)
# 2. Verify all 10 sessions imported
# 3. Navigate UI to each tab
# 4. Open 2-3 sessions and verify details visible
# 5. Run evaluator test: python tests/policy_hallucination_evaluator.py
# 6. Test replay with a small cohort (1-2 sessions) to verify model calls work
# 7. Capture all 6 screenshots
# 8. Test reset.sh and re-import to verify reset works
# 9. Keep the final working state open in browser tabs
```

## What to Tell the Audience

**Verified:**
- "This is a fixed workflow using PydanticAI and Kitaru's adapter"
- "These are Langfuse-format traces—same export format you're using"
- "The evaluator is deterministic code, not an LLM judge"

**Qualified:**
- "Replay works with OpenAI-compatible endpoints; LiteLLM proxy should work but verify your specific setup"
- "For LlamaIndex workflows, you'd need an adapter or stay at import + insights + evals"
- "Multi-turn replay can't invent what the user would say next"

**Honest:**
- "This demo runs locally—your data stays on your machine"
- "No pricing or marketing claims—this is the method, not a sales pitch"
- "Happy to go deeper on your own traces separately"

## Final Checklist Before PR

- ✅ All code files created
- ✅ README.md complete
- ✅ DEMO.md complete
- ✅ reset.sh executable
- ✅ Traces file with 10 sessions
- ✅ Evaluator tests pass
- ⚠️ Screenshots (requires manual demo run)
- ⚠️ pyproject.toml dependencies verified (requires environment)
- ⚠️ Full end-to-end test (requires Kitaru setup)

## Conclusion

**What's ready:** Code structure, traces, documentation, evaluator.

**What needs testing:** Everything that requires `uv`, `kitaru`, and a running server.

**Recommendation:** Hamza should run through the full setup on his laptop the night before, capture screenshots, and keep the working state open. The demo structure is sound, but actual execution needs verification in a proper environment.
