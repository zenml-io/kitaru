# Customer Support Workflow Demo

A self-contained Kitaru example showcasing a fixed customer-support workflow built with PydanticAI. This example demonstrates Kitaru's method: **Observe, Judge, Define, Replay, Compare**.

## What this example shows

**Workflow structure:** A fixed pipeline (not autonomous):
1. **Classify** the request (router determines category)
2. **Retrieve** from policy knowledge base
3. **Call tools** (account/billing lookup) if needed
4. **Draft** the customer response

**Failure modes included:**
- States a rule the policy doesn't contain (ticket-005)
- Answers only first part of two-part request (ticket-003)
- Promises outcome tool result doesn't support (ticket-004)
- Escalates case it could resolve (ticket-006)
- Retrieval miss: invoice doesn't exist (ticket-008)
- Router misroute: wrong category (ticket-010)

**Components:**
- 10 pre-recorded Langfuse traces (synthetic data)
- Simple keyword-based policy knowledge base
- Mock account and billing lookups
- Deterministic evaluator example
- Walkthrough guide (see [DEMO.md](DEMO.md))

All data is synthetic. No real customer accounts, billing records, or systems are accessed.

## Requirements

- **macOS** or **Linux**
- [uv](https://docs.astral.sh/uv/) for Python dependency management
- [Docker Desktop](https://www.docker.com/products/docker-desktop) or [OrbStack](https://orbstack.dev/)
- Node.js and npm (optional, for Kitaru skills)

**For replay only:**
- OpenAI-compatible API key (OpenAI, or a LiteLLM proxy)
- Set `OPENAI_API_KEY` environment variable
- Optionally set `OPENAI_BASE_URL` for LiteLLM proxy or other OpenAI-compatible endpoint

## Setup

### 1. Install dependencies

```bash
# macOS (using Homebrew)
brew install uv

# Or follow https://docs.astral.sh/uv/ for other platforms
```

### 2. Clone and prepare

```bash
git clone https://github.com/zenml-io/kitaru.git
cd kitaru/examples/python/support_workflow_demo
uv sync --frozen
```

### 3. Start local Kitaru server

```bash
uv run kitaru login --local
uv run kitaru status  # Verify healthy
```

The local server runs at `http://localhost:8000`. It needs no internet connection except for replay.

### 4. Register the agent

```bash
uv run kitaru agent register \
  support-resolver \
  --command "python -m support_agent.agent" \
  --description "Resolve one synthetic customer support request following a fixed workflow." \
  --display-version baseline-v1 \
  --working-dir . \
  --timeout-seconds 180 \
  --tool classify_request \
  --tool search_policies \
  --tool lookup_account \
  --tool lookup_invoice
```

### 5. Start a worker

Open a second terminal in this directory:

```bash
uv run kitaru worker start --name support-worker --concurrency 5
```

Leave this running. It needs no API keys for import and insights.

### 6. Import pre-recorded sessions

Back in the first terminal:

```bash
uv run kitaru session import \
  traces/langfuse-traces.jsonl \
  --importer kitaru/langfuse@latest \
  --agent support-resolver@1 \
  --tag support-baseline \
  --params '{"source_instance":"support-demo"}' \
  --media-type application/x-ndjson \
  --wait
```

### 7. Verify sessions

```bash
uv run kitaru session list \
  --tag support-baseline \
  --origin imported \
  --size 15
```

You should see 10 imported sessions.

### 8. Open the UI

```bash
open http://localhost:8000
```

Navigate to **Agents** → **support-resolver** → **Sessions** to see the imported traces.

## Walkthrough

See [DEMO.md](DEMO.md) for a guided walkthrough of the example (approximately 6 minutes).

## Replay setup

Replay requires an OpenAI-compatible API endpoint. Set environment variables before starting the worker:

```bash
# Option 1: OpenAI directly
export OPENAI_API_KEY="sk-..."

# Option 2: LiteLLM proxy or other OpenAI-compatible endpoint
export OPENAI_API_KEY="your-key"
export OPENAI_BASE_URL="http://localhost:4000/v1"
```

**Note:** The workflow calls `openai:gpt-5-nano` by default. If using a LiteLLM proxy, ensure it routes this model to your provider.

## Reset

To reset to a clean state:

```bash
./reset.sh
```

This deletes the agent and all sessions but leaves the worker and server running. Re-run steps 4-7 to restore the baseline state.

## Troubleshooting

**Import fails with "agent not found":**
- Re-run step 4 (register agent)
- Check `uv run kitaru agent list`

**Worker fails to start:**
- Check no other worker is running on the same name
- Verify `uv run kitaru status` shows healthy server

**Replay fails:**
- Verify `OPENAI_API_KEY` is set
- Check `echo $OPENAI_API_KEY` returns your key
- For LiteLLM: verify proxy is running and `OPENAI_BASE_URL` is correct

**UI doesn't open:**
- Check Docker is running: `docker ps`
- Restart: `uv run kitaru logout && uv run kitaru login --local`

## What's next

After completing the walkthrough:
- Review sessions in the UI
- Create evaluators for the failure modes
- Replay with prompt changes
- Compare fail-to-pass and pass-to-fail sessions

For your own workflows, start with the `kitaru-investigation` skill.

## Limitations

- **Framework adapters:** Replay requires a recording adapter. PydanticAI has a first-class adapter. For other frameworks (e.g., LlamaIndex), import and evaluators work, but replay needs adapter work.
- **LiteLLM compatibility:** Should work via `OPENAI_BASE_URL` but has not been extensively tested. Verify your specific setup.
