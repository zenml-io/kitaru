# Customer Support Workflow Demo

A self-contained Kitaru demo showcasing a fixed customer-support workflow built with PydanticAI. This example demonstrates Kitaru's method: **Observe, Judge, Define, Replay, Compare**.

The workflow follows a fixed pipeline:
1. **Classify** the request (router)
2. **Retrieve** from policy knowledge base
3. **Call tools** (account/billing lookup) if needed
4. **Draft** the customer response

All data is synthetic. No real customer accounts, billing records, or systems are accessed.

## What's included

- Pre-recorded sessions showing six failure modes:
  - States a rule the policy doesn't contain (ticket-005)
  - Answers only first part of two-part request (ticket-003)
  - Promises outcome tool result doesn't support (ticket-004)
  - Escalates case it could resolve (ticket-006)
  - Retrieval miss: invoice doesn't exist (ticket-008)
  - Router misroute: wrong category (ticket-010)
- A simple keyword-based policy knowledge base
- Mock account and billing lookups
- Pre-recorded Langfuse traces for offline import
- 6-minute demo run sheet (see [DEMO.md](DEMO.md))

## Requirements

**One-time setup (the night before):**

- **macOS** (or Linux)
- [Git](https://git-scm.com/)
- [Homebrew](https://brew.sh/) (macOS)
- [uv](https://docs.astral.sh/uv/) for Python dependency management
- [Docker Desktop](https://www.docker.com/products/docker-desktop) or [OrbStack](https://orbstack.dev/)
- Node.js and npm (for Kitaru skills)

**For replay only:**

- OpenAI-compatible API key (OpenAI, or a LiteLLM proxy pointing to any provider)
- Set `OPENAI_API_KEY` environment variable
- Optionally set `OPENAI_BASE_URL` to use a LiteLLM proxy or other OpenAI-compatible endpoint

## One-time setup (run the night before)

### 1. Install system dependencies

```bash
# macOS (using Homebrew)
brew install git uv node

# Verify installations
git --version
uv --version
node --version
npm --version
```

### 2. Clone and prepare the example

```bash
# Clone Kitaru repository
git clone https://github.com/zenml-io/kitaru.git
cd kitaru/examples/python/support_workflow_demo

# Install Python dependencies (frozen lockfile)
uv sync --frozen
```

### 3. Start local Kitaru server

```bash
# Start local server with Docker
uv run kitaru login --local

# Check server status
uv run kitaru status
```

The local server runs at `http://localhost:8000`. It needs no internet connection except for replay.

### 4. Install Kitaru skills

```bash
# Install coding-agent skills (optional but recommended)
npx skills add zenml-io/kitaru-skills
```

### 5. Register the agent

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

### 6. Start a worker

Open a second terminal in this directory:

```bash
uv run kitaru worker start --name support-worker --concurrency 5
```

Leave this running. It needs no API keys for import and insights.

### 7. Import pre-recorded sessions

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

### 8. Verify sessions imported

```bash
uv run kitaru session list \
  --tag support-baseline \
  --origin imported \
  --size 15
```

You should see 10 imported sessions.

### 9. Open the UI

```bash
# Open Kitaru UI
open http://localhost:8000
```

Navigate to **Agents** → **support-resolver** → **Sessions** to see the imported traces.

## For replay: API keys

Replay requires an OpenAI-compatible API endpoint. Set environment variables before starting the worker:

```bash
# Option 1: OpenAI directly
export OPENAI_API_KEY="sk-..."

# Option 2: LiteLLM proxy or other OpenAI-compatible endpoint
export OPENAI_API_KEY="your-key"
export OPENAI_BASE_URL="http://localhost:4000/v1"  # LiteLLM proxy URL
```

**LiteLLM compatibility:** The replay calls `openai:gpt-5-nano` model by default. If using a LiteLLM proxy, ensure it routes this model to your chosen provider. Consult your LiteLLM configuration.

## Run the demo

See [DEMO.md](DEMO.md) for the 6-minute run sheet tied to talk points.

## Reset between runs

```bash
# Reset to clean state
./reset.sh
```

This:
- Deletes the agent and all sessions
- Clears local data
- Leaves the worker and server running

Re-run steps 5-8 to restore the baseline state.

## Troubleshooting

**Import fails with "agent not found":**
- Re-run step 5 (register agent)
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

After the demo, explore:
- Review sessions in the UI
- Create evaluators for the failure modes
- Replay with prompt changes
- Compare fail-to-pass and pass-to-fail sessions

For your own workflows, start with `kitaru-investigation` skill.
