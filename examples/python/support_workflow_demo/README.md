# Customer Support Workflow Demo

A self-contained Kitaru example showcasing a fixed customer-support workflow built with PydanticAI. This example demonstrates Kitaru's method: **Observe, Judge, Define, Replay, Compare**.

## What this example shows

**Workflow structure:** A four-step support workflow:
1. **Classify** the request (`classify_request` deterministic router with confidence and matched signals)
2. **Retrieve** from the policy knowledge base (`search_policies` with chunk IDs, relevance scores, and retriever metadata)
3. **Call tools** (`lookup_account` / `lookup_invoice`) when needed
4. **Draft** the structured customer response (`Resolution`)

**Failure modes seeded in the 10 checked-in traces:**
- `ticket-003`: Answers only the first part of a two-part question (misses API rate limits)
- `ticket-004`: Promises immediate reactivation despite `status: "suspended"` (`payment_failure`)
- `ticket-005`: Invents a 20% student discount rule when `search_policies` returns zero documents
- `ticket-006`: Escalates a technical ticket immediately without checking account or SLA policy
- `ticket-008`: Claims a refund was processed after `lookup_invoice("inv-2010")` returns `invoice_not_found`
- `ticket-010`: Router misroutes a maintenance-window question to `general`, missing `pol-006` (Downtime SLA)

**Components:**
- 10 pre-recorded Langfuse JSONL traces with complete `AGENT`, `GENERATION`, and `TOOL` observation trees (`traces/langfuse-traces.jsonl`)
- Deterministic keyword router and policy knowledge base (`support_agent/store.py`)
- Mock account and invoice lookups (`support_agent/fixtures.py`)
- Deterministic Kitaru evaluator (`tests/policy_hallucination_evaluator.py`) plus unit tests (`tests/test_policy_hallucination_evaluator.py`) covering fail, pass, paraphrase, and negation cases
- 6-minute walkthrough guide ([DEMO.md](DEMO.md))

All data is synthetic. No real customer accounts, billing records, or external systems are accessed.

## Requirements

- **macOS** or **Linux**
- [uv](https://docs.astral.sh/uv/) for Python dependency management
- [Docker Desktop](https://www.docker.com/products/docker-desktop) or [OrbStack](https://orbstack.dev/) (only for the local Kitaru server)

**For replay only:**
- OpenAI-compatible API key (`OPENAI_API_KEY`)
- Optionally `OPENAI_BASE_URL` for a LiteLLM proxy or another OpenAI-compatible endpoint

## Setup

### 1. Install `uv`

```bash
# macOS (Homebrew)
brew install uv

# Or see https://docs.astral.sh/uv/ for other platforms
```

### 2. Clone and install the frozen environment

```bash
git clone https://github.com/zenml-io/kitaru.git
cd kitaru/examples/python/support_workflow_demo
uv sync --frozen
```

### 3. Start a local Kitaru server

```bash
uv run kitaru login --local
uv run kitaru status
```

The local server runs at `http://localhost:8000`. Import, deterministic post-import insights, and code evaluators run locally without model-provider credentials.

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

Leave this running. It requires no API keys for import, deterministic insights, or code evaluators.

### 6. Import pre-recorded traces and generate insights

Back in the first terminal:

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

Passing `--analyzer kitaru/post-import-insights@latest` runs Kitaru's built-in deterministic post-import insights analyzer as part of the import job so the **Insights** tab is populated immediately with no API keys required.

### 7. Verify imported sessions and insights

```bash
uv run kitaru session list \
  --agent support-resolver \
  --tag support-baseline \
  --origin imported \
  --size 15

uv run kitaru insight list --agent support-resolver
```

You should see 10 imported sessions (each with full LLM and tool spans) and a generated insight report.

### 8. Open the UI

Open `http://localhost:8000` in your browser (macOS: `open http://localhost:8000`, Linux: `xdg-open http://localhost:8000`).

Navigate to **Agents** → **support-resolver** → **Insights** and **Sessions**.

## Walkthrough

See [DEMO.md](DEMO.md) for the full 6-minute walkthrough (Observe, Judge, Define, Replay, Compare).

## Running tests and regenerating traces

Run the unit tests (covering fail, pass, paraphrase, negation, store router, and trace observations):

```bash
uv run pytest
```

To regenerate `traces/langfuse-traces.jsonl` deterministically from `support_agent/generate_traces.py`:

```bash
uv run python -m support_agent.generate_traces
```

## Replay setup

Replay runs the workflow's LLM calls live against `openai:gpt-5-nano` by default. Stop the worker (`Ctrl-C`), export your API key in that same terminal, and restart the worker before starting an experiment run:

```bash
# Option 1: OpenAI directly
export OPENAI_API_KEY="sk-..."

# Option 2: LiteLLM proxy or another OpenAI-compatible endpoint
export OPENAI_API_KEY="your-key"
export OPENAI_BASE_URL="http://localhost:4000/v1"

uv run kitaru worker start --name support-worker --concurrency 5
```

## Reset

To reset the demo agent, sessions, insights, cohort, and experiment while keeping the local server and worker running:

```bash
./reset.sh
```

Then re-run steps 4 and 6 to restore the baseline state.

## Troubleshooting

- **Import fails with "agent not found":** Re-run step 4 (`kitaru agent register`) and check `uv run kitaru agent list`.
- **Insights tab is empty after import:** Verify `--analyzer kitaru/post-import-insights@latest` was included on `kitaru session import` (or run `uv run kitaru session analyze --agent support-resolver --tag support-baseline --analyzer kitaru/post-import-insights@latest --wait`).
- **Replay fails with authentication error:** Make sure `OPENAI_API_KEY` was exported in the **worker** terminal before starting `kitaru worker start`.
- **UI does not open:** Verify Docker is running (`docker ps`) and restart with `uv run kitaru logout && uv run kitaru login --local`.

## Limitations

- **Framework adapters:** Replay requires a recording adapter. PydanticAI has a first-class Kitaru adapter (`kitaru-pydantic-ai`). For other frameworks, trace import, insights, and evaluators work immediately, while replay requires an adapter for that framework.
- **LiteLLM compatibility:** Works via `OPENAI_BASE_URL` when the proxy exposes an OpenAI-compatible chat endpoint for the configured model; verify your specific proxy setup before a live demo.
