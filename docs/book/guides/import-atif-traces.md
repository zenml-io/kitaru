---
description: "Import ATIF v2.0, ATIF v1.x, and Harbor rollout trajectories into Kitaru: package registration, Harbor bundling, node mapping, Delta Mode, subagent nesting, and limits."
icon: layer-group
---

# ATIF and Harbor

If your coding agent or benchmark harness writes [Agent Trajectory Interchange Format (ATIF)](https://atif.harborframework.com/) trajectories or Harbor rollout outputs, you can import them into Kitaru without changing how the agent runs. Register the `kitaru-atif-importer` package, upload a trajectory file or Harbor bundle, and each run lands as a [session](../concepts/agents-and-sessions.md) ready for inspection, evaluation, and post-import insights.

**Harbor and your agent harness stay your system of record.** Kitaru imports a structured copy of the trajectories you want to inspect, score with [evaluators](../concepts/evaluators.md), or group into [cohorts](../concepts/cohorts.md).

Like every import, this one executes on a [worker](../concepts/workers.md) in your environment: the server stores the uploaded blob, and your worker parses it. [Import your traces](../getting-started/import-your-traces.md) covers the shared import workflow; this page covers the ATIF and Harbor specifics.

## Supported formats

The importer accepts any UTF-8 file in one of these shapes:

- **ATIF v2.0 consolidated NDJSON (`.atif.jsonl`)**: line 1 is a `type: "meta"` record with `schema_version: "ATIF-v2.x"` and `document_type: "trajectories"`, followed by `session`, `trajectory`, `step`, and `extension` records.
- **ATIF v1.0–v1.8 JSON (`trajectory.json`)**: a single legacy ATIF JSON trajectory document.
- **Harbor or batch JSON envelope**: `{"trajectories": [...]}` produced by the bundled `kitaru_atif_importer.harbor` helper, containing ATIF v2.0 `records` entries, ATIF v1.x `trajectory` entries, and selected Harbor trial outcome metadata.

Two ATIF v2.0 formats are out of scope for `0.1.0` and fail with an explicit message telling you how to convert them first:

- **Unconsolidated runtime event streams (`.atif-e.jsonl` / `document_type: "events"`)**: consolidate them to a `.atif.jsonl` trajectories document first (for example with `atif consolidate`).
- **Portable archives (`.atif.tar.zst`)**: extract the archive and import the consolidated `.atif.jsonl` file inside.

## 1. Register the importer and agent

`kitaru-atif-importer` is a separately packaged importer outside the built-in `kitaru/` server catalog. Register it once on your server with an exact package requirement, register the agent the trajectories belong to, and start a worker that claims `importer` tasks:

```bash
kitaru importer register atif \
  --provider atif \
  --package kitaru-atif-importer==0.1.0 \
  --entrypoint kitaru_atif_importer:parse \
  --display-version 0.1.0

kitaru agent register coding-agent
kitaru worker start
```

Registration stores the package requirement and entrypoint, not wheel bytes. Because `kitaru-atif-importer` spans multiple modules, register it with `--package` rather than `--script`. Register a new immutable version with `kitaru importer version register` when upgrading to a newer package release.

## 2. Prepare Harbor rollouts (optional)

For a standalone `.atif.jsonl` or ATIF v1.x `trajectory.json` file, skip straight to step 3.

For a local Harbor job or trial directory, bundle the trajectories and selected trial results into one upload file with the helper module included in `kitaru-atif-importer`:

```bash
uv run --no-project --with kitaru-atif-importer==0.1.0 \
  python -m kitaru_atif_importer.harbor /path/to/harbor/job \
  --output /tmp/harbor-import.json
```

The collector discovers `agent/*.atif.jsonl` (preferred when present so trials are not bundled twice) or `agent/trajectory.json`, including multi-step equivalents under `steps/<name>/agent/`. It attaches selected identity, execution-interval, exception, and verifier-reward fields from each trial's `result.json`, while excluding Harbor configurations and agent-result metadata that may hold credentials.

For safety and bounded uploads, the collector enforces these rules:

- Directories containing only unconsolidated `.atif-e.jsonl` streams or `.atif.tar.zst` archives fail with an actionable error instead of being silently skipped.
- Unreadable directories abort collection instead of producing a partial bundle.
- Symlinked directories are skipped, symlinked or non-regular files are rejected, and referenced media or external trajectory paths are never read.
- Output must be a new file, and both input files and the serialized bundle are capped at 90 MiB and 10,000 trajectories; select a smaller job directory for larger collections.

## 3. Import the trajectories

Upload a standalone ATIF file or a Harbor bundle with `kitaru session import`:

```bash
kitaru session import session.atif.jsonl \
  --importer atif@latest \
  --agent coding-agent@latest \
  --media-type application/x-ndjson \
  --tag atif-baseline --wait
```

For a Harbor bundle JSON or standalone ATIF v1.x JSON file, omit `--media-type application/x-ndjson` (or pass `--media-type application/json`):

```bash
kitaru session import /tmp/harbor-import.json \
  --importer atif@latest \
  --agent coding-agent@latest \
  --params '{"namespace": "swe-bench-2026-12"}' \
  --tag harbor-run --wait
```

List the imported sessions:

```bash
kitaru session list --agent coding-agent --origin imported --imported-from atif
```

### Importer params

| Param | Meaning |
| --- | --- |
| `namespace` | Optional nonempty string that scopes derived session external IDs. Use it to separate independent collections when source or trajectory IDs are only unique within one job. |

No other parameters are accepted. ATIF documents define explicit trajectory boundaries, so `--join-on` does not apply. The importer is upload-only and does not fetch from a remote API.

## What an ATIF trajectory becomes

Each imported trajectory becomes a Kitaru session with a root trajectory span and nested step, action, and subagent nodes:

| ATIF element | Kitaru node |
| --- | --- |
| Trajectory root | `span` carrying trajectory status, interval, and `atif` metadata |
| Agent model step (non-copied) | `llm_call` with model, provider, parameters, token usage, cost, and `reasoning_selectors` |
| User, system, non-LLM, or copied-context step | `span` (copied steps keep raw usage in metadata without counting new execution) |
| Tool action (ATIF v2.0 `tool` or ATIF v1.x `tool_calls`) | `tool_call` with arguments, outputs, errors, and approval outcomes |
| Non-tool ATIF v2.0 action (`internal`, `system`, `policy`, `user_interaction`) | `span` |
| Tool-internal `Action.metrics` (ATIF v2.0) | Child `llm_call` under the action node so model call counts match ATIF v2.0 |
| In-file `parent_reason: "subagent"` trajectory (ATIF v2.0) or embedded subagent (ATIF v1.x) | `subagent_call` nested under its spawning action, step, or parent trajectory |

Key normalization details:

- **Multi-trajectory ATIF v2.0 files**: Root trajectories and non-subagent branches (`retry`, `rewind`, `fork`, `candidate`, `continuation`, `compaction`, `other`) import as separate sessions with lineage metadata preserved. In-file `subagent` trajectories nest inside their parent session.
- **Lineage isolation**: If an in-file parent fails validation, its in-file subagents and Delta Mode descendants fail alongside it instead of being promoted to standalone sessions. Conversely, if an in-file subagent fails validation, its enclosing parent fails too so an incomplete session is never stranded under the parent's external ID. Unrelated root trajectories in the same file still import.
- **Delta Mode (`parent_steps_excluded: true`)**: Delta trajectories validate step contiguity and prefix bounds against their earlier in-file parent chain and emit only their own serialized steps without double-counting inherited parent steps.
- **Content, actions, and reasoning**: Interleaved multimodal content parts, multiple reasoning blocks (`reasoning_selectors`), colocated action inputs/outputs/errors/approvals, `Action.canonical` overlays, and intra-step `parent_action_id` nesting are preserved. In ATIF v1.x, both `extra.tool_result_is_error` and `extra.is_error` mark failed tool calls (contradictory flags fail validation).
- **Usage, tokens, and cost**: Inclusive token counts (`input_tokens`, `output_tokens`, `cache_read_tokens`, `cache_write_tokens`, `reasoning_tokens`), tool-internal `Action.metrics`, and per-step costs map to Kitaru fields. Steps marked copied (`original_trajectory_id` in v2.0, `is_copied_context` in v1.x) remain spans so historical calls, tokens, and costs are never counted twice. If no own step or action reports a cost and there are no copied steps, `final_metrics.total_cost_usd` is stored on the trajectory span; all `final_metrics` remain in metadata.
- **Status and Harbor rewards**: In ATIF v2.0, `running` maps to `in_progress`, `completed` (or absent) maps to `completed`, and `failed`, `cancelled`, `max_steps`, `context_limit`, or an error maps to `failed` with the verbatim source status in metadata. Trial-level Harbor `exception_info` and `agent_execution` intervals apply to root trajectories only, while `harbor_result` metadata stays on all sessions. A zero verifier reward does not mark a completed execution as failed, and rewards stay in metadata.

## Re-runs, identities, and duplicates

Every imported session gets a deterministic, collision-free `external_id` derived from its `trajectory_id`, optional Harbor `source_id`, and optional `namespace`. Re-importing an existing identity into the same destination agent skips the stored session rather than updating or duplicating it.

Inside a `{"trajectories": [...]}` batch, identical duplicate entries deduplicate cleanly. Conflicting entries that share the same derived `external_id` with different content emit one conflict `ImportFailure` and import neither copy, regardless of order.

A malformed NDJSON line, duplicate `meta` record, or stray `event` record aborts the ATIF v2.0 document so truncated sessions are never created.

## Limitations

- **No replay runtime**: Importing ATIF transcripts does not make a Harbor sandbox or coding-agent harness replayable. Replay still requires an agent version whose run command executes your real agent code.
- **No external asset fetching**: Referenced media paths, blob digests, and external `subagent_trajectory_ref` paths are preserved as metadata without opening files or fetching URLs.
- **Harbor rewards stay metadata**: Verifier rewards remain in `metadata.harbor_result` rather than becoming Kitaru evaluations automatically. Run Kitaru [evaluators](../concepts/evaluators.md) or [post-import insights](post-import-insights.md) over the imported sessions to score or summarize them.

{% hint style="warning" %} An import stores the parsed trajectory content (prompts, tool arguments, tool outputs, and Harbor trial metadata) on your Kitaru server. The server is self-hosted, but review trajectory text and check your access and retention rules before uploading sensitive data. {% endhint %}

## Next

Run [post-import insights](post-import-insights.md) or score your imported trajectories with [Write an evaluator](write-an-evaluator.md), then group representative runs into a [cohort](../concepts/cohorts.md).
