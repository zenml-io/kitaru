# Kitaru ATIF importer

Development package for importing [Agent Trajectory Interchange Format (ATIF)](https://atif.harborframework.com/) v2.0 consolidated NDJSON (`.atif.jsonl`), legacy ATIF v1.0–v1.8 JSON (`trajectory.json`), and local Harbor rollout outputs. It is not yet published or part of Kitaru's default importer catalog.

## Prepare Harbor outputs locally

From the Kitaru checkout, collect a Harbor job or trial directory into one upload:

```bash
uv run --project plugins python -m kitaru_atif_importer.harbor /path/to/harbor/job --output /tmp/harbor-import.json
```

The helper collects `agent/*.atif.jsonl` (preferred when present) or `agent/trajectory.json`, along with multi-step equivalents under `steps/<name>/agent/`, and attaches selected outcome and identity fields from each trial's `result.json`. Directories containing only unconsolidated `.atif-e.jsonl` event streams fail with a consolidation error. It excludes Harbor configurations and agent-result metadata, which may contain credentials. Trajectory text is preserved: review it before uploading. Unreadable directories abort collection instead of producing a partial bundle, symlinked directories are skipped, symlinked or non-regular input files are rejected, and referenced media or external trajectories are never read. Output must be a new file. The helper limits input and serialized output to 90 MiB and 10,000 trajectories; select smaller job directories for larger collections.

## Use the development package

From a Kitaru checkout, sync the plugin workspace and run the parser entrypoint `kitaru_atif_importer:parse`:

```bash
uv sync --project plugins --frozen --all-packages
uv run --project plugins python - <<'PY'
from pathlib import Path
from kitaru_atif_importer import parse

for item in parse(Path("session.atif.jsonl").read_bytes(), {}):
    print(item.model_dump_json())
PY
```

To test against a local Kitaru server and worker, build and validate a candidate wheel before registration:

```bash
uv run --no-sync python scripts/smoke_plugin_artifacts.py \
  --package plugins/packages/atif-importer \
  --candidate-dir /tmp/kitaru-atif-wheels
```

Start a worker that resolves the candidate wheel via `UV_FIND_LINKS`:

```bash
UV_FIND_LINKS=/tmp/kitaru-atif-wheels \
  uv run --no-sync kitaru worker start \
  --server http://localhost:8000 \
  --name atif-import-worker \
  --claim importer
```

In another terminal, register the exact candidate version and import a standalone `.atif.jsonl` file, standalone ATIF v1.x JSON file, or Harbor bundle JSON:

```bash
uv run --no-sync kitaru importer register atif-local \
  --server http://localhost:8000 \
  --provider atif \
  --package kitaru-atif-importer==0.1.0 \
  --entrypoint kitaru_atif_importer:parse \
  --display-version 0.1.0

uv run --no-sync kitaru session import session.atif.jsonl \
  --server http://localhost:8000 \
  --importer atif-local@latest \
  --agent your-agent@latest \
  --wait
```

Registration stores the package requirement and entrypoint, not wheel bytes. Register a new immutable importer version when the implementation changes. Because `kitaru-atif-importer` spans multiple modules, register it as a package rather than a single `--script` file. See [plugin development](../../DEVELOPMENT.md) for full candidate-server and clean-worker workflows.

## Payload contract

`parse(payload: bytes, params: dict)` yields normalized `ImportedSession` items or isolated `ImportFailure` records. It detects format from line 1 following the ATIF v2.0 specification:

1. **ATIF v2.0 consolidated NDJSON (`.atif.jsonl`)**: Line 1 is a `type: "meta"` record with `schema_version: "ATIF-v2.x"` and `document_type: "trajectories"`, followed by `session`, `trajectory`, `step`, and `extension` records.
2. **ATIF v2.0 runtime event streams (`.atif-e.jsonl`)**: Line 1 `document_type: "events"` or `type: "event"` is rejected with a clear `ImportFailure` asking you to consolidate the stream first (for example with `atif consolidate`).
3. **ATIF v1.0–v1.8 JSON**: A single JSON trajectory document.
4. **Harbor / batch envelope**: `{"trajectories": [...]}` where each entry is a plain v1 trajectory, `{"trajectory": ..., "harbor_result": ..., "source_id": ...}`, or a v2 document entry `{"records": [<AtifRecord>, ...], "harbor_result": ..., "source_id": ...}`.

The optional `namespace` parser parameter separates independent collections; use it when source IDs are only unique within a job. The helper prefers Harbor trial IDs and includes the trajectory's relative segment path. It falls back to paths relative to the selected input directory when trial IDs are absent. Reimporting an existing source identity skips it rather than updating it.

## Fidelity and limits

- **ATIF v2.0 multi-trajectory files**: Root trajectories and non-subagent branches (`retry`, `rewind`, `fork`, `candidate`, `continuation`, `compaction`, `other`) become separate sessions with lineage metadata preserved. In-file `parent_reason: "subagent"` trajectories nest under their spawning action, step, or parent trajectory as `SUBAGENT_CALL` nodes; if their in-file parent fails validation, the subagent fails alongside it rather than being promoted to a standalone session, and if an in-file subagent fails validation, its enclosing parent fails too so an incomplete session is never stranded. A malformed NDJSON line or stray `event` record aborts the document so partial/truncated sessions are never created.
- **Batch deduplication**: Identical duplicate entries in a `{"trajectories": [...]}` batch deduplicate cleanly; conflicting duplicates with the same derived `external_id` emit a single conflict `ImportFailure` and import neither copy.
- **ATIF v2.0 Delta Mode**: Trajectories with `parent_steps_excluded: true` validate against their earlier in-file parent chain and emit only their serialized steps without double-counting inherited parent steps.
- **Content, actions, and reasoning**: Interleaved multimodal content parts, multiple reasoning blocks (`reasoning_selectors`), colocated `Action` inputs/outputs/errors/approvals, `Action.canonical` semantic overlays, and intra-step `parent_action_id` nesting are preserved. Non-tool actions (`internal`, `system`, `policy`, `user_interaction`) remain spans; actions carrying internal `metrics` attach a child `LLM_CALL` node so model call counts stay aligned with ATIF v2.0. Portable `.atif.tar.zst` archives fail with an explicit extraction hint, and external blob/media URIs are not opened or fetched.
- **Usage, tokens, and cost**: Inclusive token counts (`input_tokens`, `output_tokens`, `cache_read_tokens`, `cache_write_tokens`, `reasoning_tokens`), tool-internal `Action.metrics`, and per-step costs map to Kitaru fields. Steps marked copied (`original_trajectory_id` in v2.0, `is_copied_context` in v1.x) remain spans with raw usage in metadata so historical calls, tokens, and costs are not counted twice.
- **Final cost fallback**: If no own step or action reports a cost and there are no copied steps, the recorded `final_metrics.total_cost_usd` is preserved on the trajectory span (note: Kitaru's session-level cost rollup still requires per-`LLM_CALL` costs). Otherwise final metrics remain metadata.
- **Status and Harbor rewards**: In ATIF v2.0, `running` maps to `in_progress`, `completed` (or absent) maps to `completed`, and `failed`, `cancelled`, `max_steps`, `context_limit`, or an error maps to `failed` with the verbatim source status in metadata. Trial-level Harbor exceptions and execution intervals apply to root trajectories only, while `harbor_result` metadata is retained on all sessions. A zero verifier reward does not mark a completed execution as failed, and rewards stay in metadata.
- **Replay**: Imported transcripts alone do not make a Harbor sandbox or coding-agent harness replayable.

Local parser tests and clean-wheel checks precede live-server verification. See [plugin development](../../DEVELOPMENT.md) for clean worker and candidate-wheel setup.
