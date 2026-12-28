---
description: "Turn a pattern you'd otherwise eyeball across sessions into a versioned analyzer: the entrypoint contract, a runnable example, and how it runs on import."
icon: chart-pie
---

# Write an analyzer

An [analyzer](../concepts/analyzers.md) writes insights about a set of sessions: named, typed observations rather than per-session verdicts. This guide takes you from a question about a batch of sessions to a registered analyzer running on your imports.

## The analyzer contract

An analyzer is a callable, a single Python file or an installable package, that receives every session ID in the set and fetches the data it needs:

```python
# session_outcomes_analyzer.py
from collections import Counter
from uuid import UUID

from kitaru.api_models.v1.insight import (
    CategoricalArtifact,
    CategoryValue,
    InsightCoverage,
    InsightFinding,
    InsightInput,
    StatGridArtifact,
    StatItem,
)
from kitaru.client.api_client import KitaruAPIClient


async def analyzer(session_ids: list[UUID], **params) -> InsightInput:
    counts: Counter[str] = Counter()
    async with KitaruAPIClient() as client:
        for session_id in session_ids:
            session = await client.sessions.get(session_id)
            counts[session.status] += 1
    artifact = (
        CategoricalArtifact(
            presentation="ranked_bars",
            unit="sessions",
            values=[
                CategoryValue(label=status, value=count)
                for status, count in counts.most_common(8)
            ],
        )
        if len(counts) >= 2
        else StatGridArtifact(
            items=[
                StatItem(label=status, value=count, unit="sessions")
                for status, count in counts.items()
            ]
        )
    )
    return InsightInput(
        name="session_outcomes",
        title="Session outcomes",
        summary="How the imported sessions finished.",
        coverage=InsightCoverage(sessions_analyzed=len(session_ids)),
        findings=[
            InsightFinding(
                id="session-outcomes",
                title="Session outcomes",
                artifacts=[artifact],
            )
        ],
    )
```

The first argument is `list[UUID]`. `KitaruAPIClient()` uses the server URL and credentials supplied to the task process. `client.sessions.get(session_id)` returns [session](../concepts/agents-and-sessions.md) metadata; `client.sessions.get_with_nodes(session_id)` includes its model and tool calls with payloads. Fetch only what the analysis needs, and process traces one at a time to avoid retaining the whole import in memory. Return one `InsightInput` or a list, including an empty list when there are no findings. Each returned item becomes one stored insight. Both synchronous and asynchronous callables are supported. `params` are per-run knobs, passed when you name the analyzer on an import.

This example needs no provider credentials: it reads session status through Kitaru's task credentials. An analyzer that judges the set instead of just counting it, for example one that reads every node and summarizes what went wrong across the batch, calls a model inside `analyzer` the same way an [LLM judge](write-an-evaluator.md) does inside `evaluate`. Such an analyzer can declare its provider and a [connection schema](provider-connections.md) when registered:

```bash
kitaru analyzer register model-judge \
  --script model_judge.py --entrypoint analyzer \
  --provider model-provider \
  --connection-schema model-provider-connection.json
```

## Add a section to the HTML report

`kitaru insight report --import-id IMPORT_ID --out report.html` renders an import's insights as one self-contained HTML file (`--task-id TASK_ID` renders one analysis task's insights instead, for analyses started with `kitaru session analyze`), drawing each insight as a card from its data. An analyzer whose results need more than cards can store its own rendered section in one insight's metadata:

```python
InsightInput(
    name="my-analysis-summary",
    title="My analysis",
    data=TextInsightData(content=summary_markdown),
    metadata={
        "kitaru.report_section/v1": {
            "html": "<section><h2>My analysis</h2>...</section>",
            "covers": ["my-analysis-chart"],
        }
    },
)
```

The report embeds `html` as is in place of that insight's card, and leaves out the insights named in `covers`, so a section can replace the cards it already shows. Escape every value that comes from traces or models. The page forbids scripts, remote resources, and form submission, and provides base styles for tables, `pre`, `.card`, `.badge`, and a two-column `.cols` grid. When an analyzer runs again, only the newest section of each insight name is shown.

## Register it

```bash
kitaru analyzer register session-outcomes \
  --script session_outcomes_analyzer.py --entrypoint analyzer
```

Analyzers are versioned like evaluators: registering the next version with `kitaru analyzer version register session-outcomes --script ...` creates version 2, and every insight remembers exactly which version wrote it. There is no `--agent` option: analyzers are global plugins, never scoped to one agent. When `--description` is omitted on `kitaru analyzer register --script ...`, Kitaru reads a top-level `DESCRIPTION` string literal or the module docstring; update parent fields later with `kitaru analyzer update`.

## Run it on an import

Name the analyzer on an import the same way you name an evaluator, with `--analyzer` and `--analyzer-params`. Add `--analyzer-connection ANALYZER@VERSION=CONNECTION` when it should use a connection other than its provider's default:

```bash
kitaru session import sessions.jsonl \
  --importer kitaru/kitaru-jsonl@latest \
  --agent customer-service@latest \
  --analyzer session-outcomes@latest \
  --wait
```

The analyzer runs once the import finishes, as one task over every session the import created, in parallel with any evaluator tasks the same import names. From the client, list `analyzers` on the import request the same way you list `evaluators`:

```python
from kitaru.api_models.v1.imports import BlobImportSource, ImportCreateRequest
from kitaru.api_models.v1.plugin import AnalyzerConfig

created_import = await client.imports.create(
    ImportCreateRequest(
        importer="kitaru/kitaru-jsonl",
        agent_id=agent_id,
        agent_version_id=agent_version_id,
        source=BlobImportSource(blob_id=blob_id),
        analyzers=[AnalyzerConfig(analyzer="session-outcomes")],
    )
)
```

The REST request carries the same `analyzers` list on `POST /api/v1/imports`, each entry naming an analyzer, an optional `version` that resolves to the latest version when omitted, `params`, and an optional `connection_id`. Read the resulting insights back with `client.insights.list(...)`, filtered by agent.

There is no path to run an analyzer over sessions outside an import yet. Naming it on an import is the only way to run one.
