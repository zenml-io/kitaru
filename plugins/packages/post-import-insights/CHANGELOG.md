# Changelog

## Unreleased

- Align component time-share top-N truncation and caveat copy with the 8-row `CategoricalArtifact` limit (showing all 8 components when 8 exist, or the top 7 plus `"Other categories (combined)"` when more than 8 exist).
- Count sessions with repeating tool cycles in `tool-health-overview` `occurrences` and summary descriptions, and report exact recorded evidence counts in `evidence_available` without double-counting retries or losing counts on truncation.
- Say how to fix a missing OpenAI key for insights: set `OPENAI_API_KEY` in your OpenAI connection or the worker's environment, then run the analysis again. Only the exception text changed; analyzer errors still arrive in worker output.

## 0.6.0 - 2026-11-30

- Upgrade `kitaru/openai-session-findings` (`analyze_session_findings`) to emit one structured multi-finding `InsightInput` report per run instead of separate flat cards. Each verified finding includes a `RateArtifact` (`share_bar`), an ordered `StepStoryArtifact` linked to the example session and tool node (falling back to `TextArtifact` when no steps are returned), an `EvidenceArtifact` (`table`) with failing sessions plus up to two verified passing counterexamples, `check_first`, a self-contained `action.prompt` investigation briefing, and follow-up `suggested_questions`. When session transcripts exceed the reader prompt budget, the reader now inspects a targeted sample of failed/tool-error/outlier sessions paired with a deterministic random baseline sample and discloses the sample size in `coverage.caveats` while still verifying every check across all sessions via the OpenAI Decisions API.
- Emit one structured multi-finding `InsightInput` report per run from `kitaru/post-import-insights` and `kitaru/openai-post-import-insights` instead of flat separate insight cards. The report populates `source_provider`, `coverage` (with observed `started_after`/`started_before` window and omitted-candidate disclosure caveats), `highlight`, `next_step`, report-level `suggested_questions`, and ordered `findings[]` separated into `primary` anomalies and `secondary` baseline distributions.
- Fix multi-signal suppression (`#1516`) so complementary findings in the same family (such as tool errors, tool health overview, tool retries, repeated tool calls, short tool cycles, and failure transitions) coexist in the same report instead of hiding each other behind a one-per-family cap. Add optional `max_findings` (1–15, default 8) and `focus` (`tools`, `cost`, `language`, `latency`, `outcomes`) parameters to both post-import entrypoints, and disclose any omitted primary candidates in `coverage.caveats` and report metadata.
- Upgrade deterministic visualizations to the structured artifact library: add `tool-health-overview` (`TableArtifact` with `percent_bar` failure rate) and `failure-transitions` (`FailureMatrixArtifact` capped at 6x6 plus `StepStripArtifact` rows), emit `ToolCycleArtifact` for `short-tool-cycles`, use `RateArtifact` (`share_bar`) for binary/share signals, use `CategoricalArtifact` (`split_bar`) with semantic tones for `session-outcomes`, and use `BinnedArtifact` (`micro` with focus highlight) for secondary baseline distributions.
- Adopt the structured `InsightFinding` and `InsightArtifact` models from Kitaru core (`#1591`).
- Require Kitaru 0.28.0 or later for the structured multi-finding `Insight` schema (`#1591`).

## 0.5.0 - 2026-11-25
- Accept any sessions that belong to one agent, including live-recorded sessions and sessions from several imports. When every session comes from the same import, the cards and copied investigation prompt still name that import and its provider; otherwise the prompt omits the import line.
- Stop telling readers to compare against "the same import" when the analyzed sessions may share no import. The failure, marker, and language briefings now compare against the analyzed sessions, and the model-call card no longer calls them imported.
- Add cost, time, token, and tool-path cards to both analyzers: the share of recorded cost carried by the costliest 10% of sessions; the tool or model covering most recorded time, measured as the union of its node intervals so parallel calls count once; sessions whose model input grows at least three times and model calls with oversized input; the share of input tokens read from a prompt cache, with system prompts that change between calls to the same model; and the most common and one-off tool-call paths. Each card appears only above its documented threshold, keeps exact aggregates in bounded memory that spills to temporary storage, and reports in its caveat the sessions or calls that lacked the field it needs.
- Read a model call's input as input tokens plus cache reads when a call to the same model in that session reports more cache reads than input tokens, since that source counts them separately, and likewise add cache writes when a call reports more cache writes than input tokens. The two are settled independently because the Claude Agent SDK adapter counts cache writes inside input tokens but cache reads outside them; where no call settles the convention, state the cache-read share as a range between the two readings.
- Let editor copy restate a number with a unit that the card's chart unit or fact names declare, such as tokens on a card with token facts.
- Bump the analysis version to `2026-11-09.1` because the new candidates and the reworded briefings change each profile's content hash. The deterministic analyzer ranks the new cards after outcome and language cards and before the activity, duration, and model-mix distributions, so those can drop out of a full six-card page.
- Require Kitaru 0.27.8 or later for session-scoped analysis tasks without an import and `TokenUsage.cache_write_input_tokens`.

## 0.4.0 - 2026-11-03

- Add the `kitaru/openai-session-findings` analyzer, which reads imported sessions, writes each problem it notices as a yes/no check, verifies every check on every session with the OpenAI Decisions API, and stores one insight per verified finding with its session count, harm, example, and session IDs. It sends session content to OpenAI and accepts optional `context`, `model`, and `decisions_model` parameters.
- Require `openai` 3.37 or later for the `openai` extra, the first release with the current Decisions API types.

## 0.3.0 - 2026-11-02

- Suppress uniform distribution and single-model inventory cards so analyses can return no findings instead of promoting an uninformative recommendation.
- Exclude missing or unsupported assistant outputs from tool-request counts and retain incomplete tool-activity coverage even when no card is generated.
- Fetch up to three sessions ahead while the current one is profiled, so post-import analysis waits on the server far less. Sessions are still profiled in import order and the first failure in that order is still the one reported, but up to four full sessions are now held in memory at once instead of one.
- Measure the JSON size of payload strings with the standard library encoder instead of a per-character loop, roughly halving profiling CPU without changing any result.
- Require Kitaru 0.27.0 or later, which provides the ordered bounded fetching the analyzer now uses.

## 0.2.0 - 2026-10-30

- Count explicit tool requests in LLM output messages when a session has no separate tool nodes, label the fallback as requests, and exclude incomplete request scans from the distribution.
- Describe correction signals as literal text markers and call out that recorded user-role messages may contain agent policy or harness instructions.
- Label the model-mix card as recorded model identifiers without normalizing aliases or changing counts.

## 0.1.2 - 2026-10-08

- Simplify internal return syntax without changing insight generation.

## 0.1.1 - 2026-09-21

- Consume nodes in the server's materialized order and remove assumptions about positional node indexes, retaining compatibility with Kitaru 0.26.0 and later.

## 0.1.0 - 2026-09-10

- Describe insight actions with "Investigate [topic]" labels, such as "Investigate tool retries", and use "Investigate this finding" for unknown finding types.

- Include up to five highest-valued session examples from each nonuniform distribution's highest occupied bin in copied investigation prompts, preserving their priority through reference limits and stating whether the highlighted list is complete.
- Persist short, finding-specific copy button labels alongside investigation prompts in both analyzer modes.

- Rewrite the copied investigation prompt as a finding-specific briefing: it opens with ordered setup steps (install the `kitaru` CLI, `kitaru login` against the recorded server, `kitaru setup` when the `kitaru-investigation` skill is missing) and hands the procedure to that skill; names the server, agent, and import; states what is odd with the finding's own counts, where to look first, a concrete cohort boundary, one hypothesis, and what a confirmed hypothesis looks like per family (trajectory, tool health, language, outcome, activity, timing, model mix); and moves the untrusted JSON evidence to the end. The analyzer now records the server URL and looks up the agent name when the task did not supply one, and the default per-card contributing-session cap drops from 250 to 200 so a full briefing still fits the 16,000-character prompt bound. The analysis version is bumped because the briefing text is part of each candidate's content hash.
- Validate editor copy per card and keep the model's wording for every card that passes; page framing is deterministic and no longer requested from the model.
- Allow card copy to restate numbers present in the card's facts or chart with their unit, measurable comparatives, and word quantities; keep rejecting invented numbers, causal claims, subjective quality judgments, and negated or unsupported outcome claims.
- Ask the editor for a fresh description per card instead of an echo of the deterministic text.
- Fail the OpenAI analyzer task when a model request fails or times out instead of returning deterministic cards.
- Pluralize the model-mix title.
- Bind a card number to a chart label only when the label is adjacent to it, so "runner at 39 and command at 16" is read as written; allow "accounts for" when it states a share rather than a cause; mask each clause of the deterministic caveat separately so a lightly paraphrased caveat still passes; and stop validating the analyst rationale, which is never persisted or shown.
- Name the failing exception class in the fallback reason so a failed OpenAI analyzer task says why the model call failed.
- Tell the analyst that at most one candidate per family is kept.
- Extract post-import insight generation into an independent analyzer distribution.
- Fetch sessions sequentially from the IDs supplied by analyzer tasks, preserving bounded trace memory and complete import coverage.
- Make OpenAI generation available through the optional `openai` extra, selected by the OpenAI analyzer's default package requirement.
- Remove Langfuse telemetry and its dependency from insight generation.
- Register separate deterministic and OpenAI analyzers so callers can select either or both for an import. The OpenAI analyzer defaults to `gpt-5.6-luna` with low reasoning effort; callers can override its `model` parameter and must provide OpenAI credentials.

### Release context

- Requires Kitaru 0.26.0 or later for the analyzer task contract in [PR #988](https://github.com/zenml-io/kitaru/pull/988), which passes session UUIDs. Publish Kitaru 0.26.0 before this package.
