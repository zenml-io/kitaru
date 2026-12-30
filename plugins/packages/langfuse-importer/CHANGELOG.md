# Changelog

## Unreleased

- Check credentials and estimate the sessions and duration of an import before it starts, from the Langfuse metrics API. On Langfuse Cloud, which reports its rate limit only once it is reached, durations hold to the connection's plan and are also reported for every plan. The `api` extra now requires a Kitaru release with import preflights.
- Retry transient API failures and report unreadable traces without dropping successful sessions. Detect repeated pagination cursors and explain rejected credentials.
- Keep only one entry per trace while discovering a time window, so worker memory no longer grows with the number of observations.
- Skip reading traces of sessions an earlier import already stored, so rerunning an interrupted import reads only what is missing.
- Wait out Langfuse rate limits during imports with Kitaru's own retries instead of the SDK's, so each wait shows in import progress as `rate_limited_until`. Imports allow up to 30 rate-limited retries per read and also retry request timeouts and lock conflicts.
- Report short Langfuse auth, TLS, host-reachability, interrupted-connection, invalid host URL, and API errors from API imports, without the worker's process-exit and stderr wrapper.
- Read `LANGFUSE_BASE_URL` or `LANGFUSE_HOST` for error messages, strip credentials, query strings, and fragments, and fall back to `the configured host` when the value is not a usable http or https URL.
- Map Langfuse 403, 404, 429, 5xx, and response timeouts to distinct host-specific messages. A 404 also says self-hosted Langfuse must be 4.59.0 or later.
- Keep upstream response bodies out of unmapped import errors, and write the original exception type and message to worker stderr.

### Release context

- Requires the core changes in [PR #1597](https://github.com/zenml-io/kitaru/pull/1597): `SessionImportError` passthrough from `call_fetcher`, and import outcome recording that stores `ImportStats.fatal_error` on a failed import. Publish that Kitaru release before this package.
## 0.6.0 - 2026-11-25

- Import prompt-cache writes from `input_cache_write_tokens`, `cache_write_tokens`, or `cache_creation_input_tokens` usage details, or from the sum of `input_cache_creation`, `input_ephemeral_5m_input_tokens`, and `input_ephemeral_1h_input_tokens`, as `cache_write_input_tokens`.
- Require Kitaru 0.27.7 or later for `TokenUsage.cache_write_input_tokens`.

## 0.5.0 - 2026-10-30

- Use Langfuse Python SDK 5 and the observations API for direct imports and the importer-backed adapter. API access requires Langfuse Cloud or self-hosted Langfuse 4.59.0 or later; file-only parsing does not require the SDK.

## 0.4.1 - 2026-10-08

- Simplify internal event-type matching without changing import behavior.

## 0.4.0 - 2026-09-21

- Emit `reasoning_selectors` pointing at visible reasoning in node outputs instead of extracted `reasoning` text.
- Stream API imports as complete session batches, stop fetching when `max_sessions` is reached, and fetch observations in ranges spanning multiple traces.
- Identify imported nodes and their parents by external ID. Require Kitaru 0.27.0 or later for the new node contract and bounded streaming helper.

## 0.3.0 - 2026-09-10

- Require Kitaru 0.26.0 or later for the `api` and `adapter` extras. File-only parsing retains support for Kitaru 0.24.0 or later.

- Support Langfuse SDK 4.15.2's renamed observation model field while retaining support for earlier SDK versions.
- Standardize source identity precedence as `source_instance`, then `project_id`, then embedded project identity; trim strings, reject other types, and reject embedded conflicts even with overrides.
- Require an explicit source identity when an export has no project ID instead of deriving one from the filename; accept `project_id` as an alias for `source_instance` and include a CLI remedy in the error.
- Remove the importer payload size cap. Uploads are bounded by the server blob limit only.
- Preserve observations outside the selection window when importing a trace that starts inside the window.

- Fetch traces directly from the Langfuse API by trace id or time window, through the `api` extra.
- Import traces oldest first and grouped by session, fixing later traces in a session being dropped as duplicates.
- Fetch traces concurrently, bounded by the fetch query's `concurrency` key.
- Read observations through the bulk observations endpoint instead of per-trace fetches, and wait out Langfuse rate limits during API imports.

## 0.2.0

- Add the Langfuse importer-backed adapter, installed through the `adapter` extra.
- Isolate invalid numeric values, model fields, and unserializable payloads without discarding unrelated sessions; preserve explicit zero costs.
- Bound observation depth and nested tool JSON scanning, validate before tool-link inference, and use iterative tree flattening.

## 0.1.1

- Resolve legacy ingestion updates independently of JSONL row order and preserve explicit zero token counts.

## 0.1.0

- Promote the Langfuse importer, including inferred tool-call links and normalized tool outputs, to stable.

## 0.1.0rc3

- Nest matched tool calls under requesting LLM calls, retain their source parent as a secondary link, decode JSON tool-call arguments, and select structured final-answer text.

## 0.1.0rc2

- Align the Langfuse importer release candidate with Kitaru 0.22.0rc9.

## 0.1.0rc1

- Add causal links from tool spans to the model calls that requested them, with an option to disable inference.

## 0.1.0rc0

- Initial release candidate for the Langfuse trace importer.
