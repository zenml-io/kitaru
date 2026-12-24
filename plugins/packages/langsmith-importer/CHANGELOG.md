# Changelog

## Unreleased

- Check credentials and estimate the sessions and duration of an import before it starts, from the LangSmith run statistics endpoint. Listing pages are counted from root runs, which is what an import lists. The `api` extra now requires a Kitaru release with import preflights.
- Wait out LangSmith rate limits during imports with Kitaru's own retries instead of the SDK's, so each wait shows in import progress as `rate_limited_until`. Imports allow up to 30 rate-limited retries per read and retry transient v2 API failures themselves.
- Wait 10 instead of 60 seconds after a LangSmith rate limit that names no wait, matching the 10 second windows LangSmith limits requests in.
- Accept the URL of the LangSmith Cloud web app, such as `https://eu.smith.langchain.com`, as `LANGSMITH_ENDPOINT` for imports and read from the API of its region.

## 0.6.1 - 2026-12-15

- Require `langsmith>=0.16.12,<1` for the `api` and `adapter` extras so installations replace vulnerable `orjson` with `meteorjson`.

## 0.6.0 - 2026-12-10

- Migrate LangSmith API reads from the deprecated `client.list_runs()` endpoint to `client.runs.query()` with explicit field selection and `Retry-After` rate-limit handling. Require `langsmith>=0.16,<1` for the `api` and `adapter` extras.
- Support v2 run exports carrying `parent_run_ids` ancestor lists and top-level `thread_id`.

## 0.5.0 - 2026-11-25

- Import prompt-cache writes from `cache_creation_input_tokens`, or from the sum of `input_token_details.cache_creation`, `ephemeral_5m_input_tokens`, and `ephemeral_1h_input_tokens`, as `cache_write_input_tokens`.
- Require Kitaru 0.27.7 or later for `TokenUsage.cache_write_input_tokens`.

## 0.4.0 - 2026-09-21

- Emit `reasoning_selectors` pointing at visible reasoning in node outputs instead of extracted `reasoning` text.
- Stream API imports as complete session batches, stop fetching when `max_sessions` is reached, and fetch trace batches instead of issuing one request per trace.
- Identify imported nodes and their parents by external ID. Require Kitaru 0.27.0 or later for the new node contract and bounded streaming helper.

## 0.3.0 - 2026-09-10

- Require Kitaru 0.26.0 or later for the `api` and `adapter` extras. File-only parsing retains support for Kitaru 0.24.0 or later.

- Standardize source identity precedence as `source_instance`, then `project_name`, then embedded project identity; trim strings, reject other types, and reject embedded conflicts even with overrides.
- Accept `project_name` as an alias for `source_instance` and include an actionable import parameter example when project identity is missing.
- Remove the importer payload size cap. Uploads are bounded by the server blob limit only.
- Fetch traces from the LangSmith API by trace id or time window through the `api` extra.
- Import traces oldest first and group them by thread instead of dropping later traces of a thread as duplicates.
- Fetch traces concurrently, bounded by the fetch query's `concurrency` key.
- Wait out a LangSmith rate limit and retry instead of failing the import task.

## 0.2.0

- Add the LangSmith importer-backed adapter, installed through the `adapter` extra.
- Contain malformed numeric, nested payload, graph, and Unicode failures while preserving unrelated sessions.
- Bound parent validation and nested tool scanning; make trace identity and grouping independent of record order.

## 0.1.0

- First stable release of the LangSmith trace importer.

## 0.1.0rc0

- Initial release candidate for the LangSmith trace importer.
