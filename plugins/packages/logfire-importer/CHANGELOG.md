# Changelog

## Unreleased

- Check credentials and estimate the sessions and duration of an import before it starts, from a SQL count of root records per time bucket. One batch of traces is read to time the import's reads. The `api` extra now requires a Kitaru release with import preflights.
- Page through every trace and span an import or adapter run selects. Window imports used to stop silently at the query API's default of 100 traces, oldest first, and a trace over 10,000 spans was cut short.

## 0.5.1 - 2026-11-30

- Support Logfire 6.

## 0.5.0 - 2026-11-25

- Import prompt-cache writes from `gen_ai.usage.details.cache_write_tokens` or `gen_ai.usage.cache_creation.input_tokens` as `cache_write_input_tokens`.
- Require Kitaru 0.27.7 or later for `TokenUsage.cache_write_input_tokens`.

## 0.4.1 - 2026-10-08

- Send API import queries through the Logfire SDK query client, which gives them the SDK's 30 second query timeout instead of the 5 second HTTP default, and stop importing the private `logfire._internal` region helper.

## 0.4.0 - 2026-09-21

- Stream API imports in complete session batches, batch trace IDs into records queries, and stop fetching when `max_sessions` is reached.
- Identify imported nodes and their parents by external ID. Require Kitaru 0.27.0 or later for the new node contract and bounded streaming helper.

## 0.3.0 - 2026-09-10

- Require Kitaru 0.26.0 or later for the `api` and `adapter` extras. File-only parsing retains support for Kitaru 0.24.0 or later.

- Require a stable project identity instead of falling back to `logfire`; normalize string identities and reject invalid identity types.

- Remove the importer payload size cap. Uploads are bounded by the server blob limit only.
- Fail API imports visibly when a successful HTTP response contains a query stream error, including after partial results.

- Support Logfire 5.x for the `adapter` extra in addition to the existing 4.35+ line.
- Fetch traces from the Logfire Query API by trace id or time window through the `api` extra, importing traces oldest first and grouped by session, fetched concurrently bounded by the fetch query's `concurrency` key.
- Wait out a Logfire rate limit and retry instead of failing the import task.

## 0.2.0

- Add the Logfire importer-backed adapter, installed through the `adapter` extra.
- Validate parent chains with memoized depths, limiting nested span paths to 64 levels.
- Isolate malformed costs, token counts, embedded JSON, and invalid Unicode at the existing trace or grouped-session boundaries.

## 0.1.1

- Keep same-named sessions from different Logfire projects separate.

## 0.1.0

- First stable release of the Logfire records-query importer.

## 0.1.0rc0

- Add the Logfire records-query importer.
