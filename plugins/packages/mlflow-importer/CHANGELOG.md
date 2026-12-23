# Changelog

## Unreleased

- Check credentials and estimate the sessions and duration of an import before it starts, from the MLflow trace metrics API. One trace is read to time the import's reads. A query with `filter_string` and a backend without that API, such as a file store, get only the credential check. The `api` extra now requires a Kitaru release with import preflights.
- Read base64 span ids that start with `0x` as base64 instead of rejecting their trace, and fail a whole session when the spans of one of its traces cannot be read instead of importing it without that trace and marking it complete.

## 0.2.0 - 2026-11-25

- Import MLflow's `cache_creation_input_tokens` token usage as `cache_write_input_tokens`.
- Require Kitaru 0.27.7 or later for `TokenUsage.cache_write_input_tokens`.

## 0.1.0 - 2026-10-08

- Add the MLflow trace importer for `mlflow traces search` and `Trace.to_json()` exports, grouping traces into sessions by `mlflow.trace.session` metadata or a `join_on` path.
- Fetch traces from an MLflow tracking server by trace id or time window through the `api` extra.
