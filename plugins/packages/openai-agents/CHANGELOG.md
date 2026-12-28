# Changelog

## Unreleased

- Allow genai-prices 0.2 through 0.4 so the adapter installs alongside PydanticAI 2.68 and later. Newer genai-prices releases carry updated model prices, so the same call can record a different cost after upgrading; compare costs only between sessions recorded with the same genai-prices version.

## 0.6.0 - 2026-12-10

- Support `ignore_args` on `baseline`-scoped `history` tool policies so replay matches recorded calls without the listed top-level arguments, and include a redacted argument preview in failing `history` miss messages.
- Require Kitaru 0.30.0 or later for `HistoryConfig.ignore_args`, `ToolLookupRequest.ignored_args`, and `format_tool_policy_miss_message`.

## 0.5.1 - 2026-11-30

- Support OpenAI Agents SDK 0.25 and 0.26.

## 0.5.0 - 2026-11-25

- Record `input_tokens_details.cache_write_tokens` as `cache_write_input_tokens` and include cache writes in genai-prices cost estimates.
- Require Kitaru 0.27.7 or later for `TokenUsage.cache_write_input_tokens`.

## 0.4.2 - 2026-11-02

- Set `output_text_selector` on model-call nodes to the response's output text or refusal part when it has exactly one, and point text and reasoning selectors inside the truncation wrapper of shortened strings so they still resolve to text.

## 0.4.1 - 2026-10-30

- Support OpenAI Agents SDK 0.23 and 0.24.

## 0.4.0 - 2026-10-08

- Record the configured model, provider, and estimated cost on model-call nodes, and store reasoning items as reasoning on their model-call node instead of as `unsupported_openai_item` spans.

## 0.3.0 - 2026-09-21

- Record nodes and parent relationships with provider or synthetic external IDs, and retain concrete start times for materialized model, tool, and handoff nodes. Require Kitaru 0.27.0 or later for the new node contract.

## 0.2.0

- Add named history tool policies for replaying recorded direct function-tool results.
- Record direct function-tool inputs as canonical JSON arguments so new sessions can supply history matches.
- Replay completed `null` results and raise recorded tool failures without executing the live tool.
- Support OpenAI Agents SDK 0.20, 0.21, and 0.22.

## 0.1.0

- First stable release of the OpenAI Agents recording adapter.

## 0.1.0rc0

- Initial release candidate for the OpenAI Agents recording adapter.
