# Changelog

## Unreleased

- Allow genai-prices 0.2 through 0.4 so the adapter installs alongside PydanticAI 2.68 and later. Newer genai-prices releases carry updated model prices, so the same call can record a different cost after upgrading; compare costs only between sessions recorded with the same genai-prices version.

## 0.5.1 - 2026-12-15

- Require `langchain>=1.6.0,<2`, `langchain-core>=1.9.4,<2`, `langgraph>=1.3.2,<2`, and `deepagents>=0.7.49,<0.8` so installations replace vulnerable `orjson` with `meteorjson`.

## 0.5.0 - 2026-12-10

- Support `ignore_args` on `baseline`-scoped `history` tool policies so replay matches recorded calls without the listed top-level arguments, and include a redacted argument preview in failing `history` miss messages.
- Require Kitaru 0.30.0 or later for `HistoryConfig.ignore_args`, `ToolLookupRequest.ignored_args`, and `format_tool_policy_miss_message`.

## 0.4.0 - 2026-11-25

- Raise a clear `ValueError` before calling the server when `KitaruGraphRunner` runs outside a Kitaru worker task without `agent_id` or `agent_version_id`.
- Add actionable `KitaruGraphRunner.from_agent_factory(create_agent, ...)` guidance to `UnsupportedCapabilityError` when replaying tool substitutions or model-request overrides on a direct compiled graph.
- Record LangChain's `input_token_details.cache_creation`, plus the `ephemeral_5m_input_tokens` and `ephemeral_1h_input_tokens` split that langchain-anthropic reports instead, as `cache_write_input_tokens`, and include cache writes in genai-prices cost estimates.
- Document that LangGraph 1.2.19 and later deliver middleware hook state to Kitaru's callback even when a trace policy omits it from LangChain tracers.
- Require Kitaru 0.27.7 or later for `TokenUsage.cache_write_input_tokens`.

## 0.3.1 - 2026-11-02

- Set `output_text_selector` on model-call nodes to the generation's joined reply text when the call returned exactly one generation with text.

## 0.3.0 - 2026-10-08

- Serialize baseline history lookups per cache key so identical tool calls dispatched in parallel replay successive recorded occurrences instead of all replaying the first one.
- Record the requested and served model, provider, token usage, and estimated cost on model-call nodes.
- Preserve LangGraph callback names on recorded chain spans and document upstream middleware input omissions.
- Record tool attempts rejected by middleware, including Deep Agents parallel same-file mutations, while preserving native error results and avoiding duplicate execution or substitution records.
- Clarify that Deep Agents built-in middleware runs before Kitaru replay middleware.

## 0.2.0 - 2026-09-21

- Fixed capture byte-budget accounting for enum values while retaining bounded unwrapping.
- Record nodes and parent relationships with external IDs instead of positional indexes. Require Kitaru 0.27.0 or later for the new node contract.

## 0.1.2

- Mark captured mapping-key coercion and collisions as non-replayable, preserve nested tuples in tool results, and reject malformed stored outcomes without executing the live tool.

## 0.1.1

- History replay now distinguishes genuine misses from matched tool calls, replays completed native tool outcomes, and raises matched failures with their stored errors without executing the live tool.

## 0.1.0

- First stable release of the LangGraph recording and replay adapter.

## 0.1.0rc0

- Initial release candidate for the LangGraph recording and replay adapter.
