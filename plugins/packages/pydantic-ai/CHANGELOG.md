# Changelog

## Unreleased

- Support PydanticAI 2.67 through 2.84 in addition to the existing 2.14 through 2.66 minor lines, and allow genai-prices 0.2 through 0.4; PydanticAI 2.68 and later require at least genai-prices 0.2.3, rising to 0.4.0 for PydanticAI 2.83 and later. Newer genai-prices releases carry updated model prices, so the same call can record a different cost after upgrading; compare costs only between sessions recorded with the same genai-prices version.

## 0.6.0 - 2026-12-10

- Support `ignore_args` on `baseline`-scoped `history` tool policies so replay matches recorded calls without the listed top-level arguments, and include a redacted argument preview in failing `history` miss messages.
- Require Kitaru 0.30.0 or later for `HistoryConfig.ignore_args`, `ToolLookupRequest.ignored_args`, and `format_tool_policy_miss_message`.

## 0.5.0 - 2026-11-25

- Raise a clear `ValueError` before calling the server when `KitaruAgent` runs outside a Kitaru worker task without `agent_id` or `agent_version_id`.
- Record PydanticAI's `cache_write_tokens` as `cache_write_input_tokens`, include cache writes in genai-prices cost estimates, and pass them to custom cost calculators as `PydanticAIUsageSummary.cache_write_input_tokens`.
- Support PydanticAI 2.62 through 2.66 in addition to the existing 2.14 through 2.61 minor lines.
- Require Kitaru 0.27.7 or later for `TokenUsage.cache_write_input_tokens`.

## 0.4.0 - 2026-10-30

- Add `use_task_inputs_as_prompt=False` to preserve caller prompts and message history while recording task inputs. Explicit replay prompt overrides still apply.
- Document manual benchmark grades after session completion and registered evaluator metrics for experiments.
- Support PydanticAI 2.52 through 2.61 in addition to the existing 2.14 through 2.51 minor lines.

## 0.3.1 - 2026-10-08

- Serialize baseline history lookups per cache key so identical tool calls dispatched in parallel replay successive recorded occurrences instead of all replaying the first one.
- Support PydanticAI 2.47 through 2.51 in addition to the existing 2.14 through 2.46 minor lines.

## 0.3.0 - 2026-09-21

- Support PydanticAI 2.41 through 2.46 in addition to the existing 2.14 through 2.40 minor lines.
- Emit `reasoning_selectors` pointing at every `ThinkingPart` in node outputs instead of extracted `reasoning` text.
- Record nodes and parent relationships with external IDs instead of positional indexes. Require Kitaru 0.27.0 or later for the new node contract.

## 0.2.1 - 2026-09-10

- Support PydanticAI 2.37 through 2.40 in addition to the existing 2.14 through 2.36 minor lines.

## 0.2.0

- Support PydanticAI 2.23 through 2.36 in addition to the existing 2.14 through 2.22 minor lines.

## 0.1.1

- History replay now distinguishes a genuine miss from a matched tool call, replays completed results including `None`, and raises a matched failure with its stored error without executing the live tool.

## 0.1.0

- First stable release of the Pydantic AI recording and replay adapter.

## 0.1.0rc0

- Initial release candidate for the Pydantic AI recording and replay adapter.
