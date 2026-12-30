# Changelog

## Unreleased

- Preserve earlier unfinished-node batch persistence errors when root-span persistence also fails during `InvocationRecorder.finalize()`.
- Guard `_pop_tool_policy_event()` against stealing queued replay metadata for nodes that already carry a `replay` attribute.

## 0.3.0 - 2026-12-10

- Support `ignore_args` on `baseline`-scoped `history` tool policies so replay matches recorded calls without the listed top-level arguments, and include a redacted argument preview in failing `history` miss messages.
- Require Kitaru 0.30.0 or later for `HistoryConfig.ignore_args`, `ToolLookupRequest.ignored_args`, and `format_tool_policy_miss_message`.

## 0.2.0 - 2026-11-25

- Record Claude's `cache_creation_input_tokens` as `cache_write_input_tokens` on model nodes and on the terminal remainder. `input_tokens` still counts cache writes, as before.
- Require Kitaru 0.27.7 or later for `TokenUsage.cache_write_input_tokens`.

## 0.1.2 - 2026-11-02

- Set `output_text_selector` on model-call nodes to the turn's text block when the turn has exactly one, so the dashboard shows Claude's reply instead of the raw output JSON.

## 0.1.1 - 2026-10-08

- Simplify internal return syntax without changing recording behavior.

## 0.1.0 - 2026-09-21

- Emit `reasoning_selectors` pointing at Claude's thinking blocks in node outputs instead of extracted `reasoning` text.
- Identify recorded nodes and their parents by external ID. Require Kitaru 0.27.0 or later for the new node contract.

## 0.1.0rc0 - 2026-09-10

- Add one-shot string query recording through the public Claude Agent SDK message stream.
- Add fresh root-input replay with prompt, system-prompt, and model overrides.
- Add bounded static, history, and passthrough tool policies for adapter-wrapped in-process SDK MCP tools, with fail, error-result, or passthrough behavior on a miss.
- Preserve native Claude messages while rejecting replay configurations that the public adapter boundary cannot enforce safely.
- Record one assistant turn as one model node even when the Claude CLI splits that turn across several messages, so a tool call lands under the model call that requested it and the run is no longer ended by a recording error after Claude has already run.
- Keep everything a split turn produced: reasoning text and answer text recorded from an earlier part of the turn are no longer erased when the next part arrives.
- Record the most readable failure cause the terminal message carries rather than the word `success`, and keep the HTTP status of a failing provider call in the session's terminal metadata as `api_error_status`.
- Add the difference between Claude's terminal token totals and the partial per-call counts to the root node, the way the run's total cost is already recorded there, and record Claude's thinking tokens in Kitaru's reasoning-token field.
- Record `effective_prompt` on the session's root node, the prompt text actually sent to Claude, so a replay that overrides the prompt keeps the overridden question next to the answer it produced.
- Log a warning on the `kitaru_claude_agent_sdk.runner` logger when a consumer stops the stream early and Kitaru cannot finalize the session or close the Claude iterator, because closing the generator discards notes attached to the exception.
