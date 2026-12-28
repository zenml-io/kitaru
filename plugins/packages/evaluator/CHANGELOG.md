# Changelog

## Unreleased

- Report a numeric `0.0` score from `kitaru/cost` when a completed session has recorded nodes and no LLM calls, subagent calls, model metadata, billable costs, or non-zero token usage, even when `session.cost` is `None`.
- Add `kitaru_evaluator.policy_rules:policy_rules` for declarative stateful, entity-owner, cross-tool threshold, conditional prohibition, text-leak, and safe verdict-combining rules with 4-state (`pass`/`fail`/`held`/`not_applicable`) results and missing-pointer reporting.
- Add `kitaru_evaluator.spec_verify:verify_policy_spec` for static consistency checks and optional authoring-time TLA+ model checking via `everystate` over both tool protocols and hard+subjective verdict combiners.
- Add `kitaru_evaluator.self_audit:audit_policy_spec` for vacuity, stripped-telemetry diagnosability, and verified mutation blind-spot auditing.

## 0.3.1 - 2026-11-30

- Fix edge cases in `timing_profile`, `workflow_conformance`, `trajectory_signals`, and `basic.cost`: make zero-length interval overlap order-independent, keep decisive `workflow_conformance` failures when tool names are missing (including impossible call counts on terminal sessions), exclude single-tool repetitions from `short_cycles`, reject negative or non-finite node costs in `cost`, and report zero cost totals for sessions without unpriced LLM calls.

## 0.3.0 - 2026-11-02

- Recognize the Google `gemini-3-flash-preview` / `models/gemini-3-flash-preview` identifier pair in LLM signals and requested-model policies. Preserve unresolved name differences as numeric findings with bounded evidence and an inconclusive policy verdict; exact model and provider allowlists remain unchanged.
- Include bounded node-specific evidence in diagnostic finding explanations while preserving numeric scores and scales.
- Add configured numeric rules to `tool-policy` for recorded tool inputs and outputs, with decimal comparisons, optional conditions on the same call, and inconclusive results when required evidence is unavailable.

## 0.2.1 - 2026-10-08

- Report priced call costs when ordinary tool calls have no cost metadata, while retaining aggregate fallback behavior.

## 0.2.0 - 2026-09-21

- Deterministic evaluators now sum finite decimal values exactly across wide exponent ranges.
- Analyze nodes in materialized session order and report missing or nonpreceding external-ID relationships. Require Kitaru 0.27.0 or later for the new node contract.

## 0.1.3

- Emit numeric score scales from built-in evaluators and remove retry hash results.

## 0.1.2

- Include directly priced non-root spans and fall back to aggregate costs when direct coverage is incomplete.

## 0.1.1

- Distinguish repeated tool-call cycles by canonical call identity.

## 0.1.0

- First stable release of the built-in evaluator package.

## 0.1.0rc0

- Initial release candidate for the built-in evaluator package.
