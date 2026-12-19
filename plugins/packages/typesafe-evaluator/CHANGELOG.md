# Changelog

## Unreleased

- Add `require_evidence` JSON Pointer preconditions to `JudgeParams` so missing, empty, or redacted evidence produces a held (`passed=None`) result without calling TypeSafe.
- Add `when` deterministic preconditions to `JudgeParams` (`any_tool_called`, `pointer_exists`, `pointer_equals`) so sessions outside a rule's scope return `not_applicable` without calling TypeSafe.
- Add configurable `decisive_at` confidence thresholds on `ChoiceQuestion` (defaulting to `0.5` for backward compatibility) to enable three-zone pass/fail/held human-review routing.

## 0.2.0 - 2026-11-30

- Support TypeSafe SDK 0.7.6. A Box answer to a yes/no, choice, or score question is reported as a type mismatch.

## 0.1.1 - 2026-10-08

- Map `decline_request` to the `reject` action in the example `action_executed` question, so jev no longer fails sessions that correctly declined a request.

## 0.1.0 - 2026-09-21

- Add the `judge` evaluator: ask jev your own yes/no, choice, and score questions about a recorded session and store one evaluation result per question.
