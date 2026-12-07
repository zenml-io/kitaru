# Changelog

## Unreleased

- Ship `spec.json`, the evaluator spec to pass with `--spec` when registering the judge. It declares one model-computed result per question under the name pattern `{question}`.

## 0.2.0 - 2026-11-30

- Support TypeSafe SDK 0.7.6. A Box answer to a yes/no, choice, or score question is reported as a type mismatch.

## 0.1.1 - 2026-10-08

- Map `decline_request` to the `reject` action in the example `action_executed` question, so jev no longer fails sessions that correctly declined a request.

## 0.1.0 - 2026-09-21

- Add the `judge` evaluator: ask jev your own yes/no, choice, and score questions about a recorded session and store one evaluation result per question.
