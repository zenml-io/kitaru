---
description: "Evaluators turn sessions into evaluations: the rows they write. Numbers average, words count, free text gets read."
icon: chart-line
---

# Evaluators & Evaluations

Replay tells you what a change _did_; evaluators tell you whether it _helped_. An **evaluator** is a small piece of your code that reads one [session](agents-and-sessions.md), node by node, and writes one or more **evaluations**: named, typed verdicts that Kitaru stores against the session.

Because evaluators run against recorded sessions, they evaluate baselines, replays, and imported traces identically. The same evaluator you run over today's production traffic runs over the fork you're thinking about shipping.

An evaluator that calls a model or another external service can declare its provider and a connection schema, the environment variables its SDK reads, so a [connection](../guides/provider-connections.md) supplies the credentials at run time.

## The evaluator contract

An evaluator is a callable (a single Python file or an installable package) that receives the full session and returns results:

```python
"""refund_check.py: did the agent issue the refund?"""

from kitaru.task.evaluator import EvaluationResult, SessionView


def evaluate(session: SessionView, **params) -> EvaluationResult:
    refund_calls = [
        node
        for node in session.nodes
        if node.node_type == "tool_call" and node.tool_name == "refund_payment"
    ]
    return EvaluationResult(
        name="refund_issued",
        score=bool(refund_calls),
        passed=bool(refund_calls),
        explanation=f"{len(refund_calls)} refund tool call(s) in the session",
    )
```

Each evaluator version also declares its results in a spec: their names, types, labels, score ranges, whether they set a verdict, and whether code or a model computes them. A script declares it as a top-level `SPEC` literal, or you pass `--spec FILE` on register. The server rejects runs whose results do not fit the spec, and the spec lets anyone read what an evaluator measures before it has run. [Write an evaluator](../guides/write-an-evaluator.md) lists the fields.

`SessionView` gives you the session and all its nodes with payloads. Return one `EvaluationResult` or a list; each becomes one stored evaluation row. `params` are per-run knobs you pass when you attach the evaluator to a replay or experiment.

Scaffold, check that it loads, and register it with the CLI:

```bash
kitaru evaluator scaffold refund-check          # writes refund_check_evaluator.py
kitaru evaluator test refund_check_evaluator.py --entrypoint evaluate
kitaru evaluator register refund-check \
  --script refund_check_evaluator.py --entrypoint evaluate
```

`kitaru evaluator test` only verifies that the script imports cleanly and matches the callable signature (`invoked: false`); it does not call `evaluate`. After registering, run `kitaru session evaluate <session-id> --evaluator refund-check@1 --wait` on a real session to test your evaluation logic end to end.

Evaluators are versioned like agents: registering again with `kitaru evaluator version register` creates version 2, and every stored evaluation remembers exactly which evaluator version wrote it. A version made by calibrating an earlier one against human verdicts can say so: `--calibrated-from 2` on `version register` records that the new version came from version 2. Calibration can also go through a draft: `kitaru evaluator version draft refund-check@2` starts version 3 from version 2 without making it current, your coding agent edits it in place (`version edit`, or the `kitaru_evaluators_manage` MCP tool), and `version ready` marks it ready to run. Asking for changes on a draft (`POST /api/v1/evaluators/{evaluator_id}/versions/{version}/request-changes`, or Request changes in the UI) sends it back to writing with your request as `change_request`, so it cannot be calibrated until the agent marks it ready again. Calibrating the draft locks its code, then `version accept` makes it the evaluator's current version or `version reject` keeps the current one. A draft you give up on before it ever runs is thrown away with `version discard` instead: a discarded version never runs and can never be accepted. Rejected and discarded versions keep their number in the history. Accepting a version that was not drafted from the current one, such as an older accepted version or a draft whose base was replaced by a newer registration, needs `--rollback`, so a newer version is never replaced by accident. Each calibration is recorded as a run that copies the labels it scored, so `kitaru evaluator calibration runs get` shows a run's numbers against those labels even after someone edits a label, and `runs changes` lists which labels changed since the run before. Once all of a run's jobs end, the run keeps its status and numbers even when the version scores the set again or its jobs are deleted. Deleting a session removes that session from every earlier run. Runs that name no version, and `refund-check@latest`, use the current version, which is the newest registered one unless a decision moved it. An LLM judge follows the same contract by calling a model inside `evaluate`. The walkthrough is in [Write an evaluator](../guides/write-an-evaluator.md).

Labeled sessions are divided over three sets, and each has one job. An agent improves the evaluator from its **train** disagreements, versions are compared on **validation** as many times as you like, and **test** is opened only when you decide whether to use the new version. The Kitaru UI asks for up to 100 sessions the first time: 60 train, 30 validation, and 10 test. With fewer sessions, 10 still go to test and the rest are divided two to one. The agent proposes labels for all of them; you can accept the train and validation ones together, and you label the test ones yourself. A new session gets a set the same way when `--split` is left out of `kitaru evaluator expectation create`: test first, until it has 10 sessions or enough of that answer, then train and validation two to one.

While a draft is being written, its disagreements can be grouped by root cause, a short reason such as "Accepts any policy lookup, not the one for the order". Your coding agent assigns a run's train or validation disagreements to root causes with `kitaru evaluator root-cause assign` or the `kitaru_evaluators_manage` MCP tool, and records the one-line change the draft makes for each with `root-cause set-change`. Those change lines lock when the draft runs. Root causes belong to the evaluator, so after the draft runs its calibration shows each root cause's disagreements next to the count in the version it came from, with how many were fixed and how many regressed. Test set disagreements never get root causes, so the held-out labels stay out of the agent's view.

Auto-calibrate repeats that loop without you: `kitaru evaluator auto-calibrate start refund-check` (after `preflight` reports that every start check passes) lets your coding agent, or the hosted agent in ZenML Pro, write a draft from the best version so far, calibrate it on the train and validation sets, and ask the server whether to continue. The agent learns from train disagreements, while the server judges each version on validation and stops after two rounds without a better validation agreement (judged by the low end of its 95% range, so a version scored on a few labels cannot win by luck), when no train disagreements are left, when the round budget runs out, or when an optional target agreement is reached. It then scores only the best version on the test set, so the agent never sees the held-out labels. In the Kitaru UI, the run's `generalizes` flag reports whether that version holds up on test: for a run that stopped on its target, whether test also reaches the target, and otherwise `false` only when test agreement is clearly lower than validation agreement, meaning their 95% ranges do not overlap. You can pause and resume at any time, or end the run early with `kitaru evaluator auto-calibrate finish`, which stops it with the best version so far and scores that version on test the same way. Auto-calibrate never accepts a version on its own: when the run ends, accepting the best version or keeping the current one is your decision, which an agent carries out only when you ask it to. The other versions the run tested are rejected when it stops, so they do not wait for a decision; a rejected version can still be accepted later. If the test scoring cannot start, for example because a test session can no longer be scored, the run still stops and is marked failed with the reason, so you can start a new one.

Agents never score the test set themselves. The `kitaru_workflow_start` MCP tool refuses a calibration with `split: "test"`, so a coding agent can only calibrate on train and validation; you score a version on test from the Kitaru UI, the CLI, or the REST API, and auto-calibrate does it on the server once a run ends. The MCP tools never return test results either: calibration reads leave out the test set's summaries, and a test set calibration run cannot be read. The CLI does not show them either: `kitaru evaluator calibration get`, `calibration local`, `expectation list`, and `calibration runs list` refuse `--split test`, `calibration runs get` and `runs changes` refuse a test run, `runs list` shows test runs without their label changes, and `auto-calibrate` output leaves out the test agreement and `generalizes`. `kitaru evaluator calibration run --split test` still scores the test set, but prints no results. Test results are only shown in the Kitaru UI, so they stay a fair final check.

When your coding agent proposes expected results for an evaluator's sessions, it records the work as a labeling round, so the Kitaru UI can show progress and a Stop button. The agent starts a round with the number of sessions it plans to label (`kitaru evaluator labeling-round start refund-check --target 20`, `start_labeling_round` in the `kitaru_evaluators_manage` MCP tool, or `POST /api/v1/evaluators/{evaluator_id}/labeling-rounds`), reads the round between proposals, and marks it `done` when it has proposed everything it planned. An evaluator has at most one running round; starting another returns 409. Progress is counted, not reported: `proposed` is the number of the evaluator's expectations created while the round runs, proposed or confirmed, in any set, and `confirmed` is how many of those are confirmed. Hidden test proposals count toward both numbers, but a round never shows their values. Stopping a round (`kitaru evaluator labeling-round stop`, or `POST .../labeling-rounds/{round_id}/stop`) ends it with `stopped_by_user`, and the next read the agent makes returns `should_stop: true`, which tells it to stop proposing. Kitaru does not block new proposals after a stop; the agent stops itself. Stopping or finishing a round that already ended returns it unchanged, so a stop and a `done` arriving together keep whichever came first. To find the active round, list the rounds newest first with a page size of 1 (`kitaru evaluator labeling-round list refund-check --size 1`): the first round is active while its status is `running`.

A suite of evaluators comes **built in**, registered at server startup under the `kitaru/` namespace: three cheap signals (`kitaru/cost`, `kitaru/latency`, `kitaru/tool-call-patterns`) plus ten deterministic checks over the recording itself, from `kitaru/output-contract` and `kitaru/tool-health` to `kitaru/timing-profile` and `kitaru/workflow-conformance`. None of them make model calls, and their specs declare every result as computed by code; they are the triage layer, available as `kitaru/cost@latest` before you have written anything.

## The evaluation row

One evaluation is one named result for one session. The data type is derived from what you set, never declared:

| You set                     | Stored type   | How to read a batch of them                      |
| --------------------------- | ------------- | ------------------------------------------------ |
| `score=0.87`                | `float`       | numbers average                                  |
| `score=True`                | `bool`        | pass rates count                                 |
| `value="escalated"`         | `str`         | short discrete labels count; free text gets read |
| `score=0.9, value="polite"` | `categorical` | labels count, transitions diff                   |

`passed` is an independent optional verdict, based on a threshold you decided in the evaluator rather than something derived from `score`. `explanation` says why, which is the part you read when a regression gate goes red.

## Human labels are evaluations too

There is no separate labeling system. A human verdict is an evaluation written directly onto the session:

```python
from kitaru.api_models.v1.evaluation import EvaluationResult
from kitaru.api_models.v1.session import SessionEvaluationsRequest

await client.sessions.create_evaluations(
    session_id,
    SessionEvaluationsRequest(
        evaluations=[
            EvaluationResult(
                name="human_quality",
                score=True,
                explanation="Correct refund, good tone",
            ),
        ]
    ),
)
```

Manual evaluation names are unique per session: sending `human_quality` again fails rather than overwriting the earlier verdict. Rows written by evaluator runs carry the evaluator version that produced them, forever, even after that evaluator is deleted; manual rows carry none, which is how you tell them apart. Comparing your evaluator's column against the human column on the same sessions is how you calibrate the evaluator before you let it gate anything. The human column usually comes out of [the interview](investigations.md): your coding assistant authors the investigation, and your answers land as annotations to calibrate against.

## Running evaluators in batch

Evaluate existing sessions without replaying anything. From the CLI, select by IDs, by tag, by agent, by cohort version, by filter, or everything:

```bash
kitaru session evaluate --tag imported-baseline \
  --evaluator refund-check@latest --evaluator kitaru/cost@latest \
  --wait
```

Exactly one selection is required: explicit session IDs (arguments or `--sessions-file`), `--tag`, `--agent`, `--cohort`, `--filter`, or `--all`. An empty match is an error, not a silent no-op. The client form:

```python
from kitaru.api_models.v1.evaluation import EvaluationBatchCreateRequest
from kitaru.api_models.v1.plugin import EvaluatorConfig

job = await client.evaluations.create(
    EvaluationBatchCreateRequest(
        input_session_ids=session_ids,
        evaluators=[EvaluatorConfig(evaluator="refund-check")],
    )
)
```

Each (session, evaluator) pair runs as its own task on a [worker](workers.md) (in your environment, next to your credentials), and one failed pair never cancels the rest. Read results back with `client.evaluations.list(...)`, filtered by session.

Evaluators are also how [replays](replay.md) and [experiments](experiments.md) get their numbers: both require at least one evaluator, so a re-run is evaluated the moment it lands.
