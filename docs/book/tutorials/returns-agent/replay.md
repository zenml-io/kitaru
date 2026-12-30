---
description: Register one investigation-derived candidate and replay the frozen cohort safely.
icon: rotate-left
---

# 4. Replay one bounded change

Observe → Judge → Define → **Replay** → Compare

This is the first phase that runs the agent and can make paid model calls. You will make one change justified by the investigation, register its run specification, review tool safety, and replay the frozen cohort.

## Make one investigation-derived change

Change `returns_agent/agent.py` only after the review has identified one behavior worth changing. Keep the candidate narrow enough that you can explain how it is expected to affect the evaluator and counterexamples.

The example does not include a prewritten candidate or environment switch. That is intentional: the candidate should follow from the behavior you accepted, not from a hidden fixture answer key. If you want coding-agent help, ask it for the smallest code change that implements only that behavior, require it to explain the expected effect on every reviewed target and counterexample, and review the patch before registering it.

Record the source revision or working-tree state you intend the worker to execute. Then register version 2:

```bash
uv run kitaru agent version register \
  returns-resolver \
  --command "python -m returns_agent.agent" \
  --description "Test one investigation-derived behavior change." \
  --display-version candidate-v1 \
  --working-dir . \
  --timeout-seconds 180 \
  --tool lookup_order \
  --tool get_return_policy \
  --tool check_shipping \
  --tool issue_refund \
  --tool create_replacement \
  --tool escalate_to_human
```

Registration does not run the agent. It creates `returns-resolver@2`, an immutable run specification. The specification does not snapshot a mutable `--working-dir`, so reproducibility also requires the worker to use the intended checkout, commit, or container image.

Save the exact candidate reference and its version UUID:

```bash
CANDIDATE_AGENT="returns-resolver@2"
CANDIDATE_AGENT_VERSION_ID="$(
  uv run kitaru --output json agent version get "$CANDIDATE_AGENT" \
  | jq -r '.item.id'
)"
```

## Give the worker model credentials and an agent claim

The agent uses `openai:gpt-6-luna`. The checked-in baseline traces were recorded before OpenAI retired `gpt-5-nano`, so replay results reflect both the model change and your edits rather than isolating the code change alone. Each replay may make more than one paid OpenAI API request.

By default `kitaru worker start` only claims `evaluator`, `importer`, and `analyzer` tasks so idle local workers do not steal another machine's replays in a shared workspace. In Terminal 2, stop the existing worker with `Ctrl-C`, export the key in that same shell, and restart the worker pinned to `$CANDIDATE_AGENT_VERSION_ID` alongside `evaluator`:

```bash
printf 'OpenAI API key: '
IFS= read -r -s OPENAI_API_KEY
printf '\n'
export OPENAI_API_KEY
uv run kitaru worker start \
  --name returns-agent-worker \
  --claim "agent=$CANDIDATE_AGENT_VERSION_ID" \
  --claim evaluator
```

Restarting matters because the worker launches the registered agent as a subprocess. A running process cannot inherit environment variables added to another terminal later, and pinning `--claim agent=<AGENT_VERSION_ID>` keeps this worker scoped to the candidate version you just registered.

{% hint style="warning" %} The commands below create remote Kitaru resources and paid model calls. Confirm the candidate version, cohort membership, evaluator versions, and expected number of replays before starting the run. {% endhint %}

## Choose the replay tool policy

When agent code runs again, its tools need an explicit relationship to the outside world. The tool policy determines whether a call uses recorded history, a static result, or the live tool.

A `history` policy reuses recorded tool responses instead of calling the current tool implementation. Use it to test an agent decision against the recorded results. If the candidate changes a tool implementation, history would hide that change by returning the old response.

This synthetic example uses passthrough so each replay calls the current tools against its isolated in-memory commerce store:

```json
{"default":{"type":"passthrough"},"tools":{}}
```

Passthrough is safe here because every action tool writes only to a fresh in-memory store created for the replay. Do not copy this choice for tools that charge cards, send messages, change production data, or trigger other side effects. For those, prefer recorded history with `on_miss=fail` or a reviewed static result. See [Replay and overrides](../../guides/replay-and-overrides.md).

Replay safety comes from the configured policy and the actual tool implementations, not from the word "replay." Review both before starting the run.

## Create the experiment

An [**experiment**](../../concepts/experiments.md) fixes the replay configuration and evaluator versions for an agent. An **experiment run** supplies the exact candidate agent version and immutable cohort version.

Create an experiment with the accepted behavior evaluator and operational measurements:

```bash
uv run kitaru experiment create \
  returns-candidate \
  --agent returns-resolver \
  --description "Test one accepted behavior change against the reviewed cohort." \
  --tool-policy '{"default":{"type":"passthrough"},"tools":{}}' \
  --evaluator "$BEHAVIOR_EVALUATOR" \
  --evaluator kitaru/tool-health@latest \
  --evaluator kitaru/timing-profile@latest
```

The experiment fixes the agent parent, tool policy, and evaluator versions. Reusing it does not by itself preserve the candidate code or population; each run supplies those exact versions.

Resolve the cohort-version UUID:

```bash
COHORT_VERSION_ID="$(
  uv run kitaru --output json cohort version get "$COHORT_REFERENCE" \
  | jq -r '.item.id'
)"
```

Before continuing, inspect `$COHORT_REFERENCE` again and count its members. The run creates one replay per cohort session.

## Start the bounded run

```bash
uv run kitaru experiment run start \
  returns-candidate \
  --cohort-version "$COHORT_VERSION_ID" \
  --agent "$CANDIDATE_AGENT" \
  --baseline-evaluation-mode if_missing \
  --wait \
  --timeout 1800
```

Save the experiment-run UUID printed in the receipt:

```bash
RUN_ID="YOUR_EXPERIMENT_RUN_UUID"
```

The worker launches the candidate command once for each cohort session and stores every new run as a session with `origin: replay`. `--baseline-evaluation-mode if_missing` reuses the latest baseline evaluations with the same evaluator versions and parameters, or schedules any that are missing. Replays receive fresh evaluations with those same versions and parameters, giving you paired baseline and candidate measurements.

`--timeout-seconds 180` limits each agent subprocess. `--timeout 1800` limits how long the CLI waits for the complete experiment run. Reaching the CLI timeout stops polling; remote work continues until it finishes or you explicitly cancel it.

If a replay fails or times out, keep it in the denominator. A completed subset is not the complete experiment result.

## Checkpoint

You now have:

- `CANDIDATE_AGENT`, set to the registered candidate run specification;
- `returns-candidate`, the experiment definition;
- `RUN_ID`, identifying one experiment run over `$COHORT_REFERENCE`; and
- explicit terminal states for every attempted replay, with like-for-like evaluations for completed pairs and preserved failures for incomplete pairs.

The worker has made paid model requests. Continue to [5. Compare the paired evidence](compare.md).
