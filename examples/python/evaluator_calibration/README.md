# Calibrate a bad evaluator

An evaluator that is wrong on purpose, with everything needed to calibrate it: 93 recorded sessions of a returns agent and 59 sessions with the right answers. `refund_review.py` judges by what pleases the customer. The labels follow the store's policy. Calibration finds the difference and helps you write a better version.

| File | What it holds |
| --- | --- |
| `sessions.jsonl` | 93 sessions of the returns agent, in Kitaru's JSONL format |
| `refund_review.py` | Version 1 of the evaluator, bad on purpose |
| `labels.jsonl` | The right results for 59 sessions, in the order they were labeled |
| `label.py` | Saves those labels on the evaluator |

## Before you start

You need a running Kitaru server and the [Claude Code](https://code.claude.com/docs) CLI, signed in, on the machine that runs the worker. The evaluator asks Claude Haiku through that CLI, once per labeled session. Importing the sessions and saving the labels call no model.

Run everything from this folder, with your server's address:

```bash
export KITARU_API_URL=http://localhost:8000
```

Start a worker in a second terminal, with the same variable set:

```bash
uv run kitaru worker start
```

## Set it up

```bash
uv run kitaru agent register returns-desk --description "Resolves customer returns."
uv run kitaru session import sessions.jsonl --importer kitaru/kitaru-jsonl@latest --agent returns-desk@latest --wait
uv run kitaru evaluator register refund-review --script refund_review.py --entrypoint evaluate --agent returns-desk
uv run python label.py
```

To try labeling as well, save only some of the labels with `uv run python label.py --sessions 20`. Run it again without the option to add the rest.

## Calibrate

1. Open `refund-review` in the UI and press **Continue calibration**. Version 1 runs on the 59 labeled sessions, which takes a few minutes.
2. On **Disagreements**, most labels disagree. Press **Write draft** and hand the prompt to your coding agent.
3. When the draft is ready, review it and run it.
4. On **Results**, compare both versions on Test, then press **Use** to keep the new one. Repeat from step 2 while drafts still have disagreements to learn from.

The sessions always land in the same sets: 8 in Train, 26 in Validation and 25 in Test. Scores vary a little between runs, because a model gives them.
