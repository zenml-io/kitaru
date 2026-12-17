---
description: Diagnose connection, worker, and replay problems.
icon: wrench
---

# Troubleshooting

Most problems are one of three things: the client can't reach the server, no worker is claiming the work, or the replayed subprocess is missing something from its environment. Work down the chain.

## Start with the diagnostics

```bash
kitaru status      # selected server, credential state, compatibility, and live workers
kitaru info        # local runtime details and resolved server info
kitaru doctor      # connection and environment checks
kitaru version
```

The CLI and SDK read `KITARU_API_URL` and `KITARU_API_KEY` from the environment; `kitaru login` stores credentials per server URL, and `kitaru status` and `kitaru info` show the active server and where it was resolved from (run `kitaru doctor` to check the local config and credential files). When a script fails with `KITARU_API_URL is not set`, it's the environment, not the server.

## Nothing is happening

A replay, import, or evaluation that sits in `pending` almost always means **no worker is claiming it**:

- Is a worker running? `kitaru worker list` shows workers and liveness.
- Can this worker claim this task? A bare `kitaru worker start` claims `evaluator`, `importer`, and `analyzer` tasks only (excluding `agent` tasks, and excluding any API import or analyzer that needs provider credentials from the worker's environment unless `--selector kitaru/requires-credentials=<provider>` is set). A worker started with `--claim` or `--selector` skips tasks outside its scope.
- Watch the job directly: `kitaru job watch <job-id>` shows tasks moving through `pending → claimed → running`.

For example, a default worker (or one started with `--claim importer --claim analyzer --claim evaluator`) cannot run a replay. Start a worker with `--claim agent=<AGENT_VERSION_ID>` in your agent's environment (or `--claim agent` in an isolated environment). Conversely, an agent-only worker cannot finish evaluations; those need a worker with an `evaluator` claim.

A worker marked `live` has a recent heartbeat; that does not guarantee it can claim your task. If its scope matches but the task stays pending, check the worker's logs for claim failures.

## A replay fails

`kitaru job get <job-id>` carries the failing task's error and a tail of the subprocess's stderr. The usual suspects:

- **The agent version has no run command:** register it with `--command`; that command is what the worker executes.
- **Missing dependencies or keys:** the subprocess runs in the worker's environment. Start the worker in the same virtualenv as your agent, with the provider keys exported.
- **Missing working directory or wrong teammate's worker (`No such file or directory`):** on a shared server, another live worker started with an unversioned `--claim agent` can claim your replay and try to run your local `working_dir` on the wrong machine. Check `kitaru worker list` for unversioned `agent` workers, and pin local replay workers with `--claim agent=<AGENT_VERSION_ID>`.
- **A tool call missed under `on_miss="fail"`:** the fork took a path the recording doesn't answer. See [Tool policies](../guides/tool-policies.md) for the options.

## The server

The server's health endpoint is `GET /health`; Docker Compose users can check `docker compose ps` and `docker compose logs server`. The interactive API reference lives at `/docs` on your server.

## Get help

Still stuck? All three of these reach a human:

- [Slack community](https://kitaru.ai/slack) for questions and quick pointers.
- [kitaru.ai/help](https://kitaru.ai/help) to report a bug; it goes straight to GitHub issues. Attach the session or job ID and the failing command's output, and it gets fixed fastest.
- [support@kitaru.ai](mailto:support@kitaru.ai) when email is easier.

To draft the bug report from your terminal, or let a coding agent draft it, run `kitaru feedback`:

```bash
kitaru feedback --title "session read hides a tool error" \
  --problem "kitaru session read <SESSION_ID> --full dropped an error node." \
  --proposed-fix "Keep error nodes in full mode."
```

It sends nothing. It masks recognizable credentials and prints a link to a new GitHub issue on `zenml-io/kitaru` (or `zenml-io/kitaru-skills` with `--target skills`) with the title and description filled in, ending with your Kitaru, Python, and OS versions. Open the link, remove anything you do not want to share, and submit it. When a command crashes or the server answers with HTTP 500, the error's hint suggests this command; mistakes such as a wrong flag or a missing record do not.
