---
description: The process that runs replays, imports, evaluators, and analyzers as subprocesses in your environment, so your code and data never leave your systems.
icon: gears
---

# Workers

Nothing in Kitaru executes on the server. Replays, imports, evaluations, and analyses are **tasks**; a **worker** is the process that claims tasks from the server and runs each one as a subprocess in _your_ environment, with _your_ virtualenv, credentials, and network. The server coordinates, your infrastructure executes, and session payloads are read from the server your team already hosts.

Start one to handle imports, evaluations, and analyses:

```bash
kitaru worker start --concurrency 4
```

The worker registers itself, polls for pending tasks, heartbeats while work is in flight, and reports results. Stop it with Ctrl-C: the first signal drains in-flight tasks, a second one exits immediately. By default it claims portable plugin tasks (`evaluator`, `importer`, and `analyzer`), not `agent` tasks; replays opt in with `--claim agent=<AGENT_VERSION_ID>` or `--claim agent`.

## What a worker executes

| Task kind | What the subprocess is |
| --- | --- |
| `agent` | Your agent, started from the [agent version's](agents-and-sessions.md) run spec command; this is how replays, experiment runs, and on-demand session runs re-execute your real code |
| `evaluator` | A registered [evaluator](evaluators.md) plugin, run against one session |
| `importer` | A registered importer parsing an uploaded trace payload or fetching traces from a provider API into sessions |
| `analyzer` | A registered [analyzer](analyzers.md) plugin, run across a set of sessions (such as an import) to produce insights |

Evaluator, importer, and analyzer plugins declare their own dependencies (PEP 723 inline metadata for script plugins, an exact pin for package plugins), and the worker builds each an isolated environment via `uv`. Agent tasks run your command as-is, in the working directory and environment the agent version declares, plus the [secrets](../deploy/secrets.md) it references.

The worker hands each subprocess its context through environment variables: `KITARU_API_URL` and a `KITARU_API_TOKEN`, a bearer token scoped to that one task and attempt, with your broader `KITARU_API_KEY` stripped from the child environment. It also provides `KITARU_TASK_ID` to link the recorded session to the task, and `KITARU_REPLAY_ID` when the run is a replay, which is how the adapter knows to apply overrides and answer tool calls from the recording. The worker itself authenticates once with your API key and holds a worker-scoped token it renews on its own; see [Authentication & API keys](../deploy/authentication.md).

## Scoping workers

By default a worker claims `evaluator`, `importer`, and `analyzer` tasks — portable plugin work that runs in isolated `uv` environments on any machine. It does **not** claim `agent` tasks unless you opt in, because `agent` tasks execute a version's shell command and local working directory.

```bash
# default: imports, evaluations, and analyses only (safe on shared workspaces)
kitaru worker start

# run replays for one specific agent version on this machine
kitaru worker start --claim agent=<AGENT_VERSION_ID>

# run replays and evaluations together for one agent version
kitaru worker start --claim agent=<AGENT_VERSION_ID> --claim evaluator

# drain one replay or agent job, then exit; useful in CI
kitaru worker start --claim agent --claim evaluator --job-id <job-id>
```

Explicit `--claim` options replace the default claims. An import can finish parsing and then queue analyzer tasks in the same job. If you narrow a worker with explicit `--claim` flags, keep `--claim analyzer` when you want it to run post-import analyses, or leave a default worker running alongside it. Replays need an `agent` claim (`agent=<AGENT_VERSION_ID>` or `agent`), and their evaluation tasks need an `evaluator` claim. Label selectors and provider credential requirements must also match.

## Shared workspaces and team workflows

When multiple teammates share one Kitaru server, each developer's local checkout, branch, virtualenv, and `working_dir` path exist only on their own machine. Keeping `agent` out of the default worker scope stops an idle teammate's general worker from claiming your replay and failing with a missing working directory (or running their local branch by mistake).

Use this split in any shared workspace:

- **General work (imports, evaluators, analyzers):** run bare `kitaru worker start` (or a shared utility pool). Any worker in the workspace can safely run these tasks.
- **Local replays and experiments:** always pin the worker to your candidate's exact version UUID with `kitaru worker start --claim agent=<AGENT_VERSION_ID>` (add `--claim evaluator` if no evaluator worker is running). Avoid unversioned `--claim agent` on a shared server, because an unversioned `agent` worker can claim replay tasks for *any* teammate's agent version.
- **Dedicated containers or CI runners:** use `--claim agent=<AGENT_VERSION_ID>` for long-lived version pools, or `--claim agent --claim evaluator --job-id <job-id>` when the runner owns that single job.

Every option is also an environment variable with the `KITARU_WORKER_` prefix (`KITARU_WORKER_CONCURRENCY`, `KITARU_WORKER_SCOPE__CLAIMS`, …), so a containerized worker can be configured without flags. Deployment patterns, including long-running workers on Kubernetes and one-shot workers in CI, are in [Workers in production](../deploy/workers.md).

Check what's alive:

```bash
kitaru worker list
kitaru worker get <worker-id>
```

`kitaru worker list` shows live workers, add `--include-stale` for the rest. Names are labels shared by any number of workers, so `kitaru worker get` takes an id from that listing. A worker record exposes `last_seen_at`, the time of its last observed heartbeat, and `live`, the server's current liveness calculation. These are observations, not assignment guarantees: a worker can become unavailable after its last heartbeat, and a live worker may not match a task's scope or win its claim. The native MCP server exposes the same list and exact-UUID get operations through the read-only `kitaru_registry_read` tool. It cannot register, update, delete, or control workers.

`kitaru status` summarizes pending tasks without a compatible live worker. `kitaru job get <job-id>` and `kitaru job watch <job-id>` explain missing claims, job or agent-version restrictions, and label or credential-selector mismatches. Watching refreshes this information as follow-up tasks appear, including analyzers added after import parsing. The MCP `kitaru_activity_read` tool includes the same warnings when reading a job or experiment run. These warnings describe current worker coverage; they do not fail the job or prove that a matching worker has free capacity or valid credentials.

A worker that stops heartbeating loses its tasks: the server requeues them for the next worker (or fails them at the retry cap), so a crashed pod never strands a replay.
