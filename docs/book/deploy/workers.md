---
description: Deploying workers as long-running pools, scoped fleets, and one-shot CI workers, all configured through environment variables.
icon: gears
---

# Workers in production

[Workers](../concepts/workers.md) are where everything executes. In production you run them as ordinary long-lived processes (a systemd unit, a container where the published `zenmldocker/kitaru-worker` image works out of the box, or a Kubernetes Deployment), one per environment your agents' code needs.

The rule of thumb: **a worker must be able to run what it claims.** An agent replay needs your agent's virtualenv and provider keys; an evaluator, importer, or analyzer brings its own dependencies and needs Python, `uv`, network access to the server, and any provider credentials its implementation uses. An API import or analyzer whose credentials come from the worker's environment rather than a [connection](../guides/provider-connections.md) is only claimed by a worker whose `kitaru/requires-credentials` selector names that provider.

## Configuration

Everything `kitaru worker start` takes as a flag is also an environment variable with the `KITARU_WORKER_` prefix, which is how containerized workers are configured:

```bash
export KITARU_API_URL="https://kitaru.internal.example.com"
export KITARU_API_KEY="KITKEY_..."          # a service API key

export KITARU_WORKER_CONCURRENCY=4
export KITARU_WORKER_SCOPE__CLAIMS='[{"kind":"evaluator"},{"kind":"importer"},{"kind":"analyzer"}]'   # JSON
kitaru worker start
```

| Variable | Default | Meaning |
| --- | --- | --- |
| `KITARU_WORKER_NAME` | hostname-pid | Label shown in worker listings. Every start registers a new worker, names need not be unique. |
| `KITARU_WORKER_CONCURRENCY` | 10 | Tasks run in parallel |
| `KITARU_WORKER_SCOPE__CLAIMS` | `evaluator`, `importer`, `analyzer` | JSON list of claims, such as `{"kind":"agent"}` or `{"kind":"agent","agent_version_id":"<UUID>"}`. `agent` tasks are opt-in by default. |
| `KITARU_WORKER_SCOPE__SELECTORS` | none | JSON label selectors (e.g. limit to one agent version's environment, or name the providers whose [credentials](../guides/provider-connections.md) the environment holds) |
| `KITARU_WORKER_SCOPE__JOB_ID` | none | Claim one job's tasks, drain, exit |
| `KITARU_WORKER_TIMEOUT` | none | Wall-clock lifetime; unset runs until stopped |
| `KITARU_WORKER_POLL_INTERVAL` | 2s | Sleep after an empty claim |
| `KITARU_WORKER_HEARTBEAT_INTERVAL` | 10s | Liveness reporting cadence |
| `KITARU_WORKER_BLOB_CACHE_ROOT` / `PAYLOAD_CACHE_ROOT` | `~/.cache/kitaru/...` | Plugin-code and payload caches, keyed by content hash |

The worker retains the API key for registration and worker-token renewal. Each task subprocess gets a narrower per-task token, with the API key stripped from its environment. Details in [Authentication & API keys](authentication.md).

## Fleet patterns

**Split agent execution from plugin execution (the default model).** Agent replays need your application environment; evaluations, imports, and analyses do not. Bare `kitaru worker start` runs plugin work out of the box, and agent environments opt in explicitly:

```bash
# anywhere cheap: claims evaluator, importer, and analyzer by default
kitaru worker start --concurrency 8

# in the agent's environment: claims only this version's replays
kitaru worker start --claim agent=<AGENT_VERSION_ID>
```

The versioned `agent` claim matches the agent version attached to each agent task, so a worker only claims replays its environment can actually run.

**Shared workspaces and team development.** Because `agent` is excluded from default claims, teammates running bare `kitaru worker start` for imports, insights, and evaluations will never claim each other's local replays. When running local replays against a shared server, pin the worker with `--claim agent=<AGENT_VERSION_ID>` (and avoid leaving an unversioned `--claim agent` worker running on a developer laptop).

**One general worker in an isolated agent environment.** In a single-agent container or dedicated sandbox where one worker should handle both replays and plugin tasks, opt into `agent` alongside the plugin kinds:

```bash
kitaru worker start --claim agent --claim evaluator --claim importer --claim analyzer
```

**One-shot workers in CI.** Pin a worker to the job you just created with the claims that job needs, and it drains the job (appended evaluator tasks included), then exits:

```bash
kitaru worker start --claim agent --claim evaluator --job-id "$JOB_ID" --timeout 1800
```

This is the pattern for [CI regression gates](../guides/regression-suite.md): the runner that starts the experiment also executes it, using the PR's own checkout as the agent environment.

## Operational behavior

- **Draining**: SIGINT/SIGTERM stops claiming and finishes in-flight tasks; a second signal exits immediately. Per-task timeouts (set server-side and on agent versions) bound the wait.
- **Crash safety**: a worker that dies stops heartbeating; the server requeues its tasks to the next worker (up to the retry limit). No replay is lost to a pod eviction.
- **Liveness**: `kitaru worker list` shows the live fleet and when each worker was last seen. Add `--include-stale` to see workers past the liveness window.
- **Subprocess environments**: evaluator, importer, and analyzer plugins run via `uv` in isolated per-plugin environments, cached by content hash; agent tasks run the agent version's command in the worker's own environment plus the version's [secrets](secrets.md). The default plugins (the built-in `kitaru/` importers, evaluators, and analyzers) run under the same isolation as plugins you write yourself.

## Workers without internet access

When a worker claims a package-backed evaluator, importer, or analyzer task, it launches the plugin with `uv run --no-project --python <worker-python> --prerelease=allow --with <requirement> python -m kitaru.task ...` (adding `[api]` for API imports and `--exclude-newer-package` overrides for pinned first-party packages when supported by `uv`). Script plugins with inline PEP 723 dependencies use the same `uv run --with` path; script plugins with no dependencies run directly with the worker's Python interpreter.

By default, `uv` resolves each pinned plugin and its transitive dependencies from PyPI on first run. If the worker container cannot reach PyPI, tasks fail during dependency resolution. Setting `UV_NO_INDEX=1` does not disable PyPI lookups because `uv` does not read a `UV_NO_INDEX` environment variable; instead, configure `no-index = true` and `find-links` in a `uv.toml` file.

To run `zenmldocker/kitaru-worker` without PyPI access, pre-download the pinned plugin wheels and their transitive dependencies at image build time and write a system-wide `/etc/uv/uv.toml`:

```dockerfile
FROM zenmldocker/kitaru-worker:0.27.7

USER root

# Pre-download the pinned plugin wheels and their transitive dependencies
# for the worker's Python interpreter during image build.
RUN mkdir -p /opt/kitaru-wheels /etc/uv && \
    uv run --no-project --python /app/.venv/bin/python --with pip \
      python -m pip download --only-binary=:all: -d /opt/kitaru-wheels \
      kitaru-evaluator==0.3.0 \
      kitaru-langfuse-importer==0.5.0 \
      kitaru-post-import-insights==0.4.0

# Point every uv invocation in the container at the local wheel directory.
RUN printf 'no-index = true\nfind-links = ["/opt/kitaru-wheels"]\n' > /etc/uv/uv.toml

USER kitaru
```

Include every plugin distribution (and any extras your tasks need, such as `kitaru-langfuse-importer[api]==0.5.0` or `kitaru-post-import-insights[openai]==0.4.0`) matching the pinned versions registered on your server. A system-wide `/etc/uv/uv.toml` applies to every `uv` process in the container regardless of inherited environment variables. On hosts where you cannot write `/etc/uv/uv.toml`, point `UV_CONFIG_FILE` at the same file (and optionally set `UV_OFFLINE=1` to disable all `uv` network access).
