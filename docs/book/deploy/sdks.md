---
description: "One server, two SDKs: the typed async Python client and the framework-neutral TypeScript client, and how each connects and authenticates."
icon: code
---

# How to use the SDK

Kitaru has two SDKs, and both talk to the same server over the same REST API: the typed async **Python client** that ships in the `kitaru` package, and the framework-neutral **TypeScript client** `@zenml-io/kitaru`. Everything the CLI and the UI do is available from either. The `kitaru` command itself ships with the Python package; there is no separate TypeScript CLI.

## The Python SDK

The plain `kitaru` package is the SDK alone: the async client and the API models, which is all a production service needs to record sessions. The [CLI, worker, and server extras](../getting-started/installation.md) layer on top of it.

```python
from kitaru.client import KitaruAPIClient

async with KitaruAPIClient() as client:
    session = await client.sessions.get(session_id)
    print(session.status, session.cost)
```

`KitaruAPIClient()` resolves its connection on its own: the server URL from `KITARU_API_URL`, falling back to the URL stored by `kitaru login` (no URL anywhere is an error); the credential from the task token a worker injects (`KITARU_API_TOKEN`), then `KITARU_API_KEY`, then the stored `kitaru login` credential. [Configuration](configuration.md) covers the full resolution order, and [Authentication & API keys](authentication.md) covers how keys are issued.

The client reaches everything, including single-session replay creation and blob upload, which the MCP server deliberately leaves out. The concept pages show it in context: [replay a session](../concepts/replay.md), [build a cohort](../concepts/cohorts.md), [start an experiment run](../concepts/experiments.md).

### Resolve names and `@latest` references

Resource `get()` methods take exact UUIDs to mirror the REST API one to one. When you want to look up resources by name or version reference the same way the CLI does, use `resolve()` and `resolve_version()` on `KitaruAPIClient` resources (or `get_agent()`, `get_agent_version()`, `get_cohort()`, `get_cohort_version()`, and `get_experiment()` on `KitaruClient` / `KitaruSyncClient`):

```python
from kitaru.client import KitaruAPIClient, KitaruClient

async with KitaruAPIClient() as api:
    agent = await api.agents.resolve("support-agent")
    latest_agent = await api.agents.resolve_version("support-agent@latest")
    cohort_v1 = await api.cohorts.resolve_version("returns-smoke@1")
    experiment = await api.experiments.resolve("prompt-v2")

async with KitaruClient() as client:
    run = await client.run_experiment(
        "prompt-v2",
        cohort_version_id="returns-smoke@latest",
        agent_version_id="support-agent@latest",
    )
```

`resolve()` accepts a `UUID`, a canonical hyphenated UUID string, or an exact name; `resolve_version()` accepts a version UUID (for agent and cohort versions) or `PARENT@N` / `PARENT@latest`, where `PARENT` is a UUID or exact name. Canonical UUID strings take precedence over names, while non-canonical strings such as 32-character hashes are looked up by exact name. Unknown names or versions raise `ReferenceNotFoundError` (a `NotFoundError` subclass), duplicate exact names raise `AmbiguousReferenceError`, and blank or malformed references raise `InvalidReferenceError` (a `ValueError` subclass).

### Register an agent from Python

Use the higher-level `KitaruClient` when you want to create an agent and its initial version together:

```python
from kitaru.api_models.v1.agent_version import RunSpec, RuntimeCapabilities
from kitaru.client import AgentRegistrationError, KitaruClient

async with KitaruClient() as client:
    try:
        registration = await client.register_agent(
            "support-agent",
            RunSpec(
                command="python -m support_agent.replay",
                working_dir="/srv/support-agent",
                runtime_capabilities=RuntimeCapabilities(
                    overrides=False,
                    tool_policies=False,
                ),
            ),
        )
    except AgentRegistrationError as error:
        version = await client.api.agents.create_version(
            error.agent.id,
            error.version_request,
            idempotency_key=error.version_idempotency_key,
        )
        print(error.agent.id)
        print(version.id)
    else:
        print(registration.agent.id)
        print(registration.version.id)
```

The two `false` flags are deliberate: a generic replay command should not claim that it can apply replay overrides or non-passthrough tool policies unless its runtime implements those contracts. Kitaru stores the execution specification, not your source code, dependencies, or environment, so `/srv/support-agent`, the project files, and its dependencies must exist on the worker that claims the task.

Registration is not atomic. Kitaru creates the agent first and then sends the initial-version request; it does not roll back the agent or start a fresh version request with a different idempotency key. The transport may retry either POST with its existing key after a transient failure. If the second request raises an ordinary exception after those retries, the server may have committed the version. `AgentRegistrationError` therefore retains the created `agent`, the exact `version_request`, and the `version_idempotency_key`. Retry that identical request and key, as shown above, instead of creating a new request that could add another version.

Task cancellation still propagates as `asyncio.CancelledError`. If cancellation arrives after the agent is created, the exception includes a note with the agent id and version idempotency key so you can reconcile the version request without losing cancellation semantics. A process exit cannot preserve that note, so durable callers should supply and persist both idempotency keys before calling `register_agent`.

Idempotency keys are unique across an account, not scoped to one endpoint. If you supply both `agent_idempotency_key` and `version_idempotency_key`, they must be distinct. Stored idempotency responses expire after the server's configured retention period, which defaults to 15 minutes; a retry after expiry can create another version, so durable workflows should reconcile promptly and persist the returned resource IDs. See [Under the hood](../concepts/under-the-hood.md) for the full retry contract.

## The TypeScript SDK

`@zenml-io/kitaru` creates and inspects Kitaru resources, records sessions, submits evaluations and experiments, and waits for exact jobs. The [Mastra](../adapters/mastra.md) and [Vercel AI SDK](../adapters/vercel-ai.md) adapters build on it.

{% hint style="info" %}
The TypeScript packages require Node `>=22.22.0 <23 || >=26 <27` and are versioned and released together. Install with `pnpm add @zenml-io/kitaru`; see [Installation](../getting-started/installation.md).
{% endhint %}

### Reuse a developer login

First select a server with the CLI:

```bash
kitaru login https://kitaru.your-team.example
```

Then create a Node client without exporting its token:

```ts
import { createKitaruClient } from "@zenml-io/kitaru/node";

const client = await createKitaruClient();
const account = await client.accounts.getCurrent();
console.log(account.id);
```

The Node entry reads the Python CLI's selected server and stored credential. It binds the credential to that exact server, renews an expired renewable login in memory, and never rewrites the CLI store. Explicit `apiUrl`, `apiKey`, or `credentialProvider` options override stored selection. `KITARU_API_TOKEN` takes precedence over `KITARU_API_KEY` when no credential option is supplied.

The Node entry accepts HTTPS servers and cleartext HTTP only on loopback addresses, even if the Python CLI has stored another HTTP URL. If you run `kitaru login` again while a Node client is active, create a new client afterward. An existing client fails closed when the stored identity changes instead of silently adopting the replacement login.

Importing `@zenml-io/kitaru` or `@zenml-io/kitaru/client` never reads CLI files. Use those runtime-neutral entries in browsers, edge runtimes, and processes that receive credentials explicitly.

### Use explicit process credentials

CI, deployed applications, and long-running workers should use a dedicated API key or the task token injected by a Kitaru worker:

```ts
import { KitaruClient } from "@zenml-io/kitaru";

const client = new KitaruClient({
  apiUrl: process.env.KITARU_API_URL,
  apiKey: process.env.KITARU_API_TOKEN ?? process.env.KITARU_API_KEY,
});
```

Do not copy a developer's stored login into a container or CI secret. Create a separate process credential so it can be rotated and revoked independently.

### Resource namespaces

| Namespace | Operations |
| --- | --- |
| `accounts`, `info` | Read the current account and server information |
| `agents` | Create, read, list, update, and delete agents and agent versions |
| `sessions` | Create, read, list, update, and delete sessions; read full sessions and nodes |
| `sessionRuns` | Submit a registered agent version as a job |
| `blobs` | Upload, read, download, and delete evaluator or plugin source |
| `investigations`, `annotations` | Build and complete reviewed evidence |
| `evaluators`, `evaluations` | Register evaluator versions, submit evaluations, and inspect results |
| `cohorts`, `cohortVersions` | Define versioned session sets |
| `experiments`, `experimentRuns` | Create experiments, start runs, inspect child jobs, wait, cancel, and delete |
| `jobs` | List, inspect, wait for, cancel, and delete jobs; inspect their tasks |
| `tasks` | Inspect task status and execution specifications for recovery |
| `replays` | Create, inspect, list, wait for, and resolve recorded tool results |

List methods accept cursor pagination and JSON filters. Matching `iter()` methods, including specialized methods such as `iterVersions()` and `iterNodes()`, follow opaque cursors without mutating the caller's parameters.

### Wait and cancellation behavior

`jobs.wait(id)`, `experimentRuns.wait(id)`, and `replays.wait(id)` poll only the supplied ID. They return completed, failed, and canceled terminal responses instead of converting remote failure states into transport errors. A local timeout or `AbortSignal` stops polling only; the remote job continues.

Cancellation is a separate explicit call. `jobs.cancel(id)` and `experimentRuns.cancel(id)` send one request and do not blindly retry after response loss. A durable workflow should record the exact ID before cancellation, then read that ID to reconcile a timeout, conflict, or interrupted response. Replays have no cancel endpoint; cancel their `job_id` through `jobs`.

### Hand work to the existing CLI worker

Persist a submitted job ID before starting a worker, then scope the worker to that exact job (include `--claim agent` when the job runs an agent or replay, because default workers only claim `evaluator`, `importer`, and `analyzer` tasks):

```bash
kitaru worker start --claim agent --claim evaluator --job-id "$JOB_ID" --concurrency 1 --timeout 1800
```

An exact-job worker will not claim unrelated work. This is claim filtering, not a global reservation: default workers ignore `agent` tasks, but another already-running worker started with an unversioned `--claim agent` can still claim the job first. On a shared server, avoid unversioned `--claim agent` workers and pin local agent workers with `--claim agent=<AGENT_VERSION_ID>`.

The canonical TypeScript and Mastra examples keep a local manifest, commit remote IDs before handing them to a worker, and distinguish `awaiting_worker`, failed, and ambiguous recovery states. Those manifests are example workflow code, not automatic behavior in the client.

## Filtering lists

List endpoints in the CLI (`--filter`), Python SDK, TypeScript SDK, and REST API accept a JSON filter expression. Each expression is either a leaf condition or a boolean combinator:

- **Condition:** `{"field": "<name>", "op": "<operator>", "value": <json>}`. Field names must match `^[a-z][a-z0-9_]*$`. Omit `value` (or set it to `null`) when `op` is `is_null`.
- **Combinators:** `{"and": [<filter>, ...]}`, `{"or": [<filter>, ...]}`, and `{"not": <filter>}`. `and` and `or` require at least one operand. Expressions may nest up to 5 levels deep and hold at most 30 conditions, and `in` accepts 1 to 100 items.

Supported operators across filterable fields:

| Operator | Meaning |
| --- | --- |
| `eq`, `ne` | Equal / not equal |
| `lt`, `le`, `gt`, `ge` | Less than, less than or equal, greater than, greater than or equal (ordered fields) |
| `in` | Matches any value in a JSON array of 1–100 items |
| `is_null` | Field is null (takes no `value`; wrap in `{"not": ...}` for non-null) |
| `startswith`, `endswith`, `contains` | Substring matching on string fields |

```bash
kitaru session list --filter '{"and":[{"field":"status","op":"eq","value":"failed"},{"field":"cost","op":"ge","value":"0.05"}]}'
```

### Session filterable fields

| Field | Value type | Supported operators |
| --- | --- | --- |
| `id`, `agent_id` | UUID | `eq`, `ne`, `in` |
| `agent_version_id`, `task_id`, `import_id` | UUID | `eq`, `ne`, `in`, `is_null` |
| `origin` | `recorded`, `imported`, `replay` | `eq`, `ne`, `in` |
| `status` | `in_progress`, `completed`, `failed` | `eq`, `ne`, `in` |
| `imported_from`, `framework`, `external_id`, `name` | string | `eq`, `ne`, `in`, `startswith`, `endswith`, `contains`, `is_null` |
| `tag` | string | `eq`, `in` |
| `cohort_version_id`, `session_group_id`, `experiment_run_id` | UUID | `eq`, `in` |
| `has_evaluation` | boolean | `eq`, `ne` |
| `started_at`, `ended_at` | ISO 8601 timestamp with timezone | `eq`, `ne`, `in`, `lt`, `le`, `gt`, `ge`, `is_null` |
| `cost` | decimal | `eq`, `ne`, `in`, `lt`, `le`, `gt`, `ge`, `is_null` |
| `llm_call_count`, `tool_call_count` | integer | `eq`, `ne`, `in`, `lt`, `le`, `gt`, `ge` |
| `created` | ISO 8601 timestamp with timezone | `eq`, `ne`, `in`, `lt`, `le`, `gt`, `ge` |

## Paging through lists

Every list operation returns opaque cursor-based pages, and the cursor field lives in a different place in the CLI JSON envelope than in the raw REST response:

- **CLI JSON (`--output json`):** list responses wrap pagination metadata under `page`, so the next cursor is at `page.next_cursor` (alongside `page.limit` and `page.truncated`). Pass that value back with `--cursor` until `page.next_cursor` is `null`.
- **REST API:** list responses return `items` and `next_cursor` at the top level of the JSON object. Pass `next_cursor` as the `cursor` query parameter until it is `null`.
- **Python SDK (recommended for scripts):** prefer `async for item in client.<resource>.iter(params):` instead of managing cursors manually. `iter()` (plus `iter_versions()` and `iter_nodes()`) follows `next_cursor` automatically without mutating your parameter object.

```bash
# CLI JSON pagination: read page.next_cursor
cursor=$(kitaru session list --size 50 --output json | jq -r '.page.next_cursor // empty')
if [ -n "$cursor" ]; then
  kitaru session list --size 50 --cursor "$cursor" --output json
fi
```

```python
# Python SDK: prefer iter() over manual cursor loops
async for session in client.sessions.iter(SessionListParams(size=50)):
    print(session.id, session.status)
```
