# Kitaru plugins

Each adapter, importer, analyzer, exporter, and separately packaged evaluator under `packages/` is an independently versioned Python distribution. The built-in evaluators share the `kitaru-evaluator` distribution and are released together.

Kitaru keeps the default catalog in `src/kitaru/server/api/bootstrap.py`. At startup, the server records each exact distribution requirement and `module:callable` entrypoint without installing or importing the plugin package.

## Packages

| Directory | Distribution | Contents |
|---|---|---|
| `atif-importer` | `kitaru-atif-importer` | ATIF v2.0/v1.x trajectories and Harbor rollout results (unpublished, non-default); see [package guide](packages/atif-importer/README.md) |
| `braintrust-importer` | `kitaru-braintrust-importer` | Braintrust importer and importer-backed adapter |
| `claude-agent-sdk` | `kitaru-claude-agent-sdk` | Claude Agent SDK recording and replay adapter |
| `elevenlabs-importer` | `kitaru-elevenlabs-importer` | ElevenLabs conversation importer (unpublished, non-default); see [package guide](packages/elevenlabs-importer/README.md) |
| `evaluator` | `kitaru-evaluator` | All built-in evaluators |
| `harbor-exporter` | `kitaru-harbor-exporter` | Harbor experiment exporter |
| `jsonl-importer` | `kitaru-jsonl-importer` | Kitaru JSONL importer |
| `langfuse-importer` | `kitaru-langfuse-importer` | Langfuse importer and importer-backed adapter |
| `langgraph` | `kitaru-langgraph` | LangGraph recording and replay adapter |
| `langsmith-importer` | `kitaru-langsmith-importer` | LangSmith importer and importer-backed adapter |
| `logfire-importer` | `kitaru-logfire-importer` | Logfire importer and importer-backed adapter |
| `mastra-importer` | `kitaru-mastra-importer` | Mastra trace importer (non-default) |
| `mlflow-importer` | `kitaru-mlflow-importer` | MLflow trace importer |
| `openai-agents` | `kitaru-openai-agents` | OpenAI Agents SDK recording adapter |
| `phoenix-importer` | `kitaru-phoenix-importer` | Arize Phoenix importer and importer-backed adapter |
| `post-import-insights` | `kitaru-post-import-insights` | Post-import profiling and insight generation |
| `pydantic-ai` | `kitaru-pydantic-ai` | PydanticAI recording and replay adapter |
| `typesafe-evaluator` | `kitaru-typesafe-evaluator` | TypeSafe evaluator (non-default) |
| `verifiers-exporter` | `kitaru-verifiers-exporter` | Verifiers experiment exporter |

## Development and releases

Read [DEVELOPMENT.md](DEVELOPMENT.md) before you change, test, or publish a plugin package. It contains the local artifact test, candidate-image Compose rehearsal, manual registration example, clean worker setup, version bump procedure, dry-run workflow, and PyPI publishing procedure.

Manual workflow dispatches build and test without publishing. A package tag publishes only when its commit is reachable from `develop` or the unit's matching maintenance branch.

`candidate.Dockerfile` and `docker-compose.candidate.yml` are tracked development infrastructure. Files generated under `candidate-wheels/` are local artifacts and must not be committed. Production release Dockerfiles install Kitaru from PyPI and do not install plugin distributions.

Run the main package gate from the repository root:

```bash
just plugin-artifact-smoke
```

`release/release-units.toml` marks distributions that belong to the default server catalog. Release validation derives their exact requirements from the package manifests and checks the runtime definitions in `src/kitaru/server/api/bootstrap.py`. Adapter distributions are installed directly by agent projects. Exporters are installed in the CLI or MCP environment that runs the export.
