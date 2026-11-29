# Table of contents

## Getting Started

- [Welcome to Kitaru](README.md)
- [Installation](getting-started/installation.md)
- [Deploy Kitaru](deploy/README.md)
  - [Docker](deploy/docker.md)
  - [Helm](deploy/helm.md)
- [Set up your coding agent](agent-native/setup.md)
- [Quickstart](getting-started/quickstart.md)

## Core Concepts

- [Overview](concepts/README.md)
- [Agents & Sessions](concepts/agents-and-sessions.md)
- [Analyzers & Insights](concepts/analyzers.md)
- [Investigations & Annotations](concepts/investigations.md)
- [Evaluators & Evaluations](concepts/evaluators.md)
- [Cohorts](concepts/cohorts.md)
- [Replay](concepts/replay.md)
- [Experiments](concepts/experiments.md)
- [Workers](concepts/workers.md)
- [Under the Hood](concepts/under-the-hood.md)

## Guides

- [Complete returns agent tutorial](tutorials/returns-agent/README.md)
  - [1. Observe the recorded behavior](tutorials/returns-agent/observe.md)
  - [2. Judge the selected behavior](tutorials/returns-agent/judge.md)
  - [3. Define one behavior to test](tutorials/returns-agent/define.md)
  - [4. Replay one bounded change](tutorials/returns-agent/replay.md)
  - [5. Compare the paired evidence](tutorials/returns-agent/compare.md)
- [Replay a failure and fork it](guides/replay-and-overrides.md)
- [Build a regression suite from production](guides/regression-suite.md)
- [Write an evaluator](guides/write-an-evaluator.md)
- [Export an experiment for Harbor or Verifiers](guides/exporting-experiments.md)
- [TypeScript and Mastra evaluators](guides/typescript-evaluators.md)
- [Write an analyzer](guides/write-an-analyzer.md)
- [Review sessions in a custom trace viewer](guides/custom-trace-viewers.md)
  - [Trace viewer reference](guides/trace-viewer-reference.md)
- [Deterministic evaluations](guides/deterministic-evaluations.md)
- [Judge evaluations](guides/judge-evaluations.md)
- [Tool policies](guides/tool-policies.md)
- [Track cost and model usage](guides/llm-calls.md)

## Import your traces

- [Overview](getting-started/import-your-traces.md)
- [Post-import insights](guides/post-import-insights.md)
- [Langfuse](guides/import-langfuse-traces.md)
- [LangSmith](guides/import-langsmith-traces.md)
- [Braintrust](guides/import-braintrust-traces.md)
- [Logfire](guides/import-logfire-traces.md)
- [Arize Phoenix](guides/import-phoenix-traces.md)
- [MLflow](guides/import-mlflow-traces.md)
- [Kitaru JSONL](guides/importing-sessions.md)
- [No importer for your format](guides/custom-importer.md)
- [Provider connections](guides/provider-connections.md)

## Adapters

- [Overview](adapters/README.md)
- [Record in production](adapters/record-in-production.md)
- [Pydantic AI](adapters/pydantic-ai.md)
- [LangGraph](adapters/langgraph.md)
- [OpenAI Agents SDK](adapters/openai-agents.md)
- [Claude Agent SDK](adapters/claude-agent-sdk.md)
- [Mastra](adapters/mastra.md)
- [Vercel AI SDK](adapters/vercel-ai.md)
- [Importer-backed adapters](adapters/importer-backed.md)
- [No adapter for your framework](adapters/custom.md)

## Running in production

- [Workers in production](deploy/workers.md)
- [Authentication & API keys](deploy/authentication.md)
- [Secrets](deploy/secrets.md)
- [Move a workspace to another server](guides/push-workspace.md)

## Get Help

- [Troubleshooting](getting-started/troubleshooting.md)
- [Configuration](deploy/configuration.md)
- [How to use the SDK](deploy/sdks.md)
- [Contributing](contributing.md)
