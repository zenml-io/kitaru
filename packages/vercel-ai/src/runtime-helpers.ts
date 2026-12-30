import { createRequire } from "node:module";
import {
  type JsonValue,
  KitaruClient,
  type KitaruEnvironmentVariables,
} from "@zenml-io/kitaru";
import {
  type AdapterClient,
  type RunRecorder,
  recordedPayloadJson,
  runResultSummary,
  stripSystemMessages,
} from "@zenml-io/kitaru/adapter";
import type { LanguageModel, LanguageModelCallStartEvent } from "ai";

import type { SafeReplayOverride } from "./options.js";
import { recordFailedVercelModelCall } from "./step-recorder.js";
import type { KitaruVercelAIOptions } from "./types.js";

const packageMetadata: unknown = createRequire(import.meta.url)(
  "../package.json",
);
if (
  typeof packageMetadata !== "object" ||
  packageMetadata === null ||
  !("version" in packageMetadata) ||
  typeof packageMetadata.version !== "string"
) {
  throw new TypeError("The package manifest must contain a string version");
}
export const ADAPTER_VERSION = packageMetadata.version;

export type PendingModelCall = Pick<
  LanguageModelCallStartEvent,
  "callId" | "modelId" | "provider"
> & {
  modelSettings?: Record<string, JsonValue>;
  startedAt: string;
};

export function readableModelId(model: unknown): string | undefined {
  if (typeof model === "string") {
    return model;
  }
  if (typeof model !== "object" || model === null) {
    return undefined;
  }
  const candidate = model as Record<string, unknown>;
  return typeof candidate.modelId === "string" ? candidate.modelId : undefined;
}

export function effectiveInput(options: {
  messages?: unknown;
  prompt?: unknown;
}): unknown {
  return options.prompt !== undefined ? options.prompt : options.messages;
}

export function applyOverride(
  options: Record<string, unknown> & {
    messages?: unknown;
    prompt?: unknown;
  },
  override: SafeReplayOverride | undefined,
  taskInput: string | JsonValue[] | undefined,
): void {
  const effectivePrompt =
    override?.prompt ?? (typeof taskInput === "string" ? taskInput : undefined);
  if (effectivePrompt !== undefined) {
    options.prompt = effectivePrompt;
    delete options.messages;
  } else if (taskInput !== undefined) {
    options.messages = taskInput;
    delete options.prompt;
  }
  if (override?.systemPrompt !== undefined) {
    options.instructions = override.systemPrompt;
    delete options.system;
    // A message array can carry its own system message, which would otherwise
    // survive alongside the replacement instructions and hide the override.
    if (options.messages !== undefined) {
      options.messages = stripSystemMessages(options.messages);
    }
    if (Array.isArray(options.prompt)) {
      options.prompt = stripSystemMessages(options.prompt);
    }
  }
  if (override?.modelSettings) {
    Object.assign(options, override.modelSettings);
  }
}

export function resultSummary(
  result: unknown,
  includeOutput: boolean,
): JsonValue {
  return recordedPayloadJson(
    runResultSummary(result, {
      structuredOutputField: includeOutput ? "output" : undefined,
    }),
    "generation result",
  );
}

export function resolveEnvironmentAndClient(
  adapterOptions: KitaruVercelAIOptions,
): {
  client: AdapterClient;
  environment: KitaruEnvironmentVariables;
} {
  const environment = adapterOptions.environment ?? process.env;
  const client =
    adapterOptions.client ??
    new KitaruClient({
      apiKey:
        adapterOptions.apiKey ??
        environment.KITARU_API_TOKEN ??
        environment.KITARU_API_KEY,
      apiUrl: adapterOptions.apiUrl ?? environment.KITARU_API_URL,
      fetch: adapterOptions.fetch,
      timeoutMs: adapterOptions.timeoutMs,
    });
  return { client, environment };
}

export async function resolveReplacementModel(options: {
  adapter: KitaruVercelAIOptions;
  modelId: string | undefined;
}): Promise<LanguageModel | undefined> {
  if (options.modelId === undefined) {
    return undefined;
  }
  if (!options.adapter.resolveModel) {
    throw new TypeError(
      `Cannot resolve replacement model '${options.modelId}' without resolveModel`,
    );
  }
  const model = await options.adapter.resolveModel(options.modelId);
  if (model === undefined || model === null) {
    throw new TypeError(
      `Replacement model '${options.modelId}' did not resolve`,
    );
  }
  return model;
}

export async function handleFailedModelRun(options: {
  error: unknown;
  pendingModelCall?: PendingModelCall;
  recorder?: Awaited<ReturnType<typeof RunRecorder.create>>;
}): Promise<never> {
  const primary = options.recorder?.state.failure ?? options.error;
  if (options.pendingModelCall !== undefined && options.recorder) {
    try {
      await recordFailedVercelModelCall(
        options.recorder.state,
        options.pendingModelCall,
        primary,
      );
    } catch {
      // Preserve the runtime failure if best-effort trace recording fails.
    }
  }
  await options.recorder?.fail(primary);
  throw primary;
}
