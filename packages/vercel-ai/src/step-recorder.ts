import {
  type JsonValue,
  recorderError,
  type SessionNodeCreateRequest,
} from "@zenml-io/kitaru";
import {
  type AdapterRunState,
  boundedRecordedText,
  boundRecordedSize,
  type NormalizedToolCall,
  projectRecordedMetadata,
  type RecordedConversion,
  recordedToolPayloadConversion,
  recordedToolPayloadJson,
  recordNormalizedStep,
  replyTextSelector,
  resolveCost,
} from "@zenml-io/kitaru/adapter";
import type {
  ContentPart,
  LanguageModelCallStartEvent,
  StepResult,
  ToolSet,
} from "ai";

import type { StepUploads } from "./failure.js";
import type { KitaruCostCalculator } from "./types.js";

function usageTokens(
  usage: StepResult<ToolSet>["usage"],
): SessionNodeCreateRequest["tokens"] {
  const fields = {
    cached_input_tokens: usage.inputTokenDetails.cacheReadTokens,
    cache_write_input_tokens: usage.inputTokenDetails.cacheWriteTokens,
    input_tokens: usage.inputTokens,
    output_tokens: usage.outputTokens,
    reasoning_tokens: usage.outputTokenDetails.reasoningTokens,
  };
  return Object.values(fields).some((value) => value !== undefined)
    ? fields
    : null;
}

function resultPart(
  content: readonly ContentPart<ToolSet>[],
  callId: string,
): ContentPart<ToolSet> | undefined {
  return content.find(
    (part) =>
      (part.type === "tool-result" || part.type === "tool-error") &&
      part.toolCallId === callId,
  );
}

// The tool wrapper converts every tool input it intercepts and stores the
// result on the run's ledger, so the recorder reads that back rather than
// walking the same payload a second time. Converting twice also computes the
// lossy verdict twice, and the trace attribute and the history-lookup guard
// have to tell the same story about the call. A tool the wrapper never saw
// (provider-executed, or one with no local execute function) has no ledger
// entry and is converted here.
function toolInputConversion(
  state: AdapterRunState,
  call: { input: unknown; toolCallId: string; toolName: string },
): RecordedConversion {
  const entry = state.getToolCall(call.toolCallId);
  return entry === undefined || entry.queued
    ? recordedToolPayloadConversion(call.input, `tool '${call.toolName}' input`)
    : { lossy: entry.inputsLossy === true, value: entry.inputs };
}

function normalizedTools(
  state: AdapterRunState,
  step: StepResult<ToolSet>,
): NormalizedToolCall[] {
  return step.toolCalls.map((call) => {
    const part = resultPart(step.content, call.toolCallId);
    const failed = part?.type === "tool-error";
    const inputs = toolInputConversion(state, call);
    return {
      callId: call.toolCallId,
      inputs: inputs.value,
      inputsLossy: inputs.lossy,
      publicError: failed ? "Tool execution failed" : undefined,
      result:
        part === undefined
          ? undefined
          : {
              error: failed ? "Tool execution failed" : undefined,
              failed,
              output:
                part.type === "tool-result"
                  ? recordedToolPayloadJson(
                      part.output,
                      `tool '${call.toolName}' output`,
                    )
                  : null,
            },
      toolName: call.toolName,
    };
  });
}

// The tool nodes and the model node record the same arguments and results, so
// the model node reuses what the tool nodes already converted. Converting them
// twice costs a second deep clone of every payload on the generation path.
function stepOutputs(
  step: StepResult<ToolSet>,
  tools: readonly NormalizedToolCall[],
): JsonValue {
  const converted = new Map(tools.map((call) => [call.callId, call]));
  return boundRecordedSize(
    {
      finish_reason: step.finishReason,
      reasoning_text: boundedRecordedText(step.reasoningText),
      text: boundedRecordedText(step.text),
      tool_calls: step.toolCalls.map((call) => ({
        input:
          converted.get(call.toolCallId)?.inputs ??
          recordedToolPayloadJson(call.input, `tool '${call.toolName}' input`),
        tool_call_id: call.toolCallId,
        tool_name: call.toolName,
      })),
      tool_results: step.toolResults.map((result) => {
        const recorded = converted.get(result.toolCallId)?.result;
        return {
          output:
            recorded && !recorded.failed
              ? recorded.output
              : recordedToolPayloadJson(
                  result.output,
                  `tool '${result.toolName}' output`,
                ),
          tool_call_id: result.toolCallId,
          tool_name: result.toolName,
        };
      }),
      warnings: recordedToolPayloadJson(step.warnings ?? [], "model warnings"),
    },
    "model step output",
  );
}

function servedModelId(step: StepResult<ToolSet>): string {
  return step.response.modelId || step.model.modelId;
}

function stepReasoningSelectors(step: StepResult<ToolSet>): string[] {
  return typeof step.reasoningText === "string" && step.reasoningText.length > 0
    ? ["/reasoning_text"]
    : [];
}

export async function recordVercelStep(
  state: AdapterRunState,
  step: StepResult<ToolSet>,
  uploads: StepUploads,
  costCalculator?: KitaruCostCalculator,
  modelSettings?: Record<string, JsonValue>,
): Promise<void> {
  const tokens = usageTokens(step.usage);
  const cost = await resolveCost(costCalculator, {
    model: servedModelId(step),
    provider: step.model.provider,
    requestedModelId: state.requestedModelId,
    tokens,
  });
  const tools = normalizedTools(state, step);
  const outputs = stepOutputs(step, tools);
  // Enqueue the snapshot before user callbacks run. The recorder raises the
  // first upload error at completion. Only stop the next step here, since
  // state.failure would also block replay tools and mask live errors.
  void recordNormalizedStep(state, {
    attributes: {
      cost: cost.attribute,
      finish_reason: step.finishReason,
      provider_metadata: projectRecordedMetadata(step.providerMetadata),
    },
    cost: cost.cost,
    externalId: step.response.id,
    failed: step.finishReason === "error",
    inputs: null,
    model: servedModelId(step),
    modelSettings,
    outputs,
    // The SDK joins every text part of the step into `text`.
    outputTextSelector: replyTextSelector(outputs),
    provider: step.model.provider,
    reasoningSelectors: stepReasoningSelectors(step),
    tokens,
    tools,
  }).catch(() => {
    uploads.failed = true;
  });
}

export async function recordFailedVercelModelCall(
  state: AdapterRunState,
  call: Pick<LanguageModelCallStartEvent, "callId" | "modelId" | "provider"> & {
    modelSettings?: Record<string, JsonValue>;
    startedAt: string;
  },
  error: unknown,
): Promise<void> {
  await recordNormalizedStep(state, {
    attributes: {},
    error: recorderError(error).message,
    externalId: call.callId,
    failed: true,
    inputs: null,
    model: call.modelId,
    modelSettings: call.modelSettings,
    outputs: null,
    provider: call.provider,
    startedAt: call.startedAt,
    tools: [],
  });
}
