import { toRecorderJson } from "../json.js";
import type { JsonValue, SessionNodeCreateRequest } from "../types.js";
import { isRecord } from "../validation.js";
import { providerFamily } from "./provider.js";
import type { AdapterRunState } from "./run-state.js";
import { ROOT_NODE_EXTERNAL_ID } from "./run-state.js";

type ToolLedgerEntry = NonNullable<ReturnType<AdapterRunState["getToolCall"]>>;

export interface NormalizedToolResult {
  error?: string;
  failed: boolean;
  output: JsonValue;
  outputLossy?: boolean;
}

export interface NormalizedToolCall {
  callId: string;
  inputs: JsonValue;
  inputsLossy?: boolean;
  publicError?: string;
  result?: NormalizedToolResult;
  startedAt?: string;
  toolName: string;
}

export interface NormalizedModelStep {
  attributes: Record<string, JsonValue>;
  cost?: number | string | null;
  endedAt?: string;
  error?: string;
  externalId?: string;
  failed: boolean;
  inputs: JsonValue;
  model?: string;
  modelSettings?: Record<string, JsonValue>;
  outputs: JsonValue;
  outputTextSelector?: string;
  provider?: string;
  reasoningSelectors?: string[];
  startedAt?: string;
  tokens?: SessionNodeCreateRequest["tokens"];
  tools: NormalizedToolCall[];
}

/**
 * Describe how a recorded tool call was decided and how faithfully it was kept.
 *
 * `inputs_bounded` says the recorded arguments are a bounded copy rather than
 * the arguments themselves, which is why the call is not eligible for a history
 * lookup: an operator reading the trace would otherwise see arguments that look
 * ordinary and wonder why no recorded result matched them. How a call was
 * decided is read from a different place on each path, so the caller supplies
 * those attributes and only the faithfulness rule is stated here.
 */
function toolCallAttributes(
  policyAttributes: Record<string, JsonValue>,
  inputsBounded: boolean,
  outputsBounded: boolean,
): Record<string, JsonValue> {
  return {
    ...policyAttributes,
    ...(inputsBounded ? { inputs_bounded: true } : {}),
    ...(outputsBounded ? { outputs_bounded: true } : {}),
  };
}

function policyAttributesFromLedger(
  ledgerEntry: ToolLedgerEntry | undefined,
): Record<string, JsonValue> {
  if (!ledgerEntry?.mocked || !ledgerEntry.policy) {
    return {};
  }
  return { mocked: true, policy: ledgerEntry.policy };
}

function toolNode(
  ledgerEntry: ToolLedgerEntry | undefined,
  call: NormalizedToolCall,
  parentExternalId: string,
  endedAt: string,
): SessionNodeCreateRequest {
  const failed =
    ledgerEntry?.outcome === "failed" ||
    call.result?.failed === true ||
    call.publicError !== undefined ||
    (call.result === undefined &&
      ledgerEntry !== undefined &&
      ledgerEntry.outcome !== "completed");
  return {
    attributes: toolCallAttributes(
      policyAttributesFromLedger(ledgerEntry),
      call.inputsLossy === true || ledgerEntry?.inputsLossy === true,
      call.result === undefined
        ? ledgerEntry?.outputLossy === true
        : call.result.outputLossy === true,
    ),
    ended_at: endedAt,
    error: failed
      ? (ledgerEntry?.error?.message ??
        call.result?.error ??
        call.publicError ??
        "Tool did not produce a result")
      : null,
    external_id: call.callId,
    inputs: call.inputs,
    name: call.toolName,
    node_type: "tool_call",
    outputs:
      call.result === undefined
        ? (ledgerEntry?.output ?? null)
        : call.result.output,
    parent_external_id: parentExternalId,
    started_at: call.startedAt ?? ledgerEntry?.startedAt,
    status: failed ? "failed" : "completed",
    tool_name: call.toolName,
  };
}

/**
 * Point at the reply text of recorded model outputs that keep it under `text`.
 *
 * Size bounding can replace the whole outputs object, so the pointer is only
 * returned when it resolves to a non-empty string in what is actually stored.
 */
export function replyTextSelector(outputs: JsonValue): string | undefined {
  return isRecord(outputs) &&
    typeof outputs.text === "string" &&
    outputs.text.length > 0
    ? "/text"
    : undefined;
}

export async function recordNormalizedStep(
  state: AdapterRunState,
  step: NormalizedModelStep,
): Promise<void> {
  const endedAt = step.endedAt ?? new Date().toISOString();
  // Not every framework reports a provider response id (Mastra's response
  // is optional), and the wire identity still has to be unique per session.
  const externalId = step.externalId ?? globalThis.crypto.randomUUID();
  // Claim entries now so a later step can reuse the id. Keep them until
  // upload succeeds so failed policy outcomes remain available to cleanup.
  const recordedCalls: ToolLedgerEntry[] = [];
  const toolNodes = step.tools.map((call) => {
    const entry = state.getToolCall(call.callId);
    if (!entry || entry.queued) {
      return toolNode(undefined, call, externalId, endedAt);
    }
    entry.queued = true;
    recordedCalls.push(entry);
    return toolNode(entry, call, externalId, endedAt);
  });
  await state.enqueueStep(async () => {
    const startedAt = step.startedAt ?? state.takeStepStart(endedAt);
    const provider = step.provider;
    const llmNode: SessionNodeCreateRequest = {
      attributes:
        provider === undefined
          ? step.attributes
          : { ...step.attributes, provider_id: provider },
      cost: step.cost ?? null,
      ended_at: endedAt,
      error: step.failed ? (step.error ?? "Model step failed") : null,
      external_id: externalId,
      inputs: step.inputs,
      model: step.model,
      model_params: step.modelSettings ?? state.effectiveModelSettings,
      name: "model_request",
      node_type: "llm_call",
      outputs: step.outputs,
      output_text_selector: step.outputTextSelector ?? null,
      parent_external_id: ROOT_NODE_EXTERNAL_ID,
      model_provider:
        provider === undefined ? undefined : providerFamily(provider),
      reasoning_selectors: step.reasoningSelectors ?? [],
      requested_model: state.requestedModelId,
      started_at: startedAt,
      status: step.failed ? "failed" : "completed",
      tokens: step.tokens ?? null,
    };
    await state.client.upsertSessionNodes(state.sessionId, {
      nodes: [llmNode, ...toolNodes],
    });
    state.clearLedger(
      recordedCalls.flatMap((entry) =>
        state.getToolCall(entry.callId) === entry ? [entry.callId] : [],
      ),
    );
  });
}

export async function flushFailedPolicyOutcomes(
  state: AdapterRunState,
): Promise<void> {
  const failedEntries = state.failedLedgerEntries();
  if (failedEntries.length === 0) {
    return;
  }
  const endedAt = new Date().toISOString();
  const nodes: SessionNodeCreateRequest[] = failedEntries.map((entry) => ({
    attributes: toolCallAttributes(
      entry.policy === undefined
        ? {}
        : { mocked: entry.mocked, policy: entry.policy },
      entry.inputsLossy === true,
      entry.outputLossy === true,
    ),
    ended_at: endedAt,
    error: entry.error?.message ?? "Tool policy failed",
    external_id: entry.callId,
    inputs: entry.inputs,
    name: entry.toolName,
    node_type: "tool_call",
    outputs: entry.output ?? null,
    parent_external_id: ROOT_NODE_EXTERNAL_ID,
    started_at: entry.startedAt,
    status: "failed",
    tool_name: entry.toolName,
  }));

  await state.client.upsertSessionNodes(state.sessionId, { nodes });
  state.clearLedger(failedEntries.map((entry) => entry.callId));
}

export function serializedSettings(
  settings: Record<string, unknown> | undefined,
): Record<string, JsonValue> | undefined {
  if (settings === undefined) {
    return undefined;
  }
  const serialized = toRecorderJson(settings);
  if (
    typeof serialized !== "object" ||
    serialized === null ||
    Array.isArray(serialized)
  ) {
    throw new TypeError("modelSettings must be a JSON object");
  }
  return serialized;
}
