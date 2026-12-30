import {
  projectRecordedInput,
  RunRecorder,
  resolveReplayContext,
} from "@zenml-io/kitaru/adapter";
import {
  generateText,
  type LanguageModel,
  type LanguageModelCallEndEvent,
  type LanguageModelCallStartEvent,
  type StepResult,
  type ToolSet,
} from "ai";

import { composeStopConditions } from "./failure.js";
import {
  callerModelSettings,
  parseVercelReplayOverride,
  parseWorkerTaskInput,
} from "./options.js";
import {
  ADAPTER_VERSION,
  applyOverride,
  effectiveInput,
  handleFailedModelRun,
  type PendingModelCall,
  readableModelId,
  resolveEnvironmentAndClient,
  resolveReplacementModel,
  resultSummary,
} from "./runtime-helpers.js";
import { recordVercelStep } from "./step-recorder.js";
import { ExecutionTickets } from "./tickets.js";
import {
  assertSupportedReplayTools,
  hasApprovalResponse,
  registerReplayTickets,
  wrapTools,
} from "./tool-wrapper.js";
import type { KitaruGenerateText, KitaruVercelAIOptions } from "./types.js";

type RuntimeOptions = Record<string, unknown> & {
  experimental_onLanguageModelCallEnd?: RuntimeCallback<
    LanguageModelCallEndEvent<ToolSet>
  >;
  experimental_onLanguageModelCallStart?: RuntimeCallback<LanguageModelCallStartEvent>;
  messages?: unknown;
  model: LanguageModel;
  onLanguageModelCallEnd?: RuntimeCallback<LanguageModelCallEndEvent<ToolSet>>;
  onLanguageModelCallStart?: RuntimeCallback<LanguageModelCallStartEvent>;
  onStepEnd?: RuntimeCallback<StepResult<ToolSet>>;
  onStepFinish?: RuntimeCallback<StepResult<ToolSet>>;
  prompt?: unknown;
  tools?: ToolSet;
};

type RuntimeCallback<T> = (value: T) => Promise<unknown> | unknown;

type RuntimeResult = {
  finishReason?: unknown;
  steps?: unknown[];
  text?: unknown;
};

export function createKitaruGenerateText(
  adapterOptions: KitaruVercelAIOptions,
): KitaruGenerateText {
  const { client, environment } = resolveEnvironmentAndClient(adapterOptions);

  const boundGenerateText = async (
    callerOptions: RuntimeOptions,
  ): Promise<unknown> => {
    const requestedModelId =
      adapterOptions.requestedModelId ?? readableModelId(callerOptions.model);
    if (!requestedModelId) {
      throw new TypeError(
        "requestedModelId is required when the model has no readable modelId",
      );
    }

    const callerInput = effectiveInput(callerOptions);
    const replay = await resolveReplayContext({
      allowedReplayModels: adapterOptions.allowedReplayModels,
      callerInput,
      client,
      environment,
      requestedModelId,
    });
    const override = parseVercelReplayOverride(
      replay.override,
      "replay override",
    );
    // The worker-input bounds apply to input Kitaru injects, not to the
    // caller's own prompt, which the adapter passes through untouched.
    const taskInput =
      replay.effectiveRuntimeInput === callerInput
        ? undefined
        : parseWorkerTaskInput(replay.effectiveRuntimeInput);
    const effectiveOptions: RuntimeOptions = { ...callerOptions };
    applyOverride(effectiveOptions, override, taskInput);

    const replacementModel = await resolveReplacementModel({
      adapter: adapterOptions,
      modelId: replay.replacementModelId,
    });
    if (replacementModel !== undefined) {
      effectiveOptions.model = replacementModel;
    }

    if (replay.spec) {
      if (hasApprovalResponse(effectiveOptions.messages)) {
        throw new TypeError(
          "Replay does not support pre-supplied tool approval messages",
        );
      }
      assertSupportedReplayTools({
        generationOptions: effectiveOptions,
        spec: replay.spec,
        tools: effectiveOptions.tools,
      });
    }

    const recordedInput = projectRecordedInput(replay.effectiveInput);
    const effectiveModelSettings = callerModelSettings(effectiveOptions);
    const recorder = await RunRecorder.create({
      adapterVersion: ADAPTER_VERSION,
      agentId: adapterOptions.agentId,
      agentVersionId: adapterOptions.agentVersionId,
      client,
      effectiveInput: recordedInput,
      effectiveModelSettings,
      framework: "vercel-ai-sdk",
      name: adapterOptions.sessionName ?? environment.KITARU_SESSION_NAME,
      replayId: replay.replayId,
      requestedModelId,
      sessionIdFile: environment.KITARU_SESSION_ID_FILE,
      spec: replay.spec,
    });
    const tickets = new ExecutionTickets(adapterOptions.ticketTimeoutMs);
    const state = recorder.state;
    let pendingModelCall: PendingModelCall | undefined;

    try {
      await recorder.initialize();
      const callerOnLanguageModelCallStart =
        effectiveOptions.onLanguageModelCallStart ??
        effectiveOptions.experimental_onLanguageModelCallStart;
      const callerOnLanguageModelCallEnd =
        effectiveOptions.onLanguageModelCallEnd ??
        effectiveOptions.experimental_onLanguageModelCallEnd;
      const callerOnStepEnd =
        effectiveOptions.onStepEnd ?? effectiveOptions.onStepFinish;

      delete effectiveOptions.experimental_onLanguageModelCallStart;
      delete effectiveOptions.experimental_onLanguageModelCallEnd;
      delete effectiveOptions.onStepFinish;

      const wrappedTools = wrapTools({
        state,
        tickets,
        tools: effectiveOptions.tools,
      });
      effectiveOptions.tools = wrappedTools;
      effectiveOptions.maxRetries = 0;
      effectiveOptions.stopWhen = composeStopConditions(
        state,
        effectiveOptions.stopWhen as never,
      );
      effectiveOptions.onLanguageModelCallStart = async (
        event: LanguageModelCallStartEvent,
      ) => {
        await callerOnLanguageModelCallStart?.(event);
        pendingModelCall = {
          callId: event.callId,
          modelId: event.modelId,
          provider: event.provider,
          startedAt: new Date().toISOString(),
        };
      };
      effectiveOptions.onLanguageModelCallEnd = async (
        event: LanguageModelCallEndEvent<ToolSet>,
      ) => {
        pendingModelCall = undefined;
        if (replay.spec) {
          registerReplayTickets({
            event,
            state,
            tickets,
            tools: wrappedTools,
          });
        }
        await callerOnLanguageModelCallEnd?.(event);
      };
      effectiveOptions.onStepEnd = async (step: StepResult<ToolSet>) => {
        try {
          await recordVercelStep(state, step, adapterOptions.costCalculator);
        } catch (error) {
          state.storeFailure(error);
          throw error;
        }
        await adapterOptions.configuredOnStepEnd?.(step);
        await callerOnStepEnd?.(step);
      };

      const result = (await (
        generateText as unknown as (
          options: RuntimeOptions,
        ) => Promise<RuntimeResult>
      )(effectiveOptions)) as RuntimeResult;
      if (state.failure !== undefined) {
        throw state.failure;
      }
      if (replay.spec) {
        tickets.assertConsumed();
      }
      await recorder.complete(
        resultSummary(result, effectiveOptions.output !== undefined),
      );
      return result;
    } catch (error) {
      return await handleFailedModelRun({
        error,
        pendingModelCall,
        recorder,
      });
    } finally {
      tickets.cancel(new Error("Kitaru generation finished"));
    }
  };

  return boundGenerateText as KitaruGenerateText;
}
