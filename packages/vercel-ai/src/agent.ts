import type { JsonValue } from "@zenml-io/kitaru";
import {
  projectRecordedInput,
  RunRecorder,
  resolveReplayContext,
} from "@zenml-io/kitaru/adapter";
import {
  type AgentCallParameters,
  type AgentStreamParameters,
  type GenerateTextResult,
  type LanguageModel,
  type LanguageModelCallEndEvent,
  type LanguageModelCallStartEvent,
  type Output,
  type StepResult,
  type StreamTextResult,
  ToolLoopAgent,
  type ToolLoopAgentSettings,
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
import type { KitaruToolLoopAgent, KitaruVercelAIOptions } from "./types.js";

type RuntimeSettings = Record<string, unknown> & {
  messages?: unknown;
  model: LanguageModel;
  prompt?: unknown;
  tools?: ToolSet;
};

interface InvocationState {
  currentModelSettings?: Record<string, JsonValue>;
  includeOutput?: boolean;
  pendingModelCall?: PendingModelCall;
  recorder?: Awaited<ReturnType<typeof RunRecorder.create>>;
  tickets?: ExecutionTickets;
}

function hasUnresolvedApprovalRequest(result: {
  content: readonly {
    approvalId?: string;
    isAutomatic?: boolean;
    type: string;
  }[];
}): boolean {
  const resolvedApprovalIds = new Set(
    result.content
      .filter((part) => part.type === "tool-approval-response")
      .map((part) => part.approvalId),
  );
  return result.content.some(
    (part) =>
      part.type === "tool-approval-request" &&
      part.isAutomatic !== true &&
      !resolvedApprovalIds.has(part.approvalId),
  );
}

/** Create an AI SDK ToolLoopAgent whose non-streaming calls are recorded by Kitaru. */
export function createKitaruToolLoopAgent<
  CALL_OPTIONS = never,
  TOOLS extends ToolSet = Record<never, never>,
  RUNTIME_CONTEXT extends Record<string, unknown> = Record<string, unknown>,
  OUTPUT extends Output.Output = never,
>(
  settings: ToolLoopAgentSettings<CALL_OPTIONS, TOOLS, RUNTIME_CONTEXT, OUTPUT>,
  adapterOptions: KitaruVercelAIOptions,
): KitaruToolLoopAgent<CALL_OPTIONS, TOOLS, RUNTIME_CONTEXT, OUTPUT>;
export function createKitaruToolLoopAgent(
  settings: ToolLoopAgentSettings,
  adapterOptions: KitaruVercelAIOptions,
): KitaruToolLoopAgent;
export function createKitaruToolLoopAgent(
  // biome-ignore lint/suspicious/noExplicitAny: overload implementation erases generic settings
  settings: any,
  adapterOptions: KitaruVercelAIOptions,
  // biome-ignore lint/suspicious/noExplicitAny: overload implementation erases generic result types
): any {
  return createKitaruToolLoopAgentImpl(settings, adapterOptions);
}

function createKitaruToolLoopAgentImpl<
  CALL_OPTIONS = never,
  TOOLS extends ToolSet = Record<never, never>,
  RUNTIME_CONTEXT extends Record<string, unknown> = Record<string, unknown>,
  OUTPUT extends Output.Output = never,
>(
  settings: ToolLoopAgentSettings<CALL_OPTIONS, TOOLS, RUNTIME_CONTEXT, OUTPUT>,
  adapterOptions: KitaruVercelAIOptions,
): KitaruToolLoopAgent<CALL_OPTIONS, TOOLS, RUNTIME_CONTEXT, OUTPUT> {
  const { client, environment } = resolveEnvironmentAndClient(adapterOptions);

  function invocationAgent(state: InvocationState) {
    const callerPrepareCall = settings.prepareCall;
    const callerOnStepEnd = settings.onStepEnd ?? settings.onStepFinish;
    const invocationSettings = {
      ...settings,
      onStepEnd: async (step: StepResult<TOOLS>) => {
        const runState = state.recorder?.state;
        if (runState === undefined) {
          throw new Error("Kitaru recorder was not initialized");
        }
        state.pendingModelCall = undefined;
        try {
          await recordVercelStep(
            runState,
            step as StepResult<ToolSet>,
            adapterOptions.costCalculator,
            state.currentModelSettings,
          );
          state.currentModelSettings = undefined;
        } catch (error) {
          runState.storeFailure(error);
          throw error;
        }
        await adapterOptions.configuredOnStepEnd?.(step as StepResult<ToolSet>);
        await (
          callerOnStepEnd as ((value: StepResult<TOOLS>) => unknown) | undefined
        )?.(step);
      },
      onStepFinish: undefined,
      prepareCall: async (baseCall: unknown) => {
        const prepared =
          (callerPrepareCall
            ? await callerPrepareCall.call(settings, baseCall as never)
            : baseCall) ?? baseCall;
        const runtime = { ...(prepared as RuntimeSettings) };
        const sandbox = (baseCall as RuntimeSettings).experimental_sandbox;
        if (sandbox !== undefined) {
          runtime.experimental_sandbox = sandbox;
        }
        const requestedModelId =
          adapterOptions.requestedModelId ?? readableModelId(runtime.model);
        if (!requestedModelId) {
          throw new TypeError(
            "requestedModelId is required when the model has no readable modelId",
          );
        }
        const callerInput = effectiveInput(runtime);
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
        const taskInput =
          replay.effectiveRuntimeInput === callerInput
            ? undefined
            : parseWorkerTaskInput(replay.effectiveRuntimeInput);
        applyOverride(runtime, override, taskInput);
        const replacementModel = await resolveReplacementModel({
          adapter: adapterOptions,
          modelId: replay.replacementModelId,
        });
        if (replacementModel !== undefined) {
          runtime.model = replacementModel;
        }
        if (replay.spec) {
          if (
            hasApprovalResponse(runtime.messages) ||
            hasApprovalResponse(runtime.prompt)
          ) {
            throw new TypeError(
              "Replay does not support pre-supplied tool approval messages",
            );
          }
          assertSupportedReplayTools({
            generationOptions: runtime,
            spec: replay.spec,
            tools: runtime.tools,
          });
        }
        state.includeOutput = runtime.output !== undefined;

        const recorder = await RunRecorder.create({
          adapterVersion: ADAPTER_VERSION,
          agentId: adapterOptions.agentId,
          agentVersionId: adapterOptions.agentVersionId,
          client,
          effectiveInput: projectRecordedInput(replay.effectiveInput),
          effectiveModelSettings: callerModelSettings(runtime),
          framework: "vercel-ai-sdk",
          name: adapterOptions.sessionName ?? environment.KITARU_SESSION_NAME,
          replayId: replay.replayId,
          requestedModelId,
          sessionIdFile: environment.KITARU_SESSION_ID_FILE,
          spec: replay.spec,
        });
        state.recorder = recorder;
        state.tickets = new ExecutionTickets(adapterOptions.ticketTimeoutMs);
        await recorder.initialize();

        const callerOnLanguageModelCallStart =
          runtime.onLanguageModelCallStart ??
          runtime.experimental_onLanguageModelCallStart;
        const callerOnLanguageModelCallEnd =
          runtime.onLanguageModelCallEnd ??
          runtime.experimental_onLanguageModelCallEnd;
        delete runtime.experimental_onLanguageModelCallStart;
        delete runtime.experimental_onLanguageModelCallEnd;

        const wrappedTools = wrapTools({
          state: recorder.state,
          tickets: state.tickets,
          tools: runtime.tools,
        });
        runtime.tools = wrappedTools;
        runtime.stopWhen = composeStopConditions(
          recorder.state,
          runtime.stopWhen as never,
        );
        runtime.onLanguageModelCallStart = async (
          event: LanguageModelCallStartEvent,
        ) => {
          state.pendingModelCall = {
            callId: event.callId,
            modelId: event.modelId,
            modelSettings: callerModelSettings(
              event as unknown as Record<string, unknown>,
            ),
            provider: event.provider,
            startedAt: new Date().toISOString(),
          };
          state.currentModelSettings = state.pendingModelCall.modelSettings;
          await (
            callerOnLanguageModelCallStart as
              | ((value: LanguageModelCallStartEvent) => unknown)
              | undefined
          )?.(event);
        };
        runtime.onLanguageModelCallEnd = async (
          event: LanguageModelCallEndEvent<ToolSet>,
        ) => {
          if (replay.spec) {
            registerReplayTickets({
              event,
              state: recorder.state,
              tickets: state.tickets as ExecutionTickets,
              tools: wrappedTools,
            });
          }
          await (
            callerOnLanguageModelCallEnd as
              | ((value: LanguageModelCallEndEvent<ToolSet>) => unknown)
              | undefined
          )?.(event);
        };
        return runtime as never;
      },
    } satisfies ToolLoopAgentSettings<
      CALL_OPTIONS,
      TOOLS,
      RUNTIME_CONTEXT,
      OUTPUT
    >;
    return new ToolLoopAgent(invocationSettings);
  }

  return {
    version: "agent-v1",
    id: settings.id,
    tools: settings.tools as TOOLS,
    async generate(
      options: AgentCallParameters<CALL_OPTIONS, TOOLS, RUNTIME_CONTEXT>,
    ): Promise<GenerateTextResult<TOOLS, RUNTIME_CONTEXT, OUTPUT>> {
      const state: InvocationState = {};
      try {
        // Cast because ai 7.0.154 types these options as AgentCallParameters &
        // ToolLoopAgentCallExtensions, and that all-optional extension fails
        // TypeScript's weak-type check against the generic AgentCallParameters.
        const result = await invocationAgent(state).generate(
          options as Parameters<
            ToolLoopAgent<
              CALL_OPTIONS,
              TOOLS,
              RUNTIME_CONTEXT,
              OUTPUT
            >["generate"]
          >[0],
        );
        if (state.recorder === undefined || state.tickets === undefined) {
          throw new Error("Kitaru recorder was not initialized");
        }
        if (state.recorder.state.failure !== undefined) {
          throw state.recorder.state.failure;
        }
        if (state.recorder.state.spec) {
          state.tickets.assertConsumed();
        }
        if (hasUnresolvedApprovalRequest(result)) {
          await state.recorder.fail(
            new Error("manual_approval_continuation_unsupported"),
          );
          return result;
        }
        await state.recorder.complete(
          resultSummary(result, state.includeOutput === true),
        );
        return result;
      } catch (error) {
        return await handleFailedModelRun({
          error,
          pendingModelCall: state.pendingModelCall,
          recorder: state.recorder,
        });
      } finally {
        state.tickets?.cancel(new Error("Kitaru generation finished"));
      }
    },
    async stream(
      options: AgentStreamParameters<CALL_OPTIONS, TOOLS, RUNTIME_CONTEXT>,
    ): Promise<StreamTextResult<TOOLS, RUNTIME_CONTEXT, OUTPUT>> {
      if (environment.KITARU_REPLAY_ID !== undefined) {
        throw new TypeError("Agent stream replay is not supported");
      }
      return await new ToolLoopAgent(settings).stream(
        options as Parameters<
          ToolLoopAgent<CALL_OPTIONS, TOOLS, RUNTIME_CONTEXT, OUTPUT>["stream"]
        >[0],
      );
    },
  };
}
