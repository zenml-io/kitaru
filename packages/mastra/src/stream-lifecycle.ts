import type { JsonValue } from "@zenml-io/kitaru";
import {
  type AdapterRunState,
  mastraReplayToolConversion,
  type RecordingLimits,
  type RunRecorder,
  recordNormalizedStep,
  type SecretKeyClassifier,
} from "@zenml-io/kitaru/adapter";
import { MastraOMDivergenceError } from "./om-result-tape.js";
import { describeProviderError } from "./provider-errors.js";
import {
  createIneligibleMetadata,
  getReplayReason,
  type MastraReplayReason,
} from "./replay-reasons.js";
import type { RequestEvidence } from "./request-capture.js";
import { normalizeStep, type RecordedStep } from "./step-recorder.js";
import type { KitaruAgentOptions, StreamRecordingErrorStage } from "./types.js";

export interface StatefulStreamRecording {
  input: JsonValue;
  sanitizeEvidence?: <T>(value: T) => T;
  initialize(state: AdapterRunState): void;
  /**
   * Take the request evidence of the step that just finished. A failed step
   * may take the attempt whose provider call threw.
   */
  takeRequest(failedStep: boolean): RequestEvidence | undefined;
  /**
   * Per-value bounds the application chose for tool payloads. Tool payloads
   * otherwise share the memory replay input's budget.
   */
  recordingLimits?: RecordingLimits;
  /** Which keys in tool payloads and the run output name credentials, which are redacted. */
  isSecretKey?: SecretKeyClassifier;
  /** Start joining the invocation's background memory work without waiting. */
  beginFinalization?(): void;
  /**
   * Receive a native tripwire that ends the run without Mastra calling
   * `onFinish` or `onError`, so the session can still be closed. The
   * listener settles once a replay session is closed; a baseline session
   * closes in the background.
   */
  setTripwireListener?(listener: (reason: string) => Promise<void>): void;
  finish(): Promise<JsonValue>;
  /** Session metadata for a completed replay, read after `finish()`. */
  getReplayMetadata?(): Record<string, JsonValue> | undefined;
  release(): Promise<void>;
}

const ERROR_STEP_GRACE_MS = 250;
export const FLUSH_TIMEOUT =
  "Kitaru did not accept the recording evidence in time.";
export const OM_DIVERGED = "KITARU_REPLAY_DIVERGED:mastra_om_call_order";

/** A stream failure whose message is already safe to record. */
class SafeStreamError extends Error {}

export function getSafeStreamError(error: unknown): Error {
  if (error instanceof SafeStreamError) return error;
  if (
    error instanceof MastraOMDivergenceError ||
    (error instanceof Error &&
      (error.message.includes(
        "Recorded Mastra observational memory diverged:",
      ) ||
        error.message === OM_DIVERGED))
  )
    return new SafeStreamError(OM_DIVERGED);
  const detail = describeProviderError(error);
  return new SafeStreamError(
    detail ? `Mastra stream failed (${detail})` : "Mastra stream failed",
  );
}

type FinalizationPhase =
  | { readonly kind: "idle" }
  | {
      readonly kind: "finalizing" | "completing";
      readonly done: Promise<void>;
    };

interface StreamRecordingFailure {
  readonly error: unknown;
  readonly reasonCode: MastraReplayReason;
  readonly stage: StreamRecordingErrorStage;
}

export class StreamLifecycle {
  #cleanupPromise?: Promise<void>;
  #deferredFailure?: ReturnType<typeof setTimeout>;
  #nativeState: "pending" | "completed" | "failed" = "pending";
  #notified = false;
  #phase: FinalizationPhase = { kind: "idle" };
  #recordingError?: StreamRecordingFailure;
  #runFailure?: { readonly reason: unknown };
  // Steps are converted and queued in order here; the uploads themselves run
  // in the run state's queue, and the last one settles after every earlier one.
  #stepTail: Promise<void> = Promise.resolve();
  #uploadTail: Promise<void> = Promise.resolve();

  constructor(
    readonly recorder: RunRecorder,
    readonly options: KitaruAgentOptions,
    readonly stateful?: StatefulStreamRecording,
    readonly evidenceFlush?: { waitMs: number; cancel(): void },
  ) {}

  /** Queue a step's upload without waiting for Kitaru to accept it. */
  record(step: RecordedStep): void {
    if (this.#recordingError !== undefined) return;
    // Take the step's request evidence and end time now: the conversion can
    // run after the next step has started.
    const request = this.stateful?.takeRequest(step.finishReason === "error");
    const endedAt = new Date().toISOString();
    const queued = this.#stepTail.then(async () => {
      const normalized = await normalizeStep(
        this.recorder.state,
        step,
        this.options.costCalculator,
        this.stateful
          ? this.stateful.recordingLimits
          : this.options.recordingLimits,
        request,
        this.stateful?.sanitizeEvidence,
        endedAt,
        // Replay serves a memory turn's tools from history only when their
        // recorded results were kept whole.
        this.stateful
          ? (value, path, limits) =>
              mastraReplayToolConversion(
                value,
                path,
                limits,
                this.stateful?.isSecretKey,
              )
          : undefined,
        this.stateful?.isSecretKey,
      );
      this.#uploadTail = recordNormalizedStep(
        this.recorder.state,
        normalized,
      ).catch((error: unknown) => {
        this.requestRecordingFailure("step", error, "recording_step_failed");
      });
    });
    this.#stepTail = queued.catch((error: unknown) => {
      this.requestRecordingFailure("step", error, "recording_step_failed");
    });
  }

  async complete(result: unknown): Promise<void> {
    this.cancelDeferredFailure();
    if (this.recorder.state.failure !== undefined) {
      this.requestFailure(this.recorder.state.failure);
    }
    await this.settle(this.finalize(true, result));
  }

  async fail(error: unknown): Promise<void> {
    this.cancelDeferredFailure();
    if (this.#phase.kind === "completing") {
      await this.settle(this.#phase.done);
      return;
    }
    this.requestFailure(error);
    await this.settle(this.finalize(false));
  }

  /**
   * Wait for finalization, or leave a baseline memory recording to finish in
   * the background.
   */
  private async settle(finalization: Promise<void>): Promise<void> {
    if (this.stateful && !this.recorder.state.spec) {
      // Mastra can start observational work after the actor finishes, and
      // Kitaru uploads can be slow. Keep the recorder and source lease alive
      // without delaying the native stream.
      void finalization.catch((error: unknown) => {
        this.requestRecordingFailure(
          "complete",
          error,
          "recording_finalization_failed",
        );
      });
      return;
    }
    await finalization;
  }

  markNativeCompleted(): void {
    if (this.#nativeState === "pending") this.#nativeState = "completed";
  }

  markNativeFailed(): void {
    this.#nativeState = "failed";
  }

  deferFailure(error: unknown): void {
    if (
      this.#phase.kind === "completing" ||
      this.#deferredFailure !== undefined
    )
      return;
    // Mastra normally follows onError with a failed step. Error-only paths,
    // including total timeouts, close without that callback. Give the failed
    // step a bounded chance to arrive before closing the session without it.
    this.#deferredFailure = setTimeout(() => {
      this.#deferredFailure = undefined;
      void this.fail(error).catch(() => undefined);
    }, ERROR_STEP_GRACE_MS);
  }

  cancelDeferredFailure(): void {
    if (this.#deferredFailure === undefined) return;
    clearTimeout(this.#deferredFailure);
    this.#deferredFailure = undefined;
  }

  private requestRecordingFailure(
    stage: StreamRecordingErrorStage,
    error: unknown,
    reasonCode: MastraReplayReason,
  ): void {
    if (this.#recordingError !== undefined) return;
    this.#recordingError = { error, stage, reasonCode };
    this.notify(stage, error, reasonCode);
  }

  /** Whether this lifecycle records a memory baseline, which has a replay state. */
  private get recordsBaseline(): boolean {
    return this.stateful !== undefined && !this.recorder.state.spec;
  }

  private requestFailure(error: unknown): void {
    if (this.#phase.kind === "completing") return;
    this.#runFailure ??= { reason: error };
  }

  private markCompleting(): void {
    if (this.#phase.kind === "finalizing") {
      this.#phase = { done: this.#phase.done, kind: "completing" };
    }
  }

  private async finalize(complete: boolean, result?: unknown): Promise<void> {
    if (
      this.#phase.kind === "finalizing" ||
      this.#phase.kind === "completing"
    ) {
      await this.#phase.done;
      return;
    }
    const done = (async () => {
      let flushDeadline: ReturnType<typeof setTimeout> | undefined;
      try {
        // Start before the first await so a caller that joins background work
        // right after the stream closes already sees this invocation's work.
        this.stateful?.beginFinalization?.();
        const flush = this.evidenceFlush;
        if (flush)
          flushDeadline = setTimeout(() => {
            this.requestRecordingFailure(
              "complete",
              new Error(FLUSH_TIMEOUT),
              "recording_flush_timeout",
            );
            flush.cancel();
          }, flush.waitMs);
        // Queue every step upload before the stateful finish queues its own
        // evidence, so the run state uploads them in step order.
        await this.#stepTail;
        let finalInput: JsonValue | undefined;
        try {
          finalInput = await this.stateful?.finish();
        } catch (error) {
          if (
            this.recorder.state.spec &&
            error instanceof MastraOMDivergenceError
          )
            this.requestFailure(getSafeStreamError(error));
          else
            this.requestRecordingFailure(
              "complete",
              error,
              getReplayReason(error, "recording_finalization_failed"),
            );
        }
        await this.#uploadTail;
        clearTimeout(flushDeadline);
        if (this.#runFailure !== undefined) {
          await this.cleanup(this.#runFailure.reason, "run");
          return;
        }
        if (this.#recordingError !== undefined) {
          // The native answer succeeded; only its recording is unusable.
          if (complete && this.recordsBaseline)
            await this.completeIneligible(
              result,
              this.#recordingError.reasonCode,
            );
          else await this.cleanup(this.#recordingError.error, "recording");
          return;
        }
        if (complete) {
          this.markCompleting();
          const replayMetadata = this.recorder.state.spec
            ? this.stateful?.getReplayMetadata?.()
            : undefined;
          try {
            const completion = await this.recorder.complete(
              result,
              this.recordsBaseline
                ? {
                    inputs: finalInput,
                    metadata: {
                      mastra_replay_state: "eligible",
                      mastra_native_state: "completed",
                    },
                    rejectedMetadata: createIneligibleMetadata(
                      "server_rejected_finalization",
                      "completed",
                    ),
                  }
                : replayMetadata
                  ? { metadata: replayMetadata }
                  : undefined,
            );
            if (this.recordsBaseline && !completion.finalizationAccepted)
              this.notify(
                "complete",
                new Error(
                  "Kitaru refused the replay inputs, so the session is stored without them.",
                ),
                "server_rejected_finalization",
              );
          } catch (error) {
            this.requestRecordingFailure(
              "complete",
              error,
              "recording_completion_failed",
            );
            await this.cleanup(error, "recording");
          }
        }
      } finally {
        clearTimeout(flushDeadline);
        await this.stateful
          ?.release()
          .catch((error: unknown) => this.notify("complete", error));
      }
    })();
    this.#phase = { done, kind: "finalizing" };
    await done;
  }

  /** Complete a baseline whose native answer succeeded but whose recording is unusable. */
  private async completeIneligible(
    result: unknown,
    reasonCode: MastraReplayReason,
  ): Promise<void> {
    this.markCompleting();
    try {
      await this.recorder.completeIncompleteRecording(
        result,
        createIneligibleMetadata(reasonCode, "completed"),
      );
    } catch (error) {
      await this.cleanup(error, "recording");
    }
  }

  private cleanup(error: unknown, kind: "recording" | "run"): Promise<void> {
    this.#cleanupPromise ??= (async () => {
      const reasonCode = this.#recordingError?.reasonCode;
      const safeError = getSafeStreamError(error);
      const omDiverged = safeError.message === OM_DIVERGED;
      const metadata: Record<string, JsonValue> | undefined = this
        .recordsBaseline
        ? createIneligibleMetadata(
            reasonCode ??
              (kind === "run"
                ? "native_run_failed"
                : "recording_finalization_failed"),
            this.#nativeState,
          )
        : this.stateful && this.recorder.state.spec
          ? {
              mastra_replay_state: omDiverged ? "diverged" : "failed",
              mastra_replay_reason: omDiverged
                ? "mastra_om_call_order"
                : "replay_failed",
            }
          : undefined;
      if (kind === "recording") {
        await this.recorder.failRecording(
          new Error(`KITARU_RECORDING_INCOMPLETE:${reasonCode ?? "unknown"}`),
          metadata,
        );
      } else {
        // A failed baseline is never replayable, so its error names the
        // reason even when only the native turn went wrong.
        const reason =
          reasonCode ??
          (this.recordsBaseline ? "native_run_failed" : undefined);
        await this.recorder.fail(
          reason
            ? new Error(
                `${safeError.message}; KITARU_RECORDING_INCOMPLETE:${reason}`,
              )
            : error,
          metadata,
        );
      }
    })().catch(() => undefined);
    return this.#cleanupPromise;
  }

  private notify(
    stage: StreamRecordingErrorStage,
    error: unknown,
    reason?: MastraReplayReason,
  ): void {
    if (this.#notified) return;
    this.#notified = true;
    const event = {
      error,
      sessionId: this.recorder.state.sessionId,
      stage,
      ...(reason === undefined ? {} : { reason }),
    };
    if (this.options.onRecordingError) {
      void Promise.resolve()
        .then(() => this.options.onRecordingError?.(event))
        .catch(() => undefined);
      return;
    }
    console.warn(
      `Kitaru stream recording failed at ${stage} for session ${event.sessionId}`,
    );
  }
}
