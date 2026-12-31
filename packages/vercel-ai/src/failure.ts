import { isStepCount, type StopCondition, type ToolSet } from "ai";

interface FailureState {
  readonly failure: unknown;
}

export interface StepUploads {
  failed: boolean;
}

export function composeStopConditions<TOOLS extends ToolSet>(
  state: FailureState,
  callerConditions?: StopCondition<TOOLS> | readonly StopCondition<TOOLS>[],
  uploads?: StepUploads,
): StopCondition<TOOLS> {
  const conditions: StopCondition<TOOLS>[] =
    callerConditions === undefined
      ? [isStepCount(1)]
      : typeof callerConditions === "function"
        ? [callerConditions]
        : [...callerConditions];
  return async ({ steps }) => {
    // Keep the SDK's parallel checks, but check for failed uploads last so a
    // rejection during an async caller condition stops the next model call.
    const results = await Promise.all(
      conditions.map((condition) => condition({ steps })),
    );
    return (
      state.failure !== undefined ||
      uploads?.failed === true ||
      results.some(Boolean)
    );
  };
}
