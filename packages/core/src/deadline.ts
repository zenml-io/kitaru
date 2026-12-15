export type DeadlineOutcome<T> =
  | { readonly timedOut: false; readonly value: T }
  | { readonly timedOut: true };

export interface AbortDeadlineOptions {
  readonly signal?: AbortSignal;
  readonly timeoutMs: number;
}

export interface AbortDeadline {
  readonly signal: AbortSignal;
  isCanceledByCaller(): boolean;
  isTimedOut(): boolean;
}

/**
 * Race `operation` against `timeoutMs`, returning a typed outcome and clearing
 * the timer as soon as either side settles.
 *
 * Rejections from `operation` before the deadline propagate unchanged; late
 * settlements after a timeout are ignored so abandoned promises do not trigger
 * unhandled rejections.
 */
export function withDeadline<T>(
  operation: Promise<T>,
  timeoutMs: number,
): Promise<DeadlineOutcome<T>> {
  return new Promise<DeadlineOutcome<T>>((resolve, reject) => {
    let settled = false;
    const timer = setTimeout(() => {
      if (settled) return;
      settled = true;
      resolve({ timedOut: true });
    }, timeoutMs);
    operation.then(
      (value) => {
        if (settled) return;
        settled = true;
        clearTimeout(timer);
        resolve({ timedOut: false, value });
      },
      (error: unknown) => {
        if (settled) return;
        settled = true;
        clearTimeout(timer);
        reject(error);
      },
    );
  });
}

/**
 * Run `operation` with a scoped `AbortSignal` that aborts after `timeoutMs` or
 * when `options.signal` aborts. Clears the timer and caller listener when the
 * callback settles.
 */
export async function withAbortDeadline<T>(
  options: AbortDeadlineOptions,
  operation: (deadline: AbortDeadline) => Promise<T>,
): Promise<T> {
  const controller = new AbortController();
  const callerSignal = options.signal;
  let canceledByCaller = callerSignal?.aborted ?? false;
  let timedOut = false;

  const onCallerAbort = () => {
    if (controller.signal.aborted) return;
    canceledByCaller = true;
    controller.abort(callerSignal?.reason);
  };

  let timer: ReturnType<typeof setTimeout> | undefined;
  if (canceledByCaller) {
    controller.abort(callerSignal?.reason);
  } else {
    callerSignal?.addEventListener("abort", onCallerAbort, { once: true });
    timer = setTimeout(() => {
      if (controller.signal.aborted) return;
      timedOut = true;
      controller.abort();
    }, options.timeoutMs);
  }

  const deadline: AbortDeadline = {
    isCanceledByCaller: () => canceledByCaller,
    isTimedOut: () => timedOut,
    signal: controller.signal,
  };

  try {
    return await operation(deadline);
  } finally {
    if (timer !== undefined) {
      clearTimeout(timer);
    }
    callerSignal?.removeEventListener("abort", onCallerAbort);
  }
}
