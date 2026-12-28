export type DeadlineOutcome<T> =
  | { readonly timedOut: false; readonly value: T }
  | { readonly timedOut: true };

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
