import { describe, expect, it, vi } from "vitest";
import { withAbortDeadline, withDeadline } from "../src/deadline.js";

describe("withDeadline", () => {
  it("returns the value and clears its timer when the operation finishes in time", async () => {
    vi.useFakeTimers();
    try {
      const result = await withDeadline(Promise.resolve("ok"), 1_000);
      expect(result).toEqual({ timedOut: false, value: "ok" });
      expect(vi.getTimerCount()).toBe(0);
    } finally {
      vi.useRealTimers();
    }
  });

  it("propagates rejections before the deadline and clears its timer", async () => {
    vi.useFakeTimers();
    try {
      const failure = new Error("boom");
      await expect(withDeadline(Promise.reject(failure), 1_000)).rejects.toBe(
        failure,
      );
      expect(vi.getTimerCount()).toBe(0);
    } finally {
      vi.useRealTimers();
    }
  });

  it("returns timedOut and ignores late rejections after the deadline", async () => {
    vi.useFakeTimers();
    try {
      let rejectLate!: (error: Error) => void;
      const pending = new Promise<string>((_resolve, reject) => {
        rejectLate = reject;
      });
      const outcomePromise = withDeadline(pending, 50);
      await vi.advanceTimersByTimeAsync(50);

      expect(await outcomePromise).toEqual({ timedOut: true });
      rejectLate(new Error("late failure"));
      await Promise.resolve();
    } finally {
      vi.useRealTimers();
    }
  });
});

describe("withAbortDeadline", () => {
  it("aborts as timed out when timeoutMs elapses and cleans up", async () => {
    vi.useFakeTimers();
    try {
      const caller = new AbortController();
      let seenTimedOut = false;
      let seenCanceled = false;

      const run = withAbortDeadline(
        { signal: caller.signal, timeoutMs: 100 },
        (deadline) =>
          new Promise<void>((resolve) => {
            deadline.signal.addEventListener(
              "abort",
              () => {
                seenTimedOut = deadline.isTimedOut();
                seenCanceled = deadline.isCanceledByCaller();
                resolve();
              },
              { once: true },
            );
          }),
      );

      await vi.advanceTimersByTimeAsync(100);
      await run;

      expect(seenTimedOut).toBe(true);
      expect(seenCanceled).toBe(false);
      expect(vi.getTimerCount()).toBe(0);
    } finally {
      vi.useRealTimers();
    }
  });

  it("aborts as canceled when the caller signal aborts first", async () => {
    vi.useFakeTimers();
    try {
      const caller = new AbortController();
      const reason = new Error("stop");
      let seenTimedOut = false;
      let seenCanceled = false;
      let seenReason: unknown;

      const run = withAbortDeadline(
        { signal: caller.signal, timeoutMs: 1_000 },
        (deadline) =>
          new Promise<void>((resolve) => {
            deadline.signal.addEventListener(
              "abort",
              () => {
                seenTimedOut = deadline.isTimedOut();
                seenCanceled = deadline.isCanceledByCaller();
                seenReason = deadline.signal.reason;
                resolve();
              },
              { once: true },
            );
          }),
      );

      caller.abort(reason);
      await run;

      expect(seenCanceled).toBe(true);
      expect(seenTimedOut).toBe(false);
      expect(seenReason).toBe(reason);
      expect(vi.getTimerCount()).toBe(0);
    } finally {
      vi.useRealTimers();
    }
  });

  it("handles an already-aborted caller signal without scheduling a timer", async () => {
    vi.useFakeTimers();
    try {
      const caller = new AbortController();
      caller.abort("already stopped");

      await withAbortDeadline(
        { signal: caller.signal, timeoutMs: 1_000 },
        async (deadline) => {
          expect(deadline.signal.aborted).toBe(true);
          expect(deadline.isCanceledByCaller()).toBe(true);
          expect(deadline.isTimedOut()).toBe(false);
          expect(deadline.signal.reason).toBe("already stopped");
          expect(vi.getTimerCount()).toBe(0);
        },
      );
    } finally {
      vi.useRealTimers();
    }
  });
});
