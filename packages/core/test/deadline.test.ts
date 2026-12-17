import { describe, expect, it, vi } from "vitest";
import { withDeadline } from "../src/deadline.js";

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

  it("returns timedOut and ignores late fulfillments after the deadline", async () => {
    vi.useFakeTimers();
    try {
      let resolveLate!: (value: string) => void;
      const pending = new Promise<string>((resolve) => {
        resolveLate = resolve;
      });
      const outcomePromise = withDeadline(pending, 50);
      await vi.advanceTimersByTimeAsync(50);

      expect(await outcomePromise).toEqual({ timedOut: true });
      resolveLate("late value");
      await Promise.resolve();
    } finally {
      vi.useRealTimers();
    }
  });
});
