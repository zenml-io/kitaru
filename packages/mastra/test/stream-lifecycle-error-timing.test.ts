import { KitaruClient } from "@zenml-io/kitaru";
import { afterEach, describe, expect, it, vi } from "vitest";

import { KitaruAgent } from "../src/index.js";
import { streamWithRecording } from "../src/stream-recording.js";
import type { RuntimeStreamOptions } from "../src/types.js";
import { AGENT_ID, FakeAgent, installTestApi, textStep } from "./helpers.js";

afterEach(() => {
  vi.unstubAllGlobals();
  vi.restoreAllMocks();
});

describe("stream lifecycle error timing", () => {
  it("records failure when onError arrives while onFinish is still draining uploads", async () => {
    vi.useFakeTimers();
    try {
      const api = installTestApi();
      const baseFetch = globalThis.fetch;
      let stepUploadArrived!: () => void;
      const onStepUploadArrived = new Promise<void>((resolve) => {
        stepUploadArrived = resolve;
      });
      let releaseStepUpload!: () => void;
      const stepUploadGate = new Promise<void>((resolve) => {
        releaseStepUpload = resolve;
      });
      let nodePostCount = 0;
      vi.stubGlobal(
        "fetch",
        vi.fn<typeof globalThis.fetch>(async (input, init) => {
          const url = new URL(String(input));
          if (
            (init?.method ?? "GET") === "POST" &&
            url.pathname.endsWith("/nodes")
          ) {
            nodePostCount += 1;
            if (nodePostCount === 2) {
              stepUploadArrived();
              await stepUploadGate;
            }
          }
          return baseFetch(input, init);
        }),
      );

      let finishHookRan!: () => void;
      const onFinishHookRan = new Promise<void>((resolve) => {
        finishHookRan = resolve;
      });
      const agent = Object.assign(new FakeAgent(), {
        async stream(_messages: unknown, options: RuntimeStreamOptions = {}) {
          await options.onStepFinish?.(textStep("hello"));
          await onStepUploadArrived;
          const finish = options.onFinish?.({ text: "hello" });
          await onFinishHookRan;
          // Let onFinish enter complete() -> finalize() and suspend on the gated upload.
          await Promise.resolve();
          await Promise.resolve();
          await options.onError?.({ error: new Error("late stream error") });
          await vi.advanceTimersByTimeAsync(300);
          releaseStepUpload();
          await finish;
          return { text: "hello" };
        },
      });

      const recorded = new KitaruAgent(agent, {
        agentId: AGENT_ID,
        apiUrl: "https://api.example",
        requestedModelId: "lifecycle-model",
      });
      await recorded.stream("hello", {
        onFinish: () => {
          finishHookRan();
        },
      });

      expect(api.calls.at(-1)?.body).toMatchObject({
        error: "Mastra stream failed",
        status: "failed",
      });
    } finally {
      vi.useRealTimers();
    }
  });

  it("marks native state as failed when a tripwire first surfaces in onFinish", async () => {
    const api = installTestApi();
    const client = new KitaruClient({
      apiKey: "fixture",
      apiUrl: "https://api.example",
    });
    const agent = Object.assign(new FakeAgent(), {
      async stream(_messages: unknown, options: RuntimeStreamOptions = {}) {
        await options.onFinish?.({
          text: "",
          tripwire: { reason: "Blocked at finish" },
        });
        return { text: "" };
      },
    });

    await streamWithRecording({
      adapterVersion: "0.0.0-test",
      agent,
      callerMessages: "hello",
      callerOptions: {},
      client,
      options: {
        agentId: AGENT_ID,
        apiUrl: "https://api.example",
        requestedModelId: "tripwire-model",
      },
      replay: {
        effectiveInput: "hello",
        effectiveRuntimeInput: "hello",
        spec: undefined,
      },
      replayInput: "hello",
      requestedModelId: "tripwire-model",
      sessionName: "tripwire-finish",
      startedAt: "2026-01-01T00:00:00.000Z",
      stateful: {
        input: "hello",
        initialize: () => {},
        takeRequest: () => undefined,
        finish: async () => "hello",
        release: async () => {},
      },
    });

    await vi.waitFor(() => {
      const patch = api.calls.find(
        (call) => call.method === "PATCH" && call.body?.status === "failed",
      );
      expect(patch?.body).toMatchObject({
        status: "failed",
        metadata: {
          mastra_native_state: "failed",
        },
      });
    });
  });
});
