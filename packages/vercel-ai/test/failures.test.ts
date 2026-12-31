import { isStepCount, jsonSchema, tool } from "ai";
import { MockLanguageModelV4 } from "ai/test";
import { describe, expect, it, vi } from "vitest";

import {
  createKitaruGenerateText,
  createKitaruToolLoopAgent,
} from "../src/index.js";
import { AGENT_ID, FakeClient, TEST_USAGE, toolResponse } from "./helpers.js";

const EMPTY_INPUT = jsonSchema<Record<string, never>>({
  additionalProperties: false,
  properties: {},
  type: "object",
});

function holdFirstStep(client: FakeClient, error?: Error): () => void {
  const upsert = client.upsertSessionNodes.bind(client);
  let release!: () => void;
  const blocked = new Promise<void>((resolve) => {
    release = resolve;
  });
  vi.spyOn(client, "upsertSessionNodes").mockImplementation(
    async (id, batch) => {
      const result = await upsert(id, batch);
      if (client.nodeBatches.length === 2) {
        await blocked;
        if (error) throw error;
      }
      return result;
    },
  );
  return release;
}

describe("queued step uploads", () => {
  it.each([
    { api: "generateText", outcome: "success" },
    { api: "agent", outcome: "success" },
    { api: "generateText", outcome: "upload failure" },
    { api: "agent", outcome: "upload failure" },
  ])(
    "$api runs ahead of uploads and drains them on $outcome",
    async ({ api, outcome }) => {
      const client = new FakeClient();
      const failure =
        outcome === "success" ? undefined : new Error("late upload failure");
      const release = holdFirstStep(client, failure);
      const output = { count: 0 };
      const onStepEnd = vi.fn(() => {
        output.count++;
      });
      const options = { agentId: AGENT_ID, client, environment: {} };
      const settings = {
        model: new MockLanguageModelV4({
          doGenerate: [
            toolResponse([{ id: "call", name: "work" }]),
            toolResponse([{ id: "call", name: "work" }]),
            toolResponse([
              { id: "call", name: "review", input: '{"ticket":9}' },
            ]),
          ],
        }),
        onStepEnd,
        stopWhen: isStepCount(3),
        tools: {
          review: tool({
            inputSchema: jsonSchema<{ ticket: number }>({ type: "object" }),
          }),
          work: tool({ execute: async () => output, inputSchema: EMPTY_INPUT }),
        },
      };
      const pending =
        api === "agent"
          ? createKitaruToolLoopAgent(settings, options).generate({
              prompt: "go",
            })
          : createKitaruGenerateText(options)({ ...settings, prompt: "go" });
      const completion = failure
        ? expect(pending).rejects.toBe(failure)
        : expect(pending).resolves.toHaveProperty("steps.length", 3);
      try {
        await vi.waitFor(() => expect(onStepEnd).toHaveBeenCalledTimes(3));
        expect(client.nodeBatches).toHaveLength(2);
        expect(client.updated).toHaveLength(0);
      } finally {
        release();
        await completion;
      }

      expect(
        client.nodeBatches.map(({ nodes }) => nodes[0]?.node_type),
      ).toEqual(["span", "llm_call", "llm_call", "llm_call", "span"]);
      for (const [index, { nodes }] of client.nodeBatches
        .slice(1, 3)
        .entries()) {
        expect(nodes[1]).toMatchObject({
          external_id: "call",
          outputs: { count: index },
          parent_external_id: nodes[0]?.external_id,
          started_at: expect.any(String),
        });
      }
      // The third tool has no local execute function and reuses the call id.
      expect(client.nodeBatches[3]?.nodes[1]).toMatchObject({
        inputs: { ticket: 9 },
        outputs: null,
        tool_name: "review",
      });
      expect(client.updated.at(-1)?.status).toBe(
        failure ? "failed" : "completed",
      );
      expect(client.updated.at(-1)?.error).toBe(failure?.message);
    },
  );

  it("keeps a provider failure primary when an earlier upload rejects during cleanup", async () => {
    const client = new FakeClient();
    const release = holdFirstStep(client, new Error("late upload failure"));
    const primary = new Error("provider unavailable");
    const model = new MockLanguageModelV4({
      doGenerate: vi
        .fn()
        .mockResolvedValueOnce(toolResponse([{ id: "call", name: "work" }]))
        .mockRejectedValueOnce(primary),
    });
    const generate = createKitaruGenerateText({
      agentId: AGENT_ID,
      client,
      environment: {},
    });
    const completion = expect(
      generate({
        model,
        prompt: "go",
        stopWhen: isStepCount(2),
        tools: {
          work: tool({ execute: async () => "done", inputSchema: EMPTY_INPUT }),
        },
      }),
    ).rejects.toBe(primary);
    try {
      await vi.waitFor(() => expect(model.doGenerateCalls).toHaveLength(2));
      expect(client.updated).toHaveLength(0);
    } finally {
      release();
      await completion;
    }
    expect(client.nodeBatches[2]?.nodes[0]).toMatchObject({
      error: primary.message,
      node_type: "llm_call",
      status: "failed",
    });
    expect(client.updated.at(-1)?.error).toBe(primary.message);
  });
});

describe("adapter failures", () => {
  it("records a failed model call after the provider invocation starts", async () => {
    const client = new FakeClient();
    const providerError = new Error("provider unavailable");
    const onStart = vi.fn();
    const model = new MockLanguageModelV4({
      doGenerate: async () => {
        throw providerError;
      },
      modelId: "failed-model",
      provider: "failed-provider.v4",
    });
    const generate = createKitaruGenerateText({
      agentId: AGENT_ID,
      client,
      environment: {},
    });

    await expect(
      generate({ model, onLanguageModelCallStart: onStart, prompt: "go" }),
    ).rejects.toBe(providerError);

    expect(onStart).toHaveBeenCalledOnce();
    expect(model.doGenerateCalls).toHaveLength(1);
    const llmNodes = client.nodeBatches
      .flatMap((batch) => batch.nodes)
      .filter((node) => node.node_type === "llm_call");
    expect(llmNodes).toHaveLength(1);
    expect(llmNodes).toContainEqual(
      expect.objectContaining({
        error: "provider unavailable",
        model: "failed-model",
        model_provider: "failed-provider",
        node_type: "llm_call",
        status: "failed",
      }),
    );
    expect(client.updated.at(-1)?.status).toBe("failed");
  });

  it("stops the next model call when step recording fails", async () => {
    const client = new FakeClient({
      failNodeBatch: (batch) =>
        batch.nodes.some((node) => node.node_type === "llm_call"),
    });
    const model = new MockLanguageModelV4({
      doGenerate: [
        toolResponse([{ id: "call-1", name: "work" }]),
        {
          content: [{ text: "must not run", type: "text" }],
          finishReason: { raw: "stop", unified: "stop" },
          usage: TEST_USAGE,
          warnings: [],
        },
      ],
    });
    const generate = createKitaruGenerateText({
      agentId: AGENT_ID,
      client,
      environment: {},
    });

    await expect(
      generate({
        model,
        prompt: "go",
        stopWhen: () => false,
        tools: {
          work: tool({ execute: async () => "done", inputSchema: EMPTY_INPUT }),
        },
      }),
    ).rejects.toThrow("node upload failed");
    expect(model.doGenerateCalls).toHaveLength(1);
  });

  it("keeps the first Kitaru failure when cleanup also fails", async () => {
    const client = new FakeClient({
      failNodeBatch: (batch) =>
        batch.nodes.some((node) => node.node_type === "llm_call"),
      updateFails: true,
    });
    const generate = createKitaruGenerateText({
      agentId: AGENT_ID,
      client,
      environment: {},
    });

    await expect(
      generate({
        model: new MockLanguageModelV4({
          doGenerate: {
            content: [{ text: "done", type: "text" }],
            finishReason: { raw: "stop", unified: "stop" },
            usage: TEST_USAGE,
            warnings: [],
          },
        }),
        prompt: "go",
      }),
    ).rejects.toThrow("node upload failed");
  });

  it("does not retry or roll back a completed passthrough side effect", async () => {
    const client = new FakeClient({
      failNodeBatch: (batch) =>
        batch.nodes.some((node) => node.node_type === "llm_call"),
    });
    let mutations = 0;
    const generate = createKitaruGenerateText({
      agentId: AGENT_ID,
      client,
      environment: {},
    });

    await expect(
      generate({
        maxRetries: 9,
        model: new MockLanguageModelV4({
          doGenerate: toolResponse([{ id: "call-1", name: "mutate" }]),
        }),
        prompt: "go",
        tools: {
          mutate: tool({
            execute: async () => {
              mutations += 1;
              return "committed";
            },
            inputSchema: EMPTY_INPUT,
          }),
        },
      }),
    ).rejects.toThrow("node upload failed");
    expect(mutations).toBe(1);
  });
});
