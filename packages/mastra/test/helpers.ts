import { createHash } from "node:crypto";
import type { InputProcessor } from "@mastra/core/processors";
import type { ToolHooks } from "@mastra/core/tools";
import { vi } from "vitest";

import type { MemoryReplayAgentBindings } from "../src/stateful-agent.js";
import type { RecordedStep } from "../src/step-recorder.js";
import type { RuntimeGenerateOptions } from "../src/types.js";

export const AGENT_ID = "018f0000-0000-7000-8000-000000000100";
export const REPLAY_ID = "018f0000-0000-7000-8000-000000000101";
export const ORIGINAL_SESSION_ID = "018f0000-0000-7000-8000-000000000102";
const REPLAY_JOB_ID = "018f0000-0000-7000-8000-000000000103";

export interface ApiCall {
  body: Record<string, unknown> | undefined;
  method: string;
  path: string;
}

export interface TestApiOptions {
  lookup?: (body: Record<string, unknown>) => unknown;
  replaySpec?: Record<string, unknown>;
}

export interface TestBlob {
  bytes: Uint8Array;
  id: string;
  media_type: string;
  sha256: string;
  size: number;
}

export interface TestApi {
  /** Stored blobs by id, deduplicated by content and media type as the server does. */
  blobs: Map<string, TestBlob>;
  /** How many blob uploads the API received. */
  blobUploads(): number;
  calls: ApiCall[];
  nodeBatches(sessionId?: string): Record<string, unknown>[][];
  sessionIds: string[];
}

function jsonResponse(value: unknown, status = 200): Response {
  return new Response(JSON.stringify(value), {
    headers: { "Content-Type": "application/json" },
    status,
  });
}

function sessionId(index: number): string {
  return `018f0000-0000-7000-8000-${String(index + 200).padStart(12, "0")}`;
}

function nodeId(index: number): string {
  return `018f0000-0000-7000-8001-${String(index + 300).padStart(12, "0")}`;
}

function blobId(index: number): string {
  return `018f0000-0000-7000-8002-${String(index + 400).padStart(12, "0")}`;
}

function blobMetadata(blob: TestBlob) {
  const { bytes: _bytes, ...metadata } = blob;
  return { ...metadata, created: "2026-01-01T00:00:00Z" };
}

export function installTestApi(options: TestApiOptions = {}): TestApi {
  const calls: ApiCall[] = [];
  const sessionIds: string[] = [];
  const blobs = new Map<string, TestBlob>();
  let nextNode = 0;
  const fetch = vi.fn<typeof globalThis.fetch>(async (input, init) => {
    const url = new URL(String(input));
    const method = init?.method ?? "GET";
    if (init?.body instanceof FormData) {
      calls.push({ body: undefined, method, path: url.pathname });
      if (method !== "POST" || url.pathname !== "/api/v1/blobs")
        throw new Error(`Unexpected request: ${method} ${url.pathname}`);
      const file = init.body.get("file") as Blob;
      const bytes = new Uint8Array(await file.arrayBuffer());
      const sha256 = createHash("sha256").update(bytes).digest("hex");
      const existing = [...blobs.values()].find(
        (blob) => blob.sha256 === sha256 && blob.media_type === file.type,
      );
      if (existing) return jsonResponse(blobMetadata(existing));
      const blob = {
        bytes,
        id: blobId(blobs.size),
        media_type: file.type,
        sha256,
        size: bytes.byteLength,
      };
      blobs.set(blob.id, blob);
      return jsonResponse(blobMetadata(blob), 201);
    }
    const body = init?.body
      ? (JSON.parse(String(init.body)) as Record<string, unknown>)
      : undefined;
    calls.push({ body, method, path: url.pathname });

    const blobPath = /^\/api\/v1\/blobs\/([^/]+)(\/content)?$/.exec(
      url.pathname,
    );
    if (method === "GET" && blobPath) {
      const blob = blobs.get(decodeURIComponent(blobPath[1] ?? ""));
      if (!blob) return jsonResponse({ detail: "Blob not found" }, 404);
      return blobPath[2]
        ? new Response(new Uint8Array(blob.bytes), {
            headers: { "Content-Type": blob.media_type },
          })
        : jsonResponse(blobMetadata(blob));
    }

    if (method === "POST" && url.pathname === "/api/v1/sessions") {
      const id = sessionId(sessionIds.length);
      sessionIds.push(id);
      return jsonResponse(
        { id, origin: "recorded", status: "in_progress" },
        201,
      );
    }
    if (method === "PATCH" && url.pathname.startsWith("/api/v1/sessions/")) {
      return jsonResponse({
        id: url.pathname.split("/").at(-1),
        origin: "recorded",
        status: body?.status ?? "in_progress",
      });
    }
    if (method === "POST" && url.pathname.endsWith("/nodes")) {
      const nodes = Array.isArray(body?.nodes) ? body.nodes : [];
      return jsonResponse(
        nodes.map((node) => ({
          id: nodeId(nextNode++),
          external_id: (node as Record<string, unknown>).external_id,
          node_type: (node as Record<string, unknown>).node_type,
          status: (node as Record<string, unknown>).status,
        })),
      );
    }
    if (method === "GET" && url.pathname === `/api/v1/replays/${REPLAY_ID}`) {
      return jsonResponse({
        job_id: REPLAY_JOB_ID,
        ...(options.replaySpec ?? {
          baseline_session_id: ORIGINAL_SESSION_ID,
          id: REPLAY_ID,
          override: null,
          status: "pending",
          tool_policy: { default: { type: "passthrough" }, tools: {} },
        }),
      });
    }
    if (method === "POST" && url.pathname.endsWith("/tool-lookup")) {
      return jsonResponse(options.lookup?.(body ?? {}) ?? { match: null });
    }
    throw new Error(`Unexpected request: ${method} ${url.pathname}`);
  });
  vi.stubGlobal("fetch", fetch);

  return {
    blobs,
    blobUploads: () =>
      calls.filter(
        (call) => call.method === "POST" && call.path === "/api/v1/blobs",
      ).length,
    calls,
    nodeBatches(selectedSessionId) {
      return calls
        .filter(
          (call) =>
            call.method === "POST" &&
            call.path.endsWith("/nodes") &&
            (selectedSessionId === undefined ||
              call.path.includes(selectedSessionId)),
        )
        .map((call) => call.body?.nodes as Record<string, unknown>[]);
    },
    sessionIds,
  };
}

/** Return the body of the latest update sent for `sessionId`. */
export function getLastSessionUpdate(calls: ApiCall[], sessionId: string) {
  return calls.findLast(
    (call) => call.method === "PATCH" && call.path.endsWith(sessionId),
  )?.body;
}

/** Return the body of the latest terminal update sent for `sessionId`. */
export function getFinalSessionUpdate(
  calls: ApiCall[],
  sessionId: string | undefined,
): Record<string, unknown> | undefined {
  return calls
    .filter(
      (call) =>
        call.method === "PATCH" &&
        call.path.endsWith(`/${sessionId}`) &&
        call.body?.status !== "in_progress",
    )
    .at(-1)?.body;
}

/** Install the test API while routing `data:` URLs through native fetch. */
export function installTestApiWithDataUrls(
  options: TestApiOptions = {},
): TestApi {
  const nativeFetch = globalThis.fetch;
  const api = installTestApi(options);
  const apiFetch = globalThis.fetch;
  // Mastra hands base64 file parts to the model as data: URLs it reads back.
  vi.stubGlobal("fetch", ((
    input: Parameters<typeof fetch>[0],
    init: Parameters<typeof fetch>[1],
  ) =>
    String(input).startsWith("data:")
      ? nativeFetch(input, init)
      : apiFetch(input, init)) as typeof fetch);
  return api;
}

/** Rebuild objects in PostgreSQL `jsonb` key order: shorter keys first, then bytes. */
export function jsonbOrder(value: unknown): unknown {
  if (Array.isArray(value)) return value.map(jsonbOrder);
  if (typeof value !== "object" || value === null) return value;
  return Object.fromEntries(
    Object.entries(value)
      .sort(
        ([left], [right]) =>
          Buffer.byteLength(left) - Buffer.byteLength(right) ||
          Buffer.compare(Buffer.from(left), Buffer.from(right)),
      )
      .map(([key, item]) => [key, jsonbOrder(item)]),
  );
}

/**
 * Resolve the attachment URL `select` reads from a message part, and send a
 * file part's bytes instead of its URL.
 */
export function createUrlResolvingProcessor(
  resolveFile: MemoryReplayAgentBindings["resolveFile"],
  select: (part: { type: string; text?: string; data?: unknown }) => unknown,
): InputProcessor {
  return {
    id: "url-attachments",
    async processInputStep({ messages }) {
      return {
        messages: await Promise.all(
          messages.map(async (message) => ({
            ...message,
            content: {
              ...message.content,
              parts: await Promise.all(
                message.content.parts.map(async (part) => {
                  const url = select(part);
                  if (url === undefined) return part;
                  const file = await resolveFile(url as string);
                  return part.type === "file"
                    ? {
                        ...part,
                        data: Buffer.from(file.bytes).toString("base64"),
                      }
                    : part;
                }),
              ),
            },
          })),
        ),
      };
    },
  };
}

/** Send each file part's bytes to the model while history keeps the URL. */
export function createAttachmentProcessor(
  resolveFile: MemoryReplayAgentBindings["resolveFile"],
): InputProcessor {
  return createUrlResolvingProcessor(resolveFile, (part) =>
    part.type === "file" && /^[a-z][a-z0-9+.-]*:\/\//i.test(String(part.data))
      ? String(part.data)
      : undefined,
  );
}

/** Build a synchronous ReadableStream that enqueues each item in `values`. */
export function createChunkStream(values: unknown[]): ReadableStream<unknown> {
  return new ReadableStream({
    start(controller) {
      for (const value of values) controller.enqueue(value);
      controller.close();
    },
  });
}

/** Drain a string ReadableStream into a single concatenated string. */
export async function readTextStream(stream: {
  getReader(): { read(): Promise<{ done: boolean; value?: string }> };
}): Promise<string> {
  let result = "";
  const reader = stream.getReader();
  while (true) {
    const next = await reader.read();
    if (next.done) return result;
    result += next.value ?? "";
  }
}

export function textStep(suffix = "one"): RecordedStep {
  return {
    content: [{ text: `text-${suffix}`, type: "text" }],
    finishReason: "stop",
    model: {
      modelId: `requested-runtime-${suffix}`,
      provider: "test-provider",
      version: "v2",
    },
    providerMetadata: { test: { suffix } },
    request: { body: { request: suffix } },
    response: {
      id: `response-${suffix}`,
      messages: [{ content: `response-${suffix}`, role: "assistant" }],
      modelId: `effective-${suffix}`,
      timestamp: new Date(0),
    },
    toolCalls: [],
    toolResults: [],
    usage: {
      inputTokens: 3,
      outputTokens: 2,
      totalTokens: 5,
    },
    warnings: [],
  } as unknown as RecordedStep;
}

export function toolStep(
  callId: string,
  toolName: string,
  args: unknown,
  result: unknown,
): RecordedStep {
  return {
    ...textStep("tool"),
    content: [],
    finishReason: "tool-calls",
    toolCalls: [{ payload: { args, toolCallId: callId, toolName } }],
    toolResults: [{ payload: { args, result, toolCallId: callId, toolName } }],
  } as unknown as RecordedStep;
}

export class FakeAgent {
  readonly calls: Array<{
    messages: unknown;
    options: RuntimeGenerateOptions;
  }> = [];
  readonly #run: (
    messages: unknown,
    options: RuntimeGenerateOptions,
  ) => Promise<unknown>;

  constructor(
    run?: (
      messages: unknown,
      options: RuntimeGenerateOptions,
    ) => Promise<unknown>,
  ) {
    this.#run =
      run ??
      (async (_messages, runOptions) => {
        await runOptions.onStepFinish?.(textStep());
        return { text: "done" };
      });
  }

  async generate(
    messages: unknown,
    options: RuntimeGenerateOptions = {},
  ): Promise<unknown> {
    this.calls.push({ messages, options });
    return this.#run(messages, options);
  }

  async getToolsForExecution(
    options: RuntimeGenerateOptions = {},
  ): Promise<Record<string, unknown>> {
    return Object.assign(
      {},
      options.clientTools,
      ...Object.values(
        (options.toolsets as
          | Record<string, Record<string, unknown>>
          | undefined) ?? {},
      ),
    );
  }

  async getDefaultOptions(): Promise<Record<string, unknown>> {
    return {};
  }

  async listConfiguredInputProcessors(): Promise<unknown[]> {
    return [];
  }

  async listTools(): Promise<Record<string, unknown>> {
    return {};
  }
}

export async function invokeTool(
  hooks: ToolHooks,
  {
    args,
    callId,
    execute,
    output,
    toolName,
  }: {
    args: unknown;
    callId: string;
    execute?: () => Promise<unknown> | unknown;
    output: unknown;
    toolName: string;
  },
): Promise<unknown> {
  const context = { toolCallId: callId };
  const decision = await hooks.beforeToolCall?.({
    context,
    input: args,
    toolName,
  });
  if (decision?.proceed === false) {
    return decision.output;
  }
  const actualOutput = execute ? await execute() : output;
  await hooks.afterToolCall?.({
    context,
    input: args,
    output: actualOutput,
    toolName,
  });
  return actualOutput;
}

/** The final replay state of every session, in creation order. */
export function getSessionOutcomes(api: TestApi): string[] {
  const created = api.calls.filter(
    (call) => call.method === "POST" && call.path === "/api/v1/sessions",
  );
  return api.sessionIds.map((id, index) => {
    const initial = created[index]?.body?.metadata as
      | Record<string, unknown>
      | undefined;
    // A setup failure reports its own session after the native answer.
    if (initial?.mastra_replay_state === "ineligible") return "setup-failure";
    const update = api.calls
      .filter(
        (call) =>
          call.method === "PATCH" &&
          call.path.endsWith(id) &&
          call.body?.status !== "in_progress",
      )
      .at(-1);
    if (!update) return "pending";
    const metadata = update.body?.metadata as
      | Record<string, unknown>
      | undefined;
    const reason =
      metadata?.mastra_replay_state === "ineligible"
        ? `/${String(metadata.mastra_replay_reason)}`
        : "";
    return `${String(update.body?.status)}/${String(metadata?.mastra_replay_state)}${reason}`;
  });
}
