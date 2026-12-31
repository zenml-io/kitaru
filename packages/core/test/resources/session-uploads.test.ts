import { afterEach, describe, expect, it, vi } from "vitest";

import {
  KitaruClient,
  type RenewableCredentialProvider,
  type SessionNodeBatchRequest,
} from "../../src/index.js";

const SESSION_ID = "018f0000-0000-7000-8000-000000000001";
const PARSE_ERROR = "There was an error parsing the body";

function createBatch(inputs = "é".repeat(32 * 1024)): SessionNodeBatchRequest {
  return {
    nodes: [
      {
        attributes: {},
        external_id: "call-1",
        inputs,
        name: "model_request",
        node_type: "llm_call",
        outputs: null,
        status: "completed",
      },
    ],
  };
}

function createClient(credentialProvider?: RenewableCredentialProvider) {
  const fetch = vi.fn<typeof globalThis.fetch>(async () => Response.json([]));
  const client = new KitaruClient({
    apiUrl: "https://api.example",
    credentialProvider,
    fetch,
  });
  return { client, fetch };
}

afterEach(() => {
  vi.unstubAllGlobals();
});

describe("session node uploads", () => {
  it("uses the original wire format above the server's decoded gzip limit", async () => {
    const { client, fetch } = createClient();
    await client.upsertSessionNodes(
      SESSION_ID,
      createBatch("x".repeat(8 * 1024 * 1024)),
    );
    expect(fetch.mock.calls[0]?.[1]?.headers).not.toHaveProperty(
      "Content-Encoding",
    );
  });

  it("gzips the original JSON starting at 64 KiB of UTF-8 bytes", async () => {
    const { client, fetch } = createClient();
    const padding =
      64 * 1024 - new Blob([JSON.stringify(createBatch("é"))]).size;
    const small = createBatch(`é${"x".repeat(padding - 1)}`);
    const large = createBatch(`é${"x".repeat(padding)}`);

    await client.sessions.upsertNodes(SESSION_ID, small);
    await client.sessions.upsertNodes(SESSION_ID, large);

    const plain = fetch.mock.calls[0]?.[1];
    expect(plain?.headers).not.toHaveProperty("Content-Encoding");
    expect(plain?.body).toBe(JSON.stringify(small));
    const compressed = fetch.mock.calls[1]?.[1];
    expect(compressed?.headers).toMatchObject({
      "Content-Type": "application/json",
      "Content-Encoding": "gzip",
    });
    const gzip = await new Response(compressed?.body).blob();
    expect(gzip.size).toBeLessThan(64 * 1024);
    const stream = gzip.stream().pipeThrough(new DecompressionStream("gzip"));
    expect(await new Response(stream).text()).toBe(JSON.stringify(large));
  });

  it("reuses the compressed body and key across renewal and a network retry", async () => {
    const { client, fetch } = createClient({
      getCredential: async () => ({
        identity: "user",
        generation: 1,
        token: "old",
      }),
      renewCredential: async () => ({
        identity: "user",
        generation: 2,
        token: "new",
      }),
    });
    fetch
      .mockResolvedValueOnce(new Response(null, { status: 401 }))
      .mockRejectedValueOnce(new TypeError("network failed"));

    await client.upsertSessionNodes(SESSION_ID, createBatch());

    expect(fetch).toHaveBeenCalledTimes(3);
    const initial = fetch.mock.calls[0]?.[1];
    const key = new Headers(initial?.headers).get("Idempotency-Key");
    expect(key).toBeTruthy();
    for (const [index, [, init]] of fetch.mock.calls.entries()) {
      expect(init?.headers).toMatchObject({
        Authorization: index === 0 ? "Bearer old" : "Bearer new",
        "Content-Encoding": "gzip",
        "Idempotency-Key": key,
      });
      expect(init?.body).toBe(initial?.body);
    }
  });

  it.each([400, 415])(
    "resends the original JSON after an old server rejects gzip with %i",
    async (status) => {
      const { client, fetch } = createClient();
      fetch.mockResolvedValueOnce(
        status === 415
          ? new Response(null, { status })
          : Response.json({ detail: PARSE_ERROR }, { status }),
      );
      const batch = createBatch();
      const json = JSON.stringify(batch);
      const upload = client.sessions.upsertNodes(SESSION_ID, batch);
      batch.nodes.length = 0;
      await upload;

      expect(fetch).toHaveBeenCalledTimes(2);
      const first = fetch.mock.calls[0]?.[1];
      expect(first?.headers).toHaveProperty("Content-Encoding", "gzip");
      const fallback = fetch.mock.calls[1]?.[1];
      expect(fallback?.body).toBe(json);
      expect(fallback?.headers).not.toHaveProperty("Content-Encoding");
      expect(fallback?.headers).toMatchObject({
        "Content-Type": "application/json",
        "Idempotency-Key": new Headers(first?.headers).get("Idempotency-Key"),
      });
    },
  );

  it("preserves the remaining retry budget when switching to plain JSON", async () => {
    const { client, fetch } = createClient();
    fetch
      .mockResolvedValueOnce(new Response(null, { status: 503 }))
      .mockResolvedValueOnce(new Response(null, { status: 415 }))
      .mockResolvedValueOnce(new Response(null, { status: 503 }));

    await expect(
      client.sessions.upsertNodes(SESSION_ID, createBatch()),
    ).rejects.toMatchObject({ status: 503 });

    expect(
      fetch.mock.calls.map(([, init]) =>
        new Headers(init?.headers).get("Content-Encoding"),
      ),
    ).toEqual(["gzip", "gzip", null]);
  });

  it.each([
    { status: 400, detail: `${PARSE_ERROR} ` },
    { status: 400, detail: [{ msg: PARSE_ERROR }] },
    { status: 413, detail: PARSE_ERROR },
    { status: 503, detail: "unavailable" },
  ])(
    "keeps gzip on other failures ($status, $detail)",
    async ({ status, detail }) => {
      const { client, fetch } = createClient();
      fetch.mockImplementation(async () =>
        Response.json({ detail }, { status }),
      );

      await expect(
        client.sessions.upsertNodes(SESSION_ID, createBatch()),
      ).rejects.toMatchObject({ status });

      expect(fetch).toHaveBeenCalledTimes(status === 503 ? 2 : 1);
      for (const [, init] of fetch.mock.calls) {
        expect(init?.headers).toHaveProperty("Content-Encoding", "gzip");
      }
    },
  );

  it("keeps the plain JSON when gzip is unavailable or saves no bytes", async () => {
    const { client, fetch } = createClient();
    const batch = createBatch();
    vi.stubGlobal("CompressionStream", undefined);
    await client.sessions.upsertNodes(SESSION_ID, batch);
    vi.stubGlobal(
      "CompressionStream",
      class extends TransformStream {
        constructor() {
          super({});
        }
      },
    );
    await client.sessions.upsertNodes(SESSION_ID, batch);

    for (const [, init] of fetch.mock.calls) {
      expect(init?.headers).not.toHaveProperty("Content-Encoding");
      expect(init?.body).toBe(JSON.stringify(batch));
    }
  });

  it("cancels the upload during compression without sending any bytes", async () => {
    const { client, fetch } = createClient();
    const controller = new AbortController();
    const upload = client.sessions.upsertNodes(SESSION_ID, createBatch(), {
      signal: controller.signal,
    });
    controller.abort();

    await expect(upload).rejects.toMatchObject({ kind: "canceled" });
    expect(fetch).not.toHaveBeenCalled();
  });
});
