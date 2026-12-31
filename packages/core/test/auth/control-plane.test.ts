import { afterEach, describe, expect, it, vi } from "vitest";

import { createStaticCredentialProvider } from "../../src/auth/index.js";
import { KitaruClient } from "../../src/client.js";
import { createKitaruClient } from "../../src/node/index.js";

const apiUrl = "https://api.example/base";
const apiKey = "ZENPROKEY_example";
const login = `${apiUrl}/api/v1/login`;
const accountUrl = `${apiUrl}/api/v1/accounts/me`;
const account = {
  id: "018f0000-0000-7000-8000-000000000001",
  name: "alice",
  active: true,
  is_admin: false,
  is_service_account: false,
  metadata: {},
};

function tokenResponse(token: string): Response {
  return Response.json({
    access_token: token,
    token_type: "bearer",
    expires_in: 3600,
  });
}

function bearer(init?: RequestInit): string | null {
  return new Headers(init?.headers).get("Authorization");
}

afterEach(() => {
  vi.useRealTimers();
  vi.unstubAllGlobals();
  vi.unstubAllEnvs();
});

describe("Control Plane API keys", () => {
  it("exchanges lazily at the configured server and shares one session across requests", async () => {
    vi.stubGlobal("process", undefined);
    const fetch = vi.fn<typeof globalThis.fetch>(async (url) => {
      if (url === login) return tokenResponse("local");
      if (url === `${apiUrl}/api/v1/info`) {
        return Response.json({ version: "test", auth_scheme: "control_plane" });
      }
      return Response.json(account);
    });
    const client = new KitaruClient({
      apiUrl: "https://API.example:443/base/",
      apiKey,
      credentialProvider: () => "ignored",
      fetch,
    });
    await client.info.get();
    expect(fetch).toHaveBeenCalledOnce();
    expect(bearer(fetch.mock.calls[0]?.[1])).toBeNull();

    await Promise.all([
      client.accounts.getCurrent(),
      client.accounts.getCurrent(),
    ]);
    await client.accounts.getCurrent();
    expect(
      fetch.mock.calls.slice(1).map(([url, init]) => [url, bearer(init)]),
    ).toEqual([
      [login, `Bearer ${apiKey}`],
      [accountUrl, "Bearer local"],
      [accountUrl, "Bearer local"],
      [accountUrl, "Bearer local"],
    ]);
    const exchange = fetch.mock.calls[1]?.[1];
    expect(exchange).toMatchObject({
      credentials: "omit",
      method: "POST",
      redirect: "manual",
    });
    expect(String(exchange?.body)).toBe("grant_type=control-plane");
    expect(new Headers(exchange?.headers).get("Content-Type")).toMatch(
      /^application\/x-www-form-urlencoded/,
    );
  });

  it("refreshes environment keys once at the Python client's expiry threshold", async () => {
    vi.useFakeTimers({ toFake: ["Date"] });
    vi.stubEnv("KITARU_API_TOKEN", undefined);
    vi.stubEnv("KITARU_API_KEY", apiKey);
    let exchanges = 0;
    const fetch = vi.fn<typeof globalThis.fetch>(async (url) =>
      url === login
        ? tokenResponse(`jwt-${++exchanges}`)
        : Response.json(account),
    );
    const client = new KitaruClient({ apiUrl, fetch });
    await client.accounts.getCurrent();
    vi.setSystemTime(Date.now() + 3_419_999);
    await client.accounts.getCurrent();
    vi.setSystemTime(Date.now() + 1);
    await Promise.all([
      client.accounts.getCurrent(),
      client.accounts.getCurrent(),
    ]);
    expect(fetch.mock.calls.map(([, init]) => bearer(init))).toEqual([
      `Bearer ${apiKey}`,
      "Bearer jwt-1",
      "Bearer jwt-1",
      `Bearer ${apiKey}`,
      "Bearer jwt-2",
      "Bearer jwt-2",
    ]);
  });

  it("renews once for simultaneous and late 401s and stops after the retry", async () => {
    let exchanges = 0;
    let finishLate: ((response: Response) => void) | undefined;
    const late = new Promise<Response>((resolve) => {
      finishLate = resolve;
    });
    const fetch = vi.fn<typeof globalThis.fetch>(async (url, init) => {
      if (url === login) return tokenResponse(`jwt-${++exchanges}`);
      if (bearer(init) === "Bearer jwt-1" && fetch.mock.calls.length === 2) {
        return late;
      }
      return Response.json({ detail: "no" }, { status: 401 });
    });
    const client = await createKitaruClient({
      apiUrl,
      environment: { KITARU_API_KEY: apiKey },
      fetch,
    });
    const attempts = [
      client.accounts.getCurrent(),
      client.accounts.getCurrent(),
      client.accounts.getCurrent(),
    ];
    await Promise.all(
      attempts
        .slice(1)
        .map((attempt) =>
          expect(attempt).rejects.toMatchObject({ status: 401 }),
        ),
    );
    finishLate?.(new Response(null, { status: 401 }));
    await expect(attempts[0]).rejects.toMatchObject({ status: 401 });
    expect(exchanges).toBe(2);
    expect(fetch.mock.calls.filter(([url]) => url === accountUrl)).toHaveLength(
      6,
    );
  });

  it("retries initial and renewal logins without consuming a node write retry", async () => {
    vi.useFakeTimers();
    const unavailable = () => new Response(null, { status: 503 });
    const fetch = vi
      .fn<typeof globalThis.fetch>()
      .mockResolvedValueOnce(unavailable())
      .mockResolvedValueOnce(tokenResponse("stale"))
      .mockResolvedValueOnce(new Response(null, { status: 401 }))
      .mockResolvedValueOnce(unavailable())
      .mockResolvedValueOnce(tokenResponse("fresh"))
      .mockResolvedValueOnce(unavailable())
      .mockResolvedValueOnce(Response.json([]));
    const client = new KitaruClient({ apiUrl, apiKey, fetch });
    await Promise.all([
      expect(
        client.sessions.upsertNodes("session", { nodes: [] }),
      ).resolves.toEqual([]),
      vi.runAllTimersAsync(),
    ]);

    const calls = fetch.mock.calls.map(
      ([url, init]) =>
        [
          url,
          bearer(init),
          new Headers(init?.headers).get("Idempotency-Key"),
        ] as const,
    );
    const nodesUrl = `${apiUrl}/api/v1/sessions/session/nodes`;
    const keys = calls.map(([, , key]) => key);
    const [initial, , writeKey, renewal] = keys;
    expect(keys).not.toContain(null);
    expect(new Set(keys).size).toBe(3);
    expect(calls).toEqual([
      [login, `Bearer ${apiKey}`, initial],
      [login, `Bearer ${apiKey}`, initial],
      [nodesUrl, "Bearer stale", writeKey],
      [login, `Bearer ${apiKey}`, renewal],
      [login, `Bearer ${apiKey}`, renewal],
      [nodesUrl, "Bearer fresh", writeKey],
      [nodesUrl, "Bearer fresh", writeKey],
    ]);
  });

  it.each([408, 429, 502, 503, 504])(
    "retries a dropped connection and HTTP %i with one shared login",
    async (status) => {
      vi.useFakeTimers();
      const fetch = vi
        .fn<typeof globalThis.fetch>()
        .mockRejectedValueOnce(new TypeError(apiKey))
        .mockResolvedValueOnce(new Response(null, { status }))
        .mockResolvedValueOnce(tokenResponse("fresh"))
        .mockImplementation(async () => Response.json(account));
      const client = new KitaruClient({ apiUrl, apiKey, fetch });
      await Promise.all([
        expect(client.accounts.getCurrent()).resolves.toEqual(account),
        expect(client.accounts.getCurrent()).resolves.toEqual(account),
        vi.runAllTimersAsync(),
      ]);
      expect(fetch.mock.calls.filter(([url]) => url === login)).toHaveLength(3);
    },
  );

  it.each([400, 401, 403, 500, 503])(
    "reports a renewal HTTP %i and retries only transient failures",
    async (status) => {
      vi.useFakeTimers();
      const fetch = vi
        .fn<typeof globalThis.fetch>()
        .mockResolvedValueOnce(tokenResponse("stale"))
        .mockResolvedValueOnce(new Response(null, { status: 401 }))
        .mockImplementation(async () =>
          Response.json({ detail: apiKey }, { status }),
        );
      const client = new KitaruClient({ apiUrl, apiKey, fetch });
      const failure = expect(
        client.accounts.getCurrent(),
      ).rejects.toMatchObject({
        kind: "api",
        status,
        message: expect.not.stringContaining(apiKey),
      });
      await Promise.all([failure, vi.runAllTimersAsync()]);
      expect(fetch).toHaveBeenCalledTimes(status === 503 ? 6 : 3);
    },
  );

  it.each(["initial", "renewal"])(
    "bounds and redacts %s login transport failures, then allows recovery",
    async (phase) => {
      vi.useFakeTimers();
      const fetch = vi.fn<typeof globalThis.fetch>();
      if (phase === "renewal") {
        fetch
          .mockResolvedValueOnce(tokenResponse("stale"))
          .mockResolvedValueOnce(new Response(null, { status: 401 }));
      }
      fetch.mockRejectedValue(new TypeError(apiKey));
      const client = new KitaruClient({ apiUrl, apiKey, fetch });
      const failure = client.accounts
        .getCurrent()
        .catch((error: unknown) => error);
      await vi.runAllTimersAsync();
      const error = await failure;
      expect(error).toMatchObject({
        kind: "transport",
        status: null,
        cause: { name: "KitaruCredentialError" },
      });
      expect(String(error)).not.toContain(apiKey);
      expect(JSON.stringify(error)).not.toContain(apiKey);
      expect((error as Error).cause).not.toHaveProperty("cause");
      expect(fetch).toHaveBeenCalledTimes(phase === "renewal" ? 6 : 4);
      fetch
        .mockResolvedValueOnce(tokenResponse("fresh"))
        .mockResolvedValueOnce(Response.json(account));
      await expect(client.accounts.getCurrent()).resolves.toEqual(account);
    },
  );

  it("stops retrying at the login deadline, including during backoff", async () => {
    vi.useFakeTimers();
    const fetch = vi.fn<typeof globalThis.fetch>(
      async () => new Response(null, { status: 503 }),
    );
    const client = new KitaruClient({ apiUrl, apiKey, fetch, timeoutMs: 100 });
    const failure = expect(client.accounts.getCurrent()).rejects.toMatchObject({
      kind: "timeout",
    });
    await Promise.all([failure, vi.advanceTimersByTimeAsync(100)]);
    expect(fetch).toHaveBeenCalledOnce();
    expect(vi.getTimerCount()).toBe(0);
  });

  it("keeps explicit providers and task tokens static even with a key prefix", async () => {
    const fetch = vi.fn<typeof globalThis.fetch>(async () =>
      Response.json({ detail: "no" }, { status: 401 }),
    );
    const environment = {
      KITARU_API_TOKEN: apiKey,
      KITARU_API_KEY: "ZENPROKEY_ignored",
    };
    for (const client of [
      new KitaruClient({ apiUrl, environment, fetch }),
      await createKitaruClient({ apiUrl, environment, fetch }),
      new KitaruClient({
        apiUrl,
        environment,
        credentialProvider: createStaticCredentialProvider("ZENPROKEY_custom"),
        fetch,
      }),
      new KitaruClient({ apiUrl, environment, apiKey: "KITKEY_local", fetch }),
    ]) {
      await expect(client.accounts.getCurrent()).rejects.toMatchObject({
        status: 401,
      });
    }
    expect(fetch.mock.calls.map(([url, init]) => [url, bearer(init)])).toEqual([
      [accountUrl, `Bearer ${apiKey}`],
      [accountUrl, `Bearer ${apiKey}`],
      [accountUrl, "Bearer ZENPROKEY_custom"],
      [accountUrl, "Bearer KITKEY_local"],
    ]);
  });

  it.each([
    ["redirect", () => Response.redirect("https://elsewhere.example", 307)],
    ["HTTP error", () => Response.json({ detail: apiKey }, { status: 401 })],
    ["malformed JSON", () => new Response(apiKey)],
    ["empty token", () => tokenResponse("")],
    ["echoed API key", () => tokenResponse(apiKey)],
    [
      "invalid expiry",
      () => Response.json({ access_token: "unused", expires_in: 0 }),
    ],
  ] as const)(
    "fails closed after a login %s and allows recovery",
    async (failure, fail) => {
      const fetch = vi
        .fn<typeof globalThis.fetch>()
        .mockImplementationOnce(async () => fail())
        .mockResolvedValueOnce(tokenResponse("recovered"))
        .mockResolvedValueOnce(Response.json(account));
      const client = new KitaruClient({ apiUrl, apiKey, fetch });
      const error = await client.accounts
        .getCurrent()
        .catch((cause: unknown) => cause);
      expect(error).toBeInstanceOf(Error);
      expect(String(error)).not.toContain(apiKey);
      expect(JSON.stringify(error)).not.toContain(apiKey);
      expect(error).toMatchObject({ cause: { name: "KitaruCredentialError" } });
      expect((error as Error).cause).not.toHaveProperty("cause");
      if (failure === "HTTP error") {
        expect(error).toMatchObject({ kind: "api", status: 401 });
      }
      await client.accounts.getCurrent();
      expect(fetch.mock.calls.map(([url]) => url)).toEqual([
        login,
        login,
        accountUrl,
      ]);
      expect(bearer(fetch.mock.calls[2]?.[1])).toBe("Bearer recovered");
    },
  );

  it("isolates cancellation and never retries a 403 with the key", async () => {
    let finish: ((response: Response) => void) | undefined;
    const fetch = vi
      .fn<typeof globalThis.fetch>()
      .mockImplementationOnce(
        () =>
          new Promise<Response>((resolve) => {
            finish = resolve;
          }),
      )
      .mockResolvedValueOnce(
        Response.json({ detail: "forbidden local-session" }, { status: 403 }),
      );
    const client = new KitaruClient({ apiUrl, apiKey, fetch });
    const controller = new AbortController();
    const canceled = client.accounts.getCurrent({ signal: controller.signal });
    const other = client.accounts.getCurrent();
    controller.abort();
    await expect(canceled).rejects.toMatchObject({ kind: "canceled" });
    expect(fetch.mock.calls[0]?.[1]?.signal?.aborted).toBe(false);
    finish?.(tokenResponse("local-session"));
    await expect(other).rejects.toMatchObject({
      message: expect.stringContaining("forbidden [REDACTED]"),
      status: 403,
    });
    expect(fetch).toHaveBeenCalledTimes(2);
  });

  it("abandons a timed-out exchange even when fetch ignores cancellation", async () => {
    vi.useFakeTimers();
    const fetch = vi
      .fn<typeof globalThis.fetch>()
      .mockImplementationOnce(() => new Promise<Response>(() => {}))
      .mockResolvedValueOnce(tokenResponse("recovered"))
      .mockResolvedValueOnce(Response.json(account));
    const client = new KitaruClient({ apiUrl, apiKey, fetch, timeoutMs: 100 });
    const timeout = expect(client.accounts.getCurrent()).rejects.toMatchObject({
      kind: "timeout",
    });
    await vi.advanceTimersByTimeAsync(100);
    await timeout;
    expect(fetch.mock.calls[0]?.[1]?.signal?.aborted).toBe(true);
    await expect(client.accounts.getCurrent()).resolves.toEqual(account);
  });
});
