import { delay } from "../abort.js";
import { isRecord } from "../validation.js";
import { KitaruCredentialError } from "./index.js";

const RETRYABLE_STATUSES = new Set([408, 429, 502, 503, 504]);
const BACKOFF_MS = 500;

/** Retain the HTTP status without exposing the login response body. */
export class CredentialExchangeError extends KitaruCredentialError {
  readonly status: number;

  constructor(label: string, status: number) {
    super(`${label} failed with HTTP ${status}`);
    this.status = status;
  }
}

export interface SessionToken {
  accessToken: string;
  expiresAt?: number;
  leewaySeconds: number;
}

export function tokenIsValid(
  token: SessionToken | undefined,
): token is SessionToken {
  return (
    token !== undefined &&
    (token.expiresAt === undefined ||
      Date.now() < token.expiresAt - token.leewaySeconds * 1_000)
  );
}

export async function exchange(
  fetch: typeof globalThis.fetch,
  url: string,
  body: URLSearchParams,
  signal: AbortSignal,
  bearer?: string,
  label = "Stored-login credential exchange",
): Promise<SessionToken> {
  // Match Python's retry policy for replayable Control Plane logins only.
  const retries = body.get("grant_type") === "control-plane" ? 3 : 0;
  const request: RequestInit = {
    body,
    // The server can set a dashboard cookie on login. Keep this session
    // private to the client even in a same-origin browser.
    credentials: "omit",
    headers: {
      Accept: "application/json",
      "Content-Type": "application/x-www-form-urlencoded;charset=UTF-8",
      ...(bearer === undefined ? {} : { Authorization: `Bearer ${bearer}` }),
      ...(retries ? { "Idempotency-Key": globalThis.crypto.randomUUID() } : {}),
    },
    method: "POST",
    redirect: "manual",
    signal,
  };
  let response: Response;
  for (let attempt = 0; ; attempt++) {
    signal.throwIfAborted();
    try {
      response = await fetch(url, request);
      if (attempt === retries || !RETRYABLE_STATUSES.has(response.status)) {
        break;
      }
      await response.body?.cancel().catch(() => undefined);
    } catch {
      signal.throwIfAborted();
      // Transport errors and JSON parse errors can include the credential.
      if (attempt === retries) {
        throw new KitaruCredentialError(`${label} failed`);
      }
    }
    await delay(BACKOFF_MS * (2 ** attempt + Math.random()), signal);
  }
  if (
    response.type === "opaqueredirect" ||
    (response.status >= 300 && response.status < 400)
  ) {
    await response.body?.cancel().catch(() => undefined);
    throw new KitaruCredentialError(`${label} refused a redirect`);
  }
  if (!response.ok) {
    await response.body?.cancel().catch(() => undefined);
    throw new CredentialExchangeError(label, response.status);
  }
  const value: unknown = await response.json().catch(() => undefined);
  signal.throwIfAborted();
  if (
    !isRecord(value) ||
    typeof value.access_token !== "string" ||
    !/^[!-~]+$/.test(value.access_token) ||
    value.access_token.startsWith("ZENPROKEY_") ||
    (value.token_type !== undefined &&
      (typeof value.token_type !== "string" ||
        value.token_type.toLowerCase() !== "bearer"))
  ) {
    throw new KitaruCredentialError(`${label} returned an invalid token`);
  }
  if (
    typeof value.expires_in !== "number" ||
    !Number.isSafeInteger(value.expires_in) ||
    value.expires_in <= 0
  ) {
    throw new KitaruCredentialError(`${label} returned an invalid expiry`);
  }
  const leewaySeconds = Math.max(30, Math.floor(value.expires_in / 20));
  return {
    accessToken: value.access_token,
    expiresAt: Date.now() + value.expires_in * 1_000,
    leewaySeconds,
  };
}
