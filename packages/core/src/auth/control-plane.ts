import { normalizeApiUrl } from "../transport.js";
import { exchange, type SessionToken, tokenIsValid } from "./exchange.js";
import {
  type RenewableCredentialProvider,
  shareCredentialLookup,
} from "./index.js";

/** Exchange a fixed Control Plane key at the selected Kitaru server only. */
export function createControlPlaneCredentialProvider(
  apiKey: string,
  apiUrl: string,
  fetch = globalThis.fetch,
): RenewableCredentialProvider {
  const url = `${normalizeApiUrl(apiUrl)}/api/v1/login`;
  let generation = 0;
  let session: SessionToken | undefined;
  let login = prepareLogin();

  function prepareLogin() {
    session = undefined;
    generation += 1;
    return shareCredentialLookup(async (signal) => {
      const issued = await exchange(
        fetch,
        url,
        new URLSearchParams({ grant_type: "control-plane" }),
        signal,
        apiKey,
        "Control Plane credential exchange",
      );
      signal.throwIfAborted();
      session = issued;
      return {
        generation,
        identity: "control-plane",
        token: issued.accessToken,
      };
    });
  }

  function getCredential(signal: AbortSignal) {
    if (session !== undefined && !tokenIsValid(session)) {
      login = prepareLogin();
    }
    return login(signal);
  }

  return {
    getCredential,
    renewCredential(rejected, signal) {
      if (rejected.generation === generation) login = prepareLogin();
      return getCredential(signal);
    },
  };
}
