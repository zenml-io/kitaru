import { relative } from "node:path";
import { fileURLToPath } from "node:url";
import { defineConfig, type Plugin } from "vitest/config";

const PACKAGES_DIR = fileURLToPath(new URL("../..", import.meta.url));

// Suites that drive the memory replay factory, which accepts only the release
// sets in MEMORY_REPLAY_TESTED_VERSIONS. `packages/mastra` installs such a set
// and runs them; the packages here install other releases, where the factory
// refuses to start.
const MEMORY_REPLAY_TESTS = [
  "file-blob-replay",
  "implicit-om",
  "memory-evidence-budget",
  "memory-lease-lifecycle",
  "memory-processor-tripwires",
  "memory-replay",
  "memory-replay-safety",
  "memory-slow-kitaru",
  "memory-tool-calls",
  "om-override-divergence",
  "om-production-row",
  "om-replay-tolerance",
  "postgres-memory-replay",
  "processor-decision-replay",
  "processor-replay",
  "replay-diagnostics",
  "replay-fidelity",
  "secret-key-policy",
  "signed-url-history",
  "stateful-overrides",
].map((name) => `mastra/test/${name}.test.ts`);

// Node resolves a bare import from the importing file's directory, so the
// adapter tests and sources would load `packages/mastra`'s own Mastra install.
// Resolve every @mastra/* import from the version package instead, so the
// whole module graph shares that package's single copy of each release.
function resolveMastraFrom(anchor: string): Plugin {
  return {
    name: "kitaru-mastra-compat:resolve-mastra",
    enforce: "pre",
    resolveId(source, _importer, options) {
      if (!source.startsWith("@mastra/")) return null;
      return this.resolve(source, anchor, { ...options, skipSelf: true });
    },
  };
}

/** Run the `packages/mastra` recording tests against the Mastra release this package installs. */
export function defineMastraCompatConfig(configUrl: string) {
  const anchor = fileURLToPath(configUrl);
  const packageDir = fileURLToPath(new URL(".", configUrl));
  const packageTests = `${relative(PACKAGES_DIR, packageDir)}/test/**/*.test.ts`;
  return defineConfig({
    plugins: [resolveMastraFrom(anchor)],
    test: {
      dir: PACKAGES_DIR,
      include: [packageTests, "mastra/test/*.test.ts"],
      exclude: MEMORY_REPLAY_TESTS,
      env: { KITARU_MASTRA_TEST_PACKAGE: packageDir },
      setupFiles: [fileURLToPath(new URL("./setup.mts", import.meta.url))],
    },
  });
}
