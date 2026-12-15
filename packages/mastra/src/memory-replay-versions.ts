/** A Mastra release set the memory replay factory's test suite passes on. */
export interface MemoryReplayTestedVersions {
  readonly core: string;
  readonly memory: string;
  /** The `@mastra/pg` release the PostgreSQL replay tests use with `core`. */
  readonly pg: string;
}

// Exact `@mastra/core` + `@mastra/memory` pairs whose full adapter suite
// passes. The factory reads Mastra's private memory internals, which change
// between releases, so it accepts only the pairs `packages/mastra` installs
// and tests (see test/tested-versions.test.ts).
export const MEMORY_REPLAY_TESTED_VERSIONS: readonly MemoryReplayTestedVersions[] =
  [{ core: "1.79.0", memory: "1.39.0", pg: "1.32.0" }];
