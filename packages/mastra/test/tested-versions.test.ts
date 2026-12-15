import { readFileSync } from "node:fs";
import { createRequire } from "node:module";
import { pathToFileURL } from "node:url";
import { describe, expect, it } from "vitest";
import { assertMemoryReplayVersions } from "../src/memory-replay.js";
import {
  MEMORY_REPLAY_TESTED_VERSIONS,
  type MemoryReplayTestedVersions,
} from "../src/memory-replay-versions.js";
import { isSupportedMastraStreamVersion } from "../src/stream-recording.js";

interface PackageJson {
  devDependencies?: Record<string, string>;
  peerDependencies?: Record<string, string>;
}

const PACKAGES_DIR = new URL("../../", import.meta.url);
const ADAPTER_DIR = new URL("mastra/", PACKAGES_DIR);
const COMPAT_DIR = new URL("mastra-compat/", PACKAGES_DIR);
// Every `packages/mastra-compat` package runs this file too, against the
// Mastra it installs; `packages/mastra` runs it without the variable.
const RUNNING_PACKAGE = process.env.KITARU_MASTRA_TEST_PACKAGE
  ? pathToFileURL(process.env.KITARU_MASTRA_TEST_PACKAGE)
  : new URL("../", import.meta.url);

function readPackageJson(packageDir: URL): PackageJson {
  return JSON.parse(readFileSync(new URL("package.json", packageDir), "utf8"));
}

function readPins(packageDir: URL): MemoryReplayTestedVersions {
  const pins = readPackageJson(packageDir).devDependencies ?? {};
  return {
    core: String(pins["@mastra/core"]),
    memory: String(pins["@mastra/memory"]),
    pg: String(pins["@mastra/pg"]),
  };
}

function isTestedMemoryRelease(pins: MemoryReplayTestedVersions): boolean {
  return MEMORY_REPLAY_TESTED_VERSIONS.some(
    ({ core, memory }) => core === pins.core && memory === pins.memory,
  );
}

describe("the Mastra versions under test", () => {
  it("are the release set this test package pins", async () => {
    const pinned = readPins(RUNNING_PACKAGE);
    // The adapter's version checks read manifests through Node's resolver.
    const adapterRequire = createRequire(
      new URL("../src/memory-replay.ts", import.meta.url),
    );
    expect({
      core: adapterRequire("@mastra/core/package.json").version,
      memory: adapterRequire("@mastra/memory/package.json").version,
      pg: adapterRequire("@mastra/pg/package.json").version,
    }).toEqual(pinned);
    // Module imports go through Vitest's resolver instead.
    const manifest = "@mastra/memory/package.json";
    const { default: memory } = await import(manifest, {
      with: { type: "json" },
    });
    expect(memory.version).toBe(pinned.memory);

    expect(isSupportedMastraStreamVersion(pinned.core)).toBe(true);
    if (isTestedMemoryRelease(pinned))
      expect(() => assertMemoryReplayVersions()).not.toThrow();
    else
      expect(() => assertMemoryReplayVersions()).toThrow(
        expect.objectContaining({ reason: "version_mismatch" }),
      );
  });

  // Only `packages/mastra` runs the memory replay suites, so the factory may
  // accept nothing but the release set that package installs.
  it("accept memory replay only on the adapter package's release set", () => {
    expect(MEMORY_REPLAY_TESTED_VERSIONS).toEqual([readPins(ADAPTER_DIR)]);
  });

  it.each(["mastra/README.md", "../docs/book/adapters/mastra.md"])(
    "are the rows of the version table in %s",
    (path) => {
      const rows = readFileSync(new URL(path, PACKAGES_DIR), "utf8").match(
        /^\| \d+\.\d+\.\d+ \| \d+\.\d+\.\d+ \| \d+\.\d+\.\d+ \|$/gm,
      );
      expect(rows).toEqual(
        MEMORY_REPLAY_TESTED_VERSIONS.map(
          ({ core, memory, pg }) => `| ${core} | ${memory} | ${pg} |`,
        ),
      );
    },
  );

  it("match the adapter's @mastra/memory peer range", () => {
    const peer =
      readPackageJson(ADAPTER_DIR).peerDependencies?.["@mastra/memory"];
    expect(peer?.split(" || ")).toEqual([
      ...new Set(MEMORY_REPLAY_TESTED_VERSIONS.map(({ memory }) => memory)),
    ]);
  });

  it("start the core peer range and streaming support at the oldest tested release", () => {
    const oldest = readPins(new URL("oldest/", COMPAT_DIR)).core;
    const peer =
      readPackageJson(ADAPTER_DIR).peerDependencies?.["@mastra/core"];
    expect(peer).toBe(`>=${oldest} <2.0.0`);
    const minor = Number(oldest.split(".")[1]);
    expect(isSupportedMastraStreamVersion(oldest)).toBe(true);
    expect(isSupportedMastraStreamVersion(`1.${minor - 1}.99`)).toBe(false);
  });
});

describe("assertMemoryReplayVersions", () => {
  it("accepts every tested pair", () => {
    for (const { core, memory } of MEMORY_REPLAY_TESTED_VERSIONS)
      expect(() => assertMemoryReplayVersions(core, memory)).not.toThrow();
  });

  it.each([
    ["an untested core", "1.80.0", "1.39.0"],
    ["a tested core with another core's memory", "1.79.0", "1.38.0"],
  ])("rejects %s, naming the tested pairs", (_case, core, memory) => {
    expect(() => assertMemoryReplayVersions(core, memory)).toThrow(
      expect.objectContaining({
        reason: "version_mismatch",
        message: expect.stringContaining(
          MEMORY_REPLAY_TESTED_VERSIONS.map(
            (tested) =>
              `@mastra/core@${tested.core} with @mastra/memory@${tested.memory}`,
          ).join(", "),
        ),
      }),
    );
  });
});
