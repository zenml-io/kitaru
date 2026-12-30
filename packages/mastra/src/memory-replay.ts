import { createRequire } from "node:module";
import type { MastraModelConfig } from "@mastra/core/llm";
import type { MemoryConfigInternal } from "@mastra/core/memory";
import type { MemoryStorage } from "@mastra/core/storage";
import type { Memory } from "@mastra/memory";
import type { SecretKeyClassifier } from "@zenml-io/kitaru/adapter";
import type { OMEngine } from "./attachment-tokens.js";
import {
  createMemoryCaptureBinding,
  createProcessLocalMemoryAccess,
  type MastraMemoryCaptureOptions,
  type MastraMemorySelector,
} from "./memory-binding.js";
import { MEMORY_REPLAY_TESTED_VERSIONS } from "./memory-replay-versions.js";
import {
  decodeMemoryValue,
  encodeMemoryValue,
  type MastraMemorySnapshot,
  validateMemorySnapshot,
} from "./memory-snapshot.js";
import type {
  createOMResultTape,
  OMPhase,
  OMResultTapeOptions,
} from "./om-result-tape.js";
import type { RecordedClock } from "./replay-clock.js";
import {
  type MastraReplayReason,
  unsupportedMemoryReplay,
} from "./replay-reasons.js";
import {
  type ResolvedMemoryFile,
  restoreInlineFiles,
} from "./stateful-files.js";

function record(value: unknown): value is Record<string, unknown> {
  return typeof value === "object" && value !== null && !Array.isArray(value);
}

function unsupported(message: string, reason?: MastraReplayReason): never {
  throw unsupportedMemoryReplay(message, reason);
}

function getInstalledVersion(name: string): string | undefined {
  const metadata: unknown = createRequire(import.meta.url)(
    `${name}/package.json`,
  );
  return record(metadata) && typeof metadata.version === "string"
    ? metadata.version
    : undefined;
}

/** Require a `@mastra/core` + `@mastra/memory` pair with a passing test suite. */
export function assertMemoryReplayVersions(
  core = getInstalledVersion("@mastra/core"),
  memory = getInstalledVersion("@mastra/memory"),
): void {
  if (
    MEMORY_REPLAY_TESTED_VERSIONS.some(
      (tested) => tested.core === core && tested.memory === memory,
    )
  )
    return;
  const supported = MEMORY_REPLAY_TESTED_VERSIONS.map(
    (tested) =>
      `@mastra/core@${tested.core} with @mastra/memory@${tested.memory}`,
  ).join(", ");
  unsupported(
    `requires one of ${supported}; found @mastra/core@${core} with @mastra/memory@${memory}.`,
    "version_mismatch",
  );
}

/** Save a model identity, never the provider client or its credentials. */
export function getMemoryModelId(
  model: unknown,
  reason: MastraReplayReason = "model_identity_unsupported",
): string {
  if (typeof model === "string" && model.length > 0) return model;
  if (
    record(model) &&
    typeof model.modelId === "string" &&
    typeof model.provider === "string"
  )
    return `${model.provider}/${model.modelId}`;
  if (record(model) && typeof model.id === "string") return model.id;
  return unsupported("Memory models require a static model identity.", reason);
}

function checkConfiguration(config: Record<string, unknown>): void {
  const allowed = new Set([
    "readOnly",
    "lastMessages",
    "semanticRecall",
    "workingMemory",
    "observationalMemory",
    "generateTitle",
    "filterIncompleteToolCalls",
  ]);
  for (const key of Object.keys(config))
    if (!allowed.has(key))
      unsupported(
        `Memory option '${key}' is not supported.`,
        "memory_config_unsupported",
      );
  if (config.semanticRecall !== undefined && config.semanticRecall !== false)
    unsupported(
      "Semantic recall requires external state.",
      "memory_config_unsupported",
    );
  if (config.generateTitle !== undefined && config.generateTitle !== false)
    unsupported(
      "Automatic title generation is not supported.",
      "memory_config_unsupported",
    );
  for (const key of ["workingMemory", "observationalMemory"] as const) {
    const feature = config[key];
    if (feature === undefined || feature === false) continue;
    if (!record(feature))
      unsupported(
        `${key} requires thread-scoped configuration.`,
        "memory_config_unsupported",
      );
    if (
      feature.enabled !== false &&
      (key === "workingMemory"
        ? feature.scope !== "thread"
        : feature.scope !== undefined && feature.scope !== "thread")
    )
      unsupported(`${key} must use thread scope.`, "memory_config_unsupported");
  }
}

/**
 * Convert the supported native schema and OM models to self-contained configuration.
 *
 * `isSecretKey` decides which keys name credentials, as for `encodeMemoryValue`.
 */
export function serializeMemoryConfiguration(
  config: MemoryConfigInternal,
  isSecretKey?: SecretKeyClassifier,
): Record<string, unknown> {
  checkConfiguration(config);
  const copy: Record<string, unknown> = { ...config };
  if (config.workingMemory?.schema) {
    const { standardSchemaToJSONSchema, toStandardSchema } = createRequire(
      import.meta.url,
    )("@mastra/core/schema") as typeof import("@mastra/core/schema");
    copy.workingMemory = {
      ...config.workingMemory,
      schema: standardSchemaToJSONSchema(
        toStandardSchema(config.workingMemory.schema),
      ),
    };
  }
  if (record(config.observationalMemory)) {
    const om = { ...config.observationalMemory };
    if (om.model !== undefined)
      om.model = getMemoryModelId(om.model, "om_config_unsupported");
    for (const name of ["observation", "reflection"]) {
      if (record(om[name])) {
        const phase = { ...om[name] };
        if (phase.model !== undefined)
          phase.model = getMemoryModelId(phase.model, "om_config_unsupported");
        // Extractor instances run application code that a JSON
        // configuration cannot carry into a replay.
        if (
          Array.isArray(phase.extract) &&
          phase.extract.some(
            (extractor) =>
              !record(extractor) ||
              Object.getPrototypeOf(extractor) !== Object.prototype,
          )
        )
          unsupported(
            "Observational-memory extractors are outside memory replay support.",
            "om_config_unsupported",
          );
        om[name] = phase;
      }
    }
    copy.observationalMemory = om;
  }
  return decodeMemoryValue(
    encodeMemoryValue(copy, undefined, isSecretKey),
    isSecretKey,
  ) as Record<string, unknown>;
}

export async function restoreMemoryConfiguration(
  configuration: Record<string, unknown>,
  resolveModel: (id: string) => Promise<MastraModelConfig> | MastraModelConfig,
  isSecretKey?: SecretKeyClassifier,
): Promise<MemoryConfigInternal> {
  const copy = decodeMemoryValue(
    encodeMemoryValue(configuration, undefined, isSecretKey),
    isSecretKey,
  );
  if (!record(copy)) return unsupported("Missing native memory configuration.");
  checkConfiguration(copy);
  if (record(copy.observationalMemory)) {
    const om = copy.observationalMemory;
    if (om.model !== undefined) {
      if (typeof om.model !== "string")
        unsupported("Invalid observer model identity.");
      om.model = await resolveModel(om.model);
    }
    for (const name of ["observation", "reflection"]) {
      const phase = om[name];
      if (record(phase) && phase.model !== undefined) {
        if (typeof phase.model !== "string")
          unsupported("Invalid memory model identity.");
        phase.model = await resolveModel(phase.model);
      }
    }
  }
  return copy as MemoryConfigInternal;
}

/** Bind each native OM phase to its own result tape without changing actor calls. */
export async function bindOMResultModels(
  config: MemoryConfigInternal,
  resolveModel: (id: string) => Promise<MastraModelConfig> | MastraModelConfig,
  tape: ReturnType<typeof createOMResultTape>,
): Promise<MemoryConfigInternal> {
  const om = config.observationalMemory;
  if (!om || (record(om) && om.enabled === false)) return config;
  const source = om === true ? {} : (om as Record<string, unknown>);
  const top = source.model;
  const bound: Record<string, unknown> = { ...source, scope: "thread" };
  delete bound.model;
  for (const [name, phase] of [
    ["observation", "observer"],
    ["reflection", "reflector"],
  ] as const) {
    const settings = record(source[name]) ? { ...source[name] } : {};
    const other = source[name === "observation" ? "reflection" : "observation"];
    const modelIdentity =
      settings.model ?? top ?? (record(other) ? other.model : undefined);
    if (modelIdentity === undefined)
      unsupported(
        "OM requires an explicit observer and reflector model identity.",
        "om_config_unsupported",
      );
    const model =
      typeof modelIdentity === "string"
        ? await resolveModel(modelIdentity)
        : modelIdentity;
    if (!record(model) || typeof model.doStream !== "function")
      unsupported(
        "OM model resolution did not return a stream-capable model.",
        "om_config_unsupported",
      );
    settings.model = tape.instrument(model, phase, modelIdentity);
    bound[name] = settings;
  }
  return { ...config, observationalMemory: bound } as MemoryConfigInternal;
}

type BufferingKind = "observation" | "reflection";
type RunningRounds = Map<string, Promise<void>>;

/** A running buffer round that notes each wait on it. */
class WatchedRound<V> extends Promise<V> {
  // Derived promises are plain, so only a wait on the round itself counts.
  static override get [Symbol.species]() {
    return Promise;
  }

  waited = false;
  onWait: () => void = () => {};

  // `await` and `Promise.race` call `then` on a promise of another class,
  // while Mastra reading the round without waiting on it does not.
  // biome-ignore lint/suspicious/noThenProperty: each wait must reach this method
  override then<T = V, E = never>(
    onFulfilled?: ((value: V) => T | PromiseLike<T>) | null,
    onRejected?: ((reason: unknown) => E | PromiseLike<E>) | null,
  ): Promise<T | E> {
    this.waited = true;
    this.onWait();
    return super.then(onFulfilled, onRejected);
  }
}

/** Wait listeners by buffer key, for each map of running rounds. */
const waitListeners = new WeakMap<
  RunningRounds,
  Map<string, Set<() => void>>
>();

function getBufferKey(
  engine: OMEngine,
  selector: MastraMemorySelector,
  kind: BufferingKind,
): string {
  const lockKey = engine.buffering.getLockKey(
    selector.threadId,
    selector.resourceId,
  );
  return kind === "observation"
    ? engine.buffering.getObservationBufferKey(lockKey)
    : engine.buffering.getReflectionBufferKey(lockKey);
}

/** Get Mastra's process-wide map of running buffer rounds by buffer key. */
function getRunningRounds(engine: OMEngine): RunningRounds {
  // The map is a static field of a class that @mastra/memory does not export.
  return (
    engine.buffering.constructor as unknown as {
      asyncBufferingOps: RunningRounds;
    }
  ).asyncBufferingOps;
}

/** Whether Mastra's async buffering of `kind` is running on a thread in this process. */
export function isAsyncBufferingRunning(
  engine: OMEngine,
  selector: MastraMemorySelector,
  kind: BufferingKind,
): boolean {
  return engine.buffering.isAsyncBufferingInProgress(
    getBufferKey(engine, selector, kind),
  );
}

/** Answer a tape's buffering questions from the engine once `getEngine` has one. */
export function getBufferingTapeOptions(
  getEngine: () => OMEngine | null,
  selector: MastraMemorySelector,
): Pick<OMResultTapeOptions, "isBuffered" | "onBufferWait"> {
  const kindOf = (phase: OMPhase): BufferingKind =>
    phase === "observer" ? "observation" : "reflection";
  return {
    isBuffered(phase) {
      const engine = getEngine();
      return (
        engine !== null &&
        isAsyncBufferingRunning(engine, selector, kindOf(phase))
      );
    },
    onBufferWait(phase, listener) {
      const engine = getEngine();
      return engine
        ? onBufferingWait(engine, selector, kindOf(phase), listener)
        : () => {};
    },
  };
}

/**
 * Note each wait on a buffer round that starts in this process from now on.
 *
 * Every Memory of one Mastra copy shares the map of running rounds, so it
 * stays watched once watched.
 */
export function trackBufferingWaits(engine: OMEngine): void {
  const rounds = getRunningRounds(engine);
  if (waitListeners.has(rounds)) return;
  const listeners = new Map<string, Set<() => void>>();
  waitListeners.set(rounds, listeners);
  const setRound = rounds.set.bind(rounds);
  rounds.set = (key: string, round: Promise<void>) => {
    // Mastra 1.77 and later delete a finished round only while the map still
    // holds that exact promise, which is never true once it holds the copy.
    const forget = () => {
      if (rounds.get(key) === watched) rounds.delete(key);
    };
    const watched = new WatchedRound<void>((resolve, reject) =>
      round.then(
        () => {
          forget();
          resolve();
        },
        (error: unknown) => {
          forget();
          reject(error);
        },
      ),
    );
    // A round nobody waits on must not report its failure as unhandled.
    Promise.prototype.then.call(watched, undefined, () => {});
    watched.onWait = () => {
      for (const listener of listeners.get(key) ?? []) listener();
    };
    return setRound(key, watched);
  };
}

/**
 * Call `listener` whenever Mastra waits on the running buffer round of
 * `kind` on a thread, and at once when it already does.
 *
 * Only a round that started once `trackBufferingWaits` watched the engine's
 * map reports its waits. Returns a function that stops listening.
 */
export function onBufferingWait(
  engine: OMEngine,
  selector: MastraMemorySelector,
  kind: BufferingKind,
  listener: () => void,
): () => void {
  const rounds = getRunningRounds(engine);
  const byKey = waitListeners.get(rounds);
  if (!byKey) return () => {};
  const key = getBufferKey(engine, selector, kind);
  const round = rounds.get(key);
  if (round instanceof WatchedRound && round.waited) {
    listener();
    return () => {};
  }
  const listeners = byKey.get(key) ?? new Set();
  byKey.set(key, listeners);
  listeners.add(listener);
  return () => {
    listeners.delete(listener);
    if (listeners.size === 0) byKey.delete(key);
  };
}

/**
 * Evaluate a Memory's observational-memory time checks on a recorded clock.
 *
 * Mastra labels observation dates relative to the current date ("today",
 * "2 weeks ago") and activates buffered observations once the last assistant
 * message is older than `activateAfterIdle`. Both read the wall clock, so a
 * replay run days or minutes after its baseline would otherwise send the
 * actor different memory than production did.
 */
export async function pinMemoryClock(
  memory: Pick<Memory, "omEngine">,
  clock: RecordedClock,
): Promise<void> {
  const engine = await memory.omEngine;
  if (!engine) return;
  const buildContext = engine.buildContextSystemMessages.bind(engine);
  // Instance properties shadow the prototype, so Mastra's own `this.` calls
  // and its processors use these versions too.
  engine.buildContextSystemMessages = (opts) =>
    buildContext({ ...opts, currentDate: opts.currentDate ?? clock.now() });
  const activate = engine.activate.bind(engine);
  engine.activate = (opts) => clock.run(() => activate(opts));
}

/**
 * How a source memory store hands out observational-memory records.
 *
 * `in-memory` is Mastra's InMemoryStore, which returns its stored objects.
 * `persistent` covers database stores such as PostgreSQL and LibSQL, which
 * return a fresh copy on every read.
 */
export type MastraMemoryStoreSemantics = "in-memory" | "persistent";

/** Classify a source memory domain by the record semantics it implements. */
export async function getMemoryStoreSemantics(
  domain: MemoryStorage,
): Promise<MastraMemoryStoreSemantics> {
  const { InMemoryMemory } = await import("@mastra/core/storage");
  return domain instanceof InMemoryMemory ? "in-memory" : "persistent";
}

/** Copy plain objects and arrays; Dates and class instances stay shared. */
function copyStoredValue<T>(value: T): T {
  if (Array.isArray(value)) return value.map(copyStoredValue) as T;
  if (
    !record(value) ||
    ![Object.prototype, null].includes(Object.getPrototypeOf(value))
  )
    return value;
  return Object.fromEntries(
    Object.entries(value).map(([key, item]) => [key, copyStoredValue(item)]),
  ) as T;
}

/**
 * Give an InMemoryStore memory domain the record semantics of a database store.
 *
 * Observational memory decides what to observe from the record it read at the
 * start of a step. InMemoryStore returns live objects, so later writes change
 * that record under Mastra; a database returns a copy that stays stale.
 * Older `createReflectionGeneration` implementations also substitute the current
 * time for a missing `lastObservedAt`, marking unobserved messages as observed.
 */
function applyPersistentStoreSemantics(
  domain: MemoryStorage,
  selector: Pick<MastraMemorySnapshot, "threadId" | "resourceId">,
): void {
  const read = domain.getObservationalMemory.bind(domain);
  const history = domain.getObservationalMemoryHistory.bind(domain);
  const initialize = domain.initializeObservationalMemory.bind(domain);
  const insert = domain.insertObservationalMemoryRecord.bind(domain);
  const observe = domain.updateActiveObservations.bind(domain);
  const activate = domain.swapBufferedToActive.bind(domain);
  const reflect = domain.createReflectionGeneration.bind(domain);
  const hasConflictAwareWrites =
    "commitActiveObservations" in domain &&
    typeof domain.commitActiveObservations === "function";
  // The isolated store holds one thread, and InMemoryStore's history returns
  // the stored objects themselves, so assignments below change the store.
  const getStoredRecord = async (id: string) =>
    (await history(selector.threadId, selector.resourceId)).find(
      (value) => value.id === id,
    );
  // Instance properties shadow the prototype, so InMemoryStore's own internal
  // calls, such as swapBufferedReflectionToActive, also use these versions.
  domain.getObservationalMemory = async (...args) =>
    copyStoredValue(await read(...args));
  domain.getObservationalMemoryHistory = async (...args) =>
    copyStoredValue(await history(...args));
  domain.initializeObservationalMemory = async (input) => {
    const previous = await read(input.threadId, input.resourceId);
    const created = await initialize(input);
    if (created.id === previous?.id) return copyStoredValue(created);
    const stored = await getStoredRecord(created.id);
    if (stored) stored.metadata = undefined;
    return copyStoredValue({ ...created, metadata: undefined });
  };
  domain.insertObservationalMemoryRecord = (value) =>
    insert(copyStoredValue(value));
  domain.updateActiveObservations = async (input) => {
    await observe(input);
    // A database overwrites the column, so omitted identities become unset.
    if (input.observedMessageIds) return;
    const stored = await getStoredRecord(input.id);
    if (stored) stored.observedMessageIds = undefined;
  };
  if (
    "commitActiveObservations" in domain &&
    typeof domain.commitActiveObservations === "function"
  ) {
    const commit = domain.commitActiveObservations;
    domain.commitActiveObservations = async (
      input: Parameters<MemoryStorage["updateActiveObservations"]>[0],
    ) => {
      const result: unknown = await Reflect.apply(commit, domain, [input]);
      if (
        record(result) &&
        result.applied === true &&
        !input.observedMessageIds
      ) {
        const stored = await getStoredRecord(input.id);
        if (stored) stored.observedMessageIds = undefined;
      }
      return result;
    };
  }
  domain.swapBufferedToActive = (input) =>
    // A database activates its persisted chunks, never the caller's copy.
    activate({ ...input, bufferedChunks: undefined });
  domain.createReflectionGeneration = async (input) => {
    const previous = await read(selector.threadId, selector.resourceId);
    const created = await reflect(input);
    if (created.id === previous?.id || created.id === input.currentRecord.id)
      return copyStoredValue(created);
    const stored = await getStoredRecord(created.id);
    // Conflict-aware rollover carries the persisted head's fields, including
    // changes made since the reflector read its snapshot.
    const source = hasConflictAwareWrites ? previous : input.currentRecord;
    if (!source) return copyStoredValue(created);
    const copied = {
      lastObservedAt: source.lastObservedAt,
      metadata: source.metadata,
    };
    if (stored) Object.assign(stored, copied);
    return copyStoredValue({ ...created, ...copied });
  };
}

export interface IsolatedMemoryReplayOptions {
  invocationId: string;
  initialSnapshot: MastraMemorySnapshot;
  /** Defaults to `persistent`, the semantics of database-backed stores. */
  storeSemantics?: MastraMemoryStoreSemantics;
  configuration: Record<string, unknown>;
  resolveModel: (id: string) => Promise<MastraModelConfig> | MastraModelConfig;
  recordMutation: MastraMemoryCaptureOptions["recordMutation"];
  getRequestId?: MastraMemoryCaptureOptions["getRequestId"];
  onIncomplete?: MastraMemoryCaptureOptions["onIncomplete"];
  omTape?: ReturnType<typeof createOMResultTape>;
  /** Fail the replay when its memory work has not settled after this long. */
  finalizationWaitMs: number;
  /** Return the recorded file that inline content in the snapshot names. */
  readFile?: (reference: string) => ResolvedMemoryFile | undefined;
  referenceFileContent?: MastraMemoryCaptureOptions["referenceFileContent"];
  referenceInitialContent?: MastraMemoryCaptureOptions["referenceInitialContent"];
  isSecretKey?: SecretKeyClassifier;
}

/** Restore historical state into a fresh store; no production store is accepted. */
export async function createIsolatedMemoryReplay(
  options: IsolatedMemoryReplayOptions,
) {
  assertMemoryReplayVersions();
  validateMemorySnapshot(options.initialSnapshot);
  const snapshot = restoreInlineFiles(
    decodeMemoryValue(
      encodeMemoryValue(
        options.initialSnapshot,
        undefined,
        options.isSecretKey,
      ),
      options.isSecretKey,
    ) as MastraMemorySnapshot,
    options.readFile ?? (() => undefined),
  );
  let configuration = await restoreMemoryConfiguration(
    options.configuration,
    options.resolveModel,
    options.isSecretKey,
  );
  if (options.omTape)
    configuration = await bindOMResultModels(
      configuration,
      options.resolveModel,
      options.omTape,
    );
  const { Memory } = await import("@mastra/memory");
  const { InMemoryStore, MastraCompositeStore } = await import(
    "@mastra/core/storage"
  );
  const store = new InMemoryStore();
  const domain = store.stores.memory;
  if (!domain) return unsupported("Native in-memory storage is unavailable.");
  if (options.storeSemantics !== "in-memory")
    applyPersistentStoreSemantics(domain, snapshot);
  try {
    if (snapshot.thread)
      await domain.saveThread({ thread: structuredClone(snapshot.thread) });
    if (snapshot.resource)
      await domain.saveResource({ resource: snapshot.resource });
    if (snapshot.messages.length)
      await domain.saveMessages({ messages: snapshot.messages });
    // Saving messages updates thread metadata, including updatedAt.
    if (snapshot.thread)
      await domain.saveThread({ thread: structuredClone(snapshot.thread) });
    for (const value of snapshot.records)
      await domain.insertObservationalMemoryRecord(value);
    const binding = createMemoryCaptureBinding({
      invocationId: options.invocationId,
      threadId: snapshot.threadId,
      resourceId: snapshot.resourceId,
      domain,
      exclusiveAccess: createProcessLocalMemoryAccess(),
      // History files the baseline never resolved keep their redacted URLs.
      // Replay resolves only recorded files, and a URL that reaches the
      // model fails the replay before anything fetches it.
      acceptHistoryFileUrls: () => undefined,
      recordMutation: options.recordMutation,
      referenceFileContent: options.referenceFileContent,
      referenceInitialContent: options.referenceInitialContent,
      getRequestId: options.getRequestId,
      onIncomplete: options.onIncomplete,
      isSecretKey: options.isSecretKey,
    });
    const storage = new MastraCompositeStore({
      id: `kitaru-replay-${options.invocationId}`,
      domains: { memory: binding.domain },
    });
    const memory = new Memory({ storage, options: configuration });
    // Track from the start: Mastra can wait on a round before the tape holds it.
    const engine = options.omTape ? await memory.omEngine : null;
    if (engine) trackBufferingWaits(engine);
    const initialSnapshot = await binding.captureInitial(memory);
    if (!initialSnapshot) {
      await binding.release();
      return unsupported(
        "Restored memory did not produce a coherent initial snapshot.",
      );
    }
    let finished: Promise<boolean> | undefined;
    return {
      memory,
      binding,
      initialSnapshot,
      finish(): Promise<boolean> {
        finished ??= (async () => {
          // Settling joins a buffer round that the tape may still hold for an
          // actor step the finished turn never started.
          options.omTape?.endActorSteps();
          try {
            // A buffering operation that another turn left hung on the same
            // thread would otherwise stall this replay indefinitely.
            const settled = await binding.settle(
              memory,
              options.finalizationWaitMs,
            );
            if (!settled)
              binding.markIncomplete(
                "Observational-memory work did not settle before the finalization deadline.",
                "om_settle_timeout",
              );
            return settled;
          } finally {
            await binding.release();
            await store.close();
          }
        })();
        return finished;
      },
      async release(): Promise<void> {
        options.omTape?.endActorSteps();
        await finished;
      },
    };
  } catch (error) {
    await store.close();
    throw error;
  }
}
