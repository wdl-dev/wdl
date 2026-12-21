// Runtime helpers for user-runtime and system-runtime. This module owns
// service-name binding, logger setup, metrics access, request-scope creation,
// and the per-process loaded-worker registry that drives historical-version
// eviction; runtime/load.js owns the shared workerLoader cold-load wrapper.

import {
  createLogLevelBinder,
  createLogger,
  formatError,
} from "shared-observability";
import { errorMessage } from "shared-errors";
import {
  createHttpRequestScope,
} from "shared-request-scope";
import { parseWorkerId } from "shared-worker-id";
import { DEFAULT_DYNAMIC_WORKER_COMPATIBILITY_DATE } from "shared-workerd-compat-flags";
import { serviceNameFromEnv } from "runtime-bindings-proxy";
import { EVICTION_MODULE_SOURCE } from "runtime-load-wrapper-generate";
import { metrics } from "runtime-metrics";

/** @type {((level: string, event: string, fields?: Record<string, unknown>) => void) | null} */
let log = null;
let serviceName = "runtime";
const bindLogLevel = createLogLevelBinder();
const USER_RUNTIME_SERVICE = "user-runtime";
const SYSTEM_RUNTIME_SERVICE = "system-runtime";
const SYSTEM_NAMESPACE = "__system__";
const RPC_STARTUP_PROBE_DELAY_MS = 25;

/** @param {string} namespace */
export function expectedRuntimeServiceForNamespace(namespace) {
  return namespace === SYSTEM_NAMESPACE ? SYSTEM_RUNTIME_SERVICE : USER_RUNTIME_SERVICE;
}

/** @param {string} service @param {string} namespace */
export function runtimeServiceAllowsNamespace(service, namespace) {
  return service === expectedRuntimeServiceForNamespace(namespace);
}

/** @param {Record<string, unknown>} env */
export function bindRuntime(env) {
  if (!log) {
    serviceName = serviceNameFromEnv(env);
    log = createLogger(serviceName);
  }
  bindLogLevel(env);
  const activeLog = log;

  return {
    metrics,
    log: activeLog,
    serviceName,

    /**
     * @param {Request} request
     * @param {{ route: string, extras?: Record<string, unknown> | (() => Record<string, unknown>) | null }} options
     */
    requestScope(request, { route, extras }) {
      return createHttpRequestScope({
        request,
        service: serviceName,
        metrics,
        log: activeLog,
        route,
        extras,
      });
    },
  };
}

// Named isolates can disappear without notifying this host. Never store a
// request's WorkerStub, factory, Promise or exception in the registry.
/** @typedef {"unavailable" | "invalid"} BundleFailure */
/** @typedef {{ workerId: string, name: string, familyKey: string | null, lookups: number, failure?: { from: number, kind: BundleFailure } }} WorkerSlot */
/** @typedef {{ waitUntil(task: Promise<unknown>): void }} LoaderContext */
/** @typedef {import("runtime-load").WorkerCodeShape} WorkerCode */
export class BundleReadError extends Error {}

/** @type {Map<string, WorkerSlot>} */
const loadedWorkers = new Map();
/** @type {Map<string, Set<WorkerSlot>>} */
const loadedFamilies = new Map();
// A replacement may itself be evicted before the original abort settles.
// Keep the primary name unavailable until it is safe to reuse.
/** @type {Set<string>} */
const retiringNames = new Set();

/** @param {string} ns @param {string} name */
function loadedFamilyKey(ns, name) {
  return `${ns}\0${name}`;
}

/** @param {WorkerSlot} slot */
function forgetLoadedWorker(slot) {
  if (loadedWorkers.get(slot.workerId) !== slot) return;
  loadedWorkers.delete(slot.workerId);
  removeFromFamily(slot);
}

/** @param {WorkerSlot} slot */
function removeFromFamily(slot) {
  if (!slot.familyKey) return;
  const family = loadedFamilies.get(slot.familyKey);
  family?.delete(slot);
  if (family?.size === 0) loadedFamilies.delete(slot.familyKey);
}

/** @param {WorkerSlot} slot */
function markNativeMiss(slot) {
  removeFromFamily(slot);
  slot.familyKey = null;
}

/** @param {WorkerSlot} slot */
function registerSlot(slot) {
  loadedWorkers.set(slot.workerId, slot);
  if (slot.familyKey) {
    const family = loadedFamilies.get(slot.familyKey) || new Set();
    family.add(slot);
    loadedFamilies.set(slot.familyKey, family);
  }
  return slot;
}

/**
 * @template TStub
 * @param {{ get(name: string, factory: () => Promise<WorkerCode>): TStub }} loader
 * @param {string} workerId
 * @param {() => Promise<WorkerCode>} factory
 * @param {LoaderContext} ctx
 * @param {{ onLoaded?: () => Promise<unknown>, signal?: AbortSignal }} [options]
 */
export async function getWorkerFromLoader(loader, workerId, factory, ctx, { onLoaded, signal } = {}) {
  let previous = loadedWorkers.get(workerId);
  if (previous?.failure) {
    // A probe may recreate the placeholder after workerd removed it but before
    // the previous abort settled. Only the last probe can release the primary
    // name; an earlier confirmation permits a replacement under a fresh name.
    const probe = loader.get(previous.name, async () => EVICTION_WORKER);
    const lookup = ++previous.lookups;
    const primary = previous.name === workerId;
    if (primary) retiringNames.add(workerId);
    // A miss needs this request's source callback even if the caller leaves.
    const cleanup = abortStub(probe);
    keepLoaderTaskAlive(ctx, cleanup);
    const result = await cleanup;
    if (result.aborted) {
      if (primary && lookup === previous.lookups) retiringNames.delete(workerId);
      forgetLoadedWorker(previous);
    }
    previous = loadedWorkers.get(workerId);
    if (previous?.failure) throw new Error("Worker load cleanup is still pending");
  }

  // Reserve before get(), including when returning to the primary name:
  // a late abort failure must not restore its slot over a pending load.
  const slot = previous ?? registerSlot({
    workerId, familyKey: null, lookups: 0,
    name: retiringNames.has(workerId) ? `${workerId}~${crypto.randomUUID()}` : workerId,
  });
  const name = slot.name;
  // The native miss is reported asynchronously. Include callers that joined
  // before the callback started, but not older calls draining a previous isolate.
  const lookup = ++slot.lookups;
  try {
    // Only this lookup's stub can prove startup. Never share the RPC between
    // request contexts, or issue it twice if disconnect races source re-entry.
    let needsReady = true;
    /** @type {(() => void) | undefined} */
    let wakeProbe;
    const checkStartup = () => {
      if (!needsReady) return;
      needsReady = false;
      return abortEntrypoint(stub).ready();
    };
    const keepStartupAlive = () => {
      if (!needsReady) return;
      if (wakeProbe) wakeProbe();
      else keepLoaderTaskAlive(ctx, Promise.resolve().then(checkStartup));
    };
    const stub = loader.get(name, async () => {
      if (previous) keepStartupAlive();
      // A native miss supersedes any previous record for this name. Keep the
      // new load out of the sibling index until its code is ready.
      markNativeMiss(slot);
      let code;
      try {
        code = await factory();
      } catch (err) {
        // Never reject the named factory: workerd caches the startup error.
        slot.failure = { from: lookup, kind: err instanceof BundleReadError ? "unavailable" : "invalid" };
        retireFailedLoad(ctx, stub, slot);
        log?.("warn", "loader_failed", { worker_id: workerId, ...formatError(err) });
        return EVICTION_WORKER;
      }
      if (loadedWorkers.get(workerId) === slot) {
        recordLoadedWorker(workerId, name);
        if (onLoaded) keepLoaderTaskAlive(ctx, onLoaded());
      }
      return code;
    });
    if (!previous || signal?.aborted) {
      keepStartupAlive();
    } else if (signal) {
      signal.addEventListener("abort", keepStartupAlive, { once: true });
    } else {
      // Service RPC has no disconnect signal. Success or a native miss can
      // settle the delay early. Timer expiry starts a probe, not a release.
      const delay = Promise.withResolvers();
      const timer = setTimeout(delay.resolve, RPC_STARTUP_PROBE_DELAY_MS);
      wakeProbe = () => {
        clearTimeout(timer);
        delay.resolve(undefined);
      };
      keepLoaderTaskAlive(ctx, delay.promise.then(checkStartup));
    }
    return {
      workerId, stub, keepStartupAlive,
      rpcSucceeded() {
        needsReady = false;
        wakeProbe?.();
      },
      loadFailure: () => slot.failure && lookup >= slot.failure.from ? slot.failure.kind : null,
    };
  } catch (err) {
    if (slot !== previous) forgetLoadedWorker(slot);
    throw err;
  }
}

/** @param {string} workerId @param {string} [name] */
export function recordLoadedWorker(workerId, name = workerId) {
  const previous = loadedWorkers.get(workerId);
  if (previous) forgetLoadedWorker(previous);
  const parts = parseWorkerId(workerId);
  const familyKey = parts ? loadedFamilyKey(parts[0], parts[1]) : null;
  registerSlot({ workerId, name, familyKey, lookups: 0 });
}

/** @lintignore data-URL unit tests import this helper from a rewritten module. */
export function loadedWorkerCount() {
  return loadedWorkers.size;
}

/** @lintignore data-URL unit tests import this helper from a rewritten module. */
export function loadedWorkerIds() {
  return Array.from(loadedWorkers.keys());
}

/** @lintignore data-URL unit tests import this hook from a rewritten module. */
export function _resetLoadedWorkersForTest() {
  loadedWorkers.clear();
  loadedFamilies.clear();
  retiringNames.clear();
}

/** @param {string} workerId */
function siblingSlots(workerId) {
  const parts = parseWorkerId(workerId);
  if (!parts) return [];
  const family = loadedFamilies.get(loadedFamilyKey(parts[0], parts[1]));
  if (!family) return [];
  return [...family].filter((slot) => slot.workerId !== workerId);
}

/**
 * @lintignore data-URL unit tests import this helper from a rewritten module.
 * @param {string} workerId
 */
export function siblingsFor(workerId) {
  return siblingSlots(workerId).map((slot) => slot.workerId);
}

// Only the documented abortIsolateDynamic prefix signals native eviction.
const ABORT_SUCCESS_PREFIX = "internal error; reference =";

// get() has no lookup-only form. Throwing on a miss would leave a failed
// startup cached under the historical name, breaking rollback.
const EVICTION_WORKER = {
  compatibilityDate: DEFAULT_DYNAMIC_WORKER_COMPATIBILITY_DATE,
  mainModule: "evict.js",
  modules: { "evict.js": EVICTION_MODULE_SOURCE },
  globalOutbound: null,
};

/** @param {unknown} stub */
function abortEntrypoint(stub) {
  return /** @type {{ getEntrypoint(name: string): { ready(): Promise<void>, abort(reason: string): Promise<unknown> } }} */ (stub)
    .getEntrypoint("__WdlAbort__");
}

/** @param {unknown} stub */
async function abortStub(stub) {
  const entrypoint = abortEntrypoint(stub);
  try {
    await entrypoint.abort("wdl-evict");
    return { aborted: false, reason: "no_internal_error" };
  } catch (err) {
    if (errorMessage(err).startsWith(ABORT_SUCCESS_PREFIX)) return { aborted: true };
    return { aborted: false, reason: "unexpected", error: err };
  }
}

/** @param {LoaderContext} ctx @param {Promise<unknown>} task */
function keepLoaderTaskAlive(ctx, task) {
  // Teardown can reject waitUntil. Never turn a registration failure into
  // a cached startup failure for the named Worker.
  const cleanup = task.catch(() => {});
  try { ctx.waitUntil(cleanup); } catch {}
}

/** @param {LoaderContext} ctx @param {unknown} stub @param {WorkerSlot} slot */
function retireFailedLoad(ctx, stub, slot) {
  // The abort waits for the factory's return. Awaiting it here would deadlock.
  keepLoaderTaskAlive(ctx, abortStub(stub).then(({ aborted }) => {
    if (aborted) forgetLoadedWorker(slot);
  }));
}

/**
 * @param {{ env: Record<string, unknown>, workerId: string, slot?: WorkerSlot }} options
 */
export async function abortLoadedWorker({ env, workerId, slot = loadedWorkers.get(workerId) }) {
  if (!slot || loadedWorkers.get(workerId) !== slot || !slot.familyKey) {
    return { aborted: false, reason: "superseded" };
  }
  const loader = env.LOADER;
  if (!loader || typeof loader !== "object" || !("get" in loader) || typeof loader.get !== "function") {
    throw new Error("runtime loader binding is missing");
  }
  forgetLoadedWorker(slot);
  const primary = slot.name === workerId;
  if (primary) retiringNames.add(workerId);
  let missing = false;
  let released = false;
  const nextLookup = slot.lookups + 1;
  try {
    const stub = loader.get(slot.name, () => {
      missing = true;
      // An interrupted abort can restore the slot before this callback runs.
      markNativeMiss(slot);
      slot.failure = { from: nextLookup, kind: "unavailable" };
      return EVICTION_WORKER;
    });
    const result = await abortStub(stub);
    released = result.aborted;
    return missing && released ? { aborted: false, reason: "factory_called" } : result;
  } finally {
    // A native hit may itself be a pending reload. Restore only a live slot,
    // preserving its identity so a late source callback can still invalidate it.
    const restore = !released && slot.familyKey !== null && !loadedWorkers.has(workerId);
    if (primary && (released || restore)) retiringNames.delete(workerId);
    if (restore) registerSlot(slot);
  }
}

// Service-binding cold-loads must not call this — the version they pin
// may not be the active one, so aborting siblings would force gateway
// traffic into a needless cold-load.
/**
 * @param {{
 *   env: Record<string, unknown>,
 *   workerId: string,
 *   log?: ((level: string, event: string, fields?: Record<string, unknown>) => void) | null,
 * }} options
 */
export async function evictSiblings({ env, workerId, log: logger = null }) {
  const siblings = siblingSlots(workerId);
  if (siblings.length === 0) return { considered: 0, aborted: 0 };
  let aborted = 0;
  for (const slot of siblings) {
    const old = slot.workerId;
    let result;
    try {
      result = await abortLoadedWorker({ env, workerId: old, slot });
    } catch (err) {
      metrics.increment("loader_evictions", { service: serviceName, outcome: "failed" });
      if (logger) logger("warn", "evict_failed", {
        worker_id: old,
        triggered_by: workerId,
        ...formatError(err),
      });
      continue;
    }
    if (result.aborted) {
      aborted += 1;
      metrics.increment("loader_evictions", { service: serviceName, outcome: "aborted" });
      if (logger) logger("info", "evict_aborted", {
        worker_id: old,
        triggered_by: workerId,
      });
    } else {
      metrics.increment("loader_evictions", { service: serviceName, outcome: "skipped" });
      if (logger) logger("warn", "evict_skipped", {
        worker_id: old,
        triggered_by: workerId,
        reason: result.reason,
        ...(result.reason === "unexpected" ? formatError(result.error) : {}),
      });
    }
  }
  return { considered: siblings.length, aborted };
}
