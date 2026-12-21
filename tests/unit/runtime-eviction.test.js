import { test } from "node:test";
import assert from "node:assert/strict";
import { setImmediate } from "node:timers/promises";
import { namedLoader, RUNTIME_STATE_URL } from "../helpers/load-runtime-state.js";
import { makeCtx } from "../helpers/runtime-dispatch-fixtures.js";

const {
  BundleReadError,
  getWorkerFromLoader,
  recordLoadedWorker,
  loadedWorkerCount,
  loadedWorkerIds,
  siblingsFor,
  abortLoadedWorker,
  evictSiblings,
  expectedRuntimeServiceForNamespace,
  runtimeServiceAllowsNamespace,
  _resetLoadedWorkersForTest,
} = await import(RUNTIME_STATE_URL);

/** @param {{ behavior: string }} opts */
function makeAbortStub({ behavior }) {
  // behavior:
  //   "internal-error" → throw on abort, like workerd's real abortIsolate path
  //   "no-op"          → return cleanly (shim missing or older worker)
  //   "other-error"    → throw a non-internal-error
  return {
    LOADER: {
      get() {
        return {
          getEntrypoint() {
            return {
              async abort() {
                if (behavior === "internal-error") throw new Error("internal error; reference = abc");
                if (behavior === "internal-error-other") throw new Error("internal error; abort signal aborted");
                if (behavior === "internal-error-suffix") throw new Error("preamble: internal error; reference = abc");
                if (behavior === "other-error") throw new Error("kaboom");
                if (behavior === "false-error") return Promise.reject(false);
                // no-op: returns cleanly
              },
            };
          },
        };
      },
    },
  };
}

// Drive the host boundary without sharing a native stub across requests.
function pendingRetirement({ miss = false } = {}) {
  const gate = Promise.withResolvers();
  /** @type {string[]} */
  const names = [];
  const env = {
    LOADER: {
      get(/** @type {string} */ name, /** @type {() => any} */ factory) {
        names.push(name);
        if (miss) {
          const code = factory();
          assert.equal(code.globalOutbound, null);
          assert.equal(code.env, undefined);
          assert.equal(code.tails, undefined);
          assert.deepEqual(Object.keys(code.modules), [code.mainModule]);
          assert.match(code.modules[code.mainModule], /export class __WdlAbort__/);
        }
        return {
          getEntrypoint(/** @type {string} */ entrypoint) {
            assert.equal(entrypoint, "__WdlAbort__");
            return { abort: () => gate.promise };
          },
        };
      },
    },
  };
  return { env, names, gate };
}

const lookup = {
  get(/** @type {string} */ name, /** @type {() => Promise<unknown>} */ factory) {
    return { name, factory };
  },
};

function captureLogs() {
  /** @type {Array<{ level: string, event: string, fields: any }>} */
  const records = [];
  const log = (/** @type {string} */ level, /** @type {string} */ event, /** @type {any} */ fields) =>
    records.push({ level, event, fields });
  return { log, records };
}

test("recordLoadedWorker tracks ids; siblingsFor narrows to same ns/name", () => {
  _resetLoadedWorkersForTest();
  recordLoadedWorker("alpha:web:v1");
  recordLoadedWorker("alpha:web:v2");
  recordLoadedWorker("alpha:other:v1");
  recordLoadedWorker("beta:web:v1");

  assert.equal(loadedWorkerCount(), 4);
  assert.deepEqual(siblingsFor("alpha:web:v3").toSorted(), ["alpha:web:v1", "alpha:web:v2"]);
  // self is excluded
  assert.deepEqual(siblingsFor("alpha:web:v1"), ["alpha:web:v2"]);
  // no siblings → empty
  assert.deepEqual(siblingsFor("alpha:other:v1"), []);
  // malformed id → empty
  assert.deepEqual(siblingsFor("not-a-worker-id"), []);
});

test("runtime pool rule maps only __system__ dispatch to system-runtime", () => {
  assert.equal(expectedRuntimeServiceForNamespace("__system__"), "system-runtime");
  assert.equal(expectedRuntimeServiceForNamespace("demo"), "user-runtime");
  assert.equal(expectedRuntimeServiceForNamespace("__platform__"), "user-runtime");

  assert.equal(runtimeServiceAllowsNamespace("system-runtime", "__system__"), true);
  assert.equal(runtimeServiceAllowsNamespace("system-runtime", "demo"), false);
  assert.equal(runtimeServiceAllowsNamespace("user-runtime", "demo"), true);
  assert.equal(runtimeServiceAllowsNamespace("user-runtime", "__system__"), false);
  assert.equal(runtimeServiceAllowsNamespace("runtime", "demo"), false);
});

test("siblingsFor ignores entries with malformed ids", () => {
  _resetLoadedWorkersForTest();
  recordLoadedWorker("alpha:web:v1");
  recordLoadedWorker(""); // malformed
  recordLoadedWorker("alpha:web"); // malformed (only 2 segments)
  assert.deepEqual(siblingsFor("alpha:web:v2"), ["alpha:web:v1"]);
});

test("abortLoadedWorker treats `internal error; reference =` as success and removes the entry", async () => {
  _resetLoadedWorkersForTest();
  recordLoadedWorker("alpha:web:v1");
  const env = makeAbortStub({ behavior: "internal-error" });
  const result = await abortLoadedWorker({ env, workerId: "alpha:web:v1" });
  assert.deepEqual(result, { aborted: true });
  assert.equal(loadedWorkerCount(), 0);
});

test("a missing native worker retires only the cleanup module and releases its name", async () => {
  _resetLoadedWorkersForTest();
  const workerId = "alpha:web:v1";
  recordLoadedWorker(workerId);
  const { env, gate, names } = pendingRetirement({ miss: true });
  const { records, log } = captureLogs();
  const pending = evictSiblings({ env, workerId: "alpha:web:v2", log });
  assert.deepEqual(await evictSiblings({ env, workerId: "alpha:web:v3" }), { considered: 0, aborted: 0 });
  gate.reject(new Error("internal error; reference = cleanup"));
  assert.deepEqual(await pending, { considered: 1, aborted: 0 });
  assert.deepEqual(names, [workerId]);
  assert.equal(records[0].event, "evict_skipped");
  assert.equal(records[0].fields.reason, "factory_called");
  assert.equal(loadedWorkerCount(), 0);
  assert.equal((await getWorkerFromLoader(lookup, workerId, assert.fail, makeCtx())).stub.name, workerId);
});

test("concurrent pinned loads share a replacement through retirement and the next eviction", async () => {
  _resetLoadedWorkersForTest();
  const workerId = "alpha:web:v1";
  recordLoadedWorker(workerId);
  const { env, gate } = pendingRetirement({ miss: true });
  const retiring = abortLoadedWorker({ env, workerId });
  const currentName = async () => (await getWorkerFromLoader(lookup, workerId, assert.fail, makeCtx())).stub.name;
  const code = Promise.withResolvers();
  const { stub: first } = await getWorkerFromLoader(lookup, workerId, () => code.promise, makeCtx());
  assert.notEqual(first.name, workerId);
  assert.equal(await currentName(), first.name);
  const pending = first.factory();
  assert.deepEqual(siblingsFor("alpha:web:v2"), []);
  code.resolve("v1 code");
  assert.equal(await pending, "v1 code");
  assert.deepEqual(siblingsFor("alpha:web:v2"), [workerId]);
  gate.reject(new Error("internal error; reference = cleanup"));
  assert.deepEqual(await retiring, { aborted: false, reason: "factory_called" });
  assert.equal(await currentName(), first.name);

  const next = pendingRetirement();
  const sweep = evictSiblings({ env: next.env, workerId: "alpha:web:v3" });
  assert.deepEqual(next.names, [first.name]);
  next.gate.reject(new Error("internal error; reference = replacement"));
  assert.deepEqual(await sweep, { considered: 1, aborted: 1 });
  assert.equal(await currentName(), workerId);
});

test("another generation cannot reuse a name whose original retirement is still pending", async () => {
  _resetLoadedWorkersForTest();
  const workerId = "alpha:web:v1";
  recordLoadedWorker(workerId);
  const { env, gate } = pendingRetirement();
  const retiring = abortLoadedWorker({ env, workerId });
  const load = () => getWorkerFromLoader(lookup, workerId, async () => "code", makeCtx());
  const { stub: first } = await load();
  await first.factory();
  await abortLoadedWorker({ env: makeAbortStub({ behavior: "internal-error" }), workerId });
  const { stub: second } = await load();
  assert.notEqual(second.name, workerId);
  assert.notEqual(second.name, first.name);
  await second.factory();
  gate.reject(new Error("late failure"));
  assert.equal((await retiring).reason, "unexpected");
  assert.equal((await load()).stub.name, second.name);
  assert.deepEqual(loadedWorkerIds(), [workerId]);
  await abortLoadedWorker({ env: makeAbortStub({ behavior: "internal-error" }), workerId });
  assert.notEqual((await load()).stub.name, workerId, "the primary abort never succeeded");
});

test("a late replacement abort failure cannot roll back an in-progress load on the primary name", async () => {
  _resetLoadedWorkersForTest();
  const workerId = "alpha:web:v1";
  recordLoadedWorker(workerId);
  const load = () => getWorkerFromLoader(lookup, workerId, async () => "code", makeCtx());
  const first = pendingRetirement();
  const primary = abortLoadedWorker({ env: first.env, workerId });
  const { stub: replacement } = await load();
  await replacement.factory();
  first.gate.reject(new Error("internal error; reference = old"));
  await primary;

  const second = pendingRetirement();
  const retiring = abortLoadedWorker({ env: second.env, workerId });
  const { stub: next } = await load();
  assert.equal(next.name, workerId);
  second.gate.reject(new Error("late failure"));
  await retiring;
  assert.equal((await load()).stub.name, next.name);
  await next.factory();
  assert.equal((await load()).stub.name, next.name);
  assert.deepEqual(siblingsFor("alpha:web:v2"), [workerId]);
});

test("a failed cleanup cannot expose a cleanup module to later requests", async () => {
  _resetLoadedWorkersForTest();
  const workerId = "alpha:web:v1";
  recordLoadedWorker(workerId);
  const { env, gate } = pendingRetirement({ miss: true });
  const pending = abortLoadedWorker({ env, workerId });
  gate.reject(new Error("cleanup RPC failed"));
  assert.equal((await pending).reason, "unexpected");
  assert.equal(loadedWorkerCount(), 0);
  const { stub: retry } = await getWorkerFromLoader(lookup, workerId, async () => "real code", makeCtx());
  assert.notEqual(retry.name, workerId);
  assert.equal(await retry.factory(), "real code");
});

test("a synchronous loader failure releases only its own reservation", async () => {
  _resetLoadedWorkersForTest();
  const workerId = "alpha:web:v1";
  recordLoadedWorker(workerId);
  const { env, gate } = pendingRetirement();
  const retiring = abortLoadedWorker({ env, workerId });
  const broken = { get() { throw new Error("loader unavailable"); } };
  const fail = () => getWorkerFromLoader(broken, workerId, assert.fail, makeCtx());
  await assert.rejects(fail, /loader unavailable/);
  assert.equal(loadedWorkerCount(), 0);
  const { stub: pending } = await getWorkerFromLoader(lookup, workerId, async () => "code", makeCtx());
  await assert.rejects(fail, /loader unavailable/);
  assert.equal((await getWorkerFromLoader(lookup, workerId, assert.fail, makeCtx())).stub.name, pending.name);
  await pending.factory();
  gate.reject(new Error("internal error; reference = old"));
  await retiring;
});

test("a failed native lookup is not an abort even if its error has the success prefix", async () => {
  _resetLoadedWorkersForTest();
  const workerId = "alpha:web:v1";
  recordLoadedWorker(workerId);
  const env = { LOADER: { get() { throw new Error("internal error; reference = lookup"); } } };
  const { records, log } = captureLogs();
  const result = await evictSiblings({ env, workerId: "alpha:web:v2", log });
  assert.deepEqual(result, { considered: 1, aborted: 0 });
  assert.equal(records[0].event, "evict_failed");
  assert.deepEqual(loadedWorkerIds(), [workerId]);
  assert.equal((await getWorkerFromLoader(lookup, workerId, assert.fail, makeCtx())).stub.name, workerId);
});

test("a failed cold load leaves no cached rejection and retries the same version", async () => {
  _resetLoadedWorkersForTest();
  const workerId = "alpha:web:v1";
  const ctx = makeCtx();
  const loader = namedLoader();
  let builds = 0;
  let ready = 0;
  const load = () => getWorkerFromLoader(loader, workerId, async () => {
    if (++builds === 1) throw new Error("proxy unavailable");
    return "real code";
  }, ctx, { onLoaded: async () => ready++ });

  const [{ stub: first }, { stub: other }] = await Promise.all([load(), load()]);
  assert.equal(first.ready, other.ready);
  assert.equal((await first.ready).globalOutbound, null);
  assert.equal(ready, 0);
  assert.deepEqual(siblingsFor("alpha:web:v2"), []);
  await Promise.all(ctx.tasks);
  assert.equal(loader.cache.size, 0);
  assert.equal(loadedWorkerCount(), 0);
  const { stub: retry } = await load();
  assert.equal(await retry.ready, "real code");
  assert.equal((await load()).stub.ready, retry.ready);
  assert.equal(ready, 1);
  assert.equal(builds, 2);
});

test("ordinary HTTP hits need no probe and prompt RPC success releases the hold immediately", async (t) => {
  t.mock.timers.enable({ apis: ["setTimeout"] });
  _resetLoadedWorkersForTest();
  const workerId = "alpha:web:v1";
  recordLoadedWorker(workerId);
  let probes = 0;
  const loader = {
    get() {
      return { getEntrypoint() { probes++; return { async ready() {} }; } };
    },
  };
  const ctx = makeCtx();
  const controller = new AbortController();
  await getWorkerFromLoader(loader, workerId, assert.fail, ctx, { signal: controller.signal });
  assert.equal(ctx.tasks.length, 0, "ordinary HTTP hits schedule no background work");

  const rpc = makeCtx();
  const pending = getWorkerFromLoader(loader, workerId, assert.fail, rpc);
  assert.equal(rpc.tasks.length, 1, "RPC has no disconnect signal and must register immediately");
  const loaded = await pending;
  t.mock.timers.tick(24);
  await setImmediate();
  assert.equal(probes, 0);
  loaded.rpcSucceeded();
  let drained = false;
  const done = Promise.all(rpc.tasks).then(() => { drained = true; });
  await setImmediate();
  assert.equal(drained, true, "successful RPC must not wait for the fallback timer");
  t.mock.timers.tick(1);
  await done;
  assert.equal(probes, 0);
});

test("a native miss starts the RPC probe without waiting for the fallback timer", async (t) => {
  t.mock.timers.enable({ apis: ["setTimeout"] });
  _resetLoadedWorkersForTest();
  const workerId = "alpha:web:v1";
  recordLoadedWorker(workerId);
  const ctx = makeCtx();
  const source = Promise.withResolvers();
  const loader = namedLoader();
  const { stub } = await getWorkerFromLoader(loader, workerId, () => source.promise, ctx);
  let drained = false;
  const done = Promise.all(ctx.tasks).then(() => { drained = true; });
  await setImmediate();
  assert.equal(drained, false);
  source.resolve("code");
  assert.equal(await stub.ready, "code");
  await setImmediate();
  assert.equal(drained, true, "cold startup must release the delayed check");
  await done;
});

test("startup probes wait for readiness and coalesce across returns, disconnects and late misses", async (t) => {
  t.mock.timers.enable({ apis: ["setTimeout"] });
  for (const mode of ["rpc", "rpc-error", "disconnected", "disconnect-after-get", "early-return"]) {
    _resetLoadedWorkersForTest();
    const workerId = "alpha:web:v1";
    recordLoadedWorker(workerId);
    const ctx = makeCtx();
    const started = Promise.withResolvers();
    const controller = new AbortController();
    if (mode === "disconnected") controller.abort();
    let probes = 0;
    const loader = {
      get(/** @type {string} */ _name, /** @type {() => Promise<unknown>} */ factory) {
        return {
          factory,
          getEntrypoint() {
            return { ready() { probes++; return started.promise; } };
          },
        };
      },
    };
    const { stub, keepStartupAlive } = await getWorkerFromLoader(loader, workerId, async () => "code", ctx, {
      signal: mode.startsWith("rpc") ? undefined : controller.signal,
    });
    if (mode === "early-return" || mode === "rpc-error") keepStartupAlive();
    if (mode === "disconnect-after-get") controller.abort();
    let drained = false;
    const hold = Promise.all(ctx.tasks).then(() => { drained = true; });
    t.mock.timers.tick(24);
    await setImmediate();
    assert.equal(probes, mode === "rpc" ? 0 : 1, mode);
    assert.equal(drained, false, mode);
    if (mode === "early-return") controller.abort();
    t.mock.timers.tick(1);
    await setImmediate();
    assert.equal(probes, 1, mode);
    assert.equal(drained, false, mode);
    assert.equal(await stub.factory(), "code");
    await setImmediate();
    assert.equal(drained, false, mode);
    assert.equal(probes, 1, "the late source callback must not probe twice");
    started.resolve(undefined);
    await hold;
  }
});

test("a failed native reload only marks lookups that joined that startup", async () => {
  _resetLoadedWorkersForTest();
  const workerId = "alpha:web:v1";
  const loader = namedLoader();
  const ctx = makeCtx();
  const load = (/** @type {() => Promise<string>} */ factory) =>
    getWorkerFromLoader(loader, workerId, factory, ctx);
  const initial = await load(async () => "initial");
  assert.equal(await initial.stub.ready, "initial");
  const draining = await load(assert.fail);
  loader.cache.delete(workerId);

  const source = Promise.withResolvers();
  const [first, joined] = await Promise.all([load(() => source.promise), load(assert.fail)]);
  const later = await load(assert.fail);
  source.reject(new BundleReadError("proxy unavailable"));
  await first.stub.ready;
  await Promise.all(ctx.tasks);
  const next = await load(async () => "recovered");
  assert.equal(await next.stub.ready, "recovered");
  assert.equal(next.loadFailure(), null);
  assert.equal(draining.loadFailure(), null);
  for (const request of [first, joined, later]) {
    assert.equal(request.stub.ready, first.stub.ready);
    assert.equal(request.loadFailure(), "unavailable");
  }
});

test("failed replacements release each native name while the primary is retiring", async () => {
  _resetLoadedWorkersForTest();
  const workerId = "alpha:web:v1";
  recordLoadedWorker(workerId);
  const { env, gate } = pendingRetirement();
  const pending = abortLoadedWorker({ env, workerId });
  const loader = namedLoader();
  for (let i = 0; i < 3; i++) {
    const ctx = makeCtx();
    const { stub: failed } = await getWorkerFromLoader(loader, workerId, async () => { throw new Error("load failed"); }, ctx);
    assert.notEqual(failed.name, workerId);
    await failed.ready;
    await Promise.all(ctx.tasks);
    assert.equal(loader.cache.size, 0);
    assert.equal(loadedWorkerCount(), 0);
  }
  const { stub: retry } = await getWorkerFromLoader(loader, workerId, async () => "code", makeCtx());
  assert.notEqual(retry.name, workerId);
  gate.reject(new Error("internal error; reference = old"));
  await pending;
  assert.equal(await retry.ready, "code");
  assert.equal((await getWorkerFromLoader(loader, workerId, assert.fail, makeCtx())).stub.name, retry.name);
});

test("concurrent retries after interrupted failed-load cleanup share one recovered worker", async () => {
  _resetLoadedWorkersForTest();
  const workerId = "alpha:web:v1";
  const loader = namedLoader();
  const late = Promise.withResolvers();
  const first = makeCtx();
  const outage = Promise.withResolvers();
  const { stub: failed } = await getWorkerFromLoader(loader, workerId, () => outage.promise, first);
  const original = failed.getEntrypoint("__WdlAbort__");
  failed.getEntrypoint = () => ({ ...original, abort: () => late.promise });
  outage.reject(new Error("offline"));
  await failed.ready;
  let builds = 0;
  const retry = () => getWorkerFromLoader(loader, workerId, async () => {
    builds++;
    return "recovered";
  }, makeCtx());
  const retries = await Promise.all(Array.from({ length: 6 }, retry));
  for (const { stub } of retries) {
    assert.equal(stub.name, retries[0].stub.name);
    assert.equal(await stub.ready, "recovered");
  }
  assert.equal(builds, 1);
  late.resolve(original.abort());
  await Promise.all(first.tasks);
  assert.deepEqual(siblingsFor("alpha:web:v2"), [workerId]);
  assert.equal(loader.cache.size, 1);
});

test("a late abort confirmation cannot publish a second cleanup worker as a cache hit", async () => {
  _resetLoadedWorkersForTest();
  const workerId = "alpha:web:v1";
  const removed = Promise.withResolvers();
  const confirm = Promise.withResolvers();
  const interrupt = Promise.withResolvers();
  let attempts = 0;
  const native = namedLoader(async (remove) => {
    // Only the first retry removes the worker. Its confirmation is delayed
    // until the next probe has recreated the placeholder under the same name.
    if (++attempts === 2) {
      remove();
      removed.resolve(undefined);
      await confirm.promise;
      return;
    }
    await interrupt.promise;
    throw new Error("interrupted");
  });
  let builds = 0;
  const load = () => getWorkerFromLoader(native, workerId, async () => {
    if (++builds === 1) throw new Error("offline");
    return "recovered";
  }, makeCtx());
  const { stub: first } = await load();
  await first.ready;
  const retry = load();
  await removed.promise;
  const concurrent = load();
  confirm.resolve(undefined);
  const replacement = await retry;
  interrupt.resolve(undefined);
  const joined = await concurrent;
  const next = await load();
  assert.equal(await next.stub.ready, "recovered");
  assert.equal(replacement.stub.ready, next.stub.ready);
  assert.equal(joined.stub.ready, next.stub.ready);
  assert.equal(builds, 2);
  assert.notEqual(next.stub.name, first.name);
});

test("a failed sibling abort cannot restore a concurrent failed reload as a live worker", async () => {
  _resetLoadedWorkersForTest();
  const workerId = "alpha:web:v1";
  recordLoadedWorker(workerId);
  const loader = namedLoader(() => { throw new Error("interrupted"); });
  // The native entry is gone. Retire it before the reload callback starts.
  const reload = getWorkerFromLoader(loader, workerId, async () => { throw new Error("offline"); }, makeCtx());
  const retiring = abortLoadedWorker({ env: { LOADER: loader }, workerId });
  const failed = await reload;
  await failed.stub.ready;
  assert.equal((await retiring).reason, "unexpected");
  assert.deepEqual(siblingsFor("alpha:web:v2"), []);
  const next = await getWorkerFromLoader(loader, workerId, async () => "recovered", makeCtx());
  assert.equal(await next.stub.ready, "recovered");
});

test("a late eviction miss invalidates a restored slot but not an earlier warm request", async () => {
  _resetLoadedWorkersForTest();
  const workerId = "alpha:web:v1";
  recordLoadedWorker(workerId);
  const warm = await getWorkerFromLoader(lookup, workerId, assert.fail, makeCtx());
  const native = namedLoader();
  const start = Promise.withResolvers();
  const loader = {
    get(/** @type {string} */ name, /** @type {() => unknown} */ factory) {
      native.get(name, async () => { await start.promise; return factory(); });
      return { getEntrypoint: () => ({ async abort() { throw new Error("interrupted"); } }) };
    },
  };
  assert.equal((await abortLoadedWorker({ env: { LOADER: loader }, workerId })).reason, "unexpected");
  const joined = await getWorkerFromLoader(native, workerId, assert.fail, makeCtx());
  start.resolve(undefined);
  await joined.stub.ready;
  assert.equal(warm.loadFailure(), null);
  assert.equal(joined.loadFailure(), "unavailable");
  assert.deepEqual(siblingsFor("alpha:web:v2"), []);
  const next = await getWorkerFromLoader(native, workerId, async () => "recovered", makeCtx());
  assert.equal(await next.stub.ready, "recovered");
});

test("unconfirmed cleanup keeps one private slot until the same name can be released", async () => {
  _resetLoadedWorkersForTest();
  const workerId = "alpha:web:v1";
  recordLoadedWorker(workerId);
  const { env, gate } = pendingRetirement();
  const retiring = abortLoadedWorker({ env, workerId });
  let blocked = true;
  const native = namedLoader((remove) => {
    if (blocked) throw new Error("not confirmed");
    remove();
  });
  const ended = { waitUntil() { throw new Error("context closed"); } };
  const { stub } = await getWorkerFromLoader(native, workerId, async () => { throw new Error("offline"); }, ended);
  assert.notEqual(stub.name, workerId);
  assert.equal((await stub.ready).globalOutbound, null);
  for (let attempt = 0; attempt < 3; attempt++) {
    await Promise.all(Array.from({ length: 3 }, () =>
      assert.rejects(getWorkerFromLoader(native, workerId, assert.fail, makeCtx()), /cleanup is still pending/)
    ));
    assert.deepEqual([...native.cache.keys()], [stub.name]);
    assert.deepEqual(siblingsFor("alpha:web:v2"), []);
  }
  gate.reject(new Error("internal error; reference = original"));
  await retiring;
  blocked = false;
  const { stub: next } = await getWorkerFromLoader(native, workerId, async () => "recovered", makeCtx());
  assert.equal(await next.ready, "recovered");
  assert.deepEqual([...native.cache.keys()], [workerId]);
});

test("a delayed sibling sweep cannot abort a version reloaded under the same name", async () => {
  _resetLoadedWorkersForTest();
  recordLoadedWorker("alpha:web:v1");
  const v2 = "alpha:web:v2";
  recordLoadedWorker(v2);
  const { env, gate, names } = pendingRetirement();
  const pending = evictSiblings({ env, workerId: "alpha:web:v3" });
  const { stub: fresh } = await getWorkerFromLoader(lookup, v2, async () => "v2 code", makeCtx());
  assert.equal(fresh.name, v2);
  await fresh.factory();
  gate.reject(new Error("internal error; reference = v1"));
  assert.deepEqual(await pending, { considered: 2, aborted: 1 });
  assert.deepEqual(names, ["alpha:web:v1"]);
  assert.deepEqual(loadedWorkerIds(), [v2]);
});

test("abortLoadedWorker does NOT treat other `internal error;` phrasings as success", async () => {
  _resetLoadedWorkersForTest();
  recordLoadedWorker("alpha:web:v1");
  const env = makeAbortStub({ behavior: "internal-error-other" });
  const result = await abortLoadedWorker({ env, workerId: "alpha:web:v1" });
  // Only the documented `internal error; reference =` shape signals abort
  // success. Anything else stays in the unexpected branch — the entry
  // remains in the registry for caller-side decisioning.
  assert.equal(result.aborted, false);
  assert.equal(result.reason, "unexpected");
  assert.equal(loadedWorkerCount(), 1);
});

test("abortLoadedWorker requires the success prefix at index 0 (startsWith, not includes)", async () => {
  _resetLoadedWorkersForTest();
  recordLoadedWorker("alpha:web:v1");
  // A nested workerd error wrapper that includes the abort-success phrase
  // somewhere mid-string (e.g. inside a JSRPC chain annotation) must NOT
  // be treated as success. workerd's own upstream test asserts
  // `startsWith('internal error; reference = ')`; we mirror that anchor.
  const env = makeAbortStub({ behavior: "internal-error-suffix" });
  const result = await abortLoadedWorker({ env, workerId: "alpha:web:v1" });
  assert.equal(result.aborted, false);
  assert.equal(result.reason, "unexpected");
  assert.equal(loadedWorkerCount(), 1);
});

test("abortLoadedWorker reports the no-op branch and keeps the entry recorded", async () => {
  _resetLoadedWorkersForTest();
  recordLoadedWorker("alpha:web:v1");
  const env = makeAbortStub({ behavior: "no-op" });
  const result = await abortLoadedWorker({ env, workerId: "alpha:web:v1" });
  assert.equal(result.aborted, false);
  assert.equal(result.reason, "no_internal_error");
  // The entry should remain because the abort visibly did not take effect.
  assert.equal(loadedWorkerCount(), 1);
});

test("abortLoadedWorker surfaces unexpected errors as { aborted: false, reason: 'unexpected' }", async () => {
  _resetLoadedWorkersForTest();
  recordLoadedWorker("alpha:web:v1");
  const env = makeAbortStub({ behavior: "other-error" });
  const result = await abortLoadedWorker({ env, workerId: "alpha:web:v1" });
  assert.equal(result.aborted, false);
  assert.equal(result.reason, "unexpected");
  assert.match(String(result.error?.message || ""), /kaboom/);
  // Entry stays — caller decides what to do with the unexpected error.
  assert.equal(loadedWorkerCount(), 1);
});

test("evictSiblings preserves falsey unexpected errors in diagnostics", async () => {
  _resetLoadedWorkersForTest();
  recordLoadedWorker("alpha:web:v1");
  recordLoadedWorker("alpha:web:v2");
  const { log, records } = captureLogs();

  await evictSiblings({
    env: makeAbortStub({ behavior: "false-error" }),
    workerId: "alpha:web:v2",
    log,
  });

  assert.deepEqual(records.at(-1), {
    level: "warn",
    event: "evict_skipped",
    fields: {
      worker_id: "alpha:web:v1",
      triggered_by: "alpha:web:v2",
      reason: "unexpected",
      error_message: "false",
    },
  });
});

test("evictSiblings aborts every same-ns/same-name sibling and keeps current loaded", async () => {
  _resetLoadedWorkersForTest();
  recordLoadedWorker("alpha:web:v1");
  recordLoadedWorker("alpha:web:v2");
  recordLoadedWorker("alpha:web:v3");
  recordLoadedWorker("alpha:other:v1"); // unrelated
  recordLoadedWorker("beta:web:v1"); // unrelated ns
  const env = makeAbortStub({ behavior: "internal-error" });
  const { log, records } = captureLogs();

  const result = await evictSiblings({ env, workerId: "alpha:web:v3", log });

  assert.equal(result.considered, 2);
  assert.equal(result.aborted, 2);
  // All non-target loaded workers in same ns/name removed; unrelated stay.
  const remaining = loadedWorkerIds().toSorted();
  assert.deepEqual(remaining, ["alpha:other:v1", "alpha:web:v3", "beta:web:v1"]);
  // Each abort should produce one info-level log line.
  const infos = records.filter((r) => r.event === "evict_aborted");
  assert.equal(infos.length, 2);
  assert.equal(new Set(infos.map((r) => r.fields.worker_id)).size, 2);
  for (const r of infos) {
    assert.equal(r.fields.triggered_by, "alpha:web:v3");
    assert.equal(r.level, "info");
  }
});

test("evictSiblings with no siblings is a no-op and produces no abort logs", async () => {
  _resetLoadedWorkersForTest();
  recordLoadedWorker("alpha:web:v3");
  const env = makeAbortStub({ behavior: "internal-error" });
  const { log, records } = captureLogs();
  const result = await evictSiblings({ env, workerId: "alpha:web:v3", log });
  assert.deepEqual(result, { considered: 0, aborted: 0 });
  assert.equal(records.length, 0);
});

test("evictSiblings logs evict_skipped when abort returns no_internal_error", async () => {
  _resetLoadedWorkersForTest();
  recordLoadedWorker("alpha:web:v1");
  recordLoadedWorker("alpha:web:v2");
  const env = makeAbortStub({ behavior: "no-op" });
  const { log, records } = captureLogs();
  const result = await evictSiblings({ env, workerId: "alpha:web:v2", log });
  assert.equal(result.considered, 1);
  assert.equal(result.aborted, 0);
  assert.equal(records.length, 1);
  assert.equal(records[0].event, "evict_skipped");
  assert.equal(records[0].fields.reason, "no_internal_error");
  // Entry stays because abort did not take effect.
  assert.equal(loadedWorkerIds().toSorted().join(","), "alpha:web:v1,alpha:web:v2");
});
