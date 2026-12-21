import { test } from "node:test";
import assert from "node:assert/strict";
import {
  adminPost,
  delay,
  deployAndPromote,
  gatewayFetch,
  gatewayWorkerId,
  queueDelayedKey,
  queueStreamKey,
  queueStreamMessage,
  queueStreamMessageFields,
  readIntegrationJson,
  runtimeDispatchPost,
  runtimeInternalGet,
  serviceInternalGet,
  serviceInternalPost,
  setupIntegrationSuite,
  sh,
  structuredServiceLogEvents,
  uniqueNs,
  waitUntil,
  withServiceStopped,
  workerFetchCallerSource,
} from "./helpers/index.js";
import { composeExec } from "./helpers/compose.js";
import { serviceInternalPostAsync } from "./helpers/internal-http.js";
import { parseCounters } from "./helpers/prometheus.js";
import { redisXAdd, redisZCard } from "./helpers/redis.js";

setupIntegrationSuite();

const ABORT_KEY = `wdl_loader_evictions_total{outcome="aborted",service="user-runtime"}`;
const SKIP_KEY = `wdl_loader_evictions_total{outcome="skipped",service="user-runtime"}`;

test("no-D1/R2 worker with function default is exposed as fetch handler", async () => {
  await deployAndPromote("runtime-fn-default", "app", {
    code: `
      export default function(request) {
        return new Response("fn:" + new URL(request.url).pathname);
      }
    `,
  });

  const response = await gatewayFetch("runtime-fn-default", "/app/hello");

  assert.equal(response.status, 200);
  assert.equal(await response.text(), "fn:/hello");
});

test("promoting a new version triggers user-runtime to abort the previous loaded sibling", async () => {
  // user-runtime counters are process-local singletons across the suite;
  // assert deltas, not absolutes.
  const before = parseCounters(runtimeInternalGet("/_metrics"));
  const baseline = before.get(ABORT_KEY) ?? 0;

  // v1 load: gateway-routed fetch causes runtime to cold-load worker.
  await deployAndPromote("evict-rt", "victim", {
    code: "export default { fetch() { return new Response('v1'); } };",
  });
  const r1 = await gatewayFetch("evict-rt", "/victim");
  assert.equal(r1.status, 200);
  assert.equal(await r1.text(), "v1");

  // v2 promote: gateway invalidates routes:<ns>, next fetch cold-loads v2
  // and (in the runtime's `LOADER.get` factory wrap) schedules eviction of
  // already-loaded sibling versions of the same <ns>:<name>.
  await deployAndPromote("evict-rt", "victim", {
    code: "export default { fetch() { return new Response('v2'); } };",
  });
  const r2 = await gatewayFetch("evict-rt", "/victim");
  assert.equal(r2.status, 200);
  assert.equal(await r2.text(), "v2");

  // Eviction is fire-and-forget (ctx.waitUntil) — let drain finish before
  // scraping. abortIsolate's cache eviction itself is immediate per workerd
  // semantics, so the counter increments as soon as the abort RPC rejects
  // with `internal error; reference = ...`.
  await waitUntil(
    "user-runtime records the v1 sibling abort",
    () => {
      const after = parseCounters(runtimeInternalGet("/_metrics"));
      const observed = after.get(ABORT_KEY) ?? 0;
      return observed - baseline >= 1;
    },
    { timeoutMs: 10_000, intervalMs: 250 },
  );

  // Verify the increment is exactly 1: only one historical sibling existed
  // (v1), so we should not double-evict or chain into other namespaces.
  const after = parseCounters(runtimeInternalGet("/_metrics"));
  assert.equal((after.get(ABORT_KEY) ?? 0) - baseline, 1, "exactly one v1 abort");
});

test("native loader startup survives cancellation of the initiating request", () => {
  composeExec("user-runtime", [
    "workerd", "test", "--experimental", "-b", "/app/dist/workerd-configs/workerd-loader-test.bin",
  ]);
});

test("a cold load reports bundle failure to bindings and event dispatch until the proxy recovers", async () => {
  const ns = uniqueNs("evict-retry");
  const version = await deployAndPromote(ns, "cold", {
    code: `
      import { WorkerEntrypoint } from "cloudflare:workers";
      let boot;
      export default class extends WorkerEntrypoint {
        identity() { return boot ??= crypto.randomUUID(); }
        fetch() { return Response.json(this.identity()); }
        scheduled() {}
        queue(batch) { batch.ackAll(); }
      }
    `,
    queueConsumers: [{ queue: "jobs", maxRetries: 3, retryDelaySeconds: 60 }],
  });
  await deployAndPromote(ns, "warm", {
    code: "let boot;\n" + workerFetchCallerSource(`
      const path = new URL(req.url).pathname;
      if (path === "/fetch") return await env.T.fetch(req);
      if (path === "/rpc") return Response.json(await env.T.identity());
      return Response.json(boot ??= crypto.randomUUID());
    `),
    bindings: { T: { type: "service", service: "cold" } },
  });
  const read = async (/** @type {string} */ path) => readIntegrationJson(await gatewayFetch(ns, path), 200);
  const before = await read("/warm/");
  const headers = { "x-worker-id": gatewayWorkerId(ns, "cold", version) };
  const dispatchEvents = () => Promise.all([
    serviceInternalPostAsync("user-runtime", 8088, "/_scheduled", {
      scheduledTime: Date.now(), cron: "* * * * *",
    }, headers),
    serviceInternalPostAsync("user-runtime", 8088, "/_queued", {
      queue: "jobs",
      messages: [queueStreamMessage({ id: "m1", body: "payload", contentType: "text" })],
    }, headers),
  ]);
  await withServiceStopped("redis-proxy-user", async () => {
    const failure = await readIntegrationJson(await gatewayFetch(ns, "/cold/"), 502);
    assert.equal(failure.error, "runtime_error");
    // Exercise the Scheduler reader too, without using the stopped producer proxy.
    redisXAdd(queueStreamKey(ns, "jobs"), queueStreamMessageFields({
      id: "scheduled-batch", body: "payload", contentType: "text",
    }), { db: 1 });
    // The warm caller catches the binding exception and returns its message.
    const [fetchResponse, rpcResponse, events] = await Promise.all([
      gatewayFetch(ns, "/warm/fetch"),
      gatewayFetch(ns, "/warm/rpc"),
      dispatchEvents(),
    ]);
    const fetchFailure = await readIntegrationJson(fetchResponse, 500, "default fetch");
    const rpcFailure = await readIntegrationJson(rpcResponse, 500, "default RPC");
    assert.equal(fetchFailure.err, "Worker bundle could not be loaded");
    assert.match(rpcFailure.err, /^Worker bundle could not be loaded \[service binding default#identity /);
    for (const event of events) {
      const body = await readIntegrationJson(event, 200);
      assert.equal(body.outcome, "error");
      assert.equal(body.error, "Worker bundle could not be loaded");
      assert.equal(body.error_code, "worker_load_failed");
      assert.equal(body.result, undefined);
    }
    await waitUntil("Scheduler retries the undelivered message", () =>
      redisZCard(queueDelayedKey(ns, "jobs"), { db: 1 }) === 1);
    assert.ok(structuredServiceLogEvents("scheduler", "queue_dispatch_loader_error")
      .some((e) => e.worker_id === headers["x-worker-id"] && e.reason === "worker_load_failed"));
  });
  const loaded = await read("/cold/");
  assert.equal(typeof loaded, "string");
  assert.equal(await read("/cold/"), loaded);
  assert.equal(await read("/warm/fetch"), loaded);
  assert.equal(await read("/warm/rpc"), loaded);
  assert.equal(await read("/warm/"), before);
  const [scheduled, queued] = await dispatchEvents();
  assert.equal((await readIntegrationJson(scheduled, 200)).outcome, "ok");
  assert.equal((await readIntegrationJson(queued, 200)).result.outcome, "ok");
});

test("a native unload before sibling eviction preserves pinned RPC and rollback", async () => {
  const ns = uniqueNs("evict-gap");
  const v1 = await deployAndPromote(ns, "target", {
    code: `
      import { WorkerEntrypoint, abortIsolate } from "cloudflare:workers";
      let boot;
      export default class extends WorkerEntrypoint {
        identity() { return boot ??= crypto.randomUUID(); }
        fetch(request) {
          if (request.method === "POST") abortIsolate("test unload");
          return Response.json(this.identity());
        }
      }
    `,
  });
  await deployAndPromote(ns, "caller", {
    code: workerFetchCallerSource("return Response.json(await env.T.identity());"),
    bindings: { T: { type: "service", service: "target" } },
  });
  const read = async (/** @type {string} */ path) => readIntegrationJson(await gatewayFetch(ns, path), 200);
  const original = await read("/target/");
  assert.equal(await read("/caller/"), original);

  // Remove the native entry without notifying the host. Rejected events
  // must leave v1 absent for the subsequent v2 retirement probe.
  assert.equal((await gatewayFetch(ns, "/target/", { method: "POST" })).status, 502);
  const headers = { "x-worker-id": gatewayWorkerId(ns, "target", v1) };
  const cron = runtimeDispatchPost("/_scheduled", headers, {});
  assert.equal((await readIntegrationJson(cron, 400)).error, "invalid_scheduled_body");
  const queued = runtimeDispatchPost("/_queued", headers, {
    queue: "jobs",
    messages: [{ ...queueStreamMessage({ id: "m1", body: new Uint8Array(), contentType: "bytes" }), body_b64: "%%%" }],
  });
  assert.equal((await readIntegrationJson(queued, 400)).error, "queue_message_decode_failed");
  const run = runtimeDispatchPost("/internal/workflows/run", headers, {
    ns, worker: "target", frozenVersion: v1, workflowName: "orders", workflowKey: "wf_orders",
    className: "OrderWorkflow", instanceId: "expired", generation: 1, runToken: "run",
    createdAtMs: 1, dispatchDeadlineMs: 1,
  });
  assert.equal((await readIntegrationJson(run, 503)).error, "workflow_backend_unavailable");
  const skips = () => parseCounters(runtimeInternalGet("/_metrics")).get(SKIP_KEY) ?? 0;
  const before = skips();
  await deployAndPromote(ns, "target", {
    code: 'export default { fetch() { return Response.json("v2"); } };',
  });
  assert.equal(await read("/target/"), "v2");
  await waitUntil("retirement observed the missing v1", () => skips() > before,
    { timeoutMs: 10_000, intervalMs: 250 });

  const reloaded = await read("/caller/");
  assert.equal(typeof reloaded, "string");
  assert.notEqual(reloaded, original);
  assert.notEqual(reloaded, "v2");
  const rollback = await adminPost(`/ns/${ns}/worker/target/promote`, { version: v1 });
  assert.equal(rollback.status, 200);
  assert.equal(await read("/target/"), reloaded);
});

test("opt-in user isolate limit unloads only the over-budget worker and reports queue failure", async () => {
  const ns = uniqueNs("limited");
  const version = await deployAndPromote(ns, "target", {
    code: `
      let boot;
      const retained = [];
      async function exceed() {
        // Bounded external memory, with a return to workerd after each chunk.
        for (let i = 0; i < 17; i++) {
          retained.push(new Uint8Array(16 * 1024 * 1024));
          await scheduler.wait(1);
        }
      }
      export default {
        async fetch(request) {
          if (new URL(request.url).pathname === "/large") await exceed();
          return Response.json(boot ??= crypto.randomUUID());
        },
        queue: exceed,
      };
    `,
  });
  const other = await deployAndPromote(ns, "other", {
    code: "let boot; export default { fetch() { return Response.json(boot ??= crypto.randomUUID()); } };",
  });
  const target = { "x-worker-id": gatewayWorkerId(ns, "target", version) };
  const canary = { "x-worker-id": gatewayWorkerId(ns, "other", other) };
  // Exercise the real compiled config without restarting the shared runtime
  // or changing its limit for the next test in this shard.
  const host = `wdl-${ns}`;
  const container = sh([
    "docker", "compose", "run", "--no-deps", "-d", "-T", "--name", host, "user-runtime",
  ], { env: { USER_RUNTIME_ISOLATE_MEMORY_MB: "256" } }).trim();
  try {
    await waitUntil("limited user-runtime", () => serviceInternalGet(host, 8088, "/_healthz").status === 200);
    const boot = (/** @type {Record<string, string>} */ headers) =>
      readIntegrationJson(serviceInternalGet(host, 8081, "/", headers), 200, "isolate boot");
    const unaffected = await boot(canary);
    const before = await boot(target);
    const failure = await readIntegrationJson(serviceInternalGet(host, 8081, "/large", target), 502);
    assert.equal(failure.error, "runtime_error");
    assert.notEqual(await boot(target), before);

    const queued = serviceInternalPost(host, 8088, "/_queued", {
      queue: "jobs",
      messages: [queueStreamMessage({ id: "m1", body: "payload", contentType: "text" })],
    }, target);
    const body = await readIntegrationJson(queued, 200);
    assert.equal(body.outcome, "ok");
    assert.equal(body.result.outcome, "exceededMemory");
    assert.equal(await boot(canary), unaffected);
  } finally {
    sh(["docker", "rm", "-f", container]);
  }
});

test("a second cache hit on the new version does not re-trigger eviction (idempotent on cache miss only)", async () => {
  const before = parseCounters(runtimeInternalGet("/_metrics"));
  const baseline = before.get(ABORT_KEY) ?? 0;

  await deployAndPromote("evict-idem", "app", {
    code: "export default { fetch() { return new Response('v1'); } };",
  });
  await gatewayFetch("evict-idem", "/app");

  await deployAndPromote("evict-idem", "app", {
    code: "export default { fetch() { return new Response('v2'); } };",
  });
  await gatewayFetch("evict-idem", "/app");

  await waitUntil(
    "first eviction counted",
    () => {
      const after = parseCounters(runtimeInternalGet("/_metrics"));
      return ((after.get(ABORT_KEY) ?? 0) - baseline) >= 1;
    },
    { timeoutMs: 10_000, intervalMs: 250 },
  );
  const afterFirst = parseCounters(runtimeInternalGet("/_metrics"));
  const firstDelta = (afterFirst.get(ABORT_KEY) ?? 0) - baseline;

  // More v2 traffic — every subsequent gateway request hits the warm
  // workerLoader cache, factory does not run, so no further eviction
  // should be scheduled. Only cache miss is the trigger.
  for (let i = 0; i < 5; i++) {
    await gatewayFetch("evict-idem", "/app");
  }
  // Give any in-flight waitUntil a chance to settle before snapshotting.
  await delay(500);
  const afterSecond = parseCounters(runtimeInternalGet("/_metrics"));
  const secondDelta = (afterSecond.get(ABORT_KEY) ?? 0) - baseline;
  assert.equal(secondDelta, firstDelta, "no additional aborts on cache hits");
});

test("siblings in unrelated namespaces are not touched by an eviction trigger", async () => {
  const before = parseCounters(runtimeInternalGet("/_metrics"));
  const baseline = before.get(ABORT_KEY) ?? 0;

  // Pre-load two unrelated worker versions in different ns. They must
  // survive when evict-cross's later promote triggers eviction.
  await deployAndPromote("evict-cross-other-a", "app", {
    code: "export default { fetch() { return new Response('a'); } };",
  });
  await gatewayFetch("evict-cross-other-a", "/app");

  await deployAndPromote("evict-cross-other-b", "app", {
    code: "export default { fetch() { return new Response('b'); } };",
  });
  await gatewayFetch("evict-cross-other-b", "/app");

  await deployAndPromote("evict-cross", "app", {
    code: "export default { fetch() { return new Response('v1'); } };",
  });
  await gatewayFetch("evict-cross", "/app");

  await deployAndPromote("evict-cross", "app", {
    code: "export default { fetch() { return new Response('v2'); } };",
  });
  await gatewayFetch("evict-cross", "/app");

  await waitUntil(
    "evict-cross v1 abort recorded",
    () => {
      const after = parseCounters(runtimeInternalGet("/_metrics"));
      return ((after.get(ABORT_KEY) ?? 0) - baseline) >= 1;
    },
    { timeoutMs: 10_000, intervalMs: 250 },
  );

  // Other namespaces still serve traffic — their isolates were not aborted.
  const a = await gatewayFetch("evict-cross-other-a", "/app");
  assert.equal(a.status, 200);
  assert.equal(await a.text(), "a");
  const b = await gatewayFetch("evict-cross-other-b", "/app");
  assert.equal(b.status, 200);
  assert.equal(await b.text(), "b");

  // Total aborts attributable to this test should be exactly 1 (the
  // evict-cross v1). The unrelated ns isolates must not show up.
  const after = parseCounters(runtimeInternalGet("/_metrics"));
  assert.equal((after.get(ABORT_KEY) ?? 0) - baseline, 1);
});
