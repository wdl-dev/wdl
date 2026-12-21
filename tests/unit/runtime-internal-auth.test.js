import { test } from "node:test";
import assert from "node:assert/strict";

import {
  applyModuleReplacements,
  importSpecifierReplacements,
  moduleDataUrl,
  readRepositoryFile,
  repositoryFileUrl,
} from "../helpers/load-shared-module.js";
import { assertJsonResponse, readJsonResponse } from "../helpers/response-json.js";
import { sharedInternalAuthUrl } from "../helpers/runtime-proxy-stub.js";
import { loadRuntimeDispatch } from "../helpers/load-runtime-dispatch.js";
import { namedLoader, RUNTIME_STATE_URL } from "../helpers/load-runtime-state.js";
import { withMockedProperty } from "../helpers/mock-global.js";
import { installTailFetchSpy, makeCtx, tailAppendPayloads } from "../helpers/runtime-dispatch-fixtures.js";
import { CLOUDFLARE_WORKERS_URL } from "../helpers/mocks/cloudflare-workers.js";

const TEST_INTERNAL_AUTH_TOKEN = "test-internal-auth-token";

const runtimeStateUrl = moduleDataUrl(`
export function bindRuntime(env) {
  return {
    serviceName: "runtime-internal",
    metrics: { renderPrometheus() { return "# HELP runtime_internal_test_metric\\n"; } },
    log() {},
    requestScope() {
      return {
        requestId: "rid-runtime-internal",
        setRoute() {},
        respond(response) { return response; },
        markError(error) { env.errors.push(error); },
        complete() {},
      };
    },
  };
}
export function runtimeServiceAllowsNamespace() { return true; }
`);
const aiCapacityUrl = moduleDataUrl(`
export function prepareAiCapacityMetrics(env) {
  globalThis.__runtimeInternalPrepareAiMetrics.push(env);
}
`);
const kvCapacityUrl = moduleDataUrl(`
export function prepareKvReadCapacityMetrics(env) {
  globalThis.__runtimeInternalPrepareKvMetrics.push(env);
}
`);
const workflowReplayCacheUrl = moduleDataUrl(`
export function prepareWorkflowReplayCacheMetrics() {
  globalThis.__runtimeInternalPrepareWorkflowMetrics += 1;
}
`);
const { runtimeDispatchUrl } = await loadRuntimeDispatch();
const runtimeLoadUrl = moduleDataUrl(`
import { getWorkerFromLoader } from ${JSON.stringify(RUNTIME_STATE_URL)};
export function getLoadedWorkerStub({ env, ctx, signal, ns, worker, version }) {
  return getWorkerFromLoader(env.LOADER, [ns, worker, version].join(":"), async () => {
    throw new Error("offline");
  }, ctx, { signal });
}
`);
const IMPORT_STUBS = {
  "cloudflare:workers": CLOUDFLARE_WORKERS_URL,
  "shared-worker-id": repositoryFileUrl("shared/worker-id.js"),
  "shared-respond": repositoryFileUrl("shared/respond.js"),
  "shared-internal-auth": sharedInternalAuthUrl(),
  "runtime-dispatch": runtimeDispatchUrl,
  "runtime-dispatch-workflow-replay-cache": workflowReplayCacheUrl,
  "runtime-bindings-ai-capacity": aiCapacityUrl,
  "runtime-bindings-kv-capacity": kvCapacityUrl,
  "runtime-load": runtimeLoadUrl,
  "runtime-state": runtimeStateUrl,
};

const src = applyModuleReplacements(
  readRepositoryFile("runtime/internal.js"),
  importSpecifierReplacements(IMPORT_STUBS)
);

const { default: RuntimeInternal } = await import(moduleDataUrl(src));

function runtimeInternal() {
  const env = {
    WDL_INTERNAL_AUTH_TOKEN: TEST_INTERNAL_AUTH_TOKEN,
    LOADER: { get() { throw new Error("unexpected loader access"); } },
    errors: [],
  };
  /** @type {any} */ (globalThis).__runtimeInternalPrepareAiMetrics = [];
  /** @type {any} */ (globalThis).__runtimeInternalPrepareKvMetrics = [];
  /** @type {any} */ (globalThis).__runtimeInternalPrepareWorkflowMetrics = 0;
  const ctx = makeCtx();
  return new RuntimeInternal({ ...ctx, exports: { WorkflowInfrastructureReporter: () => ({}) } }, env);
}

/** @param {{ fetch(request: Request): Promise<Response> }} runtime */
function internalPost(runtime) {
  return (/** @type {string} */ path, /** @type {unknown} */ body, headers = {}) =>
    runtime.fetch(new Request("https://runtime.internal" + path, {
      method: "POST",
      headers: { "x-worker-id": "demo:worker:v1", "x-wdl-internal-auth": TEST_INTERNAL_AUTH_TOKEN, ...headers },
      body: JSON.stringify(body),
    }));
}

/** @param {number} dispatchDeadlineMs */
function workflowRun(dispatchDeadlineMs) {
  return {
    ns: "demo", worker: "worker", frozenVersion: "v1", workflowName: "orders",
    workflowKey: "wf_orders", className: "OrderWorkflow", instanceId: "order",
    generation: 1, runToken: "run", createdAtMs: 1, dispatchDeadlineMs,
  };
}

test("runtime internal publishes derived gauges immediately before metrics render", async () => {
  const runtime = runtimeInternal();
  const response = await runtime.fetch(new Request("https://runtime.internal/_metrics"));

  assert.equal(response.status, 200);
  assert.equal(await response.text(), "# HELP runtime_internal_test_metric\n");
  assert.deepEqual(
    /** @type {any} */ (globalThis).__runtimeInternalPrepareAiMetrics,
    [runtime.env]
  );
  assert.deepEqual(
    /** @type {any} */ (globalThis).__runtimeInternalPrepareKvMetrics,
    [runtime.env]
  );
  assert.equal(/** @type {any} */ (globalThis).__runtimeInternalPrepareWorkflowMetrics, 1);
});

test("runtime internal rejects private dispatch without valid internal auth token", async () => {
  const runtime = runtimeInternal();

  for (const headers of [new Headers(), new Headers({ "x-wdl-internal-auth": "wrong" })]) {
    headers.set("x-worker-id", "demo:worker:v1");
    const response = await runtime.fetch(new Request("https://runtime.internal/_scheduled", {
      method: "POST",
      headers,
      body: "{}",
    }));

    await assertJsonResponse(response, 401, {
      error: "internal_auth_failed",
      message: "Internal authentication failed",
    });
  }
});

for (const { path, event, payload } of [
  { path: "/_scheduled", event: "worker_scheduled", payload: () => ({ scheduledTime: 123, cron: "* * * * *" }) },
  {
    path: "/_queued", event: "worker_queue",
    payload: () => ({
      queue: "jobs",
      messages: [{ id: "m1", first_seen_ms: "123", attempts: "0", body_b64: btoa("data"), content_type: "text" }],
    }),
  },
  { path: "/internal/workflows/run", event: "worker_workflow", payload: () => workflowRun(Date.now() + 60_000) },
]) {
  test(`${path} finishes the tail and keeps the original lookup error internal`, async () => {
    const runtime = runtimeInternal();
    const error = new Error("private loader diagnostic");
    runtime.env.LOADER.get = () => { throw error; };
    runtime.env.REDIS_PROXY_URL = "http://proxy/";
    const spy = installTailFetchSpy(["demo:worker"]);
    const workflow = event === "worker_workflow";
    try {
      const response = await internalPost(runtime)(path, payload());
      await Promise.all(runtime.ctx.tasks);
      const events = tailAppendPayloads(spy.calls).map(({ payload }) => payload);
      assert.deepEqual(events.map((e) => [e.event, e.phase]), [[event, "start"], [event, "finish"]]);
      assert.equal(events[1].outcome, "error");
      const body = await readJsonResponse(response, workflow ? 503 : 200);
      if (workflow) {
        assert.equal(body.error, "workflow_backend_unavailable");
        assert.equal(body.message, "Workflow backend is unavailable");
        assert.equal(events[1].error, body.message);
      } else {
        assert.equal(body.outcome, "error");
        assert.equal(body.error_code, "worker_load_failed");
        assert.equal(body.error, "Worker bundle could not be loaded");
        assert.equal(body.result, undefined);
        assert.equal(events[1].error_code, body.error_code);
        assert.equal(events[1].error, body.error);
      }
      assert.doesNotMatch(JSON.stringify({ events, body }), /private loader diagnostic/);
      assert.equal(runtime.env.errors.length, 1);
      assert.equal(runtime.env.errors[0], error);
    } finally {
      spy.restore();
    }
  });
}

test("invalid events and already expired Workflow runs never touch the loader", async () => {
  const runtime = runtimeInternal();
  const post = internalPost(runtime);
  let lookups = 0;
  runtime.env.LOADER.get = () => { lookups++; return {}; };
  for (const path of ["/_scheduled", "/_queued"]) {
    assert.equal((await post(path, {})).status, 400);
    assert.equal((await post(path, {}, { "content-length": String(21 * 1024 * 1024) })).status, 413);
  }
  const badQueue = await post("/_queued", {
    queue: "jobs",
    messages: [{ id: "m1", first_seen_ms: "123", attempts: "0", body_b64: "%%%", content_type: "bytes" }],
  });
  assert.equal((await readJsonResponse(badQueue, 400)).error, "queue_message_decode_failed");
  const expired = await post("/internal/workflows/run", workflowRun(Date.now() - 1));
  assert.equal((await readJsonResponse(expired, 503)).error, "workflow_backend_unavailable");
  assert.equal(lookups, 0);
});

for (const stage of ["lookup", "entrypoint"]) {
  test(`expiry during ${stage} holds startup without invoking the Workflow`, async () => {
    const { recordLoadedWorker } = await import(RUNTIME_STATE_URL);
    recordLoadedWorker("demo:worker:v1");
    const runtime = runtimeInternal();
    const post = internalPost(runtime);
    let now = 1000;
    let entries = 0;
    let runs = 0;
    let probes = 0;
    runtime.env.LOADER.get = () => {
      if (stage === "lookup") now = 2000;
      return {
        getEntrypoint(/** @type {string} */ name) {
          if (name === "__WdlAbort__") return { async ready() { probes++; } };
          entries++;
          now = 2000;
          return { run() { runs++; } };
        },
      };
    };
    await withMockedProperty(Date, "now", () => now, async () => {
      const response = await post("/internal/workflows/run", workflowRun(2000));
      assert.equal((await readJsonResponse(response, 503)).error, "workflow_backend_unavailable");
      await Promise.all(runtime.ctx.tasks);
    });
    assert.equal(entries, stage === "lookup" ? 0 : 1);
    assert.equal(runs, 0);
    assert.equal(probes, 1);
  });
}

test("unconfirmed cleanup keeps internal dispatch on its event-specific failure path", async () => {
  const runtime = runtimeInternal();
  const workerId = "demo:worker:v1";
  const { getWorkerFromLoader, _resetLoadedWorkersForTest } = await import(RUNTIME_STATE_URL);
  _resetLoadedWorkersForTest();
  const loader = namedLoader(() => { throw new Error("interrupted"); });
  runtime.env.LOADER = loader;
  const first = await getWorkerFromLoader(loader, workerId, async () => { throw new Error("offline"); }, runtime.ctx);
  await first.stub.ready;
  const post = internalPost(runtime);
  for (const response of [
    await post("/_scheduled", { scheduledTime: Date.now(), cron: "* * * * *" }),
    await post("/_queued", {
      queue: "jobs",
      messages: [{ id: "m1", first_seen_ms: "123", attempts: "0", body_b64: btoa("payload"), content_type: "text" }],
    }),
  ]) {
    const body = await readJsonResponse(response, 200);
    assert.equal(body.outcome, "error");
    assert.equal(body.error_code, "worker_load_failed");
    assert.equal(body.result, undefined);
  }
  assert.equal((await post("/_queued", {})).status, 400);
  const run = await post("/internal/workflows/run", workflowRun(Date.now() + 60_000));
  assert.equal((await readJsonResponse(run, 503)).error, "workflow_backend_unavailable");
});
