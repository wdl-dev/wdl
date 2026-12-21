import { rejects, strictEqual } from "node:assert";
import { WorkerEntrypoint } from "cloudflare:workers";
import { handleWorkflowRunDispatch } from "runtime-dispatch";
import { getWorkerFromLoader } from "runtime-state";
import { generateAbortShimWrapperModule } from "runtime-load-wrapper-generate";

export { WorkflowInfrastructureReporter } from "runtime-dispatch";

let loads = 0;
let release = false;
const retryId = "demo:retry:v1";
let cleaning = false;
let releaseCleanup = false;

async function waitFor(check) {
  const deadline = Date.now() + 5_000;
  while (!check()) {
    if (Date.now() >= deadline) throw new Error("loader probe timed out");
    await scheduler.wait(5);
  }
}

function code() {
  return {
    compatibilityDate: "2026-04-24",
    globalOutbound: null,
    mainModule: "wrapper.js",
    modules: {
      "wrapper.js": generateAbortShimWrapperModule("app.js"),
      "app.js": 'export default { fetch() { return new Response("loaded"); } };',
    },
  };
}

async function source() {
  loads++;
  await waitFor(() => release);
  return code();
}

async function cancelCleanup(env, ctx) {
  // Drop the first abort acknowledgement. The host still has a failed slot
  // but the next get() must create a new native placeholder.
  let removed = false;
  const lostAck = {
    get(name, factory) {
      const stub = env.LOADER.get(name, factory);
      return {
        getEntrypoint(key) {
          const entry = stub.getEntrypoint(key);
          return {
            ready: () => entry.ready(),
            async abort(reason) {
              await rejects(entry.abort(reason), /internal error; reference =/);
              removed = true;
            },
          };
        },
      };
    },
  };
  await getWorkerFromLoader(lostAck, retryId, async () => { throw new Error("offline"); }, ctx);
  await waitFor(() => removed);
  const controller = new AbortController();
  const retry = env.SELF.fetch("https://loader.test/probe", { signal: controller.signal });
  await waitFor(() => cleaning);
  controller.abort();
  await rejects(retry, { name: "AbortError" });
  releaseCleanup = true;
  const recovered = await env.SELF.fetch("https://loader.test/retry", { signal: AbortSignal.timeout(5_000) });
  strictEqual(await recovered.text(), "loaded");
}

const httpReload = { id: "demo:http:v1" };
const rpcReload = { id: "demo:rpc:v1" };

async function reloadOnDrain(env, ctx, state, signal) {
  // Finish the last background task just as get() reserves the native name.
  // Without a handoff the canceled caller disappears before source re-entry.
  const gate = waitFor(() => state.release);
  ctx.waitUntil(gate);
  state.waiting = true;
  await gate;
  const pending = getWorkerFromLoader(env.LOADER, state.id, async () => {
    state.entered = true;
    return code();
  }, ctx, { signal });
  state.issued = true;
  const { stub } = await pending;
  return (await stub.getEntrypoint().fetch("https://loader.test/")).text();
}

async function cancelReload(env, ctx, state) {
  const { stub } = await getWorkerFromLoader(env.LOADER, state.id, async () => code(), ctx);
  const entry = stub.getEntrypoint("__WdlAbort__");
  await entry.ready();
  // Bypass host retirement so its registry still reports a hit.
  await rejects(entry.abort("unload"), /internal error; reference =/);
  if (state === httpReload) {
    const controller = new AbortController();
    const first = env.SELF.fetch("https://loader.test/reload", { signal: controller.signal });
    await waitFor(() => state.waiting);
    controller.abort();
    await rejects(first, { name: "AbortError" });
  } else {
    const first = env.SELF.reload();
    const result = first.then(() => "completed", (error) => error.name);
    await waitFor(() => state.waiting);
    first[Symbol.dispose]();
    strictEqual(await result, "AbortError");
  }
  state.release = true;
  await waitFor(() => state.issued);
  const next = await getWorkerFromLoader(env.LOADER, state.id, async () => code(), ctx);
  const response = await next.stub.getEntrypoint().fetch("https://loader.test/");
  strictEqual(await response.text(), "loaded");
  strictEqual(state.entered, true);
}

async function cancelColdWorkflow(env, ctx) {
  const workerId = "demo:flow:v1";
  let builds = 0;
  let releaseSource = false;
  let outcome;
  const lookup = () => getWorkerFromLoader(env.LOADER, workerId, async () => {
    builds++;
    await waitFor(() => releaseSource);
    const worker = code();
    worker.modules["app.js"] += `
      import { WorkerEntrypoint } from "cloudflare:workers";
      let runs = 0;
      export class Flow extends WorkerEntrypoint {
        run() { return ++runs; }
      }
    `;
    return worker;
  }, ctx, { signal: new AbortController().signal });

  const response = await handleWorkflowRunDispatch({
    env, ctx,
    identity: { namespace: "demo", workerName: "flow", workerId, requestId: "deadline" },
    scope: { requestId: "deadline", respond: (res) => res, markError() {} },
    run: {
      ns: "demo", worker: "flow", frozenVersion: "v1", workflowName: "flow",
      workflowKey: "wf_probe", className: "Flow", instanceId: "cold", generation: 1,
      createdAtMs: Date.now(), runToken: "run", dispatchDeadlineMs: Date.now() + 500, event: {},
    },
    async loadWorker() {
      const loaded = await lookup();
      return {
        ...loaded,
        stub: {
          getEntrypoint(name, options) {
            const entry = loaded.stub.getEntrypoint(name, options);
            return {
              run(...args) {
                const call = entry.run(...args);
                call.then(() => { outcome = "completed"; }, (err) => { outcome = err.name; });
                return call;
              },
            };
          },
        },
      };
    },
  });
  strictEqual(response.status, 503);
  strictEqual((await response.json()).error, "workflow_backend_unavailable");
  // A timeout alone doesn't prove that the queued RPC was canceled.
  await waitFor(() => outcome !== undefined);
  strictEqual(outcome, "AbortError");
  releaseSource = true;
  const { stub } = await lookup();
  strictEqual(await stub.getEntrypoint("Flow").run(), 1);
  strictEqual(builds, 1);
}

export default class extends WorkerEntrypoint {
  reload() {
    return reloadOnDrain(this.env, this.ctx, rpcReload);
  }

  async fetch(request) {
    const { env, ctx } = this;
    const path = new URL(request.url).pathname;
    if (path === "/reload") {
      return new Response(await reloadOnDrain(env, ctx, httpReload, request.signal));
    }
    if (path === "/probe" || path === "/retry") {
      const loader = path === "/retry" ? env.LOADER : {
        get(name, factory) {
          return env.LOADER.get(name, async () => {
            cleaning = true;
            await waitFor(() => releaseCleanup);
            return factory();
          });
        },
      };
      const { stub } = await getWorkerFromLoader(loader, retryId, async () => code(), ctx, { signal: request.signal });
      return stub.getEntrypoint().fetch(request);
    }
    const { stub } = await getWorkerFromLoader(env.LOADER, "demo:app:v1", source, ctx, { signal: request.signal });
    return stub.getEntrypoint().fetch(request);
  }

  async test() {
    const { env, ctx } = this;
    // Each SELF call has a separate request context. Release the source only
    // after the initiating call has been canceled, never on a fixed delay.
    const url = "https://loader.test/";
    const controller = new AbortController();
    const first = env.SELF.fetch(url, { signal: controller.signal });
    await waitFor(() => loads > 0);
    controller.abort();
    await rejects(first, { name: "AbortError" });
    release = true;
    const recovered = await env.SELF.fetch(url, { signal: AbortSignal.timeout(5_000) });
    strictEqual(await recovered.text(), "loaded");
    strictEqual(loads, 1);
    await cancelCleanup(env, ctx);
    await cancelReload(env, ctx, httpReload);
    await cancelReload(env, ctx, rpcReload);
    await cancelColdWorkflow(env, ctx);
  }
}
