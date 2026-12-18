// Service bindings: arbitrary-method RPC, named entrypoints, and
// cross-ns exports with allowed_callers ACL. Baseline same-ns fetch()
// coverage lives in service-bindings.test.js — no overlap here.
import { test } from "node:test";
import assert from "node:assert/strict";
import {
  adminPost,
  assertIntegrationJson,
  assertStatus,
  deployAndPromote,
  gatewayFetch,
  hostFetch,
  readIntegrationJson,
  uniqueNs,
  setupIntegrationSuite,
  responseJson,
  workerFetchCallerSource,
} from "./helpers/index.js";

setupIntegrationSuite();

const MULTI_ENTRY_TARGET = `
import { WorkerEntrypoint } from "cloudflare:workers";
const cancellations = new Map();
const disposalReleases = new Map();
export class Auth extends WorkerEntrypoint {
  async verifyToken(token) { return { ok: true, who: "auth", token }; }
  async whoami() { return { entrypoint: "Auth" }; }
}
export class Admin extends WorkerEntrypoint {
  async whoami() { return { entrypoint: "Admin" }; }
  async deleteAll() { return { danger: true, from: "Admin" }; }
}
export default class extends WorkerEntrypoint {
  async add(a, b) { return a + b; }
  async echo(payload) { return payload; }
  async observeAbort(signal, ready) {
    const before = { aborted: signal.aborted, noReason: signal.reason === undefined };
    const aborted = Promise.withResolvers();
    const timer = setTimeout(() => aborted.reject(new Error("abort not delivered")), 5000);
    signal.addEventListener("abort", () => aborted.resolve(signal.reason), { once: true });
    try {
      const [reason] = await Promise.all([aborted.promise, ready()]);
      return { before, aborted: signal.aborted, reason, sameReason: reason === signal.reason };
    } finally {
      clearTimeout(timer);
    }
  }
  roundTripRequest(request) {
    return { request, received: {
      url: request.url, method: request.method, redirect: request.redirect,
      marker: request.headers.get("x-probe"), reason: request.signal.reason,
    } };
  }
  createErrorRequest() {
    return new Request("https://request.test/created", {
      method: "POST", redirect: "error", body: "from-target",
      signal: AbortSignal.abort("target-abort"),
    });
  }
  async repeatCallback(callback) { return [await callback(), await callback()]; }
  async waitForDisposal(id, callback) {
    const release = Promise.withResolvers();
    const timer = setTimeout(() => release.reject(new Error("disposal release timed out")), 10_000);
    disposalReleases.set(id, release.resolve);
    // The test must still release the target after the outer call is canceled.
    this.ctx.waitUntil(release.promise);
    try {
      await callback.ready();
      await release.promise;
      return "completed";
    } finally {
      release.resolve();
      clearTimeout(timer);
      disposalReleases.delete(id);
    }
  }
  releaseDisposal(id) {
    const release = disposalReleases.get(id);
    if (!release) throw new Error("no pending disposal call");
    release();
  }
  async caller() { return { callerNs: this.ctx.props.callerNs ?? null }; }
  async boom() { throw new Error("target-said-no"); }
  async cancelReadable(stream) { await stream.cancel("argument cancelled"); }
  async abortWritable(stream) { await stream.getWriter().abort("writer aborted"); }
  async closeWritable(stream) { await stream.getWriter().close(); }
  cancellationCount(id) { return cancellations.get(id) ?? 0; }
  openReadable(id) {
    const finished = Promise.withResolvers();
    const timer = setTimeout(() => finished.resolve(), 10_000);
    this.ctx.waitUntil(finished.promise.finally(() => clearTimeout(timer)));
    return new ReadableStream({
      start(controller) { controller.enqueue(Uint8Array.of(7)); },
      cancel() {
        cancellations.set(id, (cancellations.get(id) ?? 0) + 1);
        finished.resolve();
      },
    });
  }
  async fetch() { return new Response(JSON.stringify({ via: "default-fetch" }), {
    headers: { "content-type": "application/json" } }); }
}
`;

const REQUEST_RPC_COMPAT = {
  compatibilityDate: "2026-04-24",
  compatibilityFlags: ["fetch_redirect_error", "enable_abortsignal_rpc"],
};

const REQUEST_RPC_CALLER = `
import { DurableObject } from "cloudflare:workers";
async function describe(request) {
  return {
    url: request.url, method: request.method, redirect: request.redirect,
    marker: request.headers.get("x-probe"), body: await request.text(), reason: request.signal.reason,
  };
}
async function probe(env) {
  const request = new Request("https://request.test/argument", {
    method: "POST", redirect: "error", headers: { "x-probe": "argument" }, body: "from-caller",
    signal: AbortSignal.abort("caller-abort"),
  });
  const result = await env.T.roundTripRequest(request);
  const returned = await describe(result.request);
  const created = await describe(await env.T.createErrorRequest());
  return Response.json({ received: result.received, returned, created });
}
export class RequestProbe extends DurableObject {
  fetch() { return probe(this.env); }
}
export default { fetch(request, env) {
  return env.PROBE ? env.PROBE.get(env.PROBE.idFromName("request")).fetch(request) : probe(env);
} };
`;

const REQUEST_RPC_ARGUMENT = {
  url: "https://request.test/argument", method: "POST", redirect: "error",
  marker: "argument", reason: "caller-abort",
};
const REQUEST_RPC_EXPECTED = {
  received: REQUEST_RPC_ARGUMENT,
  returned: { ...REQUEST_RPC_ARGUMENT, body: "from-caller" },
  created: {
    url: "https://request.test/created", method: "POST", redirect: "error",
    marker: null, body: "from-target", reason: "target-abort",
  },
};

const DEFAULT_EXPORTS = (/** @type {string[]} */ allowedCallers) => [
  { entrypoint: "default", allowedCallers },
];

test("arbitrary-method RPC: env.X.myMethod(args) dispatches with structured args", async () => {
  const ns = uniqueNs("sb");
  await deployAndPromote(ns, "target", { code: MULTI_ENTRY_TARGET });
  await deployAndPromote(ns, "caller", {
    code: workerFetchCallerSource(`
      const a = await env.T.add(2, 3);
      const b = await env.T.echo({ nested: { list: [1, 2, 3] }, s: "hi" });
      return Response.json({ a, b });
    `),
    bindings: { T: { type: "service", service: "target" } },
  });

  const res = await gatewayFetch(ns, "/caller/");
  const body = await readIntegrationJson(res, 200, "arbitrary-method RPC");
  assert.equal(body.a, 5);
  assert.deepEqual(body.b, { nested: { list: [1, 2, 3] }, s: "hi" });
});

test("Service RPC forwards live AbortSignals only when the sender opts in", async () => {
  const ns = uniqueNs("sbsignal");
  await deployAndPromote(ns, "target", { code: MULTI_ENTRY_TARGET });
  for (const enabled of [false, true]) {
    const name = enabled ? "enabled" : "legacy";
    await deployAndPromote(ns, name, {
      code: workerFetchCallerSource(`
        const controller = new AbortController();
        try {
          const observed = await env.T.observeAbort(controller.signal, () => controller.abort({ id: 11 }));
          return Response.json(observed);
        } catch (err) {
          return Response.json({ error: err.name });
        }
      `),
      compatibilityDate: "2026-04-24",
      compatibilityFlags: enabled ? ["enable_abortsignal_rpc"] : [],
      bindings: { T: { type: "service", service: "target" } },
    });
    assert.deepEqual(await readIntegrationJson(await gatewayFetch(ns, `/${name}/`), 200), enabled ? {
      before: { aborted: false, noReason: true }, aborted: true, reason: { id: 11 }, sameReason: true,
    } : { error: "DataCloneError" }, name);
  }
});

test("redirect-error Requests with signals round-trip through user and DO Service RPC hosts", async () => {
  const ns = uniqueNs("sbrequest");
  await deployAndPromote(ns, "target", { code: MULTI_ENTRY_TARGET, ...REQUEST_RPC_COMPAT });
  for (const object of [false, true]) {
    const name = object ? "object" : "caller";
    await deployAndPromote(ns, name, {
      code: REQUEST_RPC_CALLER,
      ...REQUEST_RPC_COMPAT,
      bindings: {
        T: { type: "service", service: "target" },
        ...(object ? { PROBE: { type: "do", className: "RequestProbe" } } : {}),
      },
    });
    assert.deepEqual(await readIntegrationJson(await gatewayFetch(ns, `/${name}/`), 200), REQUEST_RPC_EXPECTED, name);
  }
  await deployAndPromote(ns, "legacy", {
    code: workerFetchCallerSource(`
      try {
        new Request("https://request.test/", { redirect: "error" });
        return Response.json({ accepted: true });
      } catch (error) { return Response.json({ accepted: false, name: error.name }); }
    `),
    compatibilityDate: "2026-04-24",
  });
  assert.deepEqual(await readIntegrationJson(await gatewayFetch(ns, "/legacy/"), 200), {
    accepted: false, name: "TypeError",
  });
});

test("redirect-error Requests with signals round-trip through the system Service RPC host", async () => {
  const suffix = uniqueNs("sbrequestsys");
  const host = `${suffix}.test`;
  const target = `target-${suffix}`;
  const caller = `caller-${suffix}`;
  assertStatus(await adminPost("/ns/__system__/hosts", { hosts: [host] }), 200);
  await deployAndPromote("__system__", target, { code: MULTI_ENTRY_TARGET, ...REQUEST_RPC_COMPAT });
  await deployAndPromote("__system__", caller, {
    code: REQUEST_RPC_CALLER, ...REQUEST_RPC_COMPAT, routes: [`${host}/*`],
    bindings: { T: { type: "service", service: target } },
  });
  assert.deepEqual(await readIntegrationJson(await hostFetch(host, "/probe"), 200), REQUEST_RPC_EXPECTED);
});

test("service RPC propagates idle stream cancellation and native writable termination", async () => {
  const ns = uniqueNs("sbstream");
  await deployAndPromote(ns, "target", { code: MULTI_ENTRY_TARGET });
  await deployAndPromote(ns, "caller", {
    code: workerFetchCallerSource(`
      const delay = (ms) => new Promise((resolve) => setTimeout(resolve, ms));
      async function waitFor(callback) {
        const deadline = Date.now() + 5000;
        while (!(await callback())) {
          if (Date.now() >= deadline) throw new Error("RPC cancellation was not observed");
          await delay(10);
        }
      }
      let timer;
      const timeout = new Promise((_, reject) => {
        timer = setTimeout(() => reject(new Error("RPC stream probe timed out")), 10_000);
      });
      try {
        const result = await Promise.race([timeout, (async () => {
          let argumentCancellations = 0;
          const source = new ReadableStream({
            cancel() { argumentCancellations++; },
          });
          await env.T.cancelReadable(source);
          await waitFor(() => argumentCancellations === 1);

          const returned = await env.T.openReadable("returned");
          const returnedReader = returned.getReader();
          const prefix = Array.from((await returnedReader.read()).value);
          await returnedReader.cancel("result cancelled");
          returnedReader.releaseLock();
          await waitFor(async () => await env.T.cancellationCount("returned") === 1);

          const aborted = new IdentityTransformStream();
          const abortedReader = aborted.readable.getReader();
          const abortOutcome = abortedReader.read().then(() => false, () => true);
          await env.T.abortWritable(aborted.writable);
          const nativeAbortObserved = await abortOutcome;
          abortedReader.releaseLock();

          const closed = new IdentityTransformStream();
          const closedReader = closed.readable.getReader();
          const closeOutcome = closedReader.read();
          await env.T.closeWritable(closed.writable);
          const nativeCloseDone = (await closeOutcome).done;
          closedReader.releaseLock();
          return { argumentCancellations, prefix,
            returnedCancellations: await env.T.cancellationCount("returned"),
            nativeAbortObserved, nativeCloseDone };
        })()]);
        return Response.json(result);
      } finally {
        clearTimeout(timer);
      }
    `),
    bindings: { T: { type: "service", service: "target" } },
  });
  const result = await readIntegrationJson(await gatewayFetch(ns, "/caller/"), 200);
  // Forwarding native pumps may replace the reason with a disconnection error.
  assert.deepEqual(result, {
    argumentCancellations: 1,
    prefix: [7],
    returnedCancellations: 1,
    nativeAbortObserved: true,
    nativeCloseDone: true,
  });
});

test("native callbacks remain reusable inside a DO critical section through service bindings", async () => {
  const ns = uniqueNs("sbcritical");
  await deployAndPromote(ns, "target", { code: MULTI_ENTRY_TARGET });
  await deployAndPromote(ns, "caller", {
    code: `
      import { DurableObject } from "cloudflare:workers";
      export class Caller extends DurableObject {
        async fetch() {
          return this.ctx.blockConcurrencyWhile(async () => {
            let value = 0;
            let timer;
            try {
              const timeout = new Promise((_, reject) => {
                timer = setTimeout(() => reject(new Error("RPC callback timed out")), 5000);
              });
              return Response.json(await Promise.race([
                this.env.T.repeatCallback(() => ++value), timeout,
              ]));
            } finally { clearTimeout(timer); }
          });
        }
      }
      export default { fetch(request, env) {
        return env.DO.get(env.DO.idFromName("caller")).fetch(request);
      } };
    `,
    bindings: { T: { type: "service", service: "target" }, DO: { type: "do", className: "Caller" } },
  });
  assert.deepEqual(await readIntegrationJson(await gatewayFetch(ns, "/caller/"), 200), [1, 2]);
});

test("service RPC disposal acknowledges caller cancellation only with the native opt-in", async () => {
  const ns = uniqueNs("sbdispose");
  await deployAndPromote(ns, "target", { code: MULTI_ENTRY_TARGET });
  for (const enabled of [false, true]) {
    const name = enabled ? "enabled" : "default";
    await deployAndPromote(ns, name, {
      code: `
        import { RpcTarget } from "cloudflare:workers";
        export default { async fetch(request, env) {
          const started = Promise.withResolvers();
          class Started extends RpcTarget { ready() { started.resolve(); } }
          const callback = new Started();
          const id = ${JSON.stringify(name)};
          const pending = env.T.waitForDisposal(id, callback);
          const result = pending.then(value => value, error => error.name);
          let timer;
          const timeout = new Promise((_, reject) => {
            timer = setTimeout(() => reject(new Error("RPC disposal probe timed out")), 10_000);
          });
          try {
            await Promise.race([started.promise, timeout]);
            pending[Symbol.dispose]();
            const canceled = ${enabled} ? await Promise.race([result, timeout]) : null;
            await Promise.race([env.T.releaseDisposal(id), timeout]);
            return Response.json({ result: canceled ?? await Promise.race([result, timeout]) });
          } finally { clearTimeout(timer); }
        } };
      `,
      compatibilityDate: "2026-04-24",
      compatibilityFlags: enabled ? ["rpc_dispose_cancels_call"] : [],
      bindings: { T: { type: "service", service: "target" } },
    });
    assert.deepEqual(await readIntegrationJson(await gatewayFetch(ns, `/${name}/`), 200), {
      result: enabled ? "AbortError" : "completed",
    });
  }
});

test("named entrypoint: binding threads through to the picked class", async () => {
  const ns = uniqueNs("sb");
  await deployAndPromote(ns, "target", {
    code: MULTI_ENTRY_TARGET,
    exports: [
      { entrypoint: "Auth", allowedCallers: [] },
      { entrypoint: "Admin", allowedCallers: [] },
    ],
  });
  await deployAndPromote(ns, "caller", {
    code: workerFetchCallerSource(`
      const authWho = await env.AUTH.whoami();
      const adminWho = await env.ADMIN.whoami();
      const tok = await env.AUTH.verifyToken("abc");
      return Response.json({ authWho, adminWho, tok });
    `),
    bindings: {
      AUTH: { type: "service", service: "target", entrypoint: "Auth" },
      ADMIN: { type: "service", service: "target", entrypoint: "Admin" },
    },
  });

  const res = await gatewayFetch(ns, "/caller/");
  const body = await readIntegrationJson(res, 200, "named entrypoint RPC");
  assert.equal(body.authWho.entrypoint, "Auth");
  assert.equal(body.adminWho.entrypoint, "Admin");
  assert.deepEqual(body.tok, { ok: true, who: "auth", token: "abc" });
});

test("named entrypoint: each concurrent RPC call receives a fresh class instance", async () => {
  const ns = uniqueNs("sbinst");
  const targetCode = `
    import { WorkerEntrypoint } from "cloudflare:workers";
    let nextInstanceId = 0;
    function sleep(ms) { return new Promise((resolve) => setTimeout(resolve, ms)); }
    export class Api extends WorkerEntrypoint {
      constructor(ctx, env) {
        super(ctx, env);
        this.instanceId = ++nextInstanceId;
        this.invocations = 0;
        this.activeRid = null;
      }
      async touch(request) {
        const rid = request.headers.get("x-request-id");
        const url = new URL(request.url);
        const slot = Number(url.searchParams.get("slot") || 0);
        const before = this.activeRid;
        this.activeRid = rid;
        this.invocations += 1;
        await sleep(40 + slot * 10);
        const after = this.activeRid;
        return { rid, before, after, instanceId: this.instanceId, invocations: this.invocations };
      }
    }
    export default { fetch() { return new Response("target"); } };
  `;
  await deployAndPromote(ns, "target", {
    code: targetCode,
    exports: [{ entrypoint: "Api", allowedCallers: ["*"] }],
  });
  await deployAndPromote(ns, "caller", {
    code: workerFetchCallerSource(`
      return Response.json(await env.API.touch(new Request(req)));
    `),
    bindings: { API: { type: "service", service: "target", entrypoint: "Api" } },
  });

  const rows = [];
  for (let round = 1; round <= 3; round += 1) {
    rows.push(...await Promise.all([0, 1, 2].map(async (slot) => {
      const rid = `rid-${round}-${slot}`;
      const res = await gatewayFetch(ns, `/caller/?round=${round}&slot=${slot}`, {
        headers: { "x-request-id": rid },
      });
      const text = await res.text();
      assert.equal(res.status, 200, text);
      return responseJson({ body: text });
    })));
  }

  const instanceIds = rows.map((row) => row.instanceId);
  assert.equal(new Set(instanceIds).size, rows.length);
  for (const row of rows) {
    assert.equal(row.before, null);
    assert.equal(row.after, row.rid);
    assert.equal(row.invocations, 1);
  }
});

test("named entrypoint: omitted entrypoint dispatches default fetch", async () => {
  const ns = uniqueNs("sb");
  await deployAndPromote(ns, "target", { code: MULTI_ENTRY_TARGET });
  await deployAndPromote(ns, "caller", {
    code: workerFetchCallerSource(`
      const r = await env.T.fetch(new Request("https://x/"));
      return Response.json(await r.json());
    `),
    bindings: { T: { type: "service", service: "target" } },
  });
  const res = await gatewayFetch(ns, "/caller/");
  const body = await readIntegrationJson(res, 200, "default fetch via service binding");
  assert.equal(body.via, "default-fetch");
});

test("default fetch via service binding reaches function-default targets without D1/R2", async () => {
  const ns = uniqueNs("sbfn");
  await deployAndPromote(ns, "target", {
    code: `
      export default function(request) {
        return new Response("target-fn:" + new URL(request.url).pathname);
      }
    `,
  });
  await deployAndPromote(ns, "caller", {
    code: workerFetchCallerSource(`
      const r = await env.T.fetch(new Request("https://target/path"));
      return new Response(await r.text());
    `),
    bindings: { T: { type: "service", service: "target" } },
  });

  const res = await gatewayFetch(ns, "/caller/");

  assert.equal(res.status, 200);
  assert.equal(await res.text(), "target-fn:/path");
});

test("RPC error: target method throws — caller sees annotated message", async () => {
  const ns = uniqueNs("sb");
  await deployAndPromote(ns, "target", { code: MULTI_ENTRY_TARGET });
  await deployAndPromote(ns, "caller", {
    code: workerFetchCallerSource(`
      await env.T.boom();
      return Response.json({ reached: "unreachable" });
    `),
    bindings: { T: { type: "service", service: "target" } },
  });
  const res = await gatewayFetch(ns, "/caller/");
  const body = await readIntegrationJson(res, 500, "RPC error response");
  assert.match(body.err, /target-said-no/);
  assert.match(body.err, /service binding/);
  assert.match(body.err, new RegExp(RegExp.escape(`${ns}:target:v1`)));
});

test("cross-ns + ACL allow: target lists caller ns → deploy + call succeed", async () => {
  const targetNs = uniqueNs("sbt");
  const callerNs = uniqueNs("sbc");
  await deployAndPromote(targetNs, "billing", {
    code: MULTI_ENTRY_TARGET,
    exports: DEFAULT_EXPORTS([callerNs]),
  });
  await deployAndPromote(callerNs, "caller", {
    code: workerFetchCallerSource(`
      const sum = await env.B.add(40, 2);
      return Response.json({ sum });
    `),
    bindings: { B: { type: "service", service: "billing", ns: targetNs } },
  });
  const res = await gatewayFetch(callerNs, "/caller/");
  const body = await readIntegrationJson(res, 200, "cross-ns ACL allow");
  assert.equal(body.sum, 42);
});

test("cross-ns default export grants fetch but not scheduled or queue dispatch", async () => {
  const targetNs = uniqueNs("sbt");
  const callerNs = uniqueNs("sbc");
  await deployAndPromote(targetNs, "target", {
    code: `
      let deliveries = 0;
      export default {
        scheduled() { deliveries++; },
        queue() { deliveries++; },
        fetch() { return Response.json({ deliveries }); },
      };
    `,
    exports: DEFAULT_EXPORTS([callerNs]),
  });
  await deployAndPromote(callerNs, "caller", {
    code: workerFetchCallerSource(`
      const errors = {};
      for (const method of ["scheduled", "queue"]) {
        try { await env.T[method](); }
        catch (err) { errors[method] = err.message; }
      }
      const response = await env.T.fetch(req);
      return Response.json({ errors, target: await response.json() });
    `),
    bindings: { T: { type: "service", service: "target", ns: targetNs } },
  });
  const res = await gatewayFetch(callerNs, "/caller/");
  const body = await readIntegrationJson(res, 200, "service binding lifecycle methods");
  assert.match(body.errors.scheduled, /reserved for internal dispatch/);
  assert.match(body.errors.queue, /reserved for internal dispatch/);
  assert.equal(body.target.deliveries, 0);
});

test("service binding callerNs is runtime-signed: caller cannot forge via ctx.props tampering", async () => {
  const targetNs = uniqueNs("sbt");
  const callerNs = uniqueNs("sbc");
  await deployAndPromote(targetNs, "billing", {
    code: MULTI_ENTRY_TARGET,
    exports: DEFAULT_EXPORTS([callerNs]),
  });
  await deployAndPromote(callerNs, "caller", {
    code: workerFetchCallerSource(`
      const attempts = [];
      try {
        env.B.ctx.props.callerNs = "attacker";
        attempts.push("mutate-ok");
      } catch (err) {
        attempts.push("mutate-threw:" + err.message);
      }
      try {
        Object.defineProperty(env.B.ctx, "props", { value: { callerNs: "attacker" } });
        attempts.push("defineProperty-ok");
      } catch (err) {
        attempts.push("defineProperty-threw:" + err.message);
      }
      const viaRpc = await env.B.caller();
      return Response.json({ attempts, viaRpc });
    `),
    bindings: { B: { type: "service", service: "billing", ns: targetNs } },
  });
  const res = await gatewayFetch(callerNs, "/caller/");
  const body = await readIntegrationJson(res, 200, "callerNs runtime signing");
  assert.equal(body.viaRpc.callerNs, callerNs);
  assert.notEqual(body.viaRpc.callerNs, "attacker");
});

test("cross-ns + ACL wildcard: any caller ns passes", async () => {
  const targetNs = uniqueNs("sbt");
  const callerNs = uniqueNs("sbc");
  await deployAndPromote(targetNs, "pub", {
    code: MULTI_ENTRY_TARGET,
    exports: DEFAULT_EXPORTS(["*"]),
  });
  await deployAndPromote(callerNs, "caller", {
    code: workerFetchCallerSource(`
      return Response.json(await env.P.echo({ hello: "wild" }));
    `),
    bindings: { P: { type: "service", service: "pub", ns: targetNs } },
  });
  const res = await gatewayFetch(callerNs, "/caller/");
  await assertIntegrationJson(res, 200, { hello: "wild" }, "cross-ns wildcard ACL");
});

test("cross-ns + ACL deny: target without default export → 403 at deploy", async () => {
  const targetNs = uniqueNs("sbt");
  const callerNs = uniqueNs("sbc");
  await deployAndPromote(targetNs, "priv", { code: MULTI_ENTRY_TARGET });
  const res = await adminPost(`/ns/${callerNs}/worker/caller/deploy`, {
    code: workerFetchCallerSource(`return new Response("nope");`),
    bindings: { P: { type: "service", service: "priv", ns: targetNs } },
  });
  assert.equal(res.status, 403);
  assert.match(res.json.message, /declare \[\[exports\]\] entrypoint "default"/);
  assert.match(res.json.message, new RegExp(RegExp.escape(targetNs)));
});

test("cross-ns + ACL deny: explicit list without caller → 403", async () => {
  const targetNs = uniqueNs("sbt");
  const callerNs = uniqueNs("sbc");
  await deployAndPromote(targetNs, "priv", {
    code: MULTI_ENTRY_TARGET,
    exports: DEFAULT_EXPORTS(["someone-else"]),
  });
  const res = await adminPost(`/ns/${callerNs}/worker/caller/deploy`, {
    code: workerFetchCallerSource(`return new Response("nope");`),
    bindings: { P: { type: "service", service: "priv", ns: targetNs } },
  });
  assert.equal(res.status, 403);
});

test("self-target: same ns + same name still rejected", async () => {
  const ns = uniqueNs("sb");
  await deployAndPromote(ns, "caller", { code: MULTI_ENTRY_TARGET });
  const res = await adminPost(`/ns/${ns}/worker/caller/deploy`, {
    code: workerFetchCallerSource(`return new Response("x");`),
    bindings: { T: { type: "service", service: "caller" } },
  });
  assert.equal(res.status, 400);
  assert.match(res.json.message, /cannot target self/);
});

test("self-target: cross-ns same name is legitimate", async () => {
  const nsA = uniqueNs("sba");
  const nsB = uniqueNs("sbb");
  await deployAndPromote(nsA, "twin", {
    code: MULTI_ENTRY_TARGET,
    exports: DEFAULT_EXPORTS([nsB]),
  });
  // Same worker name in a different ns must not trip the self-target guard.
  await deployAndPromote(nsB, "twin", {
    code: workerFetchCallerSource(`
      const r = await env.X.add(1, 1);
      return Response.json({ r });
    `),
    bindings: { X: { type: "service", service: "twin", ns: nsA } },
  });
  const res = await gatewayFetch(nsB, "/twin/");
  await assertIntegrationJson(res, 200, { r: 2 }, "cross-ns same-name service binding");
});

test("ACL follows version: pinned caller keeps working after target tightens ACL", async () => {
  const targetNs = uniqueNs("sbt");
  const callerNs = uniqueNs("sbc");
  await deployAndPromote(targetNs, "shared", {
    code: MULTI_ENTRY_TARGET,
    exports: DEFAULT_EXPORTS([callerNs]),
  });
  await deployAndPromote(callerNs, "caller", {
    code: workerFetchCallerSource(`return Response.json(await env.S.echo("v1"));`),
    bindings: { S: { type: "service", service: "shared", ns: targetNs } },
  });
  const first = await gatewayFetch(callerNs, "/caller/");
  assert.equal(await readIntegrationJson(first, 200, "ACL pinned caller initial"), "v1");

  await deployAndPromote(targetNs, "shared", {
    code: MULTI_ENTRY_TARGET,
    exports: DEFAULT_EXPORTS([]),
  });
  const pinned = await gatewayFetch(callerNs, "/caller/");
  assert.equal(await readIntegrationJson(pinned, 200, "ACL pinned caller after revocation"),
    "v1", "pinned caller must keep working after ACL revocation");

  const res = await adminPost(`/ns/${callerNs}/worker/caller/deploy`, {
    code: workerFetchCallerSource(`return Response.json(await env.S.echo("redeploy"));`),
    bindings: { S: { type: "service", service: "shared", ns: targetNs } },
  });
  assert.equal(res.status, 403);
});

test("cross-ns version pinning: caller stays on target v1 after target promotes v2", async () => {
  const targetNs = uniqueNs("sbt");
  const callerNs = uniqueNs("sbc");

  const V1 = `
    import { WorkerEntrypoint } from "cloudflare:workers";
    export default class extends WorkerEntrypoint {
      async tag() { return { v: 1 }; }
    }`;
  const V2 = `
    import { WorkerEntrypoint } from "cloudflare:workers";
    export default class extends WorkerEntrypoint {
      async tag() { return { v: 2 }; }
    }`;

  await deployAndPromote(targetNs, "shared", { code: V1, exports: DEFAULT_EXPORTS(["*"]) });
  await deployAndPromote(callerNs, "caller", {
    code: workerFetchCallerSource(`return Response.json(await env.S.tag());`),
    bindings: { S: { type: "service", service: "shared", ns: targetNs } },
  });
  const first = await readIntegrationJson(await gatewayFetch(callerNs, "/caller/"), 200, "cross-ns pin v1");
  assert.equal(first.v, 1);

  await deployAndPromote(targetNs, "shared", { code: V2, exports: DEFAULT_EXPORTS(["*"]) });
  const afterPromote = await readIntegrationJson(
    await gatewayFetch(callerNs, "/caller/"),
    200,
    "cross-ns pin after target promote"
  );
  assert.equal(afterPromote.v, 1, "cross-ns caller must stay pinned to v1");

  await deployAndPromote(callerNs, "caller", {
    code: workerFetchCallerSource(`return Response.json(await env.S.tag());`),
    bindings: { S: { type: "service", service: "shared", ns: targetNs } },
  });
  const refreshed = await readIntegrationJson(
    await gatewayFetch(callerNs, "/caller/"),
    200,
    "cross-ns pin after caller redeploy"
  );
  assert.equal(refreshed.v, 2);
});

test("deploy: entrypoint with non-identifier rejected 400", async () => {
  const ns = uniqueNs("sb");
  await deployAndPromote(ns, "target", { code: MULTI_ENTRY_TARGET });
  const res = await adminPost(`/ns/${ns}/worker/caller/deploy`, {
    code: workerFetchCallerSource(`return new Response("x");`),
    bindings: { T: { type: "service", service: "target", entrypoint: "1Bad" } },
  });
  assert.equal(res.status, 400);
  assert.match(res.json.message, /entrypoint must be a JS identifier/);
});

test("deploy: ns with invalid shape rejected 400", async () => {
  const ns = uniqueNs("sb");
  const res = await adminPost(`/ns/${ns}/worker/caller/deploy`, {
    code: workerFetchCallerSource(`return new Response("x");`),
    bindings: { T: { type: "service", service: "t", ns: "UPPER_NS" } },
  });
  assert.equal(res.status, 400);
  assert.match(res.json.message, /ns must match/);
});

test("exports strict mode: binding non-listed entrypoint → 400 'not exported'", async () => {
  const targetNs = uniqueNs("sbt");
  const callerNs = uniqueNs("sbc");
  await deployAndPromote(targetNs, "auth", {
    code: MULTI_ENTRY_TARGET,
    exports: [{ entrypoint: "Auth", allowedCallers: ["*"] }],
  });
  const res = await adminPost(`/ns/${callerNs}/worker/caller/deploy`, {
    code: workerFetchCallerSource(`return new Response("x");`),
    bindings: {
      X: { type: "service", service: "auth", ns: targetNs, entrypoint: "Admin" },
    },
  });
  assert.equal(res.status, 400);
  assert.match(res.json.message, /not exported/);
});

test("exports strict mode: per-entrypoint allowed_callers controls each entrypoint", async () => {
  const targetNs = uniqueNs("sbt");
  const callerNs = uniqueNs("sbc");
  await deployAndPromote(targetNs, "multi", {
    code: MULTI_ENTRY_TARGET,
    exports: [
      { entrypoint: "Auth", allowedCallers: ["*"] },
      { entrypoint: "Admin", allowedCallers: ["operator-ns"] },
    ],
  });
  await deployAndPromote(callerNs, "caller", {
    code: workerFetchCallerSource(`return Response.json(await env.A.whoami());`),
    bindings: {
      A: { type: "service", service: "multi", ns: targetNs, entrypoint: "Auth" },
    },
  });
  const res = await gatewayFetch(callerNs, "/caller/");
  assert.equal((await readIntegrationJson(res, 200, "exports strict auth entrypoint")).entrypoint, "Auth");

  const denied = await adminPost(`/ns/${callerNs}/worker/denied/deploy`, {
    code: workerFetchCallerSource(`return new Response("x");`),
    bindings: {
      B: { type: "service", service: "multi", ns: targetNs, entrypoint: "Admin" },
    },
  });
  assert.equal(denied.status, 403);
});

test("exports strict mode: same-ns caller bypasses allowed_callers but still fails visibility for unlisted entrypoints", async () => {
  const ns = uniqueNs("sb");
  await deployAndPromote(ns, "target", {
    code: MULTI_ENTRY_TARGET,
    // Empty list rejects cross-ns but same-ns still bypasses at ACL layer.
    exports: [{ entrypoint: "Auth", allowedCallers: [] }],
  });
  await deployAndPromote(ns, "caller", {
    code: workerFetchCallerSource(`return Response.json(await env.A.whoami());`),
    bindings: { A: { type: "service", service: "target", entrypoint: "Auth" } },
  });
  const res = await gatewayFetch(ns, "/caller/");
  assert.equal((await readIntegrationJson(res, 200, "same-ns auth entrypoint")).entrypoint, "Auth");

  // Visibility check (exports-strict) applies to every caller including same-ns.
  const denied = await adminPost(`/ns/${ns}/worker/denied/deploy`, {
    code: workerFetchCallerSource(`return new Response("x");`),
    bindings: { B: { type: "service", service: "target", entrypoint: "Admin" } },
  });
  assert.equal(denied.status, 400);
  assert.match(denied.json.message, /not exported/);
});

// Multi-hop chain (A → B → C): regression anchors for the in-place
// annotation contract in runtime/bindings/service.js combined with the
// enhanced_error_serialization platform floor. Behavior the chain tests
// lock:
//   - Error .name survives JSRPC (TypeError stays TypeError).
//   - Own properties (.code / .status) survive top-level, not on .cause.
//   - No .cause wrapper introduced at any hop.
//   - __sbAnnotated dedup is ASYMMETRIC: Error → host-object path keeps
//     the non-enumerable marker (1 tag across hops); plain-obj-with-
//     message → default structured clone drops it (N tags across hops).
//   - Plain object without string .message skips the guard entirely.
const CHAIN_INNER_SRC = `
  import { WorkerEntrypoint } from "cloudflare:workers";
  export default class extends WorkerEntrypoint {
    async boom() {
      const err = new TypeError("from-inner");
      err.code = "E_INNER";
      err.status = 418;
      throw err;
    }
    async boomPlainNoMessage() {
      throw { code: "E_PLAIN", detail: "plain-obj" };
    }
    async boomPlainWithMessage() {
      throw { message: "from-inner-plain", code: "E_PLAIN_MSG", detail: "plain-msg" };
    }
  }
`;

const CHAIN_MID_SRC = `
  import { WorkerEntrypoint } from "cloudflare:workers";
  export default class extends WorkerEntrypoint {
    async relay() { return await this.env.INNER.boom(); }
    async relayPlainNoMessage() { return await this.env.INNER.boomPlainNoMessage(); }
    async relayPlainWithMessage() { return await this.env.INNER.boomPlainWithMessage(); }
  }
`;

const CHAIN_OUTER_SRC = `
  export default {
    async fetch(req, env) {
      const mode = new URL(req.url).searchParams.get("mode") ?? "typed";
      try {
        if (mode === "plain-no-msg") await env.MID.relayPlainNoMessage();
        else if (mode === "plain-msg") await env.MID.relayPlainWithMessage();
        else await env.MID.relay();
        return Response.json({ reached: "unreachable" }, { status: 500 });
      } catch (err) {
        return Response.json({
          name: err && err.name,
          message: err && err.message,
          code: err && err.code,
          status: err && err.status,
          detail: err && err.detail,
          isError: err instanceof Error,
          hasCause: !!(err && err.cause),
        });
      }
    },
  };
`;

/** @param {string} ns */
async function setupErrorChain(ns) {
  await deployAndPromote(ns, "inner", { code: CHAIN_INNER_SRC });
  await deployAndPromote(ns, "mid", {
    code: CHAIN_MID_SRC,
    bindings: { INNER: { type: "service", service: "inner" } },
  });
  await deployAndPromote(ns, "caller", {
    code: CHAIN_OUTER_SRC,
    bindings: { MID: { type: "service", service: "mid" } },
  });
}

test("service binding chain: two hops preserve Error subclass name (regression anchor vs wrap-with-cause)", async () => {
  const ns = uniqueNs("sbc");
  await setupErrorChain(ns);
  const body = await readIntegrationJson(await gatewayFetch(ns, "/caller/"), 200, "service binding chain typed error");
  assert.equal(body.name, "TypeError",
    "Error subclass name must survive through JSRPC + service binding annotation");
});

test("service binding chain: custom error fields stay at top level through two hops", async () => {
  const ns = uniqueNs("sbc");
  await setupErrorChain(ns);
  const body = await readIntegrationJson(await gatewayFetch(ns, "/caller/"), 200, "service binding chain custom fields");
  assert.equal(body.code, "E_INNER",
    "custom .code must stay at err.code, not migrate to err.cause.code");
  assert.equal(body.status, 418);
});

test("service binding chain: no .cause wrapper introduced at either hop", async () => {
  const ns = uniqueNs("sbc");
  await setupErrorChain(ns);
  const body = await readIntegrationJson(await gatewayFetch(ns, "/caller/"), 200, "service binding chain cause check");
  assert.equal(body.hasCause, false,
    "service binding must annotate in-place, not wrap with { cause }");
});

test("service binding chain: __sbAnnotated dedup keeps the tag anchored at the throw site (one tag, not one-per-hop)", async () => {
  const ns = uniqueNs("sbc");
  await setupErrorChain(ns);
  const body = await readIntegrationJson(await gatewayFetch(ns, "/caller/"), 200, "service binding chain dedup");
  assert.match(body.message, /from-inner/);
  const tags = body.message.match(/\[service binding /g) ?? [];
  // Revisit if __sbAnnotated is ever made enumerable or removed.
  assert.equal(tags.length, 1,
    `dedup must anchor the tag at the throw site, got: ${JSON.stringify(body.message)}`);
  assert.match(body.message, new RegExp(RegExp.escape(`${ns}:inner:v1`)));
});

test("service binding chain: plain-object throw WITHOUT string .message reaches caller untouched", async () => {
  const ns = uniqueNs("sbc");
  await setupErrorChain(ns);
  const body = await readIntegrationJson(
    await gatewayFetch(ns, "/caller/?mode=plain-no-msg"),
    200,
    "service binding chain plain object without message"
  );
  assert.equal(body.code, "E_PLAIN",
    `plain-object throw must deliver .code to caller; got ${JSON.stringify(body)}`);
  assert.equal(body.detail, "plain-obj");
  const msg = body.message ?? "";
  assert.ok(!/\[service binding /.test(msg),
    `plain-object w/o message must not be annotated; got message: ${JSON.stringify(msg)}`);
});

test("service binding chain: plain-object throw WITH string .message is annotated in place (fields preserved, dedup asymmetric)", async () => {
  const ns = uniqueNs("sbc");
  await setupErrorChain(ns);
  const body = await readIntegrationJson(
    await gatewayFetch(ns, "/caller/?mode=plain-msg"),
    200,
    "service binding chain plain object with message"
  );
  assert.equal(body.code, "E_PLAIN_MSG",
    `.code must survive in place; got ${JSON.stringify(body)}`);
  assert.equal(body.detail, "plain-msg");
  assert.equal(body.hasCause, false, "must not introduce .cause wrapper");
  assert.match(body.message, /from-inner-plain/);
  const tags = body.message.match(/\[service binding /g) ?? [];
  assert.equal(tags.length, 2,
    `plain-object dedup doesn't carry across hops (non-enumerable __sbAnnotated dropped by default structured clone); got: ${JSON.stringify(body.message)}`);
});
