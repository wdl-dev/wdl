// Multi-module bundles: text/json/wasm/data round-trip through Redis +
// workerLoader without corruption. Assumes compose stack.
import { test } from "node:test";
import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import http from "node:http";
import { MAX_WORKER_COMPATIBILITY_DATE } from "../../shared/workerd-compat-flags.js";
import { readRepositoryModuleSource } from "../helpers/load-shared-module.js";
import { composeExec } from "./helpers/compose.js";
import {
  GATEWAY_HOST,
  GATEWAY_PORT,
  deployAndPromote,
  gatewayFetch,
  readIntegrationJson,
  responseJson,
  setupIntegrationSuite,
  uniqueNs,
  withResponseJsonAccessors,
} from "./helpers/index.js";

setupIntegrationSuite();

test("Control's compatibility date ceiling matches the running workerd binary", () => {
  // A future-date error alone proves nothing about the binary's upper bound.
  assert.throws(
    () => composeExec("user-runtime", [
      "workerd", "test", "-b", "/app/dist/workerd-configs/workerd-maximum-date-test.bin",
    ]),
    new RegExp(`server binary is "${RegExp.escape(MAX_WORKER_COMPATIBILITY_DATE)}"`)
  );
});

test("native workerd preserves isolate and stream lifetimes", () => {
  const output = composeExec("user-runtime", [
    "workerd", "test", "-d", "gc-storage=/tmp", "-b", "/app/dist/workerd-configs/workerd-lifecycle-test.bin",
  ], { includeStderr: true });
  // The duplicate native end() used to log an internal error while both the
  // body assertion and the workerd test command still succeeded.
  assert.doesNotMatch(output, /already called end\(\)/);
});

const WORKERD_NODE_WORKER = readRepositoryModuleSource("test-workers/workerd-compat/src/node.js");
const WORKERD_STDIO_WORKER = readRepositoryModuleSource("test-workers/workerd-compat/src/stdio.js");
const WORKERD_NODE_IO_WORKER = readRepositoryModuleSource("test-workers/workerd-compat/src/node-io.js");
const WORKERD_NATIVE_API_WORKER = readRepositoryModuleSource("test-workers/workerd-compat/src/native-apis.js");
const WORKERD_WEB_API_WORKER = readRepositoryModuleSource("test-workers/workerd-compat/src/web-apis.js");
const WORKERD_COMPAT_WORKER = readFileSync(
  new URL("../../test-workers/workerd-compat/src/index.js", import.meta.url),
  "utf8"
);
const HOST_BINDING_ENV_WORKER = readFileSync(
  new URL("../../test-workers/host-binding-env/src/index.js", import.meta.url),
  "utf8"
);
const SHARED_BASE64_WORKER = readFileSync(
  new URL("../../shared/base64.js", import.meta.url),
  "utf8"
);
const BASE64_PROBE_WORKER = `
  import { base64ToBytes, canonicalBase64ToBytes } from "./base64.js";
  function probe(decode, value) {
    try {
      return { value, ok: true, bytes: Array.from(decode(value)) };
    } catch {
      return { value, ok: false };
    }
  }
  export default {
    fetch() {
      return Response.json({
        bufferType: typeof Buffer,
        forgiving: ["Zg==", "Zg", "Z g ==", "Zh==", "Zm9=", "%%%", "Zg=", "-_8="].map(
          (value) => probe(base64ToBytes, value)
        ),
        canonical: ["", "Zg==", "Zm8=", "Zm9v", "Zg", "Z g==", "Zh==", "Zm9=", "-_8="].map(
          (value) => probe(canonicalBase64ToBytes, value)
        ),
      });
    },
  };
`;

/**
 * @typedef {{
 *   listeners: string[],
 *   reports: boolean[],
 *   threw: boolean,
 *   caughtSameError: boolean,
 *   dispatchResult: boolean | null,
 * }} ListenerExceptionResult
 *
 * @typedef {{
 *   moduleClock: { dateNow: number, dateValue: number, performanceNow: number },
 *   requestClock: { dateNow: number, dateValue: number, performanceNow: number },
 *   abortType: string,
 *   tracing: {
 *     invocationSpanPresent: boolean,
 *     startSpanType: string,
 *     setAttributeChained: boolean,
 *     setAttributesChained: boolean,
 *     arrayAttributesChained: boolean,
 *     linksChained: boolean,
 *     startSpanPreservesActive: boolean,
 *     updateNameChained: boolean,
 *     setStatusChained: boolean,
 *     invalidStatusError: string | null,
 *     endedSpanChained: boolean,
 *     spanContext: unknown,
 *     withActiveSpan: {
 *       arguments: [string, number],
 *       beforeAwait: boolean,
 *       afterAwait: boolean,
 *       promiseIdentityPreserved: boolean,
 *       callerRestoredWhilePending: boolean,
 *       callerRestoredAfterAwait: boolean,
 *       thrownErrorPreserved: boolean,
 *       callerRestoredAfterThrow: boolean,
 *       endedSpanActive: boolean,
 *     },
 *     activeSpan: {
 *       beforeAwait: boolean,
 *       afterAwait: boolean,
 *       recordException: {
 *         errorReturnedVoid: boolean,
 *         stringReturnedVoid: boolean,
 *         codeZeroReturnedVoid: boolean,
 *       },
 *       callerPreservedWhilePending: boolean,
 *       callerRestoredAfterAwait: boolean,
 *     },
 *   },
 *   listenerExceptions: {
 *     eventTarget: ListenerExceptionResult,
 *     abortSignal: ListenerExceptionResult & { aborted: boolean, reasonPreserved: boolean },
 *   },
 *   htmlRewriter: { uppercaseAttributeMatches: number },
 *   byob: { firstDone: boolean, firstBytes: number[], finalDone: boolean, finalBytes: number[] },
 *   iteratorHelpers: { zip: Array<[number, string]>, zipKeyed: Array<{left: number, right: string}> },
 *   importMetaPathHelpers: { dirname: string, filename: string },
 *   nodeGlobals: Record<string, string>,
 *   urlParsing: { nonUts46XnLabel: string },
 * }} WorkerdCompatResult
 */

/**
 * @typedef {{ value: string, ok: boolean, bytes?: number[] }} Base64ProbeEntry
 * @typedef {{
 *   bufferType: string,
 *   forgiving: Base64ProbeEntry[],
 *   canonical: Base64ProbeEntry[],
 * }} Base64ProbeResult
 */

/** @param {string} ns @param {string} path @param {Buffer} body */
function pendingByobGatewayPost(ns, path, body) {
  return new Promise((resolve, reject) => {
    const request = http.request({
      host: GATEWAY_HOST,
      port: GATEWAY_PORT,
      method: "POST",
      path,
      headers: {
        Host: `${ns}.workers.local`,
        "content-type": "application/octet-stream",
        "content-length": String(body.byteLength),
      },
      agent: false,
    }, (response) => {
      if (response.headers["x-byob-read-pending"] !== "1") {
        response.resume();
        request.destroy();
        reject(new Error("worker did not confirm a pending BYOB read before request body delivery"));
        return;
      }
      /** @type {Buffer[]} */
      const chunks = [];
      response.on("data", (chunk) => chunks.push(chunk));
      response.on("end", () => {
        const text = Buffer.concat(chunks).toString("utf8");
        resolve(withResponseJsonAccessors({
          status: response.statusCode,
          body: text,
          text: () => text,
        }, "pending BYOB gateway response body"));
      });
      response.on("error", reject);
      response.on("close", () => {
        if (!response.complete) {
          reject(new Error("pending BYOB gateway response closed before completion"));
        }
      });
      request.end(body);
    });
    request.on("error", reject);
    request.flushHeaders();
  });
}

test("text + json + data bundled together", async () => {
  const pngBytes = [137, 80, 78, 71, 13, 10, 26, 10]; // PNG magic
  await deployAndPromote("modns1", "multi", {
    mainModule: "worker.js",
    modules: {
      "worker.js": `
        import config from "./config.json";
        import greeting from "./greeting.txt";
        import icon from "./icon.png";
        export default {
          async fetch(request) {
            const url = new URL(request.url);
            if (url.pathname === "/config") return Response.json(config);
            if (url.pathname === "/greeting") return new Response(greeting);
            if (url.pathname === "/icon") {
              return new Response(icon, { headers: { "content-type": "image/png" }});
            }
            return new Response("not found", { status: 404 });
          }
        };
      `,
      "config.json": { json: { name: "multi", version: 1 } },
      "greeting.txt": { text: "hello world" },
      "icon.png": { data_b64: Buffer.from(pngBytes).toString("base64") },
    },
  });

  const cfg = await gatewayFetch("modns1", "/multi/config");
  assert.equal(cfg.status, 200);
  assert.deepEqual(await responseJson(cfg), { name: "multi", version: 1 });

  const g = await gatewayFetch("modns1", "/multi/greeting");
  assert.equal(await g.text(), "hello world");

  const icon = await gatewayFetch("modns1", "/multi/icon");
  const iconBytes = new Uint8Array(await icon.arrayBuffer());
  assert.deepEqual(Array.from(iconBytes), pngBytes);
});

test("compatibilityDate and vars propagated", async () => {
  await deployAndPromote("modns2", "v", {
    mainModule: "worker.js",
    compatibilityDate: "2026-04-24",
    vars: { GREETING: "hi-from-vars" },
    modules: {
      "worker.js": `export default {
        fetch(request, env) {
          return new Response(env.GREETING || "(no var)");
        }
      };`,
    },
  });
  const res = await gatewayFetch("modns2", "/v");
  assert.equal(await res.text(), "hi-from-vars");
});

test("bundled workerd native Node boundaries preserve request isolation and key export safety", async () => {
  const ns = uniqueNs("workerd-node");
  await deployAndPromote(ns, "probe", {
    code: WORKERD_NODE_WORKER,
    compatibilityDate: "2026-04-24",
    compatibilityFlags: ["nodejs_compat", "unhandled_rejection_after_microtask_checkpoint"],
  });
  assert.deepEqual(await readIntegrationJson(await gatewayFetch(ns, "/probe/capture"), 200), {
    direct: "request-a", bound: "request-a",
  });
  const rejectedScope = { returned: false, isError: true, code: null };
  assert.deepEqual(await readIntegrationJson(await gatewayFetch(ns, "/probe/check"), 200), {
    direct: rejectedScope,
    bound: rejectedScope,
    rebound: rejectedScope,
    callbacks: 0,
    global: "root",
    current: "request-b",
  });
  const rejectedExport = {
    returned: false, isError: true, code: "ERR_CRYPTO_INCOMPATIBLE_KEY_OPTIONS",
  };
  assert.deepEqual(await readIntegrationJson(await gatewayFetch(ns, "/probe/crypto"), 200), {
    pkcs1: rejectedExport,
    sec1: rejectedExport,
    pkcs8Encrypted: true,
    sec1Unencrypted: true,
  });
  assert.deepEqual(await readIntegrationJson(await gatewayFetch(ns, "/probe/crypto-interop"), 200), {
    importedDh: true,
    lateTag: true,
    badTagRejected: true,
    missingTagRejected: true,
    webCryptoRoundTrip: true,
    exportRejected: true,
    extractabilityRetained: true,
    escalationRejected: true,
    invalidSizeRejected: true,
    algorithmMismatchRejected: true,
  });
  assert.deepEqual(await readIntegrationJson(await gatewayFetch(ns, "/probe/url"), 200), {
    pathBytes: [47, 120, 255],
    ascii: "xn--bcher-kva.example",
    unicode: "b\u00fccher.example",
    formatted: "https://b\u00fccher.example:8443/path",
    ipv6: "http://[::1]:8080/path",
  });
  assert.deepEqual(await readIntegrationJson(await gatewayFetch(ns, "/probe/values"), 200), {
    namedChannel: "wdl",
    symbolPreserved: true,
    unsubscribe: { channel: [true, false], module: [true, false], tracing: [true, false, false] },
    oneByte: [true, true, false],
    callableServer: true,
  });
  assert.deepEqual(await readIntegrationJson(await gatewayFetch(ns, "/probe/rejection-reentry"), 200), {
    handledEvents: 1,
  });
  assert.deepEqual(await readIntegrationJson(await gatewayFetch(ns, "/probe/bound-socket"), 200), {
    address: "127.0.0.1",
    family: "IPv4",
    ephemeralPort: true,
    fd: -1,
    conflict: { returned: false, isError: true, code: "EADDRINUSE" },
    reused: true,
  });
});

test("dynamic workers preserve the legacy registry independently of incoming request signals", async () => {
  const ns = uniqueNs("workerd-registry");
  const handler = `export default {
    fetch() {
      return Response.json({
        newRegistry: Cloudflare.compatibilityFlags.new_module_registry,
        requestSignal: Cloudflare.compatibilityFlags.enable_request_signal,
        main: typeof import.meta.main,
        resolve: typeof import.meta.resolve,
      });
    },
  };`;
  for (const host of [false, true]) {
    const name = host ? "host" : "plain";
    await deployAndPromote(ns, name, {
      code: host ? `
        import { WorkflowEntrypoint } from "cloudflare:workers";
        export class Flow extends WorkflowEntrypoint { async run() { return null; } }
        ${handler}
      ` : handler,
      compatibilityDate: "2026-04-24",
      compatibilityFlags: ["enable_request_signal"],
      ...(host ? { workflows: [{ name: "flow", binding: "FLOW", className: "Flow" }] } : {}),
    });
    assert.deepEqual(await readIntegrationJson(await gatewayFetch(ns, `/${name}`), 200), {
      newRegistry: false,
      requestSignal: true,
      main: "undefined",
      resolve: "undefined",
    }, name);
  }
});

test("bundled workerd initializes stdio during a request and reuses it across requests", async () => {
  const ns = uniqueNs("workerd-stdio");
  await deployAndPromote(ns, "probe", {
    code: WORKERD_STDIO_WORKER,
    compatibilityDate: "2026-04-24",
    compatibilityFlags: ["nodejs_compat"],
  });
  for (let i = 0; i < 2; i++) {
    assert.deepEqual(await readIntegrationJson(await gatewayFetch(ns, "/probe"), 200), {
      calls: i + 1,
      reused: true,
      moduleIdentity: true,
      streamIdentity: true,
      consoleIdentity: true,
      customOutput: "custom-output\n",
    });
  }
});

test("bundled workerd web APIs preserve bytes, event delivery and timing details", async () => {
  const ns = uniqueNs("workerd-web");
  const mainModule = "web-apis.js";
  await deployAndPromote(ns, "probe", {
    mainModule,
    modules: { [mainModule]: WORKERD_WEB_API_WORKER },
    compatibilityDate: "2026-04-24",
    compatibilityFlags: ["enable_global_performance_classes"],
  });
  /** @type {Array<[string, unknown]>} */
  const cases = [
    ["bytes", {
      encoded: { read: 3, written: 7 }, bytes: [1, 97, 226, 130, 172, 239, 191, 189, 1],
      brotli: "web-brotli-round-trip", blobEndings: "a\nb\n\r", fileEndings: "a\r\nb",
      invalidMime: "", invalidGet: "TypeError", originalBody: "retained",
    }],
    ["events", {
      captureCalls: 1, channelValue: { value: 42 }, events: ["first", ""],
      reportArity: 1,
      reports: [
        { type: "object", filename: mainModule },
        { type: "string", filename: mainModule },
      ],
    }],
    ["websocket", { messages: [[1, 0, 255], "A\u20ac"], buffered: 7, handlers: true }],
    ["clone", {
      sourceLength: 0, clone: [1, 0, 255], invalidTransfer: "TypeError",
      error: [true, "AbortError", "stop", 20, "custom"],
      limit: [true, "QuotaExceededError", 80, 100],
      sameReason: true,
    }],
    ["timing", { detail: { values: [1] }, duration: 12, timeOrigin: 0 }],
  ];
  for (const [path, expected] of cases) {
    assert.deepEqual(await readIntegrationJson(await gatewayFetch(ns, `/probe/${path}`), 200), expected, path);
  }
});

test("bundled workerd Ed25519 verification follows the selected compatibility flag", async () => {
  const ns = uniqueNs("workerd-ed25519");
  for (const enabled of [false, true]) {
    const name = enabled ? "spec" : "legacy";
    await deployAndPromote(ns, name, {
      code: WORKERD_WEB_API_WORKER,
      compatibilityDate: "2026-04-24",
      compatibilityFlags: enabled ? ["webcrypto_ed25519_spec_verify"] : [],
    });
    assert.deepEqual(await readIntegrationJson(await gatewayFetch(ns, `/${name}/crypto`), 200), {
      verified: true, shortSignature: enabled ? false : "OperationError",
    });
  }
});

test("bundled workerd checks JWK curve metadata only under pedantic_wpt", async () => {
  const ns = uniqueNs("workerd-jwk");
  for (const enabled of [false, true]) {
    const name = enabled ? "strict" : "default";
    await deployAndPromote(ns, name, {
      code: WORKERD_WEB_API_WORKER,
      compatibilityDate: "2026-04-24",
      compatibilityFlags: enabled ? ["pedantic_wpt"] : [],
    });
    assert.deepEqual(await readIntegrationJson(await gatewayFetch(ns, `/${name}/jwk`), 200), {
      curve: "P-256", mismatch: enabled ? "DataError" : "accepted",
    });
  }
});

test("bundled workerd Temporal follows its flag and compatibility-date default", async () => {
  const ns = uniqueNs("workerd-temporal");
  for (const { name, enabled, date, flags } of [
    { name: "default", enabled: false, date: "2026-04-24", flags: [] },
    { name: "enabled", enabled: true, date: "2026-04-24", flags: ["temporal"] },
    { name: "dated", enabled: true, date: "2026-12-01", flags: [] },
  ]) {
    await deployAndPromote(ns, name, {
      code: WORKERD_NATIVE_API_WORKER,
      compatibilityDate: date,
      compatibilityFlags: flags,
    });
    assert.deepEqual(
      await readIntegrationJson(await gatewayFetch(ns, `/${name}/temporal`), 200),
      enabled ? {
        type: "object",
        nextDate: "2024-03-01",
        utc: "2024-03-01T00:30:00+00:00[UTC]",
      } : { type: "undefined" },
      name
    );
  }
});

test("bundled workerd Node version reporting follows its explicit compatibility flag", async () => {
  const ns = uniqueNs("workerd-node-version");
  for (const { name, flags, version, date } of [
    { name: "default", flags: [], version: "22.23.4" },
    { name: "node24", flags: ["nodejs_process_version_24"], version: "24.22.2" },
    { name: "node22", flags: ["no_nodejs_process_version_24"], version: "22.23.4" },
    { name: "dated", flags: [], version: "24.22.2", date: "2026-11-24" },
  ]) {
    await deployAndPromote(ns, name, {
      code: WORKERD_NODE_WORKER,
      compatibilityDate: date ?? "2026-04-24",
      compatibilityFlags: ["nodejs_compat", ...flags],
    });
    assert.deepEqual(await readIntegrationJson(await gatewayFetch(ns, `/${name}/version`), 200), {
      version: `v${version}`, node: version,
    }, name);
  }
});

test("bundled workerd response constructors enforce native defaults without flags", async () => {
  const ns = uniqueNs("workerd-response-defaults");
  await deployAndPromote(ns, "probe", {
    code: WORKERD_NATIVE_API_WORKER,
    compatibilityDate: "2026-04-24",
    compatibilityFlags: [],
  });
  assert.deepEqual(await readIntegrationJson(await gatewayFetch(ns, "/probe/response"), 200), {
    statusText: { default: "", notFound: "", custom: "Fixture\tOK", cr: "TypeError", lf: "TypeError" },
    lockedBody: { response: "TypeError", request: "TypeError" },
  });
  assert.deepEqual(await readIntegrationJson(await gatewayFetch(ns, "/probe/url-errors"), 200), {
    invalidBase: { name: "TypeError" },
    invalidHref: { name: "TypeError" },
    invalidTuple: { name: "TypeError" },
  });
});

test("bundled workerd exposes native Node key sizes, UUIDv7, process and URLPattern", async () => {
  const ns = uniqueNs("workerd-node-native-apis");
  await deployAndPromote(ns, "probe", {
    code: WORKERD_NATIVE_API_WORKER,
    compatibilityDate: "2026-04-24",
    compatibilityFlags: ["nodejs_compat"],
  });
  assert.deepEqual(await readIntegrationJson(await gatewayFetch(ns, "/probe/node"), 200), {
    rawKeyBytes: 5,
    aesKeyBytes: 16,
    processMatchesImport: true,
    bareProcessMatchesPrefixed: true,
    urlPatternMatchesGlobal: true,
    uuidV7: true,
  });
  assert.deepEqual(await readIntegrationJson(await gatewayFetch(ns, "/probe/url-errors"), 200), {
    invalidBase: { name: "TypeError", code: "ERR_INVALID_URL", input: "/path", base: "bad" },
    invalidHref: { name: "TypeError", code: "ERR_INVALID_URL", input: "bad" },
    invalidTuple: { name: "TypeError", code: "ERR_INVALID_TUPLE" },
  });
});

test("bundled workerd gates Blob/File and zlib encoding, events validation and loose assertions", async () => {
  const ns = uniqueNs("workerd-compat-flags");
  for (const enabled of [false, true]) {
    const name = enabled ? "enabled" : "legacy";
    const flags = enabled ? [
      "blob_string_parts_usvstring", "zlib_string_utf8_standard",
      "node_events_args_standard", "node_assert_loose_equality",
    ] : [];
    await deployAndPromote(ns, name, {
      code: WORKERD_NATIVE_API_WORKER,
      compatibilityDate: "2026-04-24",
      compatibilityFlags: ["nodejs_compat", ...flags],
    });
    const bytes = enabled ? [239, 191, 189] : [237, 160, 128];
    const res = await gatewayFetch(ns, `/${name}/compatibility`);
    assert.deepEqual(await readIntegrationJson(res, 200), {
      blob: bytes, file: bytes, crcMatchesUtf8: enabled,
      listenerCount: enabled ? "ERR_INVALID_ARG_TYPE" : 0,
      equal: enabled ? "ok" : "ERR_ASSERTION", strict: "ERR_ASSERTION",
    }, name);
  }
});

test("bundled workerd tenant runtime defaults and execution context APIs", async () => {
  const ns = uniqueNs("workerd-compat");
  const variants = [
    { name: "before-node-default", compatibilityDate: "2026-04-24", compatibilityFlags: [] },
    { name: "stable-grpc-flag", compatibilityDate: "2026-04-24", compatibilityFlags: ["auto_grpc_convert"] },
    {
      name: "spec-compliant-dispatch-exceptions",
      compatibilityDate: "2026-04-24",
      compatibilityFlags: ["spec_compliant_dispatch_exceptions"],
    },
    { name: "date-default-dispatch-exceptions", compatibilityDate: "2026-09-15", compatibilityFlags: [] },
    { name: "node-default", compatibilityDate: "2026-08-04", compatibilityFlags: [] },
    { name: "single-node-optout", compatibilityDate: "2026-08-04", compatibilityFlags: ["no_nodejs_compat"] },
    {
      name: "full-node-optout",
      compatibilityDate: "2026-08-04",
      compatibilityFlags: ["no_nodejs_compat", "no_nodejs_compat_v2"],
    },
    {
      name: "byob-pending-read",
      compatibilityDate: "2026-04-24",
      compatibilityFlags: ["streams_byob_reader_does_not_detach_buffer"],
    },
  ];

  for (const variant of variants) {
    await deployAndPromote(ns, variant.name, {
      mainModule: "worker.js",
      modules: { "worker.js": WORKERD_COMPAT_WORKER },
      compatibilityDate: variant.compatibilityDate,
      compatibilityFlags: variant.compatibilityFlags,
    });
  }

  /** @type {Record<string, WorkerdCompatResult>} */
  const results = {};
  for (const variant of variants) {
    const response = await gatewayFetch(ns, `/${variant.name}`, {
      headers: { traceparent: "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01" },
    });
    assert.equal(response.status, 200);
    results[variant.name] = /** @type {WorkerdCompatResult} */ (await responseJson(response));
  }

  for (const result of Object.values(results)) {
    assert.deepEqual(result.moduleClock, {
      dateNow: 0,
      dateValue: 0,
      performanceNow: 0,
    });
    assert.ok(result.requestClock.dateNow > 0);
    assert.ok(result.requestClock.dateValue > 0);
    assert.ok(result.requestClock.performanceNow > 0);
    assert.equal(result.abortType, "function");
    assert.deepEqual(result.tracing, {
      invocationSpanPresent: true,
      startSpanType: "function",
      setAttributeChained: true,
      setAttributesChained: true,
      arrayAttributesChained: true,
      linksChained: true,
      startSpanPreservesActive: true,
      updateNameChained: true,
      setStatusChained: true,
      invalidStatusError: "TypeError",
      endedSpanChained: true,
      spanContext: {
        validIds: true,
        sharedTrace: true,
        distinctSpans: true,
        stableAfterEnd: true,
        traceFlags: [0, 0],
        inboundTraceIgnored: true,
      },
      withActiveSpan: {
        arguments: ["first", 2],
        beforeAwait: true,
        afterAwait: true,
        promiseIdentityPreserved: true,
        callerRestoredWhilePending: true,
        callerRestoredAfterAwait: true,
        thrownErrorPreserved: true,
        callerRestoredAfterThrow: true,
        endedSpanActive: true,
      },
      activeSpan: {
        beforeAwait: true,
        afterAwait: true,
        recordException: {
          errorReturnedVoid: true,
          stringReturnedVoid: true,
          codeZeroReturnedVoid: true,
        },
        callerPreservedWhilePending: true,
        callerRestoredAfterAwait: true,
      },
    });
    assert.deepEqual(result.htmlRewriter, {
      uppercaseAttributeMatches: 1,
    });
    assert.deepEqual(result.byob, {
      firstDone: false,
      firstBytes: [1, 2, 3, 4],
      finalDone: true,
      finalBytes: [],
    });
    assert.deepEqual(result.iteratorHelpers, {
      zip: [[1, "a"], [2, "b"]],
      zipKeyed: [{ left: 1, right: "a" }, { left: 2, right: "b" }],
    });
    assert.deepEqual(result.importMetaPathHelpers, {
      dirname: "undefined",
      filename: "undefined",
    });
    assert.deepEqual(result.urlParsing, {
      nonUts46XnLabel: "xn--pokxncvks",
    });
  }

  for (const variant of variants) {
    const reportsExceptions = variant.compatibilityFlags.includes("spec_compliant_dispatch_exceptions") ||
      variant.compatibilityDate >= "2026-09-15";
    const expected = {
      listeners: reportsExceptions ? ["first", "second"] : ["first"],
      reports: reportsExceptions ? [true] : [],
      threw: !reportsExceptions,
      caughtSameError: !reportsExceptions,
      dispatchResult: null,
    };
    assert.deepEqual(results[variant.name].listenerExceptions, {
      eventTarget: { ...expected, dispatchResult: reportsExceptions ? true : null },
      abortSignal: { ...expected, aborted: true, reasonPreserved: true },
    }, variant.name);
  }

  const disabledGlobals = {
    Buffer: "undefined",
    process: "undefined",
    global: "undefined",
    setImmediate: "undefined",
  };
  const enabledGlobals = {
    Buffer: "function",
    process: "object",
    global: "object",
    setImmediate: "function",
  };
  assert.deepEqual(results["before-node-default"].nodeGlobals, disabledGlobals);
  assert.deepEqual(results["stable-grpc-flag"].nodeGlobals, disabledGlobals);
  assert.deepEqual(results["spec-compliant-dispatch-exceptions"].nodeGlobals, disabledGlobals);
  assert.deepEqual(results["byob-pending-read"].nodeGlobals, disabledGlobals);
  assert.deepEqual(results["node-default"].nodeGlobals, enabledGlobals);
  assert.deepEqual(results["date-default-dispatch-exceptions"].nodeGlobals, enabledGlobals);
  assert.deepEqual(results["single-node-optout"].nodeGlobals, enabledGlobals);
  assert.deepEqual(results["full-node-optout"].nodeGlobals, disabledGlobals);

  const resizeResponse = await pendingByobGatewayPost(
    ns,
    "/byob-pending-read?pendingByob=resize",
    Buffer.from([1, 2])
  );
  assert.equal(resizeResponse.status, 200);
  assert.deepEqual(await responseJson(resizeResponse), {
    done: false,
    bytes: [1, 2],
    resultByteOffset: 4,
    resultBufferByteLength: 6,
    originalBufferByteLength: 6,
    transferredByteLength: null,
  });

  const transferResponse = await pendingByobGatewayPost(
    ns,
    "/byob-pending-read?pendingByob=transfer",
    Buffer.from([1, 2, 3, 4])
  );
  assert.equal(transferResponse.status, 200);
  assert.deepEqual(await responseJson(transferResponse), {
    done: false,
    bytes: [],
    resultByteOffset: 0,
    resultBufferByteLength: 0,
    originalBufferByteLength: 0,
    transferredByteLength: 16,
  });

  const aborted = await gatewayFetch(ns, "/node-default?abort=1");
  assert.equal(aborted.status, 502);
  assert.equal((await responseJson(aborted)).error, "runtime_error");

  const healthy = await gatewayFetch(ns, "/node-default");
  assert.equal(healthy.status, 200);
});

test("bundled workerd modern WebCrypto algorithms remain opt-in", async () => {
  const ns = uniqueNs("workerd-modern-crypto");
  for (const { name, compatibilityFlags } of [
    { name: "default", compatibilityFlags: [] },
    { name: "modern", compatibilityFlags: ["webcrypto_modern_algorithms"] },
  ]) {
    await deployAndPromote(ns, name, {
      code: WORKERD_COMPAT_WORKER,
      compatibilityDate: "2026-04-24",
      compatibilityFlags,
    });
  }
  assert.deepEqual(await readIntegrationJson(await gatewayFetch(ns, "/default?modernCrypto"), 200), {
    enabled: false,
  });
  assert.deepEqual(await readIntegrationJson(await gatewayFetch(ns, "/modern?modernCrypto"), 200), {
    enabled: true,
    sharedKeyMatches: true,
    signatureVerified: true,
    xofBytes: [32, 32],
  });
});

test("bundled workerd pipe destination-error propagation remains opt-in", async () => {
  const ns = uniqueNs("workerd-pipe-backward");
  for (const { name, compatibilityFlags, outcome } of [
    { name: "default", compatibilityFlags: [], outcome: "fulfilled" },
    {
      name: "backward",
      compatibilityFlags: ["pipe_to_backward_propagation"],
      outcome: "destination-error",
    },
  ]) {
    await deployAndPromote(ns, name, {
      code: WORKERD_COMPAT_WORKER,
      compatibilityDate: "2026-04-24",
      compatibilityFlags,
    });
    assert.deepEqual(
      await readIntegrationJson(await gatewayFetch(ns, `/${name}?pipeBackwardPropagation`), 200),
      { outcome, canceledWithFailure: true, sourceUnlocked: true, destinationUnlocked: true }
    );
  }
});

test("bundled workerd cache option serialization remains opt-in through service bindings", async () => {
  const ns = uniqueNs("workerd-cache-option");
  await deployAndPromote(ns, "target", {
    code: WORKERD_COMPAT_WORKER,
    compatibilityDate: "2026-04-24",
  });
  for (const { name, compatibilityFlags, preserves } of [
    { name: "default", compatibilityFlags: [], preserves: false },
    {
      name: "preserve",
      compatibilityFlags: ["cache_option_preserves_cache_control"],
      preserves: true,
    },
  ]) {
    await deployAndPromote(ns, name, {
      code: WORKERD_COMPAT_WORKER,
      compatibilityDate: "2026-04-24",
      compatibilityFlags,
      bindings: { CACHE_TARGET: { type: "service", service: "target" } },
    });
    assert.deepEqual(
      await readIntegrationJson(await gatewayFetch(ns, `/${name}?cacheOption`), 200),
      {
        noCache: {
          cacheControl: preserves ? null : "no-cache",
          cacheForceRevalidate: true,
          cacheTtl: null,
          cacheLevel: null,
        },
        noStore: {
          // The forwarding fetch re-synthesizes this from cf.cacheTtl=-1.
          cacheControl: "no-store",
          cacheForceRevalidate: null,
          cacheTtl: -1,
          cacheLevel: "bypass",
        },
        ttl: {
          cacheControl: "max-age=300",
          cacheForceRevalidate: null,
          cacheTtl: 300,
          cacheLevel: null,
        },
      },
      name
    );
  }
});

// (module (import "wasm:js/string-constants" "hello" (global externref)) (export "s" (global 0)))
const WASM_STRING_CONSTANT_B64 = "AGFzbQEAAAACIwEYd2FzbTpqcy9zdHJpbmctY29uc3RhbnRzBWhlbGxvA28ABwUBAXMDAA==";

const WASM_STRING_CONSTANT_WORKER = `
import mod from "./constant.wasm";
export default {
  fetch() {
    try {
      return Response.json({ value: new WebAssembly.Instance(mod, {}).exports.s.value });
    } catch (error) {
      return Response.json({ error: error.name });
    }
  },
};
`;

test("bundled workerd Wasm string-constant builtins remain opt-in", async () => {
  const ns = uniqueNs("workerd-wasm-builtins");
  for (const { name, compatibilityFlags } of [
    { name: "default", compatibilityFlags: [] },
    { name: "builtins", compatibilityFlags: ["wasm_esm_integration_builtins"] },
  ]) {
    await deployAndPromote(ns, name, {
      mainModule: "worker.js",
      modules: {
        "worker.js": WASM_STRING_CONSTANT_WORKER,
        "constant.wasm": { wasm_b64: WASM_STRING_CONSTANT_B64 },
      },
      compatibilityDate: "2026-04-24",
      compatibilityFlags,
    });
  }
  // Without the flag the wasm:js/string-constants import stays unresolved.
  assert.deepEqual(await readIntegrationJson(await gatewayFetch(ns, "/default/"), 200), {
    error: "TypeError",
  });
  assert.deepEqual(await readIntegrationJson(await gatewayFetch(ns, "/builtins/"), 200), {
    value: "hello",
  });
});

// Generated with wasm-tools from the compact import groups in:
// (module
//   (type (func (param i32) (result i32)))
//   (import "a" (item "f" (func (type 0))) (item "g" (global i32)))
//   (import "b" (item "x") (item "y") (func (type 0)))
//   (func (export "run") (param i32) (result i32)
//     (i32.add (i32.add (i32.add (call 0 (local.get 0)) (call 1 (local.get 0)))
//       (call 2 (local.get 0))) (global.get 0))))
const WASM_COMPACT_IMPORTS_B64 = "AGFzbQEAAAABBgFgAX8BfwIaAgFhAH8CAWYAAAFnA38AAWIAfgAAAgF4AXkDAgEABwcBA3J1bgADChUBEwAgABAAIAAQAWogABACaiMAags=";

test("Wasm source URLs follow explicit flags and the date default", async () => {
  const ns = uniqueNs("workerd-wasm-url");
  for (const { name, enabled, date, flags } of [
    { name: "default", enabled: false, date: "2026-04-24", flags: [] },
    { name: "named", enabled: true, date: "2026-04-24", flags: ["wasm_source_url_support"] },
    { name: "dated", enabled: true, date: "2026-12-01", flags: [] },
  ]) {
    await deployAndPromote(ns, name, {
      mainModule: "worker.js",
      compatibilityDate: date,
      compatibilityFlags: flags,
      modules: {
        "worker.js": `
          import module from "./lib/compact.wasm";
          export default {
            fetch() {
              const instance = new WebAssembly.Instance(module, {
                a: { f() { throw new Error("wasm-source-url"); }, g: 1000 },
                b: { x: value => value * 2, y: value => value * 3 },
              });
              try { instance.exports.run(1); }
              catch (error) { return Response.json({ stack: error.stack }); }
              return new Response("missing trap", { status: 500 });
            },
          };
        `,
        "lib/compact.wasm": { wasm_b64: WASM_COMPACT_IMPORTS_B64 },
      },
    });
    const { stack } = await readIntegrationJson(await gatewayFetch(ns, `/${name}/`), 200);
    assert.match(stack, /wasm-source-url/);
    assert.match(stack, enabled ? /lib\/compact\.wasm:wasm-function/ : /wasm:\/\/wasm\//);
  }
});

test("bundled workerd loads compact Wasm import groups without an opt-in", async () => {
  const ns = uniqueNs("workerd-wasm-compact");
  await deployAndPromote(ns, "probe", {
    mainModule: "worker.js",
    compatibilityDate: "2026-04-24",
    modules: {
      "worker.js": `
        import module from "./compact.wasm";
        export default {
          fetch() {
            const instance = new WebAssembly.Instance(module, {
              a: { f: (value) => value + 1, g: 1000 },
              b: { x: (value) => value * 2, y: (value) => value * 3 },
            });
            return Response.json({ imports: WebAssembly.Module.imports(module), value: instance.exports.run(1) });
          },
        };
      `,
      "compact.wasm": { wasm_b64: WASM_COMPACT_IMPORTS_B64 },
    },
  });
  assert.deepEqual(await readIntegrationJson(await gatewayFetch(ns, "/probe/"), 200), {
    imports: [
      { module: "a", name: "f", kind: "function" },
      { module: "a", name: "g", kind: "global" },
      { module: "b", name: "x", kind: "function" },
      { module: "b", name: "y", kind: "function" },
    ],
    value: 1007,
  });
});

test("bundled workerd Node filesystem respects views, creation flags, replacement and symlinks", async () => {
  const ns = uniqueNs("workerd-fs");
  await deployAndPromote(ns, "probe", { code: WORKERD_NODE_IO_WORKER, compatibilityDate: "2026-09-15" });
  const result = await readIntegrationJson(await gatewayFetch(ns, "/probe/fs"), 200);
  assert.deepEqual(result.fileHandle, {
    contents: "abcdef", updated: "0Xcdef", missingUpdate: "ENOENT", size: 0, removed: true,
  });
  assert.deepEqual(result.symlinks, {
    canonical: true, throughLink: true, finalLink: true, entries: ["item.txt"],
    literal: ["link/item.txt"], wildcard: ["real/item.txt"], dangling: "ENOENT",
  });
  assert.deepEqual(result.views, ["sync", "callback", "promise"].map((mode) => ({
    mode, input: "ABC", output: "...BC...", stored: "BC23456789",
    readBounds: mode === "callback" ? "ERR_INVALID_ARG_VALUE" : "ERR_OUT_OF_RANGE",
    writeBounds: "ERR_BUFFER_OUT_OF_BOUNDS",
  })));
  assert.equal(result.truncation.length, 9);
  for (const entry of result.truncation) assert.equal(entry.size, 0, JSON.stringify(entry));
  assert.deepEqual(result.missing, ["sync", "callback", "promise"].map((mode) => ({
    mode, code: "ENOENT", created: false,
  })));
  assert.equal(result.missingParent, "ENOENT");
  assert.equal(result.parentCreated, false);
  assert.deepEqual(result.writeStreams, [
    { flags: "default", code: null, value: "next" },
    { flags: "a", code: null, value: "previousnext" },
    { flags: "wx", code: "EEXIST", value: "previous" },
  ]);
  assert.deepEqual(result.replacement, {
    renameCode: null, renameValue: "renamed", sourceRemains: false,
    copyCode: null, copyValue: "copied", exclusiveCode: "EEXIST", afterExclusive: "copied",
  });
});

test("bundled workerd Node and Web streams settle through success, failure and cancellation", async () => {
  const ns = uniqueNs("workerd-streams");
  await deployAndPromote(ns, "probe", { code: WORKERD_NODE_IO_WORKER, compatibilityDate: "2026-09-15" });
  assert.deepEqual(await readIntegrationJson(await gatewayFetch(ns, "/probe/streams"), 200), {
    piped: "onetwo", batched: ["first", "second"], composed: "COMPOSE",
    bytes: [0, 255], plainArray: true,
  });
  assert.deepEqual(await readIntegrationJson(await gatewayFetch(ns, "/probe/stream-failures"), 200), {
    destinationError: "probe sink failed", cancelled: true,
    abortName: "AbortError", abortedSource: true, sinkDestroyed: true,
    lockedDestination: "TypeError", sourceError: "probe source failed", failedSinkDestroyed: true,
  });
});

test("bundled workerd compression preserves bytes and rejects unsafe buffers", async () => {
  const ns = uniqueNs("workerd-compression");
  await deployAndPromote(ns, "probe", { code: WORKERD_NODE_IO_WORKER, compatibilityDate: "2026-09-15" });
  assert.deepEqual(await readIntegrationJson(await gatewayFetch(ns, "/probe/compression"), 200), {
    inputBytes: 1024 * 1024 + 17,
    webRoundtrip: true,
    nodeToWebRoundtrip: true,
    webToNodeRoundtrip: true,
    invalid: "TypeError",
    cancelledAfterRead: true,
    overlappingBuffersRejected: true,
    stableBufferModesRejected: true,
    zstdRoundtrip: true,
    utf16Slice: "AB\u20ac",
  });
});

test("bundled workerd buffer transcoding preserves views and validates encodings", async () => {
  const ns = uniqueNs("workerd-transcode");
  await deployAndPromote(ns, "probe", { code: WORKERD_NODE_IO_WORKER, compatibilityDate: "2026-09-15" });
  assert.deepEqual(await readIntegrationJson(await gatewayFetch(ns, "/probe/transcode"), 200), {
    utf16: "4100e9004c753dd800de",
    roundtrip: "A\u00e9\u754c\ud83d\ude00",
    latin1: "41c3a9",
    source: "A\u00e9\u754c\ud83d\ude00",
    invalidEncoding: "U_ILLEGAL_ARGUMENT_ERROR",
    oddUtf16: "U_INVALID_CHAR_FOUND",
  });
});

test("bundled workerd Node HTTP handler preserves bodies and terminates failed requests", async () => {
  const ns = uniqueNs("workerd-http");
  await deployAndPromote(ns, "probe", { code: WORKERD_NODE_IO_WORKER, compatibilityDate: "2026-09-15" });
  const body = Buffer.alloc(128 * 1024, "node-http-pipe");
  const echoed = await gatewayFetch(ns, "/probe/http/echo", { method: "POST", body });
  assert.equal(echoed.status, 200);
  assert.deepEqual(Buffer.from(await echoed.arrayBuffer()), body);
  const unframed = await gatewayFetch(ns, "/probe/http/no-length");
  assert.equal(unframed.status, 200);
  assert.equal(unframed.headers["x-probe-framing"], "chunked");
  assert.equal(await unframed.text(), "unframed");
  const buffered = await gatewayFetch(ns, "/probe/http/buffer");
  assert.equal(buffered.status, 200);
  assert.equal(await buffered.text(), "beforeafter");
  const head = await gatewayFetch(ns, "/probe/http/head", { method: "HEAD" });
  assert.equal(head.status, 200);
  assert.equal(await head.text(), "");
  const rejected = await gatewayFetch(ns, "/probe/http/reject");
  assert.equal(rejected.status, 502);
  assert.equal((await responseJson(rejected)).error, "runtime_error");
  const healthy = await gatewayFetch(ns, "/probe/http/healthy");
  assert.equal(healthy.status, 200);
  assert.equal(await healthy.text(), "node-http-ok");
});

test("shared base64 grammar agrees across workerd web and Node branches", async () => {
  const ns = uniqueNs("base64-grammar");
  for (const variant of [
    { name: "web", compatibilityDate: "2026-04-24" },
    { name: "node", compatibilityDate: "2026-08-04" },
  ]) {
    await deployAndPromote(ns, variant.name, {
      mainModule: "worker.js",
      modules: {
        "worker.js": BASE64_PROBE_WORKER,
        "base64.js": SHARED_BASE64_WORKER,
      },
      compatibilityDate: variant.compatibilityDate,
    });
  }

  /** @type {Record<string, Base64ProbeResult>} */
  const results = {};
  for (const name of ["web", "node"]) {
    const response = await gatewayFetch(ns, `/${name}`);
    assert.equal(response.status, 200);
    results[name] = /** @type {Base64ProbeResult} */ (await responseJson(response));
  }
  assert.equal(results.web.bufferType, "undefined");
  assert.equal(results.node.bufferType, "function");
  const { bufferType: _webBufferType, ...webResult } = results.web;
  const { bufferType: _nodeBufferType, ...nodeResult } = results.node;
  assert.deepEqual(webResult, nodeResult);
  assert.deepEqual(webResult, {
    forgiving: [
      { value: "Zg==", ok: true, bytes: [102] },
      { value: "Zg", ok: true, bytes: [102] },
      { value: "Z g ==", ok: true, bytes: [102] },
      { value: "Zh==", ok: true, bytes: [102] },
      { value: "Zm9=", ok: true, bytes: [102, 111] },
      { value: "%%%", ok: false },
      { value: "Zg=", ok: false },
      { value: "-_8=", ok: false },
    ],
    canonical: [
      { value: "", ok: true, bytes: [] },
      { value: "Zg==", ok: true, bytes: [102] },
      { value: "Zm8=", ok: true, bytes: [102, 111] },
      { value: "Zm9v", ok: true, bytes: [102, 111, 111] },
      { value: "Zg", ok: false },
      { value: "Z g==", ok: false },
      { value: "Zh==", ok: false },
      { value: "Zm9=", ok: false },
      { value: "-_8=", ok: false },
    ],
  });
});

test("Workflow identity stays out of Node-compatible process.env", async () => {
  const ns = uniqueNs("workflow-process-env");
  await deployAndPromote(ns, "probe", {
    mainModule: "worker.js",
    compatibilityDate: "2026-08-04",
    modules: {
      "worker.js": `
        import { WorkflowEntrypoint } from "cloudflare:workers";
        export class ProbeWorkflow extends WorkflowEntrypoint {
          async run() { return null; }
        }
        export default {
          fetch(_request, env) {
            return Response.json({
              processEnvBinding: process.env.FLOW ?? null,
              facadeCreate: typeof env.FLOW?.create,
            });
          },
        };
      `,
    },
    workflows: [{ name: "probe", binding: "FLOW", className: "ProbeWorkflow" }],
  });

  const response = await gatewayFetch(ns, "/probe");
  assert.equal(response.status, 200);
  assert.deepEqual(await responseJson(response), {
    processEnvBinding: null,
    facadeCreate: "function",
  });
});

test("host facades respect importable-env flags without exposing generic backends", async () => {
  const ns = uniqueNs("host-binding-env");
  for (const { worker, compatibilityFlags } of [
    { worker: "enabled", compatibilityFlags: [] },
    { worker: "disabled", compatibilityFlags: ["disallow_importable_env"] },
  ]) {
    await deployAndPromote(ns, worker, {
      mainModule: "worker.js",
      modules: { "worker.js": HOST_BINDING_ENV_WORKER },
      compatibilityDate: "2026-08-11",
      compatibilityFlags,
      bindings: {
        ROOM: { type: "do", className: "Room" },
      },
      workflows: [{ name: "flow", binding: "FLOW", className: "Flow" }],
    });
  }

  const hidden = {
    doBackend: "undefined",
    ownerNetwork: "undefined",
    workflowsBackend: "undefined",
  };
  const positional = { room: "function", flow: "function" };
  const enabledModuleScope = {
    roomFacade: "function",
    roomTransport: "function",
    flowFacade: "function",
    flowTransport: "function",
  };

  const enabledHandlerResponse = await gatewayFetch(ns, "/enabled");
  assert.equal(enabledHandlerResponse.status, 200);
  const enabledHandler = await responseJson(enabledHandlerResponse);
  assert.deepEqual(enabledHandler, {
    positional,
    imported: positional,
    moduleScope: { ...enabledModuleScope, alarmTransport: "undefined" },
    moduleScopeCalls: { room: "rejected", flow: "rejected" },
    hidden,
  });
  const enabledDoResponse = await gatewayFetch(ns, "/enabled/do");
  assert.equal(enabledDoResponse.status, 200);
  const enabledDo = await responseJson(enabledDoResponse);
  assert.deepEqual(enabledDo, {
    positional,
    imported: positional,
    moduleScope: { ...enabledModuleScope, alarmTransport: "function" },
    moduleScopeCalls: { room: "rejected", flow: "rejected" },
    hidden,
  });

  /** @type {[string, Record<string, unknown>][]} */
  const abortCases = [
    ["/enabled/abort-do", { name: "AbortError", message: "binding caller aborted", dispatches: 0 }],
    ["/enabled/abort-do-nested", { name: "AbortError", message: "binding caller aborted", dispatches: 0 }],
    ["/enabled/abort-workflow", { name: "AbortError", message: "binding caller aborted" }],
  ];
  for (const [path, expected] of abortCases) {
    const response = await gatewayFetch(ns, path);
    assert.equal(response.status, 200, path);
    assert.deepEqual(await responseJson(response), expected, path);
  }

  const disabled = {
    positional,
    imported: { room: "undefined", flow: "undefined" },
    moduleScope: {
      roomFacade: "undefined",
      roomTransport: "undefined",
      flowFacade: "undefined",
      flowTransport: "undefined",
      alarmTransport: "undefined",
    },
    moduleScopeCalls: { room: "missing", flow: "missing" },
    hidden,
  };
  const disabledHandlerResponse = await gatewayFetch(ns, "/disabled");
  assert.equal(disabledHandlerResponse.status, 200);
  assert.deepEqual(await responseJson(disabledHandlerResponse), disabled);
  const disabledDoResponse = await gatewayFetch(ns, "/disabled/do");
  assert.equal(disabledDoResponse.status, 200);
  assert.deepEqual(await responseJson(disabledDoResponse), disabled);
});
