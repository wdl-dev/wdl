import { test } from "node:test";
import assert from "node:assert/strict";
import { parseBase64Json } from "../helpers/json-payload.js";
import { readRepositoryJson, runtimeLibModuleDataUrl } from "../helpers/load-shared-module.js";
import { WDL_UNSUPPORTED_COMPAT_FLAGS } from "../../shared/workerd-compat-flags.js";

const {
  toBytes,
  bundleToWorkerCode,
  buildAssetUrl,
  buildQueueEnvelope,
  decodeQueueBody,
  decodeQueuedDispatchMessages,
  normalizeWorkflowNotifyBody,
  normalizeWorkflowRunBody,
  normalizeQueueDelaySeconds,
  normalizeQueuedDispatchBody,
  normalizeScheduledDispatchBody,
} = await import(runtimeLibModuleDataUrl());
const {
  base64ToBytes,
  bytesToBase64,
  canonicalBase64ToBytes,
  prepareCanonicalBase64Values,
} = await import("../../shared/base64.js");
const versionFixture = readRepositoryJson("tests/fixtures/version-tags.json");
const secretEnvelopeFixture = readRepositoryJson("tests/fixtures/secret-envelope-parity.json");
const workflowRuntimeRequest = /** @type {{ run: Record<string, unknown> }} */ (
  readRepositoryJson("tests/fixtures/workflow-runtime-request.json")
);

const enc = new TextEncoder();

test("shared base64 codec round-trips large binary payloads", () => {
  const bytes = Uint8Array.from({ length: 70_000 }, (_, index) => index % 256);
  assert.deepEqual(base64ToBytes(bytesToBase64(bytes)), bytes);
});

test("shared base64 decoder matches atob rejection semantics with Buffer present", () => {
  assert.deepEqual(base64ToBytes("Z g =="), new Uint8Array([0x66]));
  assert.deepEqual(base64ToBytes("Zg"), new Uint8Array([0x66]));
  for (const invalid of ["%%%", "Zg=", "Zm9v=", "-_8=", "YWJjZA==x"]) {
    assert.throws(() => base64ToBytes(invalid), /Invalid base64 input/);
  }
});

test("shared base64 decoder matches atob for every final sextet", () => {
  const alphabet = "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
  /** @param {string} value */
  const atobBytes = (value) => Uint8Array.from(atob(value), (char) => char.charCodeAt(0));
  for (const final of alphabet) {
    for (const value of [`A${final}`, `A${final}==`, `AA${final}`, `AA${final}=`]) {
      assert.deepEqual(base64ToBytes(value), atobBytes(value), value);
    }
  }
});

test("canonical base64 decoder matches the cross-language fixture and padding bits", () => {
  for (const vector of secretEnvelopeFixture.canonicalBase64.accepted) {
    assert.deepEqual(canonicalBase64ToBytes(vector.value), new Uint8Array(vector.bytes), vector.name);
    assert.deepEqual(
      prepareCanonicalBase64Values([vector.value]).map((value) => value)[0],
      new Uint8Array(vector.bytes),
      vector.name
    );
  }
  for (const vector of secretEnvelopeFixture.canonicalBase64.rejected) {
    assert.throws(() => canonicalBase64ToBytes(vector.value), /Invalid canonical base64/, vector.name);
    assert.throws(
      () => prepareCanonicalBase64Values([vector.value]),
      /Invalid canonical base64/,
      vector.name
    );
  }

  const alphabet = "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
  for (let index = 0; index < alphabet.length; index += 1) {
    const oneByte = `A${alphabet[index]}==`;
    const twoBytes = `AA${alphabet[index]}=`;
    if ((index & 0x0f) === 0) canonicalBase64ToBytes(oneByte);
    else assert.throws(() => canonicalBase64ToBytes(oneByte), /Invalid canonical base64/);
    if ((index & 0x03) === 0) canonicalBase64ToBytes(twoBytes);
    else assert.throws(() => canonicalBase64ToBytes(twoBytes), /Invalid canonical base64/);
  }
});

test("prepared canonical base64 values are isolated from caller array mutation", () => {
  const values = ["Zg==", "Zw=="];
  const prepared = prepareCanonicalBase64Values(values);
  const decoded = prepared.map((value, index) => {
    if (index === 0) values[1] = "_w==";
    assert.ok(value !== null);
    return new TextDecoder().decode(value);
  });

  assert.deepEqual(decoded, ["f", "g"]);
});

test("prepared canonical base64 values enforce decoded limits before mapping", () => {
  assert.deepEqual(
    prepareCanonicalBase64Values(["YWI="], 2).map((value) => value),
    [new Uint8Array([97, 98])]
  );
  assert.throws(
    () => prepareCanonicalBase64Values(["YWI=", "YWJj"], 2),
    /exceeds decoded byte limit/
  );
});

test("toBytes: string → Uint8Array utf8", () => {
  const r = toBytes("hi");
  assert.ok(r instanceof Uint8Array);
  assert.deepEqual(Array.from(r), [104, 105]);
});

test("toBytes: Uint8Array passes through", () => {
  const u = new Uint8Array([1, 2, 3]);
  assert.strictEqual(toBytes(u), u);
});

test("toBytes: ArrayBuffer wrapped", () => {
  const ab = new Uint8Array([9, 8]).buffer;
  const r = toBytes(ab);
  assert.deepEqual(Array.from(r), [9, 8]);
});

test("toBytes: DataView slice", () => {
  const backing = new Uint8Array([0, 1, 2, 3, 4]);
  const view = new DataView(backing.buffer, 1, 3);
  const r = toBytes(view);
  assert.deepEqual(Array.from(r), [1, 2, 3]);
});

test("toBytes: Int16Array", () => {
  const ia = new Int16Array([256]);
  const r = toBytes(ia);
  assert.equal(r.length, 2);
});

test("toBytes: unsupported throws", () => {
  assert.throws(() => toBytes(42), /KV put: value must be/);
  assert.throws(() => toBytes({}), /KV put: value must be/);
  assert.throws(() => toBytes(null), /KV put: value must be/);
});

test("normalizeScheduledDispatchBody validates and returns scheduler payload", () => {
  assert.deepEqual(
    normalizeScheduledDispatchBody({ scheduledTime: 123, cron: "* * * * *" }),
    { scheduledTime: 123, cron: "* * * * *" }
  );
  assert.throws(
    () => normalizeScheduledDispatchBody({ scheduledTime: "nope", cron: "* * * * *" }),
    { message: "scheduledTime must be a finite number" }
  );
  assert.throws(
    () => normalizeScheduledDispatchBody({ scheduledTime: 123, cron: "" }),
    { message: "cron must be a non-empty string" }
  );
});

test("normalizeQueuedDispatchBody validates and returns queue payload", () => {
  const messages = [{ id: "m1" }];
  assert.deepEqual(
    normalizeQueuedDispatchBody({ queue: "jobs", messages }),
    { queueName: "jobs", messages }
  );
  assert.throws(
    () => normalizeQueuedDispatchBody({ queue: "", messages }),
    { message: "queue must be a non-empty string" }
  );
  assert.throws(
    () => normalizeQueuedDispatchBody({ queue: "jobs", messages: {} }),
    { message: "messages must be an array" }
  );
});

function workflowBody(overrides = {}) {
  return {
    ns: "demo",
    worker: "shop",
    frozenVersion: "v1",
    workflowName: "Order",
    workflowKey: "demo:shop:Order",
    className: "OrderWorkflow",
    instanceId: "inst-1",
    generation: 1,
    createdAtMs: 1,
    runToken: "run-token",
    dispatchDeadlineMs: 2_000_000_000_000,
    event: { payload: { ok: true } },
    callback: { url: "https://callback.workers.example" },
    progress: { event: "step" },
    ...overrides,
  };
}

test("normalizeWorkflowRunBody matches the cross-language request contract", () => {
  const { params, ...identity } = workflowRuntimeRequest.run;
  assert.deepEqual(normalizeWorkflowRunBody(workflowRuntimeRequest.run), {
    ...identity,
    event: { payload: params },
  });
});

test("normalizeWorkflowRunBody validates persisted identity integers", () => {
  assert.deepEqual(normalizeWorkflowRunBody(workflowBody()), {
    ns: "demo",
    worker: "shop",
    frozenVersion: "v1",
    workflowName: "Order",
    workflowKey: "demo:shop:Order",
    className: "OrderWorkflow",
    instanceId: "inst-1",
    generation: 1,
    createdAtMs: 1,
    runToken: "run-token",
    dispatchDeadlineMs: 2_000_000_000_000,
    event: { payload: { ok: true } },
  });
  assert.throws(() => normalizeWorkflowRunBody(workflowBody({ generation: "0" })), /generation/);
  assert.throws(() => normalizeWorkflowRunBody(workflowBody({ generation: 0 })), /generation/);
  assert.throws(() => normalizeWorkflowRunBody(workflowBody({ generation: -1 })), /generation/);
  assert.throws(() => normalizeWorkflowRunBody(workflowBody({ createdAtMs: 0 })), /createdAtMs/);
  assert.throws(() => normalizeWorkflowRunBody(workflowBody({ createdAtMs: "123" })), /createdAtMs/);
  assert.throws(() => normalizeWorkflowRunBody(workflowBody({ dispatchDeadlineMs: undefined })), /dispatchDeadlineMs/);
  assert.throws(() => normalizeWorkflowRunBody(workflowBody({ dispatchDeadlineMs: 0 })), /dispatchDeadlineMs/);
  assert.throws(
    () => normalizeWorkflowRunBody(workflowBody({ dispatchDeadlineMs: Number.MAX_SAFE_INTEGER + 1 })),
    /dispatchDeadlineMs/
  );
});

test("normalizeWorkflowRunBody validates route worker identity grammar", () => {
  assert.equal(normalizeWorkflowRunBody(workflowBody({ ns: "__system__" })).ns, "__system__");
  for (const badNs of ["admin", "__platform__", "__community__", "bad:ns", "bad_ns", "-bad"]) {
    assert.throws(() => normalizeWorkflowRunBody(workflowBody({ ns: badNs })), /ns must be a route namespace/);
  }
  for (const badWorker of ["bad:name", "-bad", "bad.name"]) {
    assert.throws(() => normalizeWorkflowRunBody(workflowBody({ worker: badWorker })), /worker must be a worker name/);
  }
  assert.throws(() => normalizeWorkflowRunBody(workflowBody({ worker: "" })), /worker must be a non-empty string/);
  for (const badVersion of ["1", "v0", "v01", "latest"]) {
    assert.throws(
      () => normalizeWorkflowRunBody(workflowBody({ frozenVersion: badVersion })),
      /frozenVersion must be an immutable worker version/
    );
  }
  assert.throws(
    () => normalizeWorkflowRunBody(workflowBody({ frozenVersion: "" })),
    /frozenVersion must be a non-empty string/
  );
});

test("normalizeWorkflowNotifyBody validates persisted identity integers", () => {
  assert.deepEqual(normalizeWorkflowNotifyBody(workflowBody()), {
    ns: "demo",
    worker: "shop",
    frozenVersion: "v1",
    workflowName: "Order",
    workflowKey: "demo:shop:Order",
    className: "OrderWorkflow",
    instanceId: "inst-1",
    generation: 1,
    callback: { url: "https://callback.workers.example" },
    progress: { event: "step" },
  });
  assert.throws(() => normalizeWorkflowNotifyBody(workflowBody({ generation: "0" })), /generation/);
  assert.throws(() => normalizeWorkflowNotifyBody(workflowBody({ generation: 0 })), /generation/);
  assert.throws(() => normalizeWorkflowNotifyBody(workflowBody({ generation: 0.5 })), /generation/);
});

test("normalizeWorkflowNotifyBody validates route worker identity grammar", () => {
  assert.equal(normalizeWorkflowNotifyBody(workflowBody({ ns: "__system__" })).ns, "__system__");
  assert.throws(() => normalizeWorkflowNotifyBody(workflowBody({ ns: "__platform__" })), /ns must be a route namespace/);
  assert.throws(() => normalizeWorkflowNotifyBody(workflowBody({ worker: "bad:name" })), /worker must be a worker name/);
  assert.throws(
    () => normalizeWorkflowNotifyBody(workflowBody({ frozenVersion: "v0" })),
    /frozenVersion must be an immutable worker version/
  );
});

test("workflow dispatch version ingress matches the shared JS/Rust fixture", () => {
  for (const { tag, parsed } of versionFixture.cases) {
    const body = workflowBody({ frozenVersion: tag });
    if (parsed == null) {
      assert.throws(() => normalizeWorkflowRunBody(body), /frozenVersion/, tag);
      assert.throws(() => normalizeWorkflowNotifyBody(body), /frozenVersion/, tag);
    } else {
      assert.equal(normalizeWorkflowRunBody(body).frozenVersion, tag, tag);
      assert.equal(normalizeWorkflowNotifyBody(body).frozenVersion, tag, tag);
    }
  }
});

test("decodeQueuedDispatchMessages decodes runtime queue wire messages", () => {
  const messages = decodeQueuedDispatchMessages([
    {
      id: "m1",
      first_seen_ms: "123",
      attempts: "2",
      body_b64: btoa(JSON.stringify({ ok: true })),
      content_type: "json",
    },
  ]);
  assert.equal(messages[0].id, "m1");
  assert.equal(messages[0].timestamp.getTime(), 123);
  assert.equal(messages[0].attempts, 3);
  assert.deepEqual(messages[0].body, { ok: true });
});

test("decodeQueuedDispatchMessages maps internal retry count to worker attempts", () => {
  const messages = decodeQueuedDispatchMessages([
    {
      id: "first",
      first_seen_ms: "123",
      attempts: "0",
      body_b64: btoa("text"),
      content_type: "text",
    },
    {
      id: "bad-attempts",
      first_seen_ms: "123",
      attempts: "bogus",
      body_b64: btoa("text"),
      content_type: "text",
    },
  ]);
  assert.equal(messages[0].attempts, 1);
  assert.equal(messages[1].attempts, 1);
});

test("normalizeQueueDelaySeconds preserves explicit zero over defaults", () => {
  assert.equal(normalizeQueueDelaySeconds(undefined, 7), 7);
  assert.equal(normalizeQueueDelaySeconds(0, 7), 0);
  assert.equal(normalizeQueueDelaySeconds(86_400, 7), 86_400);
  assert.throws(() => normalizeQueueDelaySeconds(86_401, 0), /delaySeconds/);
});

test("buildQueueEnvelope writes the internal Redis queue envelope", () => {
  const built = buildQueueEnvelope({ ok: true }, "json", 123, 128_000);
  assert.equal(built.entry.content_type, "json");
  assert.equal(built.entry.attempts, "0");
  assert.equal(built.entry.first_seen_ms, "123");
  assert.ok(built.entry.id);
  assert.deepEqual(
    parseBase64Json(built.entry.body_b64, "queue envelope body"),
    { ok: true }
  );
});

/**
 * @param {any} meta
 * @param {Record<string, Uint8Array | undefined>} files
 * @returns {Record<string, Uint8Array | undefined>}
 */
function mkBundle(meta, files) {
  /** @type {Record<string, Uint8Array | undefined>} */
  const out = { __meta__: enc.encode(JSON.stringify(meta)) };
  for (const [k, v] of Object.entries(files)) out[k] = v;
  return out;
}

test("bundleToWorkerCode: module + data + wasm + json + text + cjs", () => {
  const binaryBacking = Uint8Array.of(9, 1, 2, 9, 0, 97, 115, 109, 9);
  const dataBytes = binaryBacking.subarray(1, 3);
  const wasmBytes = binaryBacking.subarray(4, 8);
  const meta = {
    mainModule: "worker.js",
    modules: {
      "worker.js": { type: "module" },
      "icon.png": { type: "data" },
      "lib.wasm": { type: "wasm" },
      "config.json": { type: "json" },
      "readme.txt": { type: "text" },
      "commonjs.cjs": { type: "cjs" },
    },
  };
  const code = bundleToWorkerCode(
    mkBundle(meta, {
      "worker.js": enc.encode("export default {}"),
      "icon.png": dataBytes,
      "lib.wasm": wasmBytes,
      "config.json": enc.encode('{"k":1}'),
      "readme.txt": enc.encode("hello"),
      "commonjs.cjs": enc.encode("module.exports = 1"),
    })
  );
  assert.equal(code.mainModule, "worker.js");
  assert.equal(code.compatibilityDate, "2026-04-24");
  assert.equal(code.modules["worker.js"], "export default {}");
  const dataModule = /** @type {{ data: Uint8Array }} */ (code.modules["icon.png"]);
  const wasmModule = /** @type {{ wasm: Uint8Array }} */ (code.modules["lib.wasm"]);
  const jsonModule = /** @type {{ json: unknown }} */ (code.modules["config.json"]);
  const textModule = /** @type {{ text: string }} */ (code.modules["readme.txt"]);
  const cjsModule = /** @type {{ cjs: string }} */ (code.modules["commonjs.cjs"]);
  assert.deepEqual(Array.from(dataModule.data), [1, 2]);
  assert.deepEqual(Array.from(wasmModule.wasm), [0, 97, 115, 109]);
  assert.notEqual(dataModule.data.buffer, binaryBacking.buffer);
  assert.notEqual(wasmModule.wasm.buffer, binaryBacking.buffer);
  assert.equal(dataModule.data.buffer.byteLength, dataModule.data.byteLength);
  assert.equal(wasmModule.wasm.buffer.byteLength, wasmModule.wasm.byteLength);
  assert.deepEqual(jsonModule.json, { k: 1 });
  assert.equal(textModule.text, "hello");
  assert.equal(cjsModule.cjs, "module.exports = 1");
});

test("bundleToWorkerCode: py modules fail closed with WDL error", () => {
  assert.throws(
    () => bundleToWorkerCode(
      mkBundle(
        { mainModule: "worker.js", modules: { "worker.js": { type: "module" }, "mod.py": { type: "py" } } },
        { "worker.js": enc.encode("export default {}"), "mod.py": enc.encode("x = 1") }
      )
    ),
    /Module "mod\.py": Python Workers modules are not supported by WDL/
  );
});

test("bundleToWorkerCode: uses meta.compatibilityDate when set", () => {
  const code = bundleToWorkerCode(
    mkBundle(
      {
        mainModule: "w.js",
        compatibilityDate: "2026-04-01",
        modules: { "w.js": { type: "module" } },
      },
      { "w.js": enc.encode("x") }
    )
  );
  assert.equal(code.compatibilityDate, "2026-04-01");
});

test("bundleToWorkerCode: rejects compatibilityDate below the WDL dynamic-worker floor", () => {
  assert.throws(
    () => bundleToWorkerCode(
      mkBundle(
        {
          mainModule: "w.js",
          compatibilityDate: "2026-03-31",
          modules: { "w.js": { type: "module" } },
        },
        { "w.js": enc.encode("x") }
      )
    ),
    /meta\.compatibilityDate 2026-03-31 is older than WDL supports \(2026-04-01\)/
  );
});

test("bundleToWorkerCode: compatibilityFlags merge user-declared with old-date platform floor, meta is frozen", () => {
  const compatibilityFlags = [
    "nodejs_compat",
    "auto_grpc_convert",
    "pipe_to_backward_propagation",
    "cache_option_preserves_cache_control",
    "enable_abortsignal_rpc",
  ];
  const code = bundleToWorkerCode(
    mkBundle(
      {
        mainModule: "w.js",
        compatibilityDate: "2026-04-20",
        compatibilityFlags,
        bindings: { KV: { type: "kv", id: "x" } },
        vars: { G: "hi" },
        modules: { "w.js": { type: "module" } },
      },
      { "w.js": enc.encode("x") }
    )
  );
  assert.deepEqual(code.compatibilityFlags, [...compatibilityFlags, "legacy_module_registry", "enhanced_error_serialization"]);
  assert.deepEqual(code.meta.compatibilityFlags, compatibilityFlags);
  assert.deepEqual(/** @type {any} */ (code.meta.bindings), { KV: { type: "kv", id: "x" } });
  assert.deepEqual(code.meta.vars, { G: "hi" });
  assert.ok(Object.isFrozen(code.meta), "meta must be frozen");
  assert.ok(Object.isFrozen(code.meta.bindings), "nested bindings must be frozen");
  assert.ok(Object.isFrozen(code.meta.bindings.KV), "nested binding spec must be frozen");
  assert.throws(() => { /** @type {any} */ (code.meta.bindings).KV.id = "mutated"; }, TypeError);
});

test("bundleToWorkerCode: default compatibilityDate requires only the legacy module registry", () => {
  const code = bundleToWorkerCode(
    mkBundle(
      { mainModule: "w.js", modules: { "w.js": { type: "module" } } },
      { "w.js": enc.encode("x") }
    )
  );
  assert.equal(code.compatibilityDate, "2026-04-24");
  assert.deepEqual(code.compatibilityFlags, ["legacy_module_registry"]);
});

test("bundleToWorkerCode: old compatibilityDate without flags uses platform requirements", () => {
  const code = bundleToWorkerCode(
    mkBundle(
      {
        mainModule: "w.js",
        compatibilityDate: "2026-04-20",
        modules: { "w.js": { type: "module" } },
      },
      { "w.js": enc.encode("x") }
    )
  );
  assert.deepEqual(code.compatibilityFlags, ["legacy_module_registry", "enhanced_error_serialization"]);
});

test("bundleToWorkerCode: compatibilityFlags already includes floor → no dup", () => {
  const code = bundleToWorkerCode(
    mkBundle(
      {
        mainModule: "w.js",
        compatibilityDate: "2026-04-20",
        compatibilityFlags: ["enhanced_error_serialization", "nodejs_compat"],
        modules: { "w.js": { type: "module" } },
      },
      { "w.js": enc.encode("x") }
    )
  );
  assert.deepEqual(code.compatibilityFlags, ["enhanced_error_serialization", "nodejs_compat", "legacy_module_registry"]);
});

test("bundleToWorkerCode: legacy registry survives the native date default without overriding other flags", () => {
  for (const compatibilityDate of ["2026-11-16", "2026-11-17", "2026-11-18"]) {
    for (const explicitLegacy of [false, true]) {
      const compatibilityFlags = ["enable_request_signal", ...(explicitLegacy ? ["legacy_module_registry"] : [])];
      const code = bundleToWorkerCode(mkBundle({
        mainModule: "w.js",
        compatibilityDate,
        compatibilityFlags,
        modules: { "w.js": { type: "module" } },
      }, { "w.js": enc.encode("export default {};") }));
      assert.equal(code.compatibilityDate, compatibilityDate);
      assert.deepEqual(code.compatibilityFlags, ["enable_request_signal", "legacy_module_registry"]);
      assert.deepEqual(code.meta.compatibilityFlags, compatibilityFlags);
    }
    assert.throws(() => bundleToWorkerCode(mkBundle({
      mainModule: "w.js",
      compatibilityDate,
      compatibilityFlags: ["legacy_module_registry", "new_module_registry"],
      modules: { "w.js": { type: "module" } },
    }, { "w.js": enc.encode("export default {};") })), /unsupported WDL flag "new_module_registry"/);
  }
});

test("bundleToWorkerCode: legacy error serialization fails closed", () => {
  /** @type {[string | undefined, string, RegExp][]} */
  const cases = [
    ["2026-04-20", "legacy_error_serialization", /requires enhanced error serialization/],
    ["2026-04-21", "legacy_error_serialization", /requires enhanced error serialization/],
  ];
  for (const [compatibilityDate, flag, message] of cases) {
    assert.throws(
      () => bundleToWorkerCode(
        mkBundle(
          {
            mainModule: "w.js",
            ...(compatibilityDate ? { compatibilityDate } : {}),
            compatibilityFlags: [flag],
            modules: { "w.js": { type: "module" } },
          },
          { "w.js": enc.encode("x") }
        )
      ),
      message,
      `${flag} should be rejected for ${compatibilityDate ?? "the default date"}`
    );
  }
});

test("bundleToWorkerCode: leaves redundant positive flags to workerd", () => {
  const code = bundleToWorkerCode(
    mkBundle(
      {
        mainModule: "w.js",
        compatibilityDate: "2026-04-21",
        compatibilityFlags: ["enhanced_error_serialization"],
        modules: { "w.js": { type: "module" } },
      },
      { "w.js": enc.encode("x") }
    )
  );
  assert.deepEqual(code.compatibilityFlags, ["enhanced_error_serialization", "legacy_module_registry"]);
});

test("bundleToWorkerCode: throws (doesn't silently drop) on malformed compatibilityFlags in bundle bytes", () => {
  assert.throws(
    () => bundleToWorkerCode(
      mkBundle(
        {
          mainModule: "w.js",
          compatibilityFlags: "nodejs_compat",
          modules: { "w.js": { type: "module" } },
        },
        { "w.js": enc.encode("x") }
      )
    ),
    /compatibilityFlags must be an array/
  );
  assert.throws(
    () => bundleToWorkerCode(
      mkBundle(
        {
          mainModule: "w.js",
          compatibilityFlags: [42],
          modules: { "w.js": { type: "module" } },
        },
        { "w.js": enc.encode("x") }
      )
    ),
    /entries must be non-empty strings/
  );
});

test("bundleToWorkerCode: experimental workerd compatibility flags fail closed", () => {
  for (const flag of ["unsafe_module", "auto_inject_python_workers", "r2_binding_jsrpc",
    "expose_serialization_test_class", "import_defer", "typescript_strip_types"]) {
    assert.throws(
      () => bundleToWorkerCode(
        mkBundle(
          {
            mainModule: "w.js",
            compatibilityFlags: ["nodejs_compat", flag],
            modules: { "w.js": { type: "module" } },
          },
          { "w.js": enc.encode("x") }
        )
      ),
      (error) => error instanceof Error &&
        error.message.includes(`meta.compatibilityFlags contains experimental workerd flag "${flag}"`)
    );
  }
});

test("bundleToWorkerCode: WDL-unsupported compatibility flags fail closed", () => {
  for (const flag of WDL_UNSUPPORTED_COMPAT_FLAGS) {
    assert.throws(
      () => bundleToWorkerCode(
        mkBundle(
          {
            mainModule: "w.js",
            compatibilityFlags: [flag],
            modules: { "w.js": { type: "module" } },
          },
          { "w.js": enc.encode("x") }
        )
      ),
      new RegExp(`meta\\.compatibilityFlags contains unsupported WDL flag "${flag}"`)
    );
  }
});

test("bundleToWorkerCode: missing __meta__ throws", () => {
  assert.throws(
    () => bundleToWorkerCode({ "worker.js": enc.encode("x") }),
    /missing __meta__/
  );
});

test("bundleToWorkerCode: malformed metadata shape throws before loading modules", () => {
  for (const meta of [
    null,
    [],
    { mainModule: "w.js" },
    { mainModule: "", modules: { "w.js": { type: "module" } } },
    { mainModule: "w.js", modules: [] },
  ]) {
    assert.throws(
      () => bundleToWorkerCode(mkBundle(meta, { "w.js": enc.encode("x") })),
      /Bundle metadata is invalid/,
      `expected malformed metadata rejection for ${JSON.stringify(meta)}`
    );
  }
});

test("bundleToWorkerCode: missing module field throws", () => {
  assert.throws(
    () =>
      bundleToWorkerCode(
        mkBundle(
          { mainModule: "w.js", modules: { "w.js": { type: "module" }, "other.txt": { type: "text" } } },
          { "w.js": enc.encode("x") }
        )
      ),
    /missing module "other.txt"/
  );
});

test("bundleToWorkerCode: unknown module type throws", () => {
  assert.throws(
    () =>
      bundleToWorkerCode(
        mkBundle(
          { mainModule: "w.js", modules: { "w.js": { type: "unknown" } } },
          { "w.js": enc.encode("x") }
        )
      ),
    /unknown type "unknown"/
  );
  assert.throws(
    () =>
      bundleToWorkerCode(
        mkBundle(
          { mainModule: "w.js", modules: { "w.js": { type: "constructor" } } },
          { "w.js": enc.encode("x") }
        )
      ),
    /unknown type "constructor"/
  );
});

const PX = "assets/acme/my-worker/abc123/";
const PXS = "assets/acme/w/abc/";

test("buildAssetUrl: composes cdnBase + prefix + path", () => {
  assert.strictEqual(
    buildAssetUrl("https://assets.example", PX, "logo.png"),
    `https://assets.example/${PX}logo.png`
  );
});

test("buildAssetUrl: strips trailing slashes from cdnBase", () => {
  assert.strictEqual(
    buildAssetUrl("https://assets.example///", PXS, "a.css"),
    `https://assets.example/${PXS}a.css`
  );
});

test("buildAssetUrl: strips leading slashes from path", () => {
  assert.strictEqual(
    buildAssetUrl("https://assets.example", PXS, "/css/app.css"),
    `https://assets.example/${PXS}css/app.css`
  );
  assert.strictEqual(
    buildAssetUrl("https://assets.example", PXS, "///x"),
    `https://assets.example/${PXS}x`
  );
});

test("buildAssetUrl: nested paths pass through", () => {
  assert.strictEqual(
    buildAssetUrl("https://assets.example", PXS, "fonts/inter/regular.woff2"),
    `https://assets.example/${PXS}fonts/inter/regular.woff2`
  );
});

test("buildAssetUrl: empty path yields prefix directory URL", () => {
  assert.strictEqual(
    buildAssetUrl("https://assets.example", PXS, ""),
    `https://assets.example/${PXS}`
  );
});

test("buildAssetUrl: missing cdnBase throws", () => {
  assert.throws(
    () => buildAssetUrl("", PXS, "x"),
    /cdnBase is not configured/
  );
  assert.throws(
    () => buildAssetUrl(undefined, PXS, "x"),
    /cdnBase is not configured/
  );
});

test("buildAssetUrl: missing or malformed prefix throws", () => {
  assert.throws(
    () => buildAssetUrl("https://assets.example", "", "x"),
    /prefix must be a non-empty string/
  );
  assert.throws(
    () => buildAssetUrl("https://assets.example", "assets/demo/app/abc", "x"),
    /prefix must be a non-empty string ending in '\/'/
  );
});

test("buildAssetUrl: non-string path throws", () => {
  assert.throws(
    () => buildAssetUrl("https://assets.example", PXS, 42),
    /path must be a string/
  );
});

test("buildAssetUrl: rejects traversal and empty middle segments", () => {
  for (const bad of ["..", "../x", "a/../b", "./x", "a//b", "a/./b"]) {
    assert.throws(
      () => buildAssetUrl("https://assets.example", PXS, bad),
      /invalid path segment/,
      `expected rejection for ${JSON.stringify(bad)}`
    );
  }
});

test("buildAssetUrl: percent-encodes query/fragment/space/unicode", () => {
  assert.strictEqual(
    buildAssetUrl("https://assets.example", PXS, "foo?x=1"),
    `https://assets.example/${PXS}foo%3Fx%3D1`
  );
  assert.strictEqual(
    buildAssetUrl("https://assets.example", PXS, "foo#bar"),
    `https://assets.example/${PXS}foo%23bar`
  );
  assert.strictEqual(
    buildAssetUrl("https://assets.example", PXS, "has space.txt"),
    `https://assets.example/${PXS}has%20space.txt`
  );
  assert.strictEqual(
    buildAssetUrl("https://assets.example", PXS, "日本語.txt"),
    `https://assets.example/${PXS}${encodeURIComponent("日本語.txt")}`
  );
});

test("buildAssetUrl: slashes separate segments, each encoded individually", () => {
  assert.strictEqual(
    buildAssetUrl("https://assets.example", PXS, "a b/c d.txt"),
    `https://assets.example/${PXS}a%20b/c%20d.txt`
  );
});

// Use an independent byte-preserving encoder for queue decoder fixtures.
/** @param {Uint8Array} bytes */
function b64FromBytes(bytes) {
  let bin = "";
  for (let i = 0; i < bytes.length; i++) bin += String.fromCharCode(bytes[i]);
  return btoa(bin);
}
/** @param {string} str */
function b64FromUtf8(str) {
  return b64FromBytes(new TextEncoder().encode(str));
}

test("decodeQueueBody: text contentType returns string", () => {
  assert.equal(decodeQueueBody(b64FromUtf8("hello"), "text"), "hello");
});

test("decodeQueueBody: json contentType parses the value", () => {
  const decoded = decodeQueueBody(b64FromUtf8(JSON.stringify({ k: 1, arr: [2, 3] })), "json");
  assert.deepEqual(decoded, { k: 1, arr: [2, 3] });
});

test("decodeQueueBody: bytes contentType preserves binary payload", () => {
  const payload = new Uint8Array([0, 1, 2, 255, 128, 0x0a]);
  const decoded = decodeQueueBody(b64FromBytes(payload), "bytes");
  assert.ok(decoded instanceof Uint8Array);
  assert.deepEqual(Array.from(decoded), Array.from(payload));
});

test("decodeQueueBody: invalid base64 fails closed before handler dispatch", () => {
  assert.throws(() => decodeQueueBody("%%%", "bytes"), /Invalid base64 input/);
});

test("decodeQueueBody: unknown contentType throws (v8 path must not silently pass)", () => {
  assert.throws(
    () => decodeQueueBody(b64FromUtf8("x"), "v8"),
    /unsupported contentType/
  );
  assert.throws(
    () => decodeQueueBody(b64FromUtf8("x"), "avro"),
    /unsupported contentType/
  );
});

test("decodeQueueBody: empty/missing body_b64 yields empty output per contentType", () => {
  assert.equal(decodeQueueBody("", "text"), "");
  assert.equal(decodeQueueBody(/** @type {any} */ (undefined), "text"), "");
  const emptyBytes = decodeQueueBody("", "bytes");
  assert.equal(emptyBytes.length, 0);
});
