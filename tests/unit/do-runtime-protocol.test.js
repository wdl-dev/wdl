import assert from "node:assert/strict";
import { test } from "node:test";

import { decodeDoEnvelope } from "../helpers/do-envelope.js";
import {
  doProtocolErrorsDataUrl,
  doTransportDataUrl,
  doWireGrammarDataUrl,
  loadDoProtocol,
} from "../helpers/load-do-protocol.js";
import { readRepositoryJson } from "../helpers/load-shared-module.js";
import { assertJsonResponse } from "../helpers/response-json.js";
import { encodeDoObjectNameHeader } from "../../runtime/_wdl-do-scoped-request.js";
import {
  doOwnerHintHeaders,
  doOwnershipErrorHeaders,
} from "../helpers/do-owner-hint.js";

const { doErrorResponse } = await import(doProtocolErrorsDataUrl());
const {
  dispatchDoInvokeWithHintCache,
  retryableOwnerRaceResponse,
  staleDoOwnerHintResponse,
} = await import(doTransportDataUrl());
const { DO_HOST_SHARD_COUNT, MAX_ID_BYTES } = await import(doWireGrammarDataUrl());
const OWNER_KEY = "do_0123456789abcdef0123456789abcdef:Room:shard0";

const {
  DoRuntimeError,
  DO_INVOKE_CONTENT_TYPE,
  DO_OWNERSHIP_ERROR_CONTROL_HEADER,
  DO_OWNERSHIP_CODE,
  DO_OWNER_RACE_RETRY_CODES,
  buildFacetName,
  buildAlarmRequest,
  buildForwardRequest,
  buildRpcRequest,
  encodeDoInvokeRequest,
  buildLocalActorRequest,
  doPlatformErrorResponse,
  hostIdForObject,
  hostIdForShard,
  normalizeDoConnectRequest,
  normalizeDoInvokeRequest,
  readDoInvokeRequest,
  readLocalActorInvokeRequest,
  readJsonBody,
} = await loadDoProtocol();
const versionFixture = readRepositoryJson("tests/fixtures/version-tags.json");
const doAlarmIdentityFixture = /** @type {any} */ (
  readRepositoryJson("tests/fixtures/do-alarm-identity.json")
);
const doOwnerShardFixture = /** @type {any} */ (
  readRepositoryJson("tests/fixtures/do-owner-shards.json")
);

test("DO ownership errors stay aligned with runtime hint and retry handling", () => {
  const ownershipCodes = new Set(Object.values(DO_OWNERSHIP_CODE));
  const ownerRaceRetryCodes = new Set([
    "stale_owner_generation",
    "owner_claim_raced",
    "owner_fence_missing",
    "owner_lease_expired",
    "stale_owner_storage",
    "owner_lease_too_short",
    "owner_renew_raced",
    "task_draining",
  ]);
  assert.deepEqual(
    [...DO_OWNER_RACE_RETRY_CODES].sort(),
    [...ownerRaceRetryCodes].sort(),
    "the production retry subset must match the independent pre-dispatch safety oracle"
  );
  for (const code of ownershipCodes) {
    const untrusted = Response.json({ error: code }, { status: 503 });
    assert.equal(staleDoOwnerHintResponse(untrusted), false, code);
    assert.equal(retryableOwnerRaceResponse(untrusted), false, code);

    const response = Response.json({ error: code }, {
      status: 503,
      headers: doOwnershipErrorHeaders(code),
    });
    assert.equal(staleDoOwnerHintResponse(response), true, code);
    assert.equal(
      retryableOwnerRaceResponse(response),
      ownerRaceRetryCodes.has(code),
      code
    );
  }
});

test("DO invoke dispatch does not cache hints carried by owner-race responses", async () => {
  /** @type {Array<{ url: string, init: RequestInit | undefined }>} */
  const routerCalls = [];
  /** @type {unknown[]} */
  const cachedHints = [];
  const init = {
    method: "POST",
  };

  const response = await dispatchDoInvokeWithHintCache({
    async routerFetch(/** @type {string} */ url, /** @type {RequestInit | undefined} */ requestInit) {
      routerCalls.push({ url, init: requestInit });
      return routerCalls.length === 1
        ? Response.json({ error: "stale_owner_generation", message: "owner moved" }, {
            status: 503,
            headers: doOwnershipErrorHeaders("stale_owner_generation", doOwnerHintHeaders()),
          })
        : new Response("retried");
    },
    routerUrl: "http://do-runtime/internal/do/invoke",
    async ownerFetch() {
      assert.fail("owner endpoint must not receive an owner-race response hint");
    },
    ownerPath: "/internal/do/invoke",
    init,
    cache: {
      get() {
        return null;
      },
      set(/** @type {string} */ _key, /** @type {unknown} */ hint) {
        cachedHints.push(hint);
      },
      delete() {},
    },
    hintKey: OWNER_KEY,
  });

  assert.equal(await response.text(), "retried");
  assert.equal(routerCalls.length, 2);
  assert.deepEqual(cachedHints, []);
});

const DO_STORAGE_ID = "do_0123456789abcdef0123456789abcdef";
const CHAT_ROOM_HOST_ID = `${DO_STORAGE_ID}:ChatRoom:shard12`;

const BASE_BODY = {
  ns: "tenant",
  worker: "chat",
  version: "v1",
  doStorageId: DO_STORAGE_ID,
  className: "ChatRoom",
  objectName: "room-a",
  props: { ns: "tenant" },
  request: {
    method: "POST",
    url: "https://demo.workers.example/messages",
    headers: { "content-type": "text/plain" },
  },
};

/**
 * @param {any} invoke
 * @param {Uint8Array} bodyBytes
 */
function withRequestBody(invoke, bodyBytes) {
  assert.ok("request" in invoke);
  return {
    ...invoke,
    request: {
      ...invoke.request,
      bodyBytes: bodyBytes instanceof Uint8Array ? bodyBytes : Buffer.from(bodyBytes),
    },
  };
}

test("normalizes do invoke request", () => {
  const invoke = normalizeDoInvokeRequest(BASE_BODY);

  assert.equal(invoke.hostId, CHAT_ROOM_HOST_ID);
  assert.equal(invoke.hostId, hostIdForObject(DO_STORAGE_ID, "ChatRoom", "room-a"));
  assert.equal(invoke.workerId, "tenant:chat:v1");
  assert.equal(invoke.className, "ChatRoom");
  assert.deepEqual(invoke.props, {
    ns: "tenant",
    worker: "chat",
    version: "v1",
    doStorageId: DO_STORAGE_ID,
    className: "ChatRoom",
  });
  assert.equal("workerCode" in invoke ? invoke.workerCode : undefined, undefined);
  assert.equal(invoke.sessionPolicy, "preserve");
  assert.equal(invoke.restartSequence, 0);
  assert.ok("request" in invoke);
  assert.deepEqual(invoke.request.headers, [["content-type", "text/plain"]]);
  assert.equal(buildFacetName(invoke), "ChatRoom:room-a");
});

test("keeps the Durable Object restart sequence out of the invoke wire protocol", async () => {
  const encoded = encodeDoInvokeRequest({
    ...normalizeDoInvokeRequest(BASE_BODY),
    sessionPolicy: "restart",
    restartSequence: 4,
  });
  const decoded = await readDoInvokeRequest(new Request("http://do-runtime/internal/do/invoke", {
    method: "POST",
    headers: { "content-type": DO_INVOKE_CONTENT_TYPE },
    body: encoded,
  }));
  assert.equal(decoded.sessionPolicy, "preserve");
  assert.equal(decoded.restartSequence, 0);
  assert.equal(
    normalizeDoInvokeRequest({ ...BASE_BODY, sessionPolicy: "restart" }).sessionPolicy,
    "preserve"
  );
  assert.equal(normalizeDoInvokeRequest({ ...BASE_BODY, restartSequence: -1 }).restartSequence, 0);
});

test("DO invoke version ingress matches the shared JS/Rust fixture", () => {
  for (const { tag, parsed } of versionFixture.cases) {
    if (parsed == null) {
      assert.throws(
        () => normalizeDoInvokeRequest({ ...BASE_BODY, version: tag }),
        /version/,
        tag
      );
    } else {
      const invoke = normalizeDoInvokeRequest({ ...BASE_BODY, version: tag });
      assert.ok("version" in invoke, tag);
      assert.equal(invoke.version, tag, tag);
    }
  }
});

test("normalizes do invoke requests for runtime-load reserved namespaces", () => {
  for (const ns of ["__system__", "__platform__"]) {
    const invoke = normalizeDoInvokeRequest({
      ...BASE_BODY,
      ns,
    });

    assert.equal(invoke.workerId, `${ns}:chat:v1`);
    assert.deepEqual(invoke.props, {
      ns,
      worker: "chat",
      version: "v1",
      doStorageId: DO_STORAGE_ID,
      className: "ChatRoom",
    });
  }
});

test("DO invoke namespace ingress uses the canonical runtime-load grammar", () => {
  for (const ns of ["-tenant", "tenant-", "a".repeat(64), "admin", "__community__"]) {
    assert.throws(
      () => normalizeDoInvokeRequest({ ...BASE_BODY, ns }),
      /ns is not valid/,
      ns
    );
  }
});

test("normalizes do invoke request for mixed-case worker names", () => {
  const invoke = normalizeDoInvokeRequest({
    ...BASE_BODY,
    worker: "My_Worker-2",
  });

  assert.equal(invoke.workerId, "tenant:My_Worker-2:v1");
  assert.equal(invoke.props.worker, "My_Worker-2");
});

test("normalizes owner fence and ignores caller supplied props", () => {
  const invoke = normalizeDoInvokeRequest({
    ...BASE_BODY,
    props: { ns: "attacker", callerSecrets: { token: "nope" } },
    owner: {
      ownerKey: CHAT_ROOM_HOST_ID,
      taskId: "task-a",
      generation: 3,
    },
  });

  assert.deepEqual(invoke.owner, {
    ownerKey: CHAT_ROOM_HOST_ID,
    taskId: "task-a",
    generation: 3,
  });
  assert.deepEqual(invoke.props, {
    ns: "tenant",
    worker: "chat",
    version: "v1",
    doStorageId: DO_STORAGE_ID,
    className: "ChatRoom",
  });
});

test("normalizes do alarm invoke request", async () => {
  const invoke = normalizeDoInvokeRequest({
    ...BASE_BODY,
    kind: "alarm",
    alarm: { retryCount: 2, isRetry: true, token: "alarm-token" },
  });

  assert.equal(invoke.kind, "alarm");
  assert.equal(invoke.hostId, CHAT_ROOM_HOST_ID);
  assert.ok("alarm" in invoke);
  assert.deepEqual(invoke.alarm, { retryCount: 2, isRetry: true, token: "alarm-token" });
  assert.equal("request" in invoke ? invoke.request : undefined, undefined);

  const request = buildAlarmRequest(invoke.alarm, "rid-alarm");
  assert.equal(request.redirect, "manual");
  assert.equal(request.method, "POST");
  assert.equal(request.headers.get("x-wdl-do-internal-alarm"), "1");
  assert.equal(request.headers.get("x-request-id"), "rid-alarm");
  assert.deepEqual(await request.json(), { retryCount: 2, isRetry: true, token: "alarm-token" });
});

test("normalizes do rpc invoke request", () => {
  const invoke = normalizeDoInvokeRequest({
    ...BASE_BODY,
    kind: "rpc",
    rpc: {
      method: "addMessage",
      args: ["hello", { role: "user" }],
    },
  });

  assert.equal(invoke.kind, "rpc");
  assert.equal(invoke.hostId, CHAT_ROOM_HOST_ID);
  assert.equal("request" in invoke, false);
  assert.deepEqual("rpc" in invoke ? invoke.rpc : null, {
    method: "addMessage",
    args: ["hello", { role: "user" }],
  });
});

test("builds private rpc dispatch requests", async () => {
  const request = buildRpcRequest({
    method: "addMessage",
    args: ["hello", { role: "user" }],
  }, "rid-rpc");

  assert.equal(request.method, "POST");
  assert.equal(request.url, "https://do.internal/__wdl_rpc");
  assert.equal(request.redirect, "manual");
  assert.equal(request.headers.get("x-wdl-do-internal-rpc"), "1");
  assert.equal(request.headers.get("x-request-id"), "rid-rpc");
  assert.deepEqual(await request.json(), {
    method: "addMessage",
    args: ["hello", { role: "user" }],
  });
});

test("rejects invalid do rpc shapes", () => {
  assert.throws(
    () => normalizeDoInvokeRequest({
      ...BASE_BODY,
      kind: "rpc",
      rpc: { method: "not-valid-method", args: [] },
    }),
    /rpc\.method is not valid/
  );
  assert.throws(
    () => normalizeDoInvokeRequest({
      ...BASE_BODY,
      kind: "rpc",
      rpc: { method: "fetch", args: [] },
    }),
    /rpc\.method is reserved/
  );
  assert.throws(
    () => normalizeDoInvokeRequest({
      ...BASE_BODY,
      kind: "rpc",
      rpc: { method: "addMessage", args: "hello" },
    }),
    /rpc\.args must be an array/
  );
  assert.throws(
    () => normalizeDoInvokeRequest({
      ...BASE_BODY,
      kind: "rpc",
      rpc: { method: "addMessage", args: ["x".repeat(1024 * 1024 + 1)] },
    }),
    /rpc\.args exceeds 1048576 bytes/
  );
  assert.throws(
    () => normalizeDoInvokeRequest({
      ...BASE_BODY,
      kind: "rpc",
      rpc: { method: "addMessage", args: [new Map([["key", "value"]])] },
    }),
    /rpc\.args\[0\] must be a plain JSON object/
  );
  assert.throws(
    () => normalizeDoInvokeRequest({
      ...BASE_BODY,
      kind: "rpc",
      rpc: { method: "addMessage", args: [{ fn() {} }] },
    }),
    /rpc\.args\[0\]\.fn must be JSON data/
  );
});

test("rejects inline workerCode", () => {
  assert.throws(
    () => normalizeDoInvokeRequest({
      ...BASE_BODY,
      workerCode: {
        mainModule: "worker.js",
        modules: { "worker.js": "export class ChatRoom {}" },
      },
    }),
    /workerCode is not accepted/
  );
});

test("builds forwarded Request for user durable object fetch", async () => {
  const invoke = withRequestBody(normalizeDoInvokeRequest({
    ...BASE_BODY,
    request: {
      ...BASE_BODY.request,
      headers: {
        ...BASE_BODY.request.headers,
        "x-wdl-do-internal-alarm": "1",
        "x-wdl-do-internal-rpc": "1",
        "x-wdl-internal-auth": "platform-token",
      },
    },
  }), new TextEncoder().encode("hello"));
  assert.ok("request" in invoke);
  const request = buildForwardRequest(invoke.request);

  assert.equal(request.method, "POST");
  assert.equal(request.url, "https://demo.workers.example/messages");
  assert.equal(request.redirect, "manual");
  assert.equal(request.headers.get("content-type"), "text/plain");
  assert.equal(request.headers.get("x-wdl-do-internal-alarm"), null);
  assert.equal(request.headers.get("x-wdl-do-internal-rpc"), null);
  assert.equal(request.headers.get("x-wdl-internal-auth"), null);
  assert.equal(await request.text(), "hello");
});

test("normalizes DO connect without exposing internal auth to tenant code", () => {
  const invoke = normalizeDoConnectRequest(new Request("https://do-runtime.internal/connect", {
    method: "GET",
    headers: {
      "x-wdl-do-ns": "tenant",
      "x-wdl-do-worker": "chat",
      "x-wdl-do-version": "v1",
      "x-wdl-do-storage-id": DO_STORAGE_ID,
      "x-wdl-do-class-name": "ChatRoom",
      "x-wdl-do-object-name": "room-a",
      "x-wdl-do-request-url": "https://demo.workers.example/ws",
      "x-wdl-internal-auth": "platform-token",
      "x-wdl-do-ownership-error": "stale_owner_generation",
      "x-tenant-visible": "ok",
    },
  }));

  assert.equal(invoke.kind, "fetch");
  assert.equal(invoke.sessionPolicy, "preserve");
  assert.equal(invoke.restartSequence, 0);
  assert.ok("request" in invoke);
  assert.deepEqual(invoke.request.headers, [["x-tenant-visible", "ok"]]);
});

test("builds forwarded Request with binary body bytes", async () => {
  const bytes = Buffer.from([0, 0xff, 0x61]);
  const invoke = withRequestBody(normalizeDoInvokeRequest(BASE_BODY), bytes);
  assert.ok("request" in invoke);
  const request = buildForwardRequest(invoke.request);
  assert.deepEqual([...new Uint8Array(await request.arrayBuffer())], [0, 0xff, 0x61]);
});

test("local actor requests preserve body bytes without base64 in metadata", async () => {
  const bytes = Buffer.from([0, 0xff, 0x61]);
  const invoke = withRequestBody(normalizeDoInvokeRequest({
    ...BASE_BODY,
    owner: {
      ownerKey: CHAT_ROOM_HOST_ID,
      taskId: "task-a",
      generation: 7,
    },
  }), bytes);

  const actorRequest = buildLocalActorRequest("https://do-runtime.internal/invoke", invoke, "req-1");
  assert.equal(actorRequest.redirect, "manual");
  assert.equal(actorRequest.headers.get("x-request-id"), "req-1");
  assert.equal(actorRequest.headers.get("x-wdl-do-local-envelope"), "binary");
  const envelope = new Uint8Array(await actorRequest.clone().arrayBuffer());
  const { metadata, bodyBytes } = /** @type {{ metadata: { request: { bodyBase64?: unknown } }, bodyBytes: Uint8Array }} */ (
    decodeDoEnvelope(envelope)
  );
  assert.equal(metadata.request.bodyBase64, undefined);
  assert.deepEqual([...bodyBytes], [0, 0xff, 0x61]);

  const localInvoke = await readLocalActorInvokeRequest(actorRequest);
  assert.ok("request" in localInvoke);
  assert.equal(localInvoke.request.bodyBase64, undefined);
  assert.ok("bodyBytes" in localInvoke.request);
  const localRequest = /** @type {{ bodyBytes: Uint8Array }} */ (/** @type {unknown} */ (localInvoke.request));
  assert.deepEqual([...localRequest.bodyBytes], [0, 0xff, 0x61]);
  const request = buildForwardRequest(localInvoke.request);
  assert.deepEqual([...new Uint8Array(await request.arrayBuffer())], [0, 0xff, 0x61]);
});

test("do invoke endpoint reads binary envelopes and rejects JSON", async () => {
  const invoke = withRequestBody(normalizeDoInvokeRequest(BASE_BODY), Buffer.from([0, 0xff, 0x61]));
  const request = new Request("http://do-runtime/internal/do/invoke", {
    method: "POST",
    headers: { "content-type": DO_INVOKE_CONTENT_TYPE },
    body: encodeDoInvokeRequest(invoke),
  });
  const decoded = await readDoInvokeRequest(request);
  assert.ok("request" in decoded);
  assert.equal(decoded.request.bodyBase64, undefined);
  const decodedRequest = /** @type {{ bodyBytes: Uint8Array }} */ (/** @type {unknown} */ (decoded.request));
  assert.deepEqual([...decodedRequest.bodyBytes], [0, 0xff, 0x61]);

  await assert.rejects(
    readDoInvokeRequest(new Request("http://do-runtime/internal/do/invoke", {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: JSON.stringify(BASE_BODY),
    })),
    /DO invoke endpoint requires/
  );
});

test("do invoke endpoint applies one complete owner fence from internal headers", async () => {
  const headers = {
    "content-type": DO_INVOKE_CONTENT_TYPE,
    "x-wdl-do-owner-key": CHAT_ROOM_HOST_ID,
    "x-wdl-do-owner-task-id": "task-a",
    "x-wdl-do-owner-generation": "4",
  };
  const decoded = await readDoInvokeRequest(new Request("http://do-runtime/internal/do/invoke", {
    method: "POST",
    headers,
    body: encodeDoInvokeRequest(normalizeDoInvokeRequest(BASE_BODY)),
  }));
  assert.deepEqual(decoded.owner, {
    ownerKey: CHAT_ROOM_HOST_ID,
    taskId: "task-a",
    generation: 4,
  });

  await assert.rejects(
    readDoInvokeRequest(new Request("http://do-runtime/internal/do/invoke", {
      method: "POST",
      headers,
      body: encodeDoInvokeRequest({
        ...normalizeDoInvokeRequest(BASE_BODY),
        owner: {
          ownerKey: CHAT_ROOM_HOST_ID,
          taskId: "task-b",
          generation: 5,
        },
      }),
    })),
    (err) => err instanceof DoRuntimeError &&
      err.status === 400 &&
      err.code === "invalid_request" &&
      err.message === "DO invoke owner fences conflict"
  );
});

test("do invoke endpoint rejects oversized binary envelopes before decoding", async () => {
  await assert.rejects(
    readDoInvokeRequest(new Request("http://do-runtime/internal/do/invoke", {
      method: "POST",
      headers: { "content-type": DO_INVOKE_CONTENT_TYPE },
      body: new Uint8Array((2 * 1024 * 1024) + 1),
    })),
    (err) => err instanceof DoRuntimeError &&
      err.status === 413 &&
      err.code === "request_body_too_large"
  );
});

test("local actor requests reject legacy JSON metadata", async () => {
  await assert.rejects(
    readLocalActorInvokeRequest(new Request("https://do-runtime.internal/invoke", {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: JSON.stringify(BASE_BODY),
    })),
    /DO host actor requests require the local envelope/
  );
});

test("local actor envelope decode errors retain local protocol wording", async () => {
  await assert.rejects(
    readLocalActorInvokeRequest(new Request("https://do-runtime.internal/invoke", {
      method: "POST",
      headers: { "x-wdl-do-local-envelope": "binary" },
      body: new Uint8Array([0, 0, 0]),
    })),
    (err) => err instanceof DoRuntimeError &&
      err.status === 400 &&
      err.code === "invalid_request" &&
      err.message === "local actor envelope is truncated"
  );
});

test("normalizes do websocket connect request from internal headers", () => {
  const request = new Request("http://do-runtime/internal/do/connect", {
    method: "GET",
    headers: {
      Connection: "Upgrade",
      Upgrade: "websocket",
      "Sec-WebSocket-Key": "abc",
      "x-request-id": "rid-1",
      "x-wdl-do-ns": "tenant",
      "x-wdl-do-worker": "chat",
      "x-wdl-do-version": "v1",
      "x-wdl-do-storage-id": DO_STORAGE_ID,
      "x-wdl-do-class-name": "ChatRoom",
      "x-wdl-do-object-name": "room-a",
      "x-wdl-do-request-url": "https://demo.workers.example/room?name=room-a",
      "x-wdl-do-hop-count": "1",
      "x-wdl-do-accept-owner-hint": "1",
      "x-wdl-do-owner-key": CHAT_ROOM_HOST_ID,
      "x-wdl-do-owner-task-id": "task-a",
      "x-wdl-do-owner-endpoint": "do-runtime-a:8788",
      "x-wdl-do-owner-generation": "4",
      "x-wdl-do-owner-hint": "1",
      "x-wdl-do-ownership-error": "stale_owner_generation",
    },
  });
  const invoke = normalizeDoConnectRequest(request);

  assert.equal(invoke.kind, "fetch");
  assert.equal(invoke.hostId, CHAT_ROOM_HOST_ID);
  assert.equal(invoke.objectName, "room-a");
  assert.deepEqual(invoke.owner, {
    ownerKey: CHAT_ROOM_HOST_ID,
    taskId: "task-a",
    generation: 4,
  });
  assert.ok("request" in invoke);
  assert.equal(invoke.request.url, "https://demo.workers.example/room?name=room-a");
  assert.equal(invoke.request.headers.some(([name]) => name === "x-wdl-do-ns"), false);
  assert.equal(invoke.request.headers.some(([name]) => name === "x-wdl-do-accept-owner-hint"), false);
  assert.equal(invoke.request.headers.some(([name]) => name === "x-wdl-do-owner-generation"), false);
  assert.equal(invoke.request.headers.some(([name]) => name === "x-wdl-do-owner-endpoint"), false);
  assert.equal(invoke.request.headers.some(([name]) => name === "x-wdl-do-owner-hint"), false);
  assert.equal(invoke.request.headers.some(([name]) => name === "x-wdl-do-ownership-error"), false);
  assert.ok(invoke.request.headers.some(([name, value]) => name === "upgrade" && value === "websocket"));
  assert.ok(invoke.request.headers.some(([name, value]) => name === "x-request-id" && value === "rid-1"));
});

test("DO connect decodes canonical object names before identity validation", () => {
  for (const objectName of [" room ", "room", "雪"]) {
    const invoke = normalizeDoConnectRequest(new Request("http://do-runtime/internal/do/connect", {
      headers: {
        "x-wdl-do-ns": "tenant",
        "x-wdl-do-worker": "chat",
        "x-wdl-do-version": "v1",
        "x-wdl-do-storage-id": DO_STORAGE_ID,
        "x-wdl-do-class-name": "ChatRoom",
        "x-wdl-do-object-name": encodeDoObjectNameHeader(objectName),
        "x-wdl-do-request-url": "https://demo.workers.example/ws",
      },
    }));
    assert.equal(invoke.objectName, objectName);
    assert.equal(invoke.hostId, hostIdForObject(DO_STORAGE_ID, "ChatRoom", objectName));
  }
});

test("DO connect rejects malformed and non-canonical object-name headers", () => {
  for (const encoded of ["%", "%e9%9b%aa", "%41"]) {
    assert.throws(
      () => normalizeDoConnectRequest(new Request("http://do-runtime/internal/do/connect", {
        headers: {
          "x-wdl-do-ns": "tenant",
          "x-wdl-do-worker": "chat",
          "x-wdl-do-version": "v1",
          "x-wdl-do-storage-id": DO_STORAGE_ID,
          "x-wdl-do-class-name": "ChatRoom",
          "x-wdl-do-object-name": encoded,
          "x-wdl-do-request-url": "https://demo.workers.example/ws",
        },
      })),
      (err) => err instanceof DoRuntimeError &&
        err.status === 400 &&
        err.code === "invalid_request" &&
        err.message === "objectName wire encoding is invalid"
    );
  }
});

test("rejects invalid do alarm retry counts", () => {
  for (const retryCount of [-1, 1.5, "2", true, false, "", [], [2]]) {
    assert.throws(
      () => normalizeDoInvokeRequest({
        ...BASE_BODY,
        kind: "alarm",
        alarm: { retryCount },
      }),
      /alarm\.retryCount must be a non-negative integer/,
      `retryCount=${JSON.stringify(retryCount)}`
    );
  }
});

test("rejects invalid owner fence generation", () => {
  for (const generation of [-1, 0, 9007199254740992]) {
    assert.throws(
      () => normalizeDoInvokeRequest({
        ...BASE_BODY,
        owner: { ownerKey: CHAT_ROOM_HOST_ID, taskId: "task-a", generation },
      }),
      /owner\.generation must be a positive safe integer/
    );
  }
});

test("rejects invalid class names", () => {
  assert.throws(
    () => normalizeDoInvokeRequest({ ...BASE_BODY, className: "not-valid-name" }),
    (err) => err instanceof DoRuntimeError && err.status === 400 && err.code === "invalid_request"
  );
  assert.throws(
    () => hostIdForShard(DO_STORAGE_ID, "not-valid-name", 0),
    (err) => err instanceof DoRuntimeError && err.status === 400 && err.code === "invalid_request"
  );
});

/** @param {string | { repeat: string, count: number }} value */
function fixtureString(value) {
  return typeof value === "string" ? value : value.repeat.repeat(value.count);
}

test("DO alarm ingress matches the cross-language identity fixture", () => {
  assert.equal(doAlarmIdentityFixture.maxBytes, MAX_ID_BYTES);
  assert.equal(doAlarmIdentityFixture.hostShardCount, DO_HOST_SHARD_COUNT);
  for (const entry of doAlarmIdentityFixture.cases) {
    const input = {
      ...BASE_BODY,
      kind: "alarm",
      doStorageId: fixtureString(entry.doStorageId),
      className: fixtureString(entry.className),
      objectName: fixtureString(entry.objectName),
      alarm: { retryCount: 0, token: fixtureString(entry.token) },
    };
    if (entry.valid) {
      assert.doesNotThrow(() => normalizeDoInvokeRequest(input), entry.name);
    } else {
      assert.throws(
        () => normalizeDoInvokeRequest(input),
        (err) => err instanceof DoRuntimeError &&
          err.status === 400 &&
          err.code === "invalid_request",
        entry.name
      );
    }
  }
});

test("rejects bare numeric versions", () => {
  assert.throws(
    () => normalizeDoInvokeRequest({ ...BASE_BODY, version: "1" }),
    /version is not valid/
  );
});

test("rejects malformed, out-of-range, and mismatched host ids", () => {
  assert.throws(
    () => normalizeDoInvokeRequest({ ...BASE_BODY, hostId: "tenant-worker" }),
    /hostId is not valid/
  );
  assert.throws(
    () => normalizeDoInvokeRequest({
      ...BASE_BODY,
      hostId: `${DO_STORAGE_ID}:ChatRoom:shard16`,
    }),
    /hostId shard is not valid/
  );
  assert.throws(
    () => normalizeDoInvokeRequest({
      ...BASE_BODY,
      hostId: `${DO_STORAGE_ID}:ChatRoom:shard012`,
    }),
    /hostId is not valid/
  );
  assert.throws(
    () => normalizeDoInvokeRequest({
      ...BASE_BODY,
      hostId: `${DO_STORAGE_ID}:ChatRoom:shard0`,
    }),
    /hostId does not match object shard/
  );
});

test("generated host ids honor the aggregate protocol size limit", () => {
  const maxHostId = hostIdForShard("a".repeat(496), "ChatRoom", 0);
  assert.equal(Buffer.byteLength(maxHostId), 512);
  assert.throws(
    () => hostIdForShard("a".repeat(497), "ChatRoom", 0),
    /hostId is too large/
  );
});

test("shards object names using UTF-8 bytes", () => {
  assert.equal(hostIdForObject(DO_STORAGE_ID, "ChatRoom", "中文"), `${DO_STORAGE_ID}:ChatRoom:shard5`);
  assert.equal(hostIdForObject(DO_STORAGE_ID, "ChatRoom", "🚀"), `${DO_STORAGE_ID}:ChatRoom:shard10`);
});

test("DO protocol host ids match the cross-tier owner-shard fixture", () => {
  assert.equal(doOwnerShardFixture.hostShardCount, DO_HOST_SHARD_COUNT);
  for (const item of doOwnerShardFixture.cases) {
    assert.equal(
      hostIdForObject(item.doStorageId, item.className, item.objectName),
      `${item.doStorageId}:${item.className}:shard${item.shard}`
    );
  }
});

test("rejects request bodies in invoke metadata", () => {
  assert.throws(
    () => normalizeDoInvokeRequest({
      ...BASE_BODY,
      request: { method: "POST", url: "https://demo.workers.example/", bodyBase64: "bm9wZQ==" },
    }),
    /request\.bodyBase64 is not supported in invoke metadata/
  );
  assert.throws(
    () => normalizeDoInvokeRequest({
      ...BASE_BODY,
      request: { method: "POST", url: "https://demo.workers.example/", bodyText: "nope" },
    }),
    /request\.bodyText is not supported in invoke metadata/
  );
  assert.throws(
    () => normalizeDoInvokeRequest({
      ...BASE_BODY,
      request: {
        method: "POST",
        url: "https://demo.workers.example/",
        bodyBytes: new Uint8Array([1]),
      },
    }),
    /request\.bodyBytes is not supported in invoke metadata/
  );
});

test("rejects non-string header values", () => {
  assert.throws(
    () => normalizeDoInvokeRequest({
      ...BASE_BODY,
      request: {
        method: "POST",
        url: "https://demo.workers.example/",
        headers: { "x-test": 1 },
      },
    }),
    /request\.headers\.x-test must be a string/
  );
});

test("rejects too many request headers", () => {
  const headers = Object.fromEntries(
    Array.from({ length: 129 }, (_, index) => [`x-test-${index}`, "value"])
  );

  assert.throws(
    () => normalizeDoInvokeRequest({
      ...BASE_BODY,
      request: {
        method: "POST",
        url: "https://demo.workers.example/",
        headers,
      },
    }),
    /request\.headers must not exceed 128 entries/
  );
});

test("rejects aggregate request header bytes over the protocol budget", () => {
  const headers = Object.fromEntries(
    Array.from({ length: 128 }, (_, index) => [`x-test-${index}`, "x".repeat(1024)])
  );

  assert.throws(
    () => normalizeDoInvokeRequest({
      ...BASE_BODY,
      request: {
        method: "POST",
        url: "https://demo.workers.example/",
        headers,
      },
    }),
    /request\.headers exceeds 131072 bytes/
  );
});

test("request headers share one exact UTF-8 byte budget without a smaller value cap", () => {
  const maxBytes = 128 * 1024;
  const normalize = (/** @type {Record<string, string>} */ headers) => normalizeDoInvokeRequest({
    ...BASE_BODY,
    request: { ...BASE_BODY.request, headers },
  });
  for (const value of ["a".repeat(maxBytes - 1), `${"\u00e9".repeat((maxBytes - 2) / 2)}a`]) {
    const invoke = normalize({ x: value });
    assert.ok("request" in invoke);
    assert.deepEqual(invoke.request.headers, [["x", value]]);
    assert.throws(
      () => normalize({ x: `${value}a` }),
      (err) => err instanceof DoRuntimeError && err.status === 413 &&
        err.code === "request_body_too_large" && err.message === "request.headers exceeds 131072 bytes"
    );
    assert.throws(() => normalize({ x: value, y: "" }), /request\.headers exceeds 131072 bytes/);
  }
  assert.doesNotThrow(() => normalize({ ["x".repeat(128)]: "ok" }));
  assert.throws(() => normalize({ ["x".repeat(129)]: "ok" }), /request header name is too large/);
  for (const value of ["line\nbreak", "line\rbreak", "tab\tvalue", "delete\u007f"]) {
    assert.throws(() => normalize({ x: value }), /request\.headers\.x must not contain control characters/);
  }
});

test("DO request URLs accept 16 KiB and reject the next UTF-8 byte", () => {
  const prefix = "https://do.internal/?q=";
  for (const character of ["a", "\u00e9"]) {
    const unitBytes = Buffer.byteLength(character);
    const remaining = 16 * 1024 - Buffer.byteLength(prefix);
    const url = prefix + character.repeat(Math.floor(remaining / unitBytes)) + "a".repeat(remaining % unitBytes);
    assert.equal(Buffer.byteLength(url), 16 * 1024);
    const invoke = normalizeDoInvokeRequest({ ...BASE_BODY, request: { ...BASE_BODY.request, url } });
    assert.ok("request" in invoke);
    assert.equal(invoke.request.url, url);
    assert.throws(
      () => normalizeDoInvokeRequest({ ...BASE_BODY, request: { ...BASE_BODY.request, url: `${url}a` } }),
      (err) => err instanceof DoRuntimeError && err.status === 400 &&
        err.code === "invalid_request" && err.message === "request.url is too large"
    );
  }
});

test("DO WebSocket metadata preserves large MCP headers and the URL budget", () => {
  const prefix = "https://do.internal/?q=";
  const url = prefix + "a".repeat(16 * 1024 - prefix.length);
  const connect = (/** @type {string} */ value, target = url) => new Request("http://do-runtime/internal/do/connect", {
    headers: {
      Upgrade: "websocket",
      "x-wdl-do-ns": BASE_BODY.ns,
      "x-wdl-do-worker": BASE_BODY.worker,
      "x-wdl-do-version": BASE_BODY.version,
      "x-wdl-do-storage-id": DO_STORAGE_ID,
      "x-wdl-do-class-name": BASE_BODY.className,
      "x-wdl-do-object-name": encodeDoObjectNameHeader(BASE_BODY.objectName),
      "x-wdl-do-request-url": target,
      "cf-mcp-message": value,
    },
  });
  const maximum = 128 * 1024 - Buffer.byteLength("upgradewebsocketcf-mcp-message");
  const value = "a".repeat(maximum);
  const invoke = normalizeDoConnectRequest(connect(value));
  assert.ok("request" in invoke);
  assert.equal(invoke.request.url, url);
  assert.deepEqual(Object.fromEntries(invoke.request.headers), { "cf-mcp-message": value, upgrade: "websocket" });
  assert.throws(() => normalizeDoConnectRequest(connect(`${value}a`)), /request\.headers exceeds 131072 bytes/);
  assert.throws(() => normalizeDoConnectRequest(connect(value, `${url}a`)), /request\.url is too large/);
});

test("allows empty header values", () => {
  const invoke = normalizeDoInvokeRequest({
    ...BASE_BODY,
    request: {
      method: "POST",
      url: "https://demo.workers.example/",
      headers: { "x-empty": "" },
    },
  });
  assert.ok("request" in invoke);
  assert.deepEqual(invoke.request.headers, [["x-empty", ""]]);
});

test("rejects invalid header names and control characters", () => {
  assert.throws(
    () => normalizeDoInvokeRequest({
      ...BASE_BODY,
      request: {
        method: "POST",
        url: "https://demo.workers.example/",
        headers: { "bad header": "value" },
      },
    }),
    /request header name "bad header" is not valid/
  );
  assert.throws(
    () => normalizeDoInvokeRequest({
      ...BASE_BODY,
      objectName: "room\u0000a",
    }),
    /objectName must not contain control characters/
  );
});

test("rejects unpaired surrogates in DO object identities", () => {
  for (const objectName of ["\ud800", "\udc00"]) {
    assert.throws(
      () => normalizeDoInvokeRequest({ ...BASE_BODY, objectName }),
      /objectName must contain well-formed Unicode/,
    );
    assert.throws(
      () => hostIdForObject(BASE_BODY.doStorageId, BASE_BODY.className, objectName),
      /objectName must contain well-formed Unicode/,
    );
  }
});

test("maps invalid JSON bodies to protocol errors", async () => {
  await assert.rejects(
    readJsonBody(new Request("https://demo.workers.example/", { method: "POST", body: "{" })),
    (err) => err instanceof DoRuntimeError && err.status === 400 && err.code === "invalid_json"
  );
});

test("rejects oversized JSON bodies before parsing", async () => {
  await assert.rejects(
    readJsonBody(new Request("https://demo.workers.example/", {
      method: "POST",
      body: "x".repeat((2 * 1024 * 1024) + 1),
    })),
    (err) => err instanceof DoRuntimeError &&
      err.status === 413 &&
      err.code === "request_body_too_large"
  );
});

test("do runtime error responses keep internal exception messages out of the wire body", async () => {
  const response = doErrorResponse(new Error("redis password leaked in stack"));
  await assertJsonResponse(response, 500, {
    error: "internal_error",
    message: "Internal error",
  });
});

test("do runtime ownership errors carry a private control marker", async () => {
  const ownershipResponse = doPlatformErrorResponse(new DoRuntimeError(
    503,
    DO_OWNERSHIP_CODE.OWNER_FENCE_MISSING,
    "DO owner fence is missing"
  ));
  assert.equal(
    ownershipResponse.headers.get(DO_OWNERSHIP_ERROR_CONTROL_HEADER),
    DO_OWNERSHIP_CODE.OWNER_FENCE_MISSING
  );

  const tenantResponse = doPlatformErrorResponse(new DoRuntimeError(
    503,
    "tenant_failure",
    "Tenant failure"
  ));
  assert.equal(
    tenantResponse.headers.get(DO_OWNERSHIP_ERROR_CONTROL_HEADER),
    null
  );

  const forgedResponse = doPlatformErrorResponse({
    status: 503,
    code: DO_OWNERSHIP_CODE.OWNER_FENCE_MISSING,
    message: "forged ownership error",
  });
  assert.equal(
    forgedResponse.headers.get(DO_OWNERSHIP_ERROR_CONTROL_HEADER),
    null
  );
});

test("do runtime error responses keep top-level fields stable while preserving nested details", async () => {
  const response = doErrorResponse(new DoRuntimeError(503, "owner_unavailable", "DO owner is unavailable", {
    error: "socket leaked",
    message: "connect ECONNREFUSED 10.0.0.1",
    reason: "legacy",
    upstreamStatus: 503,
    nested: {
      error: "nested",
      message: "nested message",
      value: "kept",
    },
  }));

  await assertJsonResponse(response, 503, {
    error: "owner_unavailable",
    message: "DO owner is unavailable",
    details: {
      upstreamStatus: 503,
      nested: {
        error: "nested",
        message: "nested message",
        value: "kept",
      },
    },
  });
});
