import { test } from "node:test";
import assert from "node:assert/strict";
import { parseJsonText } from "../helpers/json-payload.js";
import { importRepositoryModule, repositoryFileUrl } from "../helpers/load-shared-module.js";
import { withMockedProperty } from "../helpers/mock-global.js";
import { delay, waitUntil } from "../helpers/timing.js";

class FakeResponse {
  /**
   * @param {unknown} body
   * @param {{ status?: number, headers?: Headers, webSocket?: FakeWebSocket }} [init]
   */
  constructor(body = null, init = {}) {
    this.body = body;
    this.status = init.status ?? 200;
    this.headers = init.headers ?? new Headers();
    this.webSocket = init.webSocket;
  }
}

/** @param {number} code */
function isSendableCloseCode(code) {
  return Number.isInteger(code)
    && code >= 1000
    && code < 5000
    && ![1004, 1005, 1006, 1015].includes(code);
}

class FakeWebSocket {
  /** @param {string} name */
  constructor(name) {
    this.name = name;
    this.binaryType = "blob";
    this.bufferedAmount = 0;
    this.autoDrain = true;
    /** @type {unknown[]} */
    this.sent = [];
    /** @type {{ code: number, reason: string } | null} */
    this.closed = null;
    /** @type {unknown[]} */
    this.acceptCalls = [];
    /** @type {string[]} */
    this.acceptBinaryTypes = [];
    /** @type {Array<{ code: number | undefined, reason: string | undefined }>} */
    this.closeCalls = [];
    this.accepted = false;
    this.unusable = false;
    /** @type {Error | null} */
    this.sendError = null;
    /** @type {FakeWebSocket | null} */
    this.peer = null;
    /** @type {Map<string, Array<(event: any) => void>>} */
    this.listeners = new Map();
  }

  /** @param {unknown} [options] */
  accept(options = undefined) {
    this.acceptCalls.push(options);
    this.acceptBinaryTypes.push(this.binaryType);
    this.accepted = true;
  }

  /** @param {string} type @param {(event: any) => void} callback */
  addEventListener(type, callback) {
    const callbacks = this.listeners.get(type) || [];
    callbacks.push(callback);
    this.listeners.set(type, callbacks);
  }

  /** @param {string} type @param {any} [event] */
  dispatch(type, event = {}) {
    const acceptOptions = this.acceptCalls.at(-1);
    const allowHalfOpen = acceptOptions !== null
      && typeof acceptOptions === "object"
      && /** @type {{ allowHalfOpen?: unknown }} */ (acceptOptions).allowHalfOpen === true;
    if (type === "close") {
      if (event.code === 1006) {
        this.unusable = true;
      } else if (
        this.accepted
        && !allowHalfOpen
        && (event.code === 1005 || isSendableCloseCode(event.code))
      ) {
        this.closed = { code: event.code, reason: event.reason };
        if (this.peer) this.peer.closed = { code: event.code, reason: event.reason };
      }
    } else if (type === "error") {
      this.unusable = true;
    }
    for (const callback of this.listeners.get(type) || []) callback(event);
  }

  /** @param {unknown} data */
  send(data) {
    if (this.unusable) return;
    if (this.sendError) throw this.sendError;
    if (this.closed) throw new Error(`${this.name} is closed`);
    if (!this.accepted) throw new TypeError(`${this.name} is not accepted`);
    this.bufferedAmount += typeof data === "string"
      ? Buffer.byteLength(data)
      : /** @type {ArrayBuffer | ArrayBufferView} */ (data).byteLength;
    (this.peer || this).sent.push(data);
    if (this.autoDrain) this.drain();
  }

  /** @param {number} [bytes] */
  drain(bytes = this.bufferedAmount) { this.bufferedAmount -= bytes; }

  /** @param {number} [code] @param {string} [reason] */
  close(code = undefined, reason = undefined) {
    this.closeCalls.push({ code, reason });
    if (code !== undefined && !isSendableCloseCode(code)) {
      throw new DOMException(`Invalid WebSocket close code: ${code}.`, "InvalidAccessError");
    }
    if (reason !== undefined && code === undefined) {
      throw new DOMException("WebSocket close reason requires a code.", "InvalidAccessError");
    }
    if (reason !== undefined && new TextEncoder().encode(reason).byteLength > 123) {
      throw new DOMException("WebSocket close reason exceeds 123 bytes.", "SyntaxError");
    }
    if (!this.accepted) throw new TypeError(`${this.name} is not accepted`);
    if (this.closed || this.unusable) return;
    const closed = { code: code ?? 1005, reason: reason ?? "" };
    this.closed = closed;
    if (this.peer) this.peer.closed = closed;
  }
}

/** @type {[FakeWebSocket, FakeWebSocket] | null} */
let lastPair = null;

(/** @type {any} */ (globalThis)).Response = FakeResponse;
(/** @type {any} */ (globalThis)).WebSocketPair = class FakeWebSocketPair {
  constructor() {
    lastPair = [new FakeWebSocket("client"), new FakeWebSocket("downstream")];
    /** @type {any} */ (lastPair)[0].peer = /** @type {any} */ (lastPair)[1];
    /** @type {any} */ (lastPair)[1].peer = /** @type {any} */ (lastPair)[0];
    return lastPair;
  }
};

const {
  createGatewayWebSocketUpstreamFetch,
  proxyGatewayWebSocket,
  webSocketProxyOptionsFromEnv,
} = await importRepositoryModule(
  "gateway/websocket.js",
  [
    [/from "shared-observability";/, `from ${JSON.stringify(repositoryFileUrl("shared/observability.js"))};`],
    [/from "shared-respond";/, `from ${JSON.stringify(repositoryFileUrl("shared/respond.js"))};`],
    [/from "shared-utf8";/, `from ${JSON.stringify(repositoryFileUrl("shared/utf8.js"))};`],
    [/from "shared-worker-contract";/, `from ${JSON.stringify(repositoryFileUrl("shared/worker-contract.js"))};`],
    [/from "gateway-lib";/, `from ${JSON.stringify(repositoryFileUrl("gateway/lib.js"))};`],
  ]
);

test("gateway websocket upstream fetch creates fresh requests with stable upgrade headers", async () => {
  /** @type {Request[]} */
  const requests = [];
  const upstreamFetch = createGatewayWebSocketUpstreamFetch(
    new Request("https://runtime.workers.example/ws", {
      headers: {
        "sec-websocket-key": "socket-key",
        "x-request-id": "rid-1",
        "x-worker-id": "demo:chat:v7",
      },
    }),
    {
      /** @param {Request} request */
      async fetch(request) {
        requests.push(request);
        return new Response(null);
      },
    }
  );

  await upstreamFetch();
  await upstreamFetch();

  assert.equal(requests.length, 2);
  assert.notEqual(requests[0], requests[1]);
  for (const request of requests) {
    assert.equal(request.method, "GET");
    assert.equal(request.url, "https://runtime.workers.example/ws");
    assert.equal(request.headers.get("sec-websocket-key"), "socket-key");
    assert.equal(request.headers.get("x-request-id"), "rid-1");
    assert.equal(request.headers.get("x-worker-id"), "demo:chat:v7");
  }
});

/** @param {FakeWebSocket} socket @param {HeadersInit} [headers] */
function websocketResponse(socket, headers = undefined) {
  return new Response(null, /** @type {any} */ ({
    status: 101,
    headers: new Headers(headers),
    webSocket: socket,
  }));
}

/** @param {any} response */
function responseWebSocket(response) {
  return /** @type {FakeWebSocket} */ (response.webSocket);
}

/** @param {() => unknown} predicate */
async function waitFor(predicate, timeoutMs = 500) {
  await waitUntil(
    "gateway websocket condition",
    () => Boolean(predicate()),
    { timeoutMs, intervalMs: 10 }
  );
}

test("gateway websocket proxy relays upstream server-pushed frames", () => {
  const upstream = new FakeWebSocket("upstream");
  /** @type {string[]} */
  const outcomes = [];

  const response = proxyGatewayWebSocket(
    websocketResponse(upstream),
    async () => {
      throw new Error("not used");
    },
    (/** @type {string} */ outcome) => outcomes.push(outcome)
  );

  assert.deepEqual(/** @type {any} */ (lastPair)[1].acceptCalls, [undefined]);
  assert.deepEqual(upstream.acceptCalls, [undefined]);
  assert.deepEqual(/** @type {any} */ (lastPair)[1].acceptBinaryTypes, ["arraybuffer"]);
  assert.deepEqual(upstream.acceptBinaryTypes, ["arraybuffer"]);

  assert.equal(response.status, 101);
  assert.equal(response.webSocket, /** @type {any} */ (lastPair)[0]);
  upstream.dispatch("message", { data: "open" });
  assert.deepEqual(responseWebSocket(response).sent, ["open"]);
  assert.deepEqual(outcomes, ["established"]);
});

test("gateway websocket proxy closes when a restart races the initial handshake", async () => {
  const upstream = new FakeWebSocket("upstream");
  /** @type {string[]} */
  const outcomes = [];
  const response = proxyGatewayWebSocket(
    websocketResponse(upstream),
    async () => {
      throw new Error("not used");
    },
    (/** @type {string} */ outcome) => outcomes.push(outcome),
    {},
    {
      async checkLifecycle() {
        return "restart";
      },
    }
  );

  await waitFor(() => responseWebSocket(response).closed !== null);
  assert.deepEqual(responseWebSocket(response).closed, {
    code: 1012,
    reason: "service restart",
  });
  assert.deepEqual(upstream.closed, {
    code: 1012,
    reason: "service restart",
  });
  assert.deepEqual(outcomes, ["established", "lifecycle_restart"]);
});

test("gateway websocket proxy does not expose server push before initial lifecycle admission", async () => {
  const upstream = new FakeWebSocket("upstream");
  const { promise: finalDecision, resolve: resolveFinalDecision } = Promise.withResolvers();
  let checks = 0;
  const response = proxyGatewayWebSocket(
    websocketResponse(upstream),
    async () => {
      throw new Error("not used");
    },
    null,
    {},
    {
      reconnectDelaysMs: [0, 0],
      async checkLifecycle() {
        checks += 1;
        return checks === 1 ? "retry" : await finalDecision;
      },
    }
  );

  await waitFor(() => checks === 2);
  upstream.dispatch("message", { data: "stale-push" });
  assert.deepEqual(responseWebSocket(response).sent, []);
  assert.deepEqual(upstream.acceptCalls, []);

  resolveFinalDecision("restart");
  await waitFor(() => responseWebSocket(response).closed !== null);
  assert.deepEqual(responseWebSocket(response).closed, {
    code: 1012,
    reason: "service restart",
  });
  assert.deepEqual(responseWebSocket(response).sent, []);
  assert.deepEqual(upstream.closed, { code: 1012, reason: "service restart" });
});

test("gateway websocket proxy exposes and releases its session-policy lifecycle registration", () => {
  const upstream = new FakeWebSocket("upstream");
  /** @type {{ restart(): void, fail(): void } | undefined} */
  let handlers;
  let unregisterCalls = 0;
  const response = proxyGatewayWebSocket(
    websocketResponse(upstream),
    async () => {
      throw new Error("not used");
    },
    null,
    {},
    {
      registerLifecycle(/** @type {{ restart(): void, fail(): void }} */ nextHandlers) {
        handlers = nextHandlers;
        return () => {
          unregisterCalls += 1;
        };
      },
    }
  );

  assert.ok(handlers);
  handlers.restart();

  assert.deepEqual(responseWebSocket(response).closed, {
    code: 1012,
    reason: "service restart",
  });
  assert.deepEqual(upstream.closed, {
    code: 1012,
    reason: "service restart",
  });
  assert.equal(unregisterCalls, 1);
});

test("gateway websocket proxy maps a registered lifecycle failure to 1011", () => {
  const upstream = new FakeWebSocket("upstream");
  /** @type {{ restart(): void, fail(): void } | undefined} */
  let handlers;
  let unregisterCalls = 0;
  const response = proxyGatewayWebSocket(
    websocketResponse(upstream),
    async () => {
      throw new Error("not used");
    },
    null,
    {},
    {
      registerLifecycle(/** @type {{ restart(): void, fail(): void }} */ nextHandlers) {
        handlers = nextHandlers;
        return () => {
          unregisterCalls += 1;
        };
      },
    }
  );

  assert.ok(handlers);
  handlers.fail();

  assert.deepEqual(responseWebSocket(response).closed, {
    code: 1011,
    reason: "lifecycle check failed",
  });
  assert.deepEqual(upstream.closed, {
    code: 1011,
    reason: "lifecycle check failed",
  });
  assert.equal(unregisterCalls, 1);
});

test("gateway websocket proxy ignores a session policy result after the client closes", async () => {
  const upstream = new FakeWebSocket("upstream");
  const { promise: lifecycle, resolve: resolveLifecycle } = Promise.withResolvers();
  /** @type {string[]} */
  const outcomes = [];
  proxyGatewayWebSocket(
    websocketResponse(upstream),
    async () => {
      throw new Error("not used");
    },
    (/** @type {string} */ outcome) => outcomes.push(outcome),
    {},
    {
      async checkLifecycle() {
        return await lifecycle;
      },
    }
  );

  /** @type {any} */ (lastPair)[1].dispatch("close", { code: 1000, reason: "done" });
  resolveLifecycle("restart");
  await delay(0);

  assert.deepEqual(outcomes, ["established"]);
  assert.deepEqual(upstream.closed, { code: 1000, reason: "done" });
});

test("gateway websocket proxy checks the session policy before reconnecting an aborted upstream", async () => {
  const upstream = new FakeWebSocket("upstream");
  /** @type {string[]} */
  const outcomes = [];
  let reconnectCalls = 0;
  let lifecycleChecks = 0;
  const response = proxyGatewayWebSocket(
    websocketResponse(upstream),
    async () => {
      reconnectCalls += 1;
      throw new Error("must not reconnect");
    },
    (/** @type {string} */ outcome) => outcomes.push(outcome),
    {},
    {
      async checkLifecycle() {
        lifecycleChecks += 1;
        return lifecycleChecks === 1 ? "continue" : "restart";
      },
    }
  );

  await waitFor(() => upstream.accepted);
  upstream.dispatch("close", { code: 1006, reason: "facet aborted" });
  await waitFor(() => responseWebSocket(response).closed !== null);

  assert.deepEqual(responseWebSocket(response).closed, {
    code: 1012,
    reason: "service restart",
  });
  assert.equal(reconnectCalls, 0);
  assert.equal(lifecycleChecks, 2);
  assert.deepEqual(outcomes, [
    "established",
    "upstream_abnormal_close",
    "lifecycle_restart",
  ]);
});

test("gateway websocket proxy rechecks the session policy after a reconnect upgrade", async () => {
  const upstream1 = new FakeWebSocket("upstream1");
  const upstream2 = new FakeWebSocket("upstream2");
  /** @type {string[]} */
  const outcomes = [];
  let lifecycleChecks = 0;
  let reconnectCalls = 0;
  const response = proxyGatewayWebSocket(
    websocketResponse(upstream1),
    async () => {
      reconnectCalls += 1;
      return websocketResponse(upstream2);
    },
    (/** @type {string} */ outcome) => outcomes.push(outcome),
    {},
    {
      async checkLifecycle() {
        lifecycleChecks += 1;
        return lifecycleChecks === 3 ? "restart" : "continue";
      },
    }
  );

  await waitFor(() => upstream1.accepted);
  upstream1.dispatch("close", { code: 1006, reason: "runtime restart" });
  await waitFor(() => responseWebSocket(response).closed !== null);

  assert.equal(reconnectCalls, 1);
  assert.equal(lifecycleChecks, 3);
  assert.deepEqual(responseWebSocket(response).closed, {
    code: 1012,
    reason: "service restart",
  });
  assert.deepEqual(upstream2.closed, { code: 1012, reason: "service restart" });
  assert.deepEqual(outcomes, [
    "established",
    "upstream_abnormal_close",
    "lifecycle_restart",
  ]);
});

test("gateway websocket proxy owns a replacement while its lifecycle fence is pending", async () => {
  const upstream1 = new FakeWebSocket("upstream1");
  const upstream2 = new FakeWebSocket("upstream2");
  const finalFence = Promise.withResolvers();
  let lifecycleChecks = 0;
  /** @type {PromiseWithResolvers<{ restart(): void, fail(): void }>} */
  const lifecycleRegistration = Promise.withResolvers();
  const response = proxyGatewayWebSocket(
    websocketResponse(upstream1),
    async () => websocketResponse(upstream2),
    null,
    {},
    {
      async checkLifecycle() {
        lifecycleChecks += 1;
        return lifecycleChecks < 3 ? "continue" : await finalFence.promise;
      },
      registerLifecycle(/** @type {{ restart(): void, fail(): void }} */ handlers) {
        lifecycleRegistration.resolve(handlers);
        return () => {};
      },
    }
  );

  await waitFor(() => upstream1.accepted);
  upstream1.dispatch("close", { code: 1006, reason: "runtime restart" });
  await waitFor(() => lifecycleChecks === 3);
  assert.equal(upstream2.accepted, false, "the candidate must remain detached while fenced");
  const lifecycleHandlers = await lifecycleRegistration.promise;
  lifecycleHandlers.restart();
  await waitFor(() => upstream2.closed !== null);

  assert.deepEqual(responseWebSocket(response).closed, {
    code: 1012,
    reason: "service restart",
  });
  assert.deepEqual(upstream2.closed, {
    code: 1012,
    reason: "service restart",
  });
  finalFence.resolve("restart");
});

test("gateway websocket proxy fails closed when a lifecycle check is invalid", async () => {
  const upstream = new FakeWebSocket("upstream");
  let lifecycleChecks = 0;
  const response = proxyGatewayWebSocket(
    websocketResponse(upstream),
    async () => {
      throw new Error("must not reconnect");
    },
    null,
    {},
    {
      async checkLifecycle() {
        lifecycleChecks += 1;
        if (lifecycleChecks === 1) return "continue";
        throw new Error("invalid session policy state");
      },
    }
  );

  await waitFor(() => upstream.accepted);
  upstream.dispatch("close", { code: 1006, reason: "facet aborted" });
  await waitFor(() => responseWebSocket(response).closed !== null);
  assert.deepEqual(responseWebSocket(response).closed, {
    code: 1011,
    reason: "lifecycle check failed",
  });
});

test("gateway websocket proxy retries transient lifecycle checks within the reconnect budget", async () => {
  const upstream1 = new FakeWebSocket("upstream1");
  const upstream2 = new FakeWebSocket("upstream2");
  let checks = 0;
  let connects = 0;
  const response = proxyGatewayWebSocket(
    websocketResponse(upstream1),
    async () => {
      connects += 1;
      return websocketResponse(upstream2);
    },
    null,
    {},
    {
      reconnectDelaysMs: [0, 0, 0],
      async checkLifecycle() {
        checks += 1;
        if (checks === 1) return "continue";
        return checks < 4 ? "retry" : "continue";
      },
    }
  );

  await waitFor(() => upstream1.accepted);
  upstream1.dispatch("close", { code: 1006, reason: "runtime restart" });
  // Two retries clear the pre-reconnect gate; the successful replacement
  // upgrade is then admitted against one final fresh snapshot.
  await waitFor(() => checks === 5 && connects === 1);
  assert.equal(responseWebSocket(response).closed, null);
  assert.equal(upstream2.closed, null);
});

test("gateway websocket proxy closes after transient lifecycle retries are exhausted", async () => {
  const upstream = new FakeWebSocket("upstream");
  let checks = 0;
  const response = proxyGatewayWebSocket(
    websocketResponse(upstream),
    async () => {
      throw new Error("not used");
    },
    null,
    {},
    {
      reconnectDelaysMs: [0, 0],
      async checkLifecycle() {
        checks += 1;
        return checks === 1 ? "continue" : "retry";
      },
    }
  );

  await waitFor(() => upstream.accepted);
  upstream.dispatch("close", { code: 1006, reason: "runtime restart" });
  await waitFor(() => checks === 3);
  assert.deepEqual(responseWebSocket(response).closed, {
    code: 1011,
    reason: "lifecycle check failed",
  });
});

test("gateway websocket proxy checks the session policy after an upstream send failure", async () => {
  const upstream = new FakeWebSocket("upstream");
  upstream.sendError = new Error("write failed");
  /** @type {string[]} */
  const outcomes = [];
  let reconnectCalls = 0;
  let lifecycleChecks = 0;
  const response = proxyGatewayWebSocket(
    websocketResponse(upstream),
    async () => {
      reconnectCalls += 1;
      throw new Error("must not reconnect");
    },
    (/** @type {string} */ outcome) => outcomes.push(outcome),
    {},
    {
      async checkLifecycle() {
        lifecycleChecks += 1;
        return lifecycleChecks === 1 ? "continue" : "restart";
      },
    }
  );

  await waitFor(() => upstream.accepted);
  /** @type {any} */ (lastPair)[1].dispatch("message", { data: "after-restart" });
  await waitFor(() => responseWebSocket(response).closed !== null);

  assert.deepEqual(responseWebSocket(response).closed, {
    code: 1012,
    reason: "service restart",
  });
  assert.equal(reconnectCalls, 0);
  assert.deepEqual(outcomes, ["established", "lifecycle_restart"]);
});

test("gateway websocket proxy relays binary frames in both directions", async () => {
  const upstream = new FakeWebSocket("upstream");
  const response = proxyGatewayWebSocket(
    websocketResponse(upstream),
    async () => {
      throw new Error("not used");
    }
  );
  const fromBackend = Uint8Array.from([0, 1, 127, 128, 255]).buffer;
  const fromClient = Uint8Array.from([255, 128, 127, 1, 0]).buffer;

  upstream.dispatch("message", { data: fromBackend });
  /** @type {any} */ (lastPair)[1].dispatch("message", { data: fromClient });
  await waitFor(() => upstream.sent.length === 1);

  assert.deepEqual(responseWebSocket(response).sent, [fromBackend]);
  assert.deepEqual(upstream.sent, [fromClient]);
});

test("gateway websocket proxy strips internal routing headers from upgrade response", () => {
  const upstream = new FakeWebSocket("upstream");
  const response = proxyGatewayWebSocket(
    new Response(null, /** @type {any} */ ({
      status: 101,
      headers: new Headers({
        "x-worker-id": "demo:worker:v1",
        "x-worker-prefix": "/app",
        "x-wdl-internal-auth": "secret",
        "x-wdl-do-owner-hint": "1",
        "x-wdl-d1-owner-endpoint": "d1-runtime-a:8787",
        "x-public": "ok",
      }),
      webSocket: upstream,
    })),
    async () => {
      throw new Error("not used");
    },
    () => {}
  );

  assert.equal(response.headers.get("x-worker-id"), null);
  assert.equal(response.headers.get("x-worker-prefix"), null);
  assert.equal(response.headers.get("x-wdl-internal-auth"), null);
  assert.equal(response.headers.get("x-wdl-do-owner-hint"), null);
  assert.equal(response.headers.get("x-wdl-d1-owner-endpoint"), null);
  assert.equal(response.headers.get("x-public"), "ok");
});

test("gateway websocket proxy proactively reconnects after abnormal upstream close", async () => {
  const upstream1 = new FakeWebSocket("upstream1");
  const upstream2 = new FakeWebSocket("upstream2");
  /** @type {string[]} */
  const outcomes = [];
  /** @type {Array<{ level: string, event: string, fields: any }>} */
  const events = [];
  let connects = 0;

  const response = proxyGatewayWebSocket(
    websocketResponse(upstream1),
    async () => {
      connects += 1;
      return websocketResponse(upstream2);
    },
    (/** @type {string} */ outcome) => outcomes.push(outcome),
    {
      recordEvent: (/** @type {string} */ level, /** @type {string} */ event, /** @type {any} */ fields) => events.push({ level, event, fields }),
    }
  );

  upstream1.dispatch("close", { code: 1011, reason: "runtime restart" });
  await waitFor(() => connects === 1);
  upstream2.dispatch("message", { data: "after-reconnect" });

  assert.deepEqual(upstream1.closed, { code: 1011, reason: "runtime restart" });
  assert.deepEqual(responseWebSocket(response).sent, ["after-reconnect"]);
  assert.deepEqual(outcomes, ["established", "upstream_abnormal_close", "reconnected"]);
  assert.deepEqual(events, [{
    level: "warn",
    event: "websocket_upstream_abnormal_close",
    fields: { code: 1011, reason: "runtime restart" },
  }]);
});

test("gateway websocket proxy records one outcome for an upstream error", async () => {
  const upstream1 = new FakeWebSocket("upstream1");
  const upstream2 = new FakeWebSocket("upstream2");
  /** @type {string[]} */
  const outcomes = [];
  /** @type {Array<{ level: string, event: string, fields: any }>} */
  const events = [];
  let connects = 0;

  proxyGatewayWebSocket(
    websocketResponse(upstream1),
    async () => {
      connects += 1;
      return websocketResponse(upstream2);
    },
    (/** @type {string} */ outcome) => outcomes.push(outcome),
    {
      recordEvent: (/** @type {string} */ level, /** @type {string} */ event, /** @type {any} */ fields) => events.push({ level, event, fields }),
    }
  );

  upstream1.dispatch("error");
  await waitFor(() => connects === 1);

  assert.deepEqual(outcomes, ["established", "upstream_error", "reconnected"]);
  assert.deepEqual(events, [{
    level: "warn",
    event: "websocket_upstream_error",
    fields: {},
  }]);
});

test("gateway websocket proxy prefers a terminal close after an upstream error", async () => {
  const upstream = new FakeWebSocket("upstream");
  /** @type {string[]} */
  const outcomes = [];
  /** @type {Array<[number, string]>} */
  const sessions = [];
  let reconnectCalls = 0;
  const response = proxyGatewayWebSocket(
    websocketResponse(upstream),
    async () => {
      reconnectCalls += 1;
      throw new Error("must not reconnect");
    },
    (/** @type {string} */ outcome) => outcomes.push(outcome),
    {
      recordSessionLifetime: (/** @type {number} */ durationMs, /** @type {string} */ outcome) =>
        sessions.push([durationMs, outcome]),
    }
  );

  upstream.dispatch("error");
  /** @type {any} */ (lastPair)[1].dispatch("message", { data: "must-not-replay" });
  await delay(1);
  assert.deepEqual(upstream.sent, []);
  upstream.dispatch("close", { code: 1009, reason: "message too large" });
  await delay(0);

  assert.deepEqual(responseWebSocket(response).closed, {
    code: 1009,
    reason: "message too large",
  });
  assert.equal(reconnectCalls, 0);
  assert.deepEqual(outcomes, ["established", "upstream_error"]);
  assert.equal(sessions.length, 1);
  assert.equal(sessions[0][1], "upstream_terminal_close");
});

test("gateway websocket proxy queues a client frame until an errored upstream reconnects", async () => {
  const upstream1 = new FakeWebSocket("upstream1");
  const upstream2 = new FakeWebSocket("upstream2");
  /** @type {string[]} */
  const outcomes = [];
  let reconnectCalls = 0;
  proxyGatewayWebSocket(
    websocketResponse(upstream1),
    async () => {
      reconnectCalls += 1;
      return websocketResponse(upstream2);
    },
    (/** @type {string} */ outcome) => outcomes.push(outcome)
  );

  upstream1.dispatch("error");
  /** @type {any} */ (lastPair)[1].dispatch("message", { data: "after-error" });
  await delay(1);
  assert.deepEqual(upstream1.sent, []);
  assert.equal(reconnectCalls, 0);

  upstream1.dispatch("close", { code: 1011, reason: "runtime restart" });
  await waitFor(() => upstream2.sent.length === 1);

  assert.deepEqual(upstream1.sent, []);
  assert.deepEqual(upstream2.sent, ["after-error"]);
  assert.equal(reconnectCalls, 1);
  assert.deepEqual(outcomes, ["established", "upstream_error", "reconnected"]);
});

test("gateway websocket proxy preserves client frame order while reconnecting", async () => {
  const upstream1 = new FakeWebSocket("upstream1");
  const upstream2 = new FakeWebSocket("upstream2");
  const { promise: reconnecting, resolve: resolveReconnect } = Promise.withResolvers();

  proxyGatewayWebSocket(
    websocketResponse(upstream1),
    async () => await reconnecting
  );

  upstream1.dispatch("close", { code: 1011, reason: "runtime restart" });
  /** @type {any} */ (lastPair)[1].dispatch("message", { data: "one" });
  /** @type {any} */ (lastPair)[1].dispatch("message", { data: "two" });
  resolveReconnect(websocketResponse(upstream2));

  await waitFor(() => upstream2.sent.length === 2);
  assert.deepEqual(upstream2.sent, ["one", "two"]);
});

test("gateway websocket proxy drops queued client frames after downstream close", async () => {
  const upstream = new FakeWebSocket("upstream");

  proxyGatewayWebSocket(
    websocketResponse(upstream),
    async () => {
      throw new Error("not used");
    }
  );

  /** @type {any} */ (lastPair)[1].dispatch("message", { data: "queued-after-close" });
  /** @type {any} */ (lastPair)[1].dispatch("close", { code: 1000, reason: "client done" });
  await delay(0);

  assert.deepEqual(upstream.sent, []);
  assert.deepEqual(upstream.closed, { code: 1000, reason: "client done" });
});

test("gateway websocket proxy ignores delayed close from a replaced upstream", async () => {
  const upstream1 = new FakeWebSocket("upstream1");
  const upstream2 = new FakeWebSocket("upstream2");
  const upstream3 = new FakeWebSocket("upstream3");
  let connects = 0;

  proxyGatewayWebSocket(
    websocketResponse(upstream1),
    async () => {
      connects += 1;
      return websocketResponse(connects === 1 ? upstream2 : upstream3);
    }
  );

  upstream1.closed = { code: 1011, reason: "broken" };
  /** @type {any} */ (lastPair)[1].dispatch("message", { data: "first" });
  await waitFor(() => upstream2.sent.length === 1);

  upstream1.dispatch("close", { code: 1011, reason: "late close" });
  upstream1.dispatch("message", { data: "stale" });
  /** @type {any} */ (lastPair)[1].dispatch("message", { data: "second" });
  await waitFor(() => upstream2.sent.length === 2);

  assert.deepEqual(upstream2.sent, ["first", "second"]);
  assert.deepEqual(/** @type {any} */ (lastPair)[0].sent, []);
  assert.equal(upstream3.sent.length, 0);
  assert.equal(connects, 1);
});

test("gateway websocket proxy closes the session when downstream send fails", () => {
  const upstream = new FakeWebSocket("upstream");
  /** @type {Array<unknown[]>} */
  const adjustments = [];
  /** @type {Array<[number, string]>} */
  const sessions = [];
  /** @type {Array<{ level: string, event: string, fields: any }>} */
  const events = [];
  const response = proxyGatewayWebSocket(
    websocketResponse(upstream),
    async () => {
      throw new Error("not used");
    },
    null,
    {
      adjustConnections: (/** @type {string} */ state, /** @type {number} */ delta) => adjustments.push(["connection", state, delta]),
      recordEvent: (/** @type {string} */ level, /** @type {string} */ event, /** @type {any} */ fields) => events.push({ level, event, fields }),
      recordSessionLifetime: (/** @type {number} */ durationMs, /** @type {string} */ outcome) => sessions.push([durationMs, outcome]),
    }
  );

  /** @type {any} */ (lastPair)[1].sendError = new Error("write failed");
  upstream.dispatch("message", { data: "server-push" });

  assert.deepEqual(responseWebSocket(response).closed, {
    code: 1011,
    reason: "downstream send failed",
  });
  assert.deepEqual(upstream.closed, {
    code: 1011,
    reason: "downstream send failed",
  });
  assert.deepEqual(adjustments, [
    ["connection", "active", 1],
    ["connection", "active", -1],
  ]);
  assert.equal(sessions.length, 1);
  assert.equal(sessions[0][1], "downstream_error");
  assert.deepEqual(events, [{
    level: "warn",
    event: "websocket_downstream_send_failed",
    fields: {},
  }]);
});

test("gateway websocket proxy cancels failed reconnect response bodies", async () => {
  const upstream = new FakeWebSocket("upstream");
  let cancelled = false;
  /** @type {Array<[number, string]>} */
  const sessions = [];
  /** @type {Array<{ level: string, event: string, fields: any }>} */
  const events = [];

  const response = proxyGatewayWebSocket(
    websocketResponse(upstream),
    async () => new Response(/** @type {any} */ ({
      cancel: async () => {
        cancelled = true;
      },
    }), { status: 503 }),
    null,
    {
      recordEvent: (/** @type {string} */ level, /** @type {string} */ event, /** @type {any} */ fields) => events.push({ level, event, fields }),
      recordSessionLifetime: (/** @type {number} */ durationMs, /** @type {string} */ outcome) => sessions.push([durationMs, outcome]),
    },
    {
      reconnectDelaysMs: [0],
    }
  );

  upstream.closed = { code: 1011, reason: "broken" };
  /** @type {any} */ (lastPair)[1].dispatch("message", { data: "needs-reconnect" });

  await waitFor(() => cancelled);
  await waitFor(() => responseWebSocket(response).closed !== null);
  assert.deepEqual(responseWebSocket(response).closed, {
    code: 1011,
    reason: "upstream send failed",
  });
  assert.equal(sessions.length, 1);
  assert.equal(sessions[0][1], "reconnect_failed");
  assert.ok(sessions[0][0] >= 0);
  assert.deepEqual(events, [{
    level: "warn",
    event: "websocket_reconnect_failed",
    fields: { reason: "send_failed" },
  }]);
});

test("gateway websocket proxy keeps a client send alive across bounded reconnect", async () => {
  const upstream1 = new FakeWebSocket("upstream1");
  const upstream2 = new FakeWebSocket("upstream2");
  /** @type {string[]} */
  const outcomes = [];
  /** @type {Array<{ level: string, event: string, fields: any }>} */
  const events = [];
  let attempts = 0;

  const response = proxyGatewayWebSocket(
    websocketResponse(upstream1),
    async () => {
      attempts += 1;
      if (attempts < 3) return new Response(null, { status: 503 });
      return websocketResponse(upstream2);
    },
    (/** @type {string} */ outcome) => outcomes.push(outcome),
    {
      recordEvent: (/** @type {string} */ level, /** @type {string} */ event, /** @type {any} */ fields) => events.push({ level, event, fields }),
    },
    {
      reconnectDelaysMs: [0, 0, 0],
    }
  );

  upstream1.closed = { code: 1011, reason: "broken" };
  /** @type {any} */ (lastPair)[1].dispatch("message", { data: "during-restart" });

  await waitFor(() => upstream2.sent.length === 1);
  assert.deepEqual(upstream2.sent, ["during-restart"]);
  assert.equal(responseWebSocket(response).closed, null);
  assert.equal(attempts, 3);
  assert.deepEqual(outcomes, ["established", "reconnected"]);
  assert.deepEqual(events, []);
});

test("gateway websocket proxy closes both upstreams when a retried send also fails", async () => {
  const upstream1 = new FakeWebSocket("upstream1");
  const upstream2 = new FakeWebSocket("upstream2");
  upstream1.sendError = new Error("first write failed");
  upstream2.sendError = new Error("second write failed");
  /** @type {string[]} */
  const outcomes = [];
  let connects = 0;
  const response = proxyGatewayWebSocket(
    websocketResponse(upstream1),
    async () => {
      connects += 1;
      return websocketResponse(upstream2);
    },
    (/** @type {string} */ outcome) => outcomes.push(outcome)
  );

  /** @type {any} */ (lastPair)[1].dispatch("message", { data: "cannot-send" });
  await waitFor(() => responseWebSocket(response).closed !== null);

  assert.deepEqual(upstream1.closed, { code: 1011, reason: "upstream send failed" });
  assert.deepEqual(upstream2.closed, { code: 1011, reason: "upstream send failed" });
  assert.deepEqual(responseWebSocket(response).closed, {
    code: 1011,
    reason: "upstream send failed",
  });
  assert.equal(connects, 1);
  assert.deepEqual(outcomes, ["established", "reconnected", "reconnect_failed"]);
});

test("gateway websocket proxy reports retry budget exhaustion", async () => {
  const upstream = new FakeWebSocket("upstream");
  /** @type {string[]} */
  const outcomes = [];
  /** @type {Array<{ level: string, event: string, fields: any }>} */
  const events = [];
  /** @type {Array<[number, string]>} */
  const sessions = [];
  let attempts = 0;

  const response = proxyGatewayWebSocket(
    websocketResponse(upstream),
    async () => {
      attempts += 1;
      return new Response(null, { status: 503 });
    },
    (/** @type {string} */ outcome) => outcomes.push(outcome),
    {
      recordEvent: (/** @type {string} */ level, /** @type {string} */ event, /** @type {any} */ fields) => events.push({ level, event, fields }),
      recordSessionLifetime: (/** @type {number} */ durationMs, /** @type {string} */ outcome) => sessions.push([durationMs, outcome]),
    },
    {
      reconnectDelaysMs: [0, 0, 0, 0, 0, 0, 0],
    }
  );

  upstream.dispatch("close", { code: 1011, reason: "runtime restart" });

  await waitFor(() => responseWebSocket(response).closed !== null, 10_000);
  assert.equal(attempts, 7);
  assert.deepEqual(responseWebSocket(response).closed, {
    code: 1011,
    reason: "upstream reconnect failed",
  });
  assert.deepEqual(outcomes, [
    "established",
    "upstream_abnormal_close",
    "reconnect_failed",
  ]);
  assert.deepEqual(events.at(-1), {
    level: "warn",
    event: "websocket_reconnect_failed",
    fields: { reason: "retry_budget_exhausted" },
  });
  assert.equal(sessions.length, 1);
  assert.equal(sessions[0][1], "reconnect_failed");
});

test("gateway websocket proxy options parse reconnect delays and buffer limits from env", () => {
  assert.deepEqual(webSocketProxyOptionsFromEnv({
    WEBSOCKET_RECONNECT_DELAYS_MS: "0,25,100",
    WEBSOCKET_MAX_BUFFERED_MESSAGES: "3",
  }), {
    reconnectDelaysMs: [0, 25, 100],
    maxBufferedClientMessages: 3,
  });
  assert.deepEqual(webSocketProxyOptionsFromEnv({}), {});
});

test("gateway websocket proxy options warn once for invalid env values", async () => {
  /** @type {Array<Record<string, any>>} */
  const warnings = [];
  await withMockedProperty(console, "log", (/** @type {string} */ line) => {
    warnings.push(parseJsonText(line, "gateway websocket warning log"));
  }, async () => {
    const env = {
      WEBSOCKET_RECONNECT_DELAYS_MS: "0,nope,100",
      WEBSOCKET_MAX_BUFFERED_MESSAGES: "0",
    };

    assert.deepEqual(webSocketProxyOptionsFromEnv(env), {});
    assert.deepEqual(webSocketProxyOptionsFromEnv(env), {});
  });

  assert.deepEqual(warnings.map(({ ts: _ts, ...entry }) => entry), [
    {
      level: "warn",
      service: "gateway",
      event: "websocket_config_invalid",
      variable: "WEBSOCKET_MAX_BUFFERED_MESSAGES",
      value: "0",
      minimum: 1,
      fallback: 64,
    },
    {
      level: "warn",
      service: "gateway",
      event: "websocket_config_invalid",
      variable: "WEBSOCKET_RECONNECT_DELAYS_MS",
      value: "0,nope,100",
      fallback: "0,100,250,500,1000,2000,5000",
    },
  ]);
});

test("gateway websocket proxy options clamp oversized buffer limits", async () => {
  /** @type {Array<Record<string, any>>} */
  const warnings = [];
  await withMockedProperty(console, "log", (/** @type {string} */ line) => {
    warnings.push(parseJsonText(line, "gateway websocket warning log"));
  }, async () => {
    const env = { WEBSOCKET_MAX_BUFFERED_MESSAGES: "999999" };
    assert.deepEqual(webSocketProxyOptionsFromEnv(env), {
      maxBufferedClientMessages: 1024,
    });
    assert.deepEqual(webSocketProxyOptionsFromEnv(env), {
      maxBufferedClientMessages: 1024,
    });
  });

  assert.deepEqual(warnings.map(({ ts: _ts, ...entry }) => entry), [{
    level: "warn",
    service: "gateway",
    event: "websocket_config_clamped",
    variable: "WEBSOCKET_MAX_BUFFERED_MESSAGES",
    value: "999999",
    cap: 1024,
  }]);
});

test("gateway websocket proxy honors configured reconnect buffer limit", async () => {
  const upstream = new FakeWebSocket("upstream");
  /** @type {string[]} */
  const outcomes = [];
  /** @type {Array<[number, string]>} */
  const sessions = [];

  const response = proxyGatewayWebSocket(
    websocketResponse(upstream),
    async () => await new Promise(() => {}),
    (/** @type {string} */ outcome) => outcomes.push(outcome),
    {
      recordSessionLifetime: (/** @type {number} */ durationMs, /** @type {string} */ outcome) => sessions.push([durationMs, outcome]),
    },
    {
      maxBufferedClientMessages: 2,
    }
  );

  upstream.dispatch("close", { code: 1011, reason: "runtime restart" });
  /** @type {any} */ (lastPair)[1].dispatch("message", { data: "queued-0" });
  /** @type {any} */ (lastPair)[1].dispatch("message", { data: "queued-1" });
  /** @type {any} */ (lastPair)[1].dispatch("message", { data: "queued-2" });

  assert.deepEqual(responseWebSocket(response).closed, {
    code: 1013,
    reason: "websocket send buffer full",
  });
  assert.ok(outcomes.includes("client_buffer_overflow"));
  assert.equal(sessions.length, 1);
  assert.equal(sessions[0][1], "client_buffer_overflow");
});

test("gateway websocket proxy refunds its byte budget after ordered sends", async () => {
  const upstream = new FakeWebSocket("upstream");
  let buffered = 0;
  const response = proxyGatewayWebSocket(
    websocketResponse(upstream),
    async () => { throw new Error("not used"); },
    null,
    { adjustBufferedMessages: (/** @type {number} */ delta) => { buffered += delta; } }
  );
  const downstream = /** @type {any} */ (lastPair)[1];
  const first = new ArrayBuffer(16 * 1024 * 1024);
  const second = new ArrayBuffer(16 * 1024 * 1024);
  downstream.dispatch("message", { data: first });
  downstream.dispatch("message", { data: second });
  assert.equal(buffered, 2);
  assert.equal(responseWebSocket(response).closed, null);
  await waitFor(() => buffered === 0);
  assert.equal(upstream.sent[0], first);
  assert.equal(upstream.sent[1], second);
  upstream.sent.length = 0;

  const full = new ArrayBuffer(32 * 1024 * 1024);
  downstream.dispatch("message", { data: full });
  await waitFor(() => buffered === 0);
  assert.equal(upstream.sent[0], full);
  assert.equal(responseWebSocket(response).closed, null);
  downstream.dispatch("close", { code: 1000, reason: "done" });
  assert.equal(buffered, 0);
});

test("gateway websocket forwards long downstream text without encoding when its UTF-8 upper bound fits", async () => {
  const upstream = new FakeWebSocket("upstream");
  const response = proxyGatewayWebSocket(
    websocketResponse(upstream),
    async () => { throw new Error("not used"); },
    null
  );
  const downstream = /** @type {FakeWebSocket} */ (/** @type {any} */ (lastPair)[1]);
  downstream.autoDrain = false;
  const cap = 32 * 1024 * 1024;
  const frames = [
    "a".repeat(1024),
    "\u4e2d".repeat(1024),
    "\ud83d\ude00".repeat(512),
    "\ud800".repeat(1024),
  ];
  let encodes = 0;
  let sent = 0;
  await withMockedProperty(TextEncoder.prototype, "encode", () => {
    encodes += 1;
    throw new Error("safe upper-bound admission must not encode text");
  }, () => {
    for (const data of frames) {
      for (const bufferedBytes of [0, cap - 3 * data.length]) {
        downstream.bufferedAmount = bufferedBytes;
        upstream.dispatch("message", { data });
        sent += 1;
        assert.equal(responseWebSocket(response).sent.length, sent);
        assert.equal(responseWebSocket(response).sent.at(-1), data);
        assert.equal(downstream.bufferedAmount, bufferedBytes + Buffer.byteLength(data));
        assert.equal(responseWebSocket(response).closed, null);
      }
    }
  });
  assert.equal(encodes, 0);
  downstream.dispatch("close", { code: 1000, reason: "done" });
});

test("gateway websocket measures long downstream text exactly near the cap and in overflow logs", async () => {
  for (const data of ["a".repeat(1024), "a\u4e2d\ud83d\ude00\ud800".repeat(128)]) {
    const upstream = new FakeWebSocket("upstream");
    /** @type {Array<{ level: string, event: string, fields: Record<string, unknown> }>} */
    const events = [];
    const response = proxyGatewayWebSocket(
      websocketResponse(upstream),
      async () => { throw new Error("not used"); },
      null,
      {
        recordEvent: (/** @type {string} */ level, /** @type {string} */ event, /** @type {Record<string, unknown>} */ fields) => {
          events.push({ level, event, fields });
        },
      }
    );
    const downstream = /** @type {FakeWebSocket} */ (/** @type {any} */ (lastPair)[1]);
    downstream.autoDrain = false;
    const cap = 32 * 1024 * 1024;
    const bytes = Buffer.byteLength(data);
    downstream.bufferedAmount = cap - bytes;
    const originalEncode = TextEncoder.prototype.encode;
    let frameEncodes = 0;
    await withMockedProperty(TextEncoder.prototype, "encode", /** @this {TextEncoder} */ function (/** @type {string} */ value) {
      if (value === data) frameEncodes += 1;
      return Reflect.apply(originalEncode, this, [value]);
    }, () => {
      upstream.dispatch("message", { data });
      assert.equal(frameEncodes, 1);
      assert.equal(downstream.bufferedAmount, cap);
      assert.equal(responseWebSocket(response).closed, null);
      downstream.drain(bytes - 1);
      upstream.dispatch("message", { data });
      assert.equal(frameEncodes, 2);
    });
    assert.deepEqual(responseWebSocket(response).sent, [data]);
    assert.equal(downstream.bufferedAmount, cap - bytes + 1);
    assert.deepEqual(responseWebSocket(response).closed, { code: 1013, reason: "websocket send buffer full" });
    assert.deepEqual(upstream.closed, responseWebSocket(response).closed);
    assert.deepEqual(events, [{
      level: "warn",
      event: "websocket_outgoing_buffer_overflow",
      fields: { destination: "downstream", buffered_bytes: cap - bytes + 1, frame_bytes: bytes },
    }]);
  }
});

for (const destination of ["upstream", "downstream"]) {
  test(`gateway websocket bounds the native ${destination} queue independently and releases on overflow`, async () => {
    const upstream = new FakeWebSocket("upstream");
    const cap = 32 * 1024 * 1024;
    let connects = 0;
    let buffered = 0;
    let active = 0;
    let unregistered = 0;
    /** @type {string[]} */
    const outcomes = [];
    /** @type {string[]} */
    const sessions = [];
    /** @type {Array<{ event: string, fields: Record<string, unknown> }>} */
    const events = [];
    const response = proxyGatewayWebSocket(
      websocketResponse(upstream),
      async () => { connects += 1; throw new Error("must not reconnect"); },
      (/** @type {string} */ outcome) => outcomes.push(outcome),
      {
        adjustBufferedMessages: (/** @type {number} */ delta) => { buffered += delta; },
        adjustConnections: (/** @type {string} */ state, /** @type {number} */ delta) => {
          if (state === "active") active += delta;
        },
        recordEvent: (/** @type {string} */ _level, /** @type {string} */ event, /** @type {Record<string, unknown>} */ fields) => {
          events.push({ event, fields });
        },
        recordSessionLifetime: (/** @type {number} */ _ms, /** @type {string} */ outcome) => sessions.push(outcome),
      },
      { registerLifecycle: () => () => { unregistered += 1; } }
    );
    const downstream = /** @type {any} */ (lastPair)[1];
    const target = destination === "upstream" ? upstream : downstream;
    const source = destination === "upstream" ? downstream : upstream;
    const sent = destination === "upstream" ? upstream.sent : responseWebSocket(response).sent;
    target.autoDrain = false;
    const binary = new ArrayBuffer(cap - 3);

    for (let cycle = 0; cycle < 2; cycle += 1) {
      source.dispatch("message", { data: binary });
      await waitFor(() => sent.length === cycle * 2 + 1);
      source.dispatch("message", { data: "\u4e2d" });
      await waitFor(() => sent.length === cycle * 2 + 2 && buffered === 0);
      assert.equal(target.bufferedAmount, cap);
      assert.equal(responseWebSocket(response).closed, null);
      if (cycle === 0) target.drain();
    }
    // A full native queue does not consume the other destination's budget.
    target.dispatch("message", { data: "opposite" });
    await waitFor(() => buffered === 0);
    assert.equal(responseWebSocket(response).closed, null);
    assert.equal(target.bufferedAmount, cap);

    target.drain(1);
    if (destination === "downstream") downstream.dispatch("message", { data: "pending" });
    source.dispatch("message", { data: "\u00e9" });
    if (destination === "upstream") downstream.dispatch("message", { data: "pending" });
    await waitFor(() => responseWebSocket(response).closed !== null);
    assert.equal(sent.length, 4, "the one-byte overshoot and queued tail must not be sent");
    assert.equal(target.bufferedAmount, cap - 1);
    const closed = { code: 1013, reason: "websocket send buffer full" };
    assert.deepEqual(upstream.closed, closed);
    assert.deepEqual(responseWebSocket(response).closed, closed);
    assert.deepEqual(events, [{
      event: "websocket_outgoing_buffer_overflow",
      fields: { destination, buffered_bytes: cap - 1, frame_bytes: 2 },
    }]);
    assert.deepEqual(outcomes, ["established", "outgoing_buffer_overflow"]);
    assert.deepEqual(sessions, ["outgoing_buffer_overflow"]);
    assert.equal(buffered, 0);
    assert.equal(active, 0);
    assert.equal(unregistered, 1);

    upstream.dispatch("error");
    upstream.dispatch("close", { code: 1011, reason: "late failure" });
    downstream.dispatch("close", closed);
    source.dispatch("message", { data: "after-close" });
    await delay(120);
    assert.equal(connects, 0);
    assert.equal(sent.length, 4);
    assert.equal(sessions.length, 1);
    assert.equal(unregistered, 1);
    assert.equal(buffered, 0);
    assert.equal(upstream.closeCalls.length, 1);
  });
}

for (const failure of ["close", "send"]) {
  test(`gateway websocket checks the replacement native queue after an upstream ${failure} failure`, async () => {
    const upstream = new FakeWebSocket("upstream");
    const replacement = new FakeWebSocket("replacement");
    replacement.bufferedAmount = 32 * 1024 * 1024 - 2;
    let connects = 0;
    let buffered = 0;
    /** @type {string[]} */
    const outcomes = [];
    const response = proxyGatewayWebSocket(
      websocketResponse(upstream),
      async () => { connects += 1; return websocketResponse(replacement); },
      (/** @type {string} */ outcome) => outcomes.push(outcome),
      { adjustBufferedMessages: (/** @type {number} */ delta) => { buffered += delta; } },
      { reconnectDelaysMs: [0] }
    );
    if (failure === "close") upstream.dispatch("close", { code: 1011, reason: "restart" });
    else upstream.sendError = new Error("failed write");
    const downstream = /** @type {any} */ (lastPair)[1];
    downstream.dispatch("message", { data: "\u4e2d" });
    downstream.dispatch("message", { data: "pending" });
    await waitFor(() => responseWebSocket(response).closed !== null);
    assert.deepEqual(replacement.closed, { code: 1013, reason: "websocket send buffer full" });
    assert.deepEqual(responseWebSocket(response).closed, replacement.closed);
    assert.deepEqual(replacement.sent, []);
    assert.equal(buffered, 0);
    assert.equal(outcomes.at(-1), "outgoing_buffer_overflow");
    assert.equal(outcomes.includes("reconnect_failed"), false);
    replacement.dispatch("error");
    replacement.dispatch("close", { code: 1011, reason: "late failure" });
    await delay(120);
    assert.equal(connects, 1);
    assert.equal(buffered, 0);
  });
}

test("gateway websocket proxy charges UTF-8 and in-flight bytes and drops them on overflow", async () => {
  const upstream1 = new FakeWebSocket("upstream1");
  const upstream2 = new FakeWebSocket("upstream2");
  const reconnect = Promise.withResolvers();
  let reconnectCalls = 0;
  let buffered = 0;
  /** @type {Array<{ event: string, fields: Record<string, unknown> }>} */
  const events = [];
  const response = proxyGatewayWebSocket(
    websocketResponse(upstream1),
    async () => { reconnectCalls += 1; return await reconnect.promise; },
    null,
    {
      adjustBufferedMessages: (/** @type {number} */ delta) => { buffered += delta; },
      recordEvent: (/** @type {string} */ _level, /** @type {string} */ event, /** @type {Record<string, unknown>} */ fields) => {
        events.push({ event, fields });
      },
    }
  );
  const downstream = /** @type {any} */ (lastPair)[1];
  upstream1.dispatch("close", { code: 1011, reason: "reconnect" });
  downstream.dispatch("message", { data: new ArrayBuffer(32 * 1024 * 1024 - 3) });
  await waitFor(() => reconnectCalls === 1);
  downstream.dispatch("message", { data: "\u4e2d" });
  assert.equal(responseWebSocket(response).closed, null);
  assert.equal(buffered, 2);
  downstream.dispatch("message", { data: "x" });
  assert.deepEqual(responseWebSocket(response).closed, { code: 1013, reason: "websocket send buffer full" });
  assert.equal(buffered, 0);
  assert.deepEqual(events.at(-1), {
    event: "websocket_client_buffer_overflow",
    fields: { buffered_messages: 2, buffered_bytes: 32 * 1024 * 1024 },
  });
  downstream.dispatch("message", { data: "after-close" });
  reconnect.resolve(websocketResponse(upstream2));
  await waitFor(() => upstream2.closed !== null);
  assert.equal(buffered, 0);
  assert.deepEqual(upstream2.sent, []);
  assert.equal(events.filter(({ event }) => event === "websocket_client_buffer_overflow").length, 1);
});

test("gateway websocket proxy rejects string lower bounds before encoding", async () => {
  const upstream = new FakeWebSocket("upstream");
  const response = proxyGatewayWebSocket(
    websocketResponse(upstream),
    async () => { throw new Error("not used"); },
    null
  );
  const downstream = /** @type {any} */ (lastPair)[1];
  const oversized = "x".repeat(1024 * 1024);
  const originalEncode = TextEncoder.prototype.encode;
  let encodedOversized = false;
  downstream.dispatch("message", { data: new ArrayBuffer(32 * 1024 * 1024 - 1) });
  await withMockedProperty(TextEncoder.prototype, "encode", /** @this {TextEncoder} */ function (/** @type {string} */ value) {
    if (value === oversized) encodedOversized = true;
    return Reflect.apply(originalEncode, this, [value]);
  }, () => {
    downstream.dispatch("message", { data: oversized });
  });
  assert.equal(encodedOversized, false);
  assert.equal(responseWebSocket(response).closed?.code, 1013);
  assert.deepEqual(upstream.sent, []);
});

test("gateway websocket proxy releases pending bytes on close, error, lifecycle and reconnect failure", async () => {
  for (const cause of ["close", "error", "lifecycle", "reconnect_failure"]) {
    const upstream1 = new FakeWebSocket("upstream1");
    const upstream2 = new FakeWebSocket("upstream2");
    const reconnect = Promise.withResolvers();
    let reconnectCalls = 0;
    let buffered = 0;
    /** @type {{ restart(): void, fail(): void } | undefined} */
    let lifecycle;
    proxyGatewayWebSocket(
      websocketResponse(upstream1),
      async () => { reconnectCalls += 1; return await reconnect.promise; },
      null,
      { adjustBufferedMessages: (/** @type {number} */ delta) => { buffered += delta; } },
      {
        reconnectDelaysMs: [0],
        registerLifecycle(/** @type {{ restart(): void, fail(): void }} */ handlers) {
          lifecycle = handlers;
          return () => {};
        },
      }
    );
    const downstream = /** @type {any} */ (lastPair)[1];
    upstream1.dispatch("close", { code: 1011, reason: "reconnect" });
    downstream.dispatch("message", { data: new ArrayBuffer(32 * 1024 * 1024) });
    await waitFor(() => reconnectCalls === 1);
    assert.equal(buffered, 1);
    if (cause === "lifecycle") {
      assert.ok(lifecycle);
      lifecycle.restart();
    } else if (cause === "reconnect_failure") {
      reconnect.resolve(new Response(null, { status: 503 }));
    } else {
      downstream.dispatch(cause, { code: 1000, reason: "done" });
    }
    if (cause !== "reconnect_failure") {
      assert.equal(buffered, 0, "terminal close releases without awaiting reconnect");
      reconnect.resolve(websocketResponse(upstream2));
      await waitFor(() => upstream2.closed !== null);
    }
    await waitFor(() => buffered === 0);
    assert.deepEqual(upstream2.sent, []);
  }
});

test("gateway websocket proxy reports active, detached, and buffered gauges", async () => {
  const upstream1 = new FakeWebSocket("upstream1");
  const upstream2 = new FakeWebSocket("upstream2");
  /** @type {Array<unknown[]>} */
  const adjustments = [];
  /** @type {Array<[number, string]>} */
  const sessions = [];
  const { promise: reconnecting, resolve: resolveReconnect } = Promise.withResolvers();

  proxyGatewayWebSocket(
    websocketResponse(upstream1),
    async () => await reconnecting,
    null,
    {
      adjustConnections: (/** @type {string} */ state, /** @type {number} */ delta) => adjustments.push(["connection", state, delta]),
      adjustBufferedMessages: (/** @type {number} */ delta) => adjustments.push(["buffer", delta]),
      recordSessionLifetime: (/** @type {number} */ durationMs, /** @type {string} */ outcome) => sessions.push([durationMs, outcome]),
    }
  );

  upstream1.dispatch("close", { code: 1011, reason: "runtime restart" });
  /** @type {any} */ (lastPair)[1].dispatch("message", { data: "queued" });
  resolveReconnect(websocketResponse(upstream2));
  await waitFor(() => upstream2.sent.length === 1);
  /** @type {any} */ (lastPair)[1].dispatch("close", { code: 1000, reason: "client done" });

  assert.deepEqual(adjustments, [
    ["connection", "active", 1],
    ["connection", "detached", 1],
    ["buffer", 1],
    ["connection", "detached", -1],
    ["buffer", -1],
    ["connection", "active", -1],
  ]);
  assert.equal(sessions.length, 1);
  assert.equal(sessions[0][1], "client_closed");
  assert.ok(sessions[0][0] >= 0);
});

test("gateway websocket proxy closes a late reconnect socket after client close", async () => {
  const upstream1 = new FakeWebSocket("upstream1");
  const upstream2 = new FakeWebSocket("upstream2");
  /** @type {string[]} */
  const outcomes = [];
  let reconnectCalls = 0;
  const { promise: reconnecting, resolve: resolveReconnect } = Promise.withResolvers();

  proxyGatewayWebSocket(
    websocketResponse(upstream1),
    async () => {
      reconnectCalls += 1;
      return await reconnecting;
    },
    (/** @type {string} */ outcome) => outcomes.push(outcome)
  );

  upstream1.dispatch("close", { code: 1011, reason: "runtime restart" });
  await waitFor(() => reconnectCalls === 1);
  /** @type {any} */ (lastPair)[1].dispatch("message", { data: "queued" });
  /** @type {any} */ (lastPair)[1].dispatch("close", { code: 1000, reason: "client done" });
  resolveReconnect(websocketResponse(upstream2));

  await waitFor(() => upstream2.closed !== null);
  assert.deepEqual(upstream2.acceptCalls, [undefined]);
  assert.deepEqual(upstream2.acceptBinaryTypes, ["arraybuffer"]);
  assert.deepEqual(upstream2.closed, { code: 1001, reason: "client closed" });
  assert.deepEqual(outcomes, ["established", "upstream_abnormal_close"]);
});

test("gateway websocket proxy closes when client messages exceed the reconnect buffer", async () => {
  const upstream = new FakeWebSocket("upstream");
  /** @type {string[]} */
  const outcomes = [];
  /** @type {Array<unknown[]>} */
  const adjustments = [];
  /** @type {Array<[number, string]>} */
  const sessions = [];
  /** @type {Array<{ level: string, event: string, fields: any }>} */
  const events = [];

  const response = proxyGatewayWebSocket(
    websocketResponse(upstream),
    async () => await new Promise(() => {}),
    (/** @type {string} */ outcome) => outcomes.push(outcome),
    {
      adjustConnections: (/** @type {string} */ state, /** @type {number} */ delta) => adjustments.push(["connection", state, delta]),
      adjustBufferedMessages: (/** @type {number} */ delta) => adjustments.push(["buffer", delta]),
      recordEvent: (/** @type {string} */ level, /** @type {string} */ event, /** @type {any} */ fields) => events.push({ level, event, fields }),
      recordSessionLifetime: (/** @type {number} */ durationMs, /** @type {string} */ outcome) => sessions.push([durationMs, outcome]),
    }
  );

  upstream.dispatch("close", { code: 1011, reason: "runtime restart" });
  for (let i = 0; i < 65; i += 1) {
    /** @type {any} */ (lastPair)[1].dispatch("message", { data: `queued-${i}` });
  }

  assert.deepEqual(responseWebSocket(response).closed, {
    code: 1013,
    reason: "websocket send buffer full",
  });
  assert.ok(outcomes.includes("client_buffer_overflow"));
  assert.deepEqual(adjustments.slice(-3), [
    ["connection", "active", -1],
    ["connection", "detached", -1],
    ["buffer", -64],
  ]);
  assert.equal(sessions.length, 1);
  assert.equal(sessions[0][1], "client_buffer_overflow");
  assert.ok(sessions[0][0] >= 0);
  assert.deepEqual(events, [
    {
      level: "warn",
      event: "websocket_upstream_abnormal_close",
      fields: { code: 1011, reason: "runtime restart" },
    },
    {
      level: "warn",
      event: "websocket_client_buffer_overflow",
      fields: { buffered_messages: 64, buffered_bytes: 566 },
    },
  ]);
});

test("gateway websocket proxy reports client error session lifetime", () => {
  const upstream = new FakeWebSocket("upstream");
  /** @type {Array<[number, string]>} */
  const sessions = [];
  /** @type {Array<{ level: string, event: string, fields: any }>} */
  const events = [];

  proxyGatewayWebSocket(
    websocketResponse(upstream),
    async () => {
      throw new Error("not used");
    },
    null,
    {
      recordEvent: (/** @type {string} */ level, /** @type {string} */ event, /** @type {any} */ fields) => events.push({ level, event, fields }),
      recordSessionLifetime: (/** @type {number} */ durationMs, /** @type {string} */ outcome) => sessions.push([durationMs, outcome]),
    }
  );

  const reason = "broken-client-" + "界".repeat(50);
  /** @type {any} */ (lastPair)[1].dispatch("close", { code: 1006, reason });
  /** @type {any} */ (lastPair)[1].dispatch("error");

  assert.deepEqual(/** @type {any} */ (lastPair)[1].closeCalls, [{
    code: 1011,
    reason: "broken-client-" + "界".repeat(36),
  }]);
  assert.deepEqual(upstream.closed, {
    code: 1011,
    reason: "broken-client-" + "界".repeat(36),
  });
  assert.equal(sessions.length, 1);
  assert.equal(sessions[0][1], "client_error");
  assert.ok(sessions[0][0] >= 0);
  assert.deepEqual(events, []);
});

test("gateway websocket proxy preserves a client close without a status code", () => {
  const upstream = new FakeWebSocket("upstream");
  /** @type {Array<[number, string]>} */
  const sessions = [];
  proxyGatewayWebSocket(
    websocketResponse(upstream),
    async () => {
      throw new Error("not used");
    },
    null,
    {
      recordSessionLifetime: (/** @type {number} */ durationMs, /** @type {string} */ outcome) => sessions.push([durationMs, outcome]),
    }
  );

  /** @type {any} */ (lastPair)[1].dispatch("close", { code: 1005, reason: "" });

  assert.deepEqual(upstream.closeCalls, [{ code: undefined, reason: undefined }]);
  assert.deepEqual(upstream.closed, { code: 1005, reason: "" });
  assert.equal(sessions.length, 1);
  assert.equal(sessions[0][1], "client_closed");
});

test("gateway websocket proxy reports downstream error session lifetime", () => {
  const upstream = new FakeWebSocket("upstream");
  /** @type {Array<[number, string]>} */
  const sessions = [];
  /** @type {Array<{ level: string, event: string, fields: any }>} */
  const events = [];

  proxyGatewayWebSocket(
    websocketResponse(upstream),
    async () => {
      throw new Error("not used");
    },
    null,
    {
      recordEvent: (/** @type {string} */ level, /** @type {string} */ event, /** @type {any} */ fields) => events.push({ level, event, fields }),
      recordSessionLifetime: (/** @type {number} */ durationMs, /** @type {string} */ outcome) => sessions.push([durationMs, outcome]),
    }
  );

  /** @type {any} */ (lastPair)[1].dispatch("error");

  assert.deepEqual(/** @type {any} */ (lastPair)[1].closeCalls, [{
    code: 1011,
    reason: "downstream error",
  }]);
  assert.deepEqual(upstream.closed, {
    code: 1011,
    reason: "downstream error",
  });
  assert.equal(sessions.length, 1);
  assert.equal(sessions[0][1], "downstream_error");
  assert.ok(sessions[0][0] >= 0);
  assert.deepEqual(events, [{
    level: "warn",
    event: "websocket_downstream_error",
    fields: {},
  }]);
});

test("gateway websocket proxy propagates normal upstream close", async () => {
  const upstream = new FakeWebSocket("upstream");
  /** @type {Array<unknown[]>} */
  const adjustments = [];
  /** @type {Array<[number, string]>} */
  const sessions = [];
  let lifecycleChecks = 0;
  const response = proxyGatewayWebSocket(
    websocketResponse(upstream),
    async () => {
      throw new Error("not used");
    },
    null,
    {
      adjustConnections: (/** @type {string} */ state, /** @type {number} */ delta) => adjustments.push(["connection", state, delta]),
      recordSessionLifetime: (/** @type {number} */ durationMs, /** @type {string} */ outcome) => sessions.push([durationMs, outcome]),
    },
    {
      async checkLifecycle() {
        lifecycleChecks += 1;
        return "continue";
      },
    }
  );

  await waitFor(() => upstream.accepted);
  upstream.dispatch("close", { code: 1000, reason: "done" });

  assert.deepEqual(upstream.closed, { code: 1000, reason: "done" });
  assert.deepEqual(responseWebSocket(response).closed, { code: 1000, reason: "done" });
  assert.deepEqual(adjustments, [
    ["connection", "active", 1],
    ["connection", "active", -1],
  ]);
  assert.equal(sessions.length, 1);
  assert.equal(sessions[0][1], "upstream_normal_close");
  assert.ok(sessions[0][0] >= 0);
  assert.equal(lifecycleChecks, 1);
});

test("gateway websocket proxy propagates an application-terminal upstream close", async () => {
  const upstream = new FakeWebSocket("upstream");
  /** @type {string[]} */
  const outcomes = [];
  /** @type {Array<[number, string]>} */
  const sessions = [];
  let reconnectCalls = 0;
  const response = proxyGatewayWebSocket(
    websocketResponse(upstream),
    async () => {
      reconnectCalls += 1;
      throw new Error("must not reconnect");
    },
    (/** @type {string} */ outcome) => outcomes.push(outcome),
    {
      recordSessionLifetime: (/** @type {number} */ durationMs, /** @type {string} */ outcome) =>
        sessions.push([durationMs, outcome]),
    }
  );

  upstream.dispatch("close", { code: 1008, reason: "policy rejected" });

  assert.deepEqual(responseWebSocket(response).closed, {
    code: 1008,
    reason: "policy rejected",
  });
  assert.equal(reconnectCalls, 0);
  assert.deepEqual(outcomes, ["established"]);
  assert.equal(sessions.length, 1);
  assert.equal(sessions[0][1], "upstream_terminal_close");
});

test("gateway websocket proxy terminates a non-resumable session after backend loss", () => {
  const upstream = new FakeWebSocket("upstream");
  /** @type {string[]} */
  const outcomes = [];
  let reconnectCalls = 0;
  const response = proxyGatewayWebSocket(
    websocketResponse(upstream, {
      "x-wdl-websocket-reconnect-policy": "disabled",
      "x-request-id": "rid-non-resumable",
    }),
    async () => {
      reconnectCalls += 1;
      throw new Error("must not reconnect");
    },
    (/** @type {string} */ outcome) => outcomes.push(outcome)
  );

  assert.equal(response.headers.get("x-wdl-websocket-reconnect-policy"), null);
  assert.equal(response.headers.get("x-request-id"), "rid-non-resumable");
  upstream.dispatch("close", { code: 1011, reason: "runtime restart" });

  assert.deepEqual(responseWebSocket(response).closed, {
    code: 1012,
    reason: "service restart",
  });
  assert.equal(reconnectCalls, 0);
  assert.deepEqual(outcomes, [
    "established",
    "upstream_abnormal_close",
    "reconnect_suppressed",
  ]);
});

test("gateway websocket proxy does not reconnect a non-resumable session after send failure", async () => {
  const upstream = new FakeWebSocket("upstream");
  upstream.sendError = new Error("write failed");
  /** @type {string[]} */
  const outcomes = [];
  let reconnectCalls = 0;
  const response = proxyGatewayWebSocket(
    websocketResponse(upstream, {
      "x-wdl-websocket-reconnect-policy": "disabled",
    }),
    async () => {
      reconnectCalls += 1;
      throw new Error("must not reconnect");
    },
    (/** @type {string} */ outcome) => outcomes.push(outcome)
  );

  /** @type {any} */ (lastPair)[1].dispatch("message", { data: "cannot-send" });
  await waitFor(() => responseWebSocket(response).closed !== null);

  assert.deepEqual(responseWebSocket(response).closed, {
    code: 1012,
    reason: "service restart",
  });
  assert.deepEqual(upstream.closed, {
    code: 1012,
    reason: "service restart",
  });
  assert.equal(reconnectCalls, 0);
  assert.deepEqual(outcomes, ["established", "reconnect_suppressed"]);
});

test("gateway websocket proxy propagates an upstream close without a status code", () => {
  const upstream = new FakeWebSocket("upstream");
  /** @type {string[]} */
  const outcomes = [];
  /** @type {Array<[number, string]>} */
  const sessions = [];
  const response = proxyGatewayWebSocket(
    websocketResponse(upstream),
    async () => {
      throw new Error("not used");
    },
    (/** @type {string} */ outcome) => outcomes.push(outcome),
    {
      recordSessionLifetime: (/** @type {number} */ durationMs, /** @type {string} */ outcome) => sessions.push([durationMs, outcome]),
    }
  );

  upstream.dispatch("close", { code: 1005, reason: "" });

  assert.deepEqual(/** @type {any} */ (lastPair)[1].closeCalls, [{
    code: undefined,
    reason: undefined,
  }]);
  assert.deepEqual(responseWebSocket(response).closed, { code: 1005, reason: "" });
  assert.deepEqual(outcomes, ["established"]);
  assert.equal(sessions.length, 1);
  assert.equal(sessions[0][1], "upstream_normal_close");
});
