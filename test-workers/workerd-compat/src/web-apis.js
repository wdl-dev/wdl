async function bytesProbe() {
  const body = new Blob(["web-brotli-round-trip"]);
  const decompressed = body.stream()
    .pipeThrough(new CompressionStream("brotli"))
    .pipeThrough(new DecompressionStream("brotli"));
  const request = new Request("https://probe.test/", { method: "POST", body: "retained" });
  let invalidGet;
  try {
    new Request(request, { method: "GET" });
  } catch (error) {
    invalidGet = error.name;
  }
  const bytes = new Uint8Array(9).fill(1);
  const encoded = new TextEncoder().encodeInto("a\u20ac\ud800!", bytes.subarray(1, 8));
  return {
    encoded, bytes: [...bytes],
    brotli: await new Response(decompressed).text(),
    blobEndings: await new Blob(["a\r\nb\r", Uint8Array.of(13)], { endings: "native" }).text(),
    fileEndings: await new File(["a\r\nb"], "probe.txt", { endings: "transparent" }).text(),
    invalidMime: new Blob(["x"], { type: "text/\x7fplain" }).type,
    invalidGet,
    originalBody: await request.text(),
  };
}

async function eventsProbe() {
  const error = new Error("reportError probe");
  const reports = [];
  const onError = (event) => {
    if (event.error !== error && event.error !== error.message) return;
    reports.push({ type: typeof event.error, filename: event.filename });
    event.preventDefault();
  };
  globalThis.addEventListener("error", onError);
  try {
    reportError(error);
    // A string has no stack, so workerd must locate the caller outside its bootstrap.
    reportError(error.message);
  } finally {
    globalThis.removeEventListener("error", onError);
  }

  const target = new EventTarget();
  let calls = 0;
  const listener = () => { calls++; };
  target.addEventListener("probe", listener, true);
  target.removeEventListener("probe", listener, false);
  target.dispatchEvent(new Event("probe"));
  target.removeEventListener("probe", listener, true);
  target.dispatchEvent(new Event("probe"));

  const channel = new MessageChannel();
  const message = new Promise((resolve) => { channel.port2.onmessage = (event) => resolve(event.data); });
  channel.port1.postMessage({ value: 42 });
  const channelValue = await message;
  channel.port1.close();
  channel.port2.close();

  const encoder = new TextEncoder();
  const source = EventSource.from(new ReadableStream({
    start(controller) {
      controller.enqueue(Uint8Array.of(0xef));
      controller.enqueue(Uint8Array.of(0xbb, 0xbf));
      controller.enqueue(encoder.encode("event:\r"));
      controller.enqueue(encoder.encode("\ndata: first\r\n\r\ndata:\n\n"));
      controller.close();
    },
  }));
  let timer;
  try {
    const events = await new Promise((resolve, reject) => {
      const received = [];
      timer = setTimeout(() => reject(new Error("EventSource probe timed out")), 5000);
      source.onmessage = (event) => {
        received.push(event.data);
        if (received.length === 2) resolve(received);
      };
      source.onerror = () => reject(new Error("EventSource ended before both messages"));
    });
    return { captureCalls: calls, channelValue, events, reports, reportArity: reportError.length };
  } finally {
    clearTimeout(timer);
    source.close();
  }
}

async function websocketProbe() {
  const [sender, receiver] = Object.values(new WebSocketPair());
  sender.accept();
  receiver.accept();
  receiver.binaryType = "arraybuffer";
  let timer;
  try {
    const received = new Promise((resolve, reject) => {
      const messages = [];
      timer = setTimeout(() => reject(new Error("WebSocket probe timed out")), 5000);
      receiver.onmessage = (event) => {
        messages.push(typeof event.data === "string" ? event.data : [...new Uint8Array(event.data)]);
        if (messages.length === 2) resolve(messages);
      };
    });
    sender.send(new Blob([Uint8Array.of(1, 0, 255)]));
    sender.send("A\u20ac");
    const buffered = sender.bufferedAmount;
    return { messages: await received, buffered, handlers: receiver.onmessage !== null };
  } finally {
    clearTimeout(timer);
    sender.close();
    receiver.close();
  }
}

async function cloneProbe() {
  const bytes = Uint8Array.of(1, 0, 255);
  const clone = structuredClone(bytes, { transfer: new Set([bytes.buffer]) });
  let invalidTransfer;
  try {
    structuredClone(clone, { transfer: [clone.buffer, 42] });
  } catch (error) {
    invalidTransfer = error.name;
  }
  const reason = new DOMException("stop", "AbortError");
  reason.note = "custom";
  const error = structuredClone(reason);
  const limit = structuredClone(new QuotaExceededError("limit", { quota: 80, requested: 100 }));
  const sameReason = await scheduler.wait(0, { signal: AbortSignal.abort(reason) })
    .then(() => false, (err) => err === reason);
  return {
    sourceLength: bytes.byteLength, clone: [...clone], invalidTransfer,
    error: [Error.isError(error), error.name, error.message, error.code, error.note],
    limit: [Error.isError(limit), limit.name, limit.quota, limit.requested],
    sameReason,
  };
}

function timingProbe() {
  const detail = { values: [1] };
  try {
    const mark = performance.mark("probe-end", { startTime: 12, detail });
    const measure = performance.measure("probe-measure", undefined, "probe-end");
    detail.values.push(2);
    return { detail: mark.detail, duration: measure.duration, timeOrigin: performance.timeOrigin };
  } finally {
    performance.clearMarks("probe-end");
    performance.clearMeasures("probe-measure");
  }
}

async function cryptoProbe() {
  const key = await crypto.subtle.generateKey("Ed25519", true, ["sign", "verify"]);
  const data = Uint8Array.of(1, 2, 3);
  const signature = await crypto.subtle.sign("Ed25519", key.privateKey, data);
  const jwk = await crypto.subtle.exportKey("jwk", key.publicKey);
  const imported = await crypto.subtle.importKey("jwk", { ...jwk, alg: "Ed25519" }, "Ed25519", false, ["verify"]);
  let shortSignature;
  try {
    shortSignature = await crypto.subtle.verify("Ed25519", imported, new Uint8Array(63), data);
  } catch (error) {
    shortSignature = error.name;
  }
  return { verified: await crypto.subtle.verify("Ed25519", imported, signature, data), shortSignature };
}

async function jwkCurveProbe() {
  const algorithm = { name: "ECDSA", namedCurve: "P-256" };
  const pair = await crypto.subtle.generateKey(algorithm, true, ["sign", "verify"]);
  const jwk = await crypto.subtle.exportKey("jwk", pair.publicKey);
  const read = (key) => crypto.subtle.importKey("jwk", key, algorithm, false, ["verify"]);
  const valid = await read(jwk);
  try {
    await read({ ...jwk, crv: "P-384" });
    return { curve: valid.algorithm.namedCurve, mismatch: "accepted" };
  } catch (error) {
    return { curve: valid.algorithm.namedCurve, mismatch: error.name };
  }
}

export default {
  async fetch(request) {
    switch (new URL(request.url).pathname) {
      case "/bytes": return Response.json(await bytesProbe());
      case "/events": return Response.json(await eventsProbe());
      case "/websocket": return Response.json(await websocketProbe());
      case "/clone": return Response.json(await cloneProbe());
      case "/timing": return Response.json(timingProbe());
      case "/crypto": return Response.json(await cryptoProbe());
      case "/jwk": return Response.json(await jwkCurveProbe());
      default: return new Response(null, { status: 404 });
    }
  },
};
