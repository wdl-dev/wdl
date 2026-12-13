const moduleClock = {
  dateNow: Date.now(),
  dateValue: new Date().valueOf(),
  performanceNow: performance.now(),
};

async function tracingProbe(ctx, request) {
  const previousSpan = ctx.tracing.getActiveSpan();
  const span = ctx.tracing.startSpan("wdl-workerd-compat-probe");
  const setAttributeChained = span.setAttribute("probe", "one") === span;
  const setAttributesChained = span.setAttributes({ second: 2, omitted: undefined }) === span;
  const arrayAttributesChained = span.setAttributes({ tags: ["one", "two"], counts: [1, 2] }) === span;
  const startSpanPreservesActive = ctx.tracing.getActiveSpan() === previousSpan;
  // The attached buffered tail enables per-invocation ids; WDL never exports spans.
  const startedContext = span.spanContext();
  const invocationContext = previousSpan ? previousSpan.spanContext() : null;
  const linksChained = span.addLink({ context: startedContext }) === span &&
    span.addLinks([{ context: startedContext, attributes: { source: "probe" } }]) === span;
  const updateNameChained = span.updateName("wdl-workerd-compat-renamed") === span;
  const setStatusChained = span.setStatus({ code: "ok" }) === span &&
    span.setStatus({ code: "error", message: "workerd compatibility status" }) === span;
  let invalidStatusError = null;
  try {
    span.setStatus({ code: "invalid" });
  } catch (error) {
    invalidStatusError = error.name;
  }
  let callbackPromise;
  const activated = ctx.tracing.withActiveSpan(span, (first, second) => {
    callbackPromise = (async () => {
      const beforeAwait = ctx.tracing.getActiveSpan() === span;
      await Promise.resolve();
      return { arguments: [first, second], beforeAwait, afterAwait: ctx.tracing.getActiveSpan() === span };
    })();
    return callbackPromise;
  }, "first", 2);
  const promiseIdentityPreserved = activated === callbackPromise;
  const callerRestoredWhilePending = ctx.tracing.getActiveSpan() === previousSpan;
  const activation = await activated;
  const callerRestoredAfterAwait = ctx.tracing.getActiveSpan() === previousSpan;
  const failure = new Error("workerd compatibility span activation");
  let thrownErrorPreserved = false;
  try {
    ctx.tracing.withActiveSpan(span, () => { throw failure; });
  } catch (error) {
    thrownErrorPreserved = error === failure;
  }
  const callerRestoredAfterThrow = ctx.tracing.getActiveSpan() === previousSpan;
  span.end();
  const endedSpanActive = ctx.tracing.withActiveSpan(span, () => ctx.tracing.getActiveSpan() === span);
  const endedSpanChained = span.updateName("wdl-workerd-compat-ended") === span &&
    span.setStatus({ code: "unset" }) === span;
  const endedContext = span.spanContext();
  const validId = (value, length) => typeof value === "string" &&
    new RegExp(`^[0-9a-f]{${length}}$`).test(value) && !/^0+$/.test(value);
  const spanContext = {
    validIds: [startedContext, invocationContext].every((context) => context !== null &&
      validId(context.traceId, 32) && validId(context.spanId, 16)),
    sharedTrace: startedContext.traceId === invocationContext?.traceId,
    distinctSpans: startedContext.spanId !== invocationContext?.spanId,
    stableAfterEnd: JSON.stringify(endedContext) === JSON.stringify(startedContext),
    traceFlags: [startedContext.traceFlags, invocationContext?.traceFlags],
    // An inbound W3C traceparent must not choose the invocation's trace id.
    inboundTraceIgnored: !request.headers.get("traceparent")?.includes(startedContext.traceId),
  };

  const pending = ctx.tracing.startActiveSpan("wdl-workerd-compat-active", async (activeSpan) => {
    try {
      const beforeAwait = ctx.tracing.getActiveSpan() === activeSpan;
      await Promise.resolve();
      const afterAwait = ctx.tracing.getActiveSpan() === activeSpan;

      // Fixed, bounded inputs probe acceptance, not exported exception payloads.
      const handledError = new Error("workerd compatibility handled error");
      handledError.stack = "Error: workerd compatibility handled error";
      let errorReturnedVoid = false;
      try {
        throw handledError;
      } catch (error) {
        errorReturnedVoid = activeSpan.recordException(error) === undefined;
      }
      const stringReturnedVoid = activeSpan.recordException("workerd compatibility string") === undefined;
      const codeZeroReturnedVoid = activeSpan.recordException({ code: 0 }) === undefined;
      return {
        beforeAwait,
        afterAwait,
        recordException: { errorReturnedVoid, stringReturnedVoid, codeZeroReturnedVoid },
      };
    } finally {
      activeSpan.end();
    }
  });
  const callerPreservedWhilePending = ctx.tracing.getActiveSpan() === previousSpan;
  const activeSpanResult = await pending;
  return {
    invocationSpanPresent: previousSpan !== undefined,
    startSpanType: typeof ctx.tracing.startSpan,
    setAttributeChained,
    setAttributesChained,
    arrayAttributesChained,
    linksChained,
    startSpanPreservesActive,
    updateNameChained,
    setStatusChained,
    invalidStatusError,
    endedSpanChained,
    spanContext,
    withActiveSpan: {
      ...activation,
      promiseIdentityPreserved,
      callerRestoredWhilePending,
      callerRestoredAfterAwait,
      thrownErrorPreserved,
      callerRestoredAfterThrow,
      endedSpanActive,
    },
    activeSpan: {
      ...activeSpanResult,
      callerPreservedWhilePending,
      callerRestoredAfterAwait: ctx.tracing.getActiveSpan() === previousSpan,
    },
  };
}

function listenerExceptionProbe(target, type, dispatch) {
  const listenerError = new Error(`workerd compatibility ${type} listener`);
  const listeners = [];
  const reports = [];
  target.addEventListener(type, () => {
    listeners.push("first");
    throw listenerError;
  });
  target.addEventListener(type, () => {
    listeners.push("second");
  });
  const onError = (event) => {
    reports.push(event.error === listenerError);
    if (event.error === listenerError) event.preventDefault();
  };
  let threw = false;
  let caughtSameError = false;
  let dispatchResult = null;
  // Reporting is synchronous; never retain this global listener across an await.
  globalThis.addEventListener("error", onError);
  try {
    dispatchResult = dispatch() ?? null;
  } catch (error) {
    threw = true;
    caughtSameError = error === listenerError;
  } finally {
    globalThis.removeEventListener("error", onError);
  }
  return { listeners, reports, threw, caughtSameError, dispatchResult };
}

function listenerExceptionsProbe() {
  const target = new EventTarget();
  const eventTarget = listenerExceptionProbe(
    target, "probe", () => target.dispatchEvent(new Event("probe"))
  );
  const controller = new AbortController();
  const reason = new Error("workerd compatibility abort reason");
  const abortSignal = listenerExceptionProbe(
    controller.signal, "abort", () => controller.abort(reason)
  );
  return {
    eventTarget,
    abortSignal: {
      ...abortSignal,
      aborted: controller.signal.aborted,
      reasonPreserved: controller.signal.reason === reason,
    },
  };
}

async function byobProbe() {
  const stream = new ReadableStream({
    type: "bytes",
    start(controller) {
      controller.enqueue(Uint8Array.of(1, 2, 3, 4));
      controller.close();
    },
  });
  const reader = stream.getReader({ mode: "byob" });
  const first = await reader.read(new Uint8Array(8));
  const final = await reader.read(new Uint8Array(8));
  return {
    firstDone: first.done,
    firstBytes: Array.from(first.value),
    finalDone: final.done,
    finalBytes: Array.from(final.value),
  };
}

async function pipeBackwardPropagationProbe() {
  const failure = new Error("workerd compatibility destination failure");
  let destinationController;
  let canceledWithFailure = false;
  const destination = new WritableStream({
    start(controller) {
      destinationController = controller;
    },
  });
  const source = new ReadableStream({
    pull() {
      destinationController.error(failure);
    },
    cancel(reason) {
      canceledWithFailure = reason === failure;
    },
  }, { highWaterMark: 0 });
  const outcome = await source.pipeTo(destination).then(
    () => "fulfilled",
    (error) => error === failure ? "destination-error" : "unexpected-error"
  );
  return {
    outcome,
    canceledWithFailure,
    sourceUnlocked: !source.locked,
    destinationUnlocked: !destination.locked,
  };
}

async function cacheOptionProbe(env) {
  const result = {};
  for (const [name, options] of [
    ["noCache", { cache: "no-cache" }],
    ["noStore", { cache: "no-store" }],
    ["ttl", { cf: { cacheTtl: 300 } }],
  ]) {
    const request = new Request("https://cache-option.test/?cacheOptionEcho", options);
    const response = await env.CACHE_TARGET.fetch(request);
    result[name] = await response.json();
  }
  return result;
}

async function htmlRewriterProbe() {
  let uppercaseAttributeMatches = 0;
  const response = new HTMLRewriter()
    .on("[HREF]", {
      element() {
        uppercaseAttributeMatches += 1;
      },
    })
    .transform(new Response('<a href="/">link</a>'));
  await response.text();
  return { uppercaseAttributeMatches };
}

async function modernCryptoProbe() {
  if (typeof crypto.subtle.encapsulateBits !== "function") return { enabled: false };
  const kem = await crypto.subtle.generateKey("ML-KEM-768", false, [
    "encapsulateBits", "decapsulateBits",
  ]);
  const encapsulated = await crypto.subtle.encapsulateBits("ML-KEM-768", kem.publicKey);
  const decoded = await crypto.subtle.decapsulateBits(
    "ML-KEM-768", kem.privateKey, encapsulated.ciphertext
  );
  const expected = new Uint8Array(encapsulated.sharedKey);
  const actual = new Uint8Array(decoded);
  const signing = await crypto.subtle.generateKey("ML-DSA-44", false, ["sign", "verify"]);
  const message = new TextEncoder().encode("workerd compatibility");
  const signature = await crypto.subtle.sign("ML-DSA-44", signing.privateKey, message);
  return {
    enabled: true,
    sharedKeyMatches: expected.length > 0 && actual.length === expected.length &&
      actual.every((byte, index) => byte === expected[index]),
    signatureVerified: await crypto.subtle.verify("ML-DSA-44", signing.publicKey, signature, message),
    xofBytes: await Promise.all(["cSHAKE256", "TurboSHAKE256"].map(async (name) =>
      (await crypto.subtle.digest({ name, outputLength: 256 }, message)).byteLength
    )),
  };
}

function pendingInternalByobResponse(request, mode) {
  if (!request.body) throw new TypeError("request body is required");
  const reader = request.body.getReader({ mode: "byob" });
  const buffer = new ArrayBuffer(16, { maxByteLength: 16 });
  const view = new Uint8Array(buffer, 4, 8);
  const pending = reader.read(view);
  let transferredByteLength = null;
  if (mode === "resize") {
    buffer.resize(6);
  } else if (mode === "transfer") {
    const transferred = structuredClone(buffer, { transfer: [buffer] });
    transferredByteLength = transferred.byteLength;
  } else {
    throw new TypeError("unsupported pending BYOB probe mode");
  }
  const body = new ReadableStream({
    async start(controller) {
      try {
        const result = await pending;
        controller.enqueue(new TextEncoder().encode(JSON.stringify({
          done: result.done,
          bytes: Array.from(result.value),
          resultByteOffset: result.value.byteOffset,
          resultBufferByteLength: result.value.buffer.byteLength,
          originalBufferByteLength: buffer.byteLength,
          transferredByteLength,
        })));
        controller.close();
      } catch (error) {
        controller.error(error);
      }
    },
  });
  return new Response(body, {
    headers: {
      "content-type": "application/json",
      "x-byob-read-pending": "1",
    },
  });
}

export default {
  async fetch(request, env, ctx) {
    const url = new URL(request.url);
    if (url.searchParams.has("modernCrypto")) return Response.json(await modernCryptoProbe());
    if (url.searchParams.has("pipeBackwardPropagation")) {
      return Response.json(await pipeBackwardPropagationProbe());
    }
    if (url.searchParams.has("cacheOption")) return Response.json(await cacheOptionProbe(env));
    if (url.searchParams.has("cacheOptionEcho")) {
      const cf = request.cf ?? {};
      return Response.json({
        cacheControl: cf.cacheControl ?? null,
        cacheForceRevalidate: cf.cacheForceRevalidate ?? null,
        cacheTtl: cf.cacheTtl ?? null,
        cacheLevel: cf.cacheLevel ?? null,
      });
    }
    const pendingByobMode = url.searchParams.get("pendingByob");
    if (pendingByobMode) {
      return pendingInternalByobResponse(request, pendingByobMode);
    }
    if (url.searchParams.get("abort") === "1") {
      ctx.abort(new Error("workerd compatibility abort probe"));
      return new Response("unreachable");
    }

    const tracing = await tracingProbe(ctx, request);
    const iterator = Reflect.get(globalThis, "Iterator");

    return Response.json({
      moduleClock,
      requestClock: {
        dateNow: Date.now(),
        dateValue: new Date().valueOf(),
        performanceNow: performance.now(),
      },
      abortType: typeof ctx.abort,
      tracing,
      listenerExceptions: listenerExceptionsProbe(),
      htmlRewriter: await htmlRewriterProbe(),
      byob: await byobProbe(),
      iteratorHelpers: {
        zip: Array.from(iterator.zip([[1, 2], ["a", "b"]])),
        zipKeyed: Array.from(iterator.zipKeyed({ left: [1, 2], right: ["a", "b"] })),
      },
      importMetaPathHelpers: {
        dirname: typeof Reflect.get(import.meta, "dirname"),
        filename: typeof Reflect.get(import.meta, "filename"),
      },
      nodeGlobals: {
        Buffer: typeof Buffer,
        process: typeof process,
        global: typeof global,
        setImmediate: typeof setImmediate,
      },
      urlParsing: {
        nonUts46XnLabel: new URL("https://XN--pokxncvks/").hostname,
      },
    });
  },
};
