function temporalProbe() {
  const type = typeof Temporal;
  if (type === "undefined") return { type };
  return {
    type,
    nextDate: Temporal.PlainDate.from("2024-02-28").add({ days: 2 }).toString(),
    utc: Temporal.Instant.from("2024-02-29T23:30:00Z")
      .toZonedDateTimeISO("UTC").add({ hours: 1 }).toString(),
  };
}

function errorDetails(fn) {
  try {
    fn();
    return null;
  } catch ({ name, code, input, base }) {
    return { name, code, input, base };
  }
}

function urlErrors() {
  const url = new URL("https://probe.test/");
  return {
    invalidBase: errorDetails(() => new URL("/path", "bad")),
    invalidHref: errorDetails(() => { url.href = "bad"; }),
    invalidTuple: errorDetails(() => new URLSearchParams([["key"]])),
  };
}

function lockedBodyError(construct) {
  const body = new ReadableStream();
  const reader = body.getReader();
  try {
    return errorDetails(() => construct(body))?.name;
  } finally {
    reader.releaseLock();
  }
}

function responseProbe() {
  return {
    statusText: {
      default: new Response(null).statusText,
      notFound: new Response(null, { status: 404 }).statusText,
      custom: new Response(null, { statusText: "Fixture\tOK" }).statusText,
      cr: errorDetails(() => new Response(null, { statusText: "a\rb" }))?.name,
      lf: errorDetails(() => new Response(null, { statusText: "a\nb" }))?.name,
    },
    lockedBody: {
      response: lockedBodyError((body) => new Response(body)),
      request: lockedBodyError((body) => new Request("https://response.test/", {
        method: "POST", body,
      })),
    },
  };
}

async function nodeProbe() {
  // These imports are only resolved by the Node-enabled deployment.
  const { createSecretKey, KeyObject, randomUUIDv7 } = await import("node:crypto");
  const { createRequire } = await import("node:module");
  const { default: process } = await import("node:process");
  const url = await import("node:url");
  const rawKey = createSecretKey(Uint8Array.of(1, 2, 3, 4, 5));
  const aesKey = await crypto.subtle.importKey(
    "raw", new Uint8Array(16), "AES-GCM", true, ["encrypt"]
  );
  const require = createRequire("/worker.js");
  const requiredProcess = require("node:process");
  return {
    rawKeyBytes: rawKey.symmetricKeySize,
    aesKeyBytes: KeyObject.from(aesKey).symmetricKeySize,
    processMatchesImport: requiredProcess === process,
    bareProcessMatchesPrefixed: require("process") === requiredProcess,
    urlPatternMatchesGlobal: url.URLPattern === URLPattern,
    uuidV7: /^[0-9a-f]{8}-[0-9a-f]{4}-7[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$/.test(randomUUIDv7()),
  };
}

async function compatibilityProbe() {
  const assert = await import("node:assert");
  const { listenerCount } = await import("node:events");
  const { crc32 } = await import("node:zlib");
  const { Buffer } = await import("node:buffer");
  const lone = "\ud800";
  function result(fn) {
    try {
      return fn() ?? "ok";
    } catch (error) {
      return error.code;
    }
  }
  return {
    blob: [...await new Blob([lone]).bytes()],
    file: [...await new File([lone], "probe").bytes()],
    crcMatchesUtf8: crc32(lone) === crc32(Buffer.from(lone)),
    listenerCount: result(() => listenerCount({}, "probe")),
    equal: result(() => assert.equal(1, "1")),
    strict: result(() => assert.strict.equal(1, "1")),
  };
}

export default {
  async fetch(request) {
    switch (new URL(request.url).pathname) {
      case "/temporal": return Response.json(temporalProbe());
      case "/response": return Response.json(responseProbe());
      case "/url-errors": return Response.json(urlErrors());
      case "/node": return Response.json(await nodeProbe());
      case "/compatibility": return Response.json(await compatibilityProbe());
      default: return new Response(null, { status: 404 });
    }
  },
};
