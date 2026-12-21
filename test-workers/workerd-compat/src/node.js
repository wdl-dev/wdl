import { AsyncLocalStorage, AsyncResource } from "node:async_hooks";
import {
  createCipheriv, createDecipheriv, createPublicKey, createSecretKey,
  diffieHellman, generateKeyPairSync, KeyObject,
} from "node:crypto";
import { Buffer } from "node:buffer";
import { channel, tracingChannel, unsubscribe } from "node:diagnostics_channel";
import { BoundSocket, Server } from "node:net";
import { domainToASCII, domainToUnicode, fileURLToPathBuffer, format } from "node:url";
import { isStringOneByteRepresentation } from "node:v8";

const storage = new AsyncLocalStorage();
const globalResource = new AsyncResource("wdl-global-probe");
let retained;

function attempt(callback) {
  try {
    return { returned: true, value: callback() ?? null };
  } catch (error) {
    return { returned: false, isError: error instanceof Error, code: error.code ?? null };
  }
}

function captureResource() {
  return storage.run("request-a", () => {
    const resource = new AsyncResource("wdl-request-probe");
    const bound = resource.bind(() => storage.getStore());
    retained = { resource, bound };
    return {
      direct: resource.runInAsyncScope(() => storage.getStore()),
      bound: bound(),
    };
  });
}

function checkResource() {
  if (!retained) throw new Error("AsyncResource capture must precede the next request");
  return storage.run("request-b", () => {
    let callbacks = 0;
    const callback = () => { callbacks += 1; return storage.getStore(); };
    const direct = attempt(() => retained.resource.runInAsyncScope(callback));
    const bound = attempt(() => retained.bound());
    const rebound = attempt(() => retained.resource.bind(callback)());
    return {
      direct, bound, rebound, callbacks,
      global: globalResource.runInAsyncScope(() => storage.getStore() ?? "root"),
      current: storage.getStore(),
    };
  });
}

function keyExportProbe() {
  const rsa = generateKeyPairSync("rsa", { modulusLength: 2048 }).privateKey;
  const ec = generateKeyPairSync("ec", { namedCurve: "prime256v1" }).privateKey;
  const encrypted = { format: "der", cipher: "aes-256-cbc", passphrase: "fixture-passphrase" };
  return {
    pkcs1: attempt(() => rsa.export({ ...encrypted, type: "pkcs1" }).byteLength),
    sec1: attempt(() => ec.export({ ...encrypted, type: "sec1" }).byteLength),
    pkcs8Encrypted: rsa.export({ ...encrypted, type: "pkcs8" }).byteLength > 0,
    sec1Unencrypted: ec.export({ format: "der", type: "sec1" }).byteLength > 0,
  };
}

function urlProbe() {
  return {
    pathBytes: [...fileURLToPathBuffer("file:///x%FF")],
    ascii: domainToASCII("b\u00fccher.example"),
    unicode: domainToUnicode("xn--bcher-kva.example"),
    formatted: format(new URL("https://user:pass@xn--bcher-kva.example:8443/path?q=1#part"), {
      auth: false, fragment: false, search: false, unicode: true,
    }),
    ipv6: format(new URL("http://user:pass@[::1]:8080/path?q=1#part"), {
      auth: false, fragment: false, search: false, unicode: true,
    }),
  };
}

function nodeValuesProbe() {
  const id = Symbol("probe");
  const named = channel("wdl");
  const bySymbol = channel(id);
  const callback = () => {};
  named.subscribe(callback);
  bySymbol.subscribe(callback);
  const trace = tracingChannel("wdl.trace");
  trace.subscribe({ start: callback, end: callback });
  return {
    namedChannel: named.name,
    symbolPreserved: bySymbol.name === id,
    unsubscribe: {
      channel: [named.unsubscribe(callback), named.unsubscribe(callback)],
      module: [unsubscribe(id, callback), unsubscribe("wdl.missing", callback)],
      tracing: [
        trace.unsubscribe({ start: callback }),
        // The missing start handler must not prevent removal of the end handler.
        trace.unsubscribe({ start: callback, end: callback }),
        trace.unsubscribe({ end: callback }),
      ],
    },
    oneByte: ["ascii", "\u00e9", "\u4e2d"].map((value) => isStringOneByteRepresentation(value)),
    callableServer: Server() instanceof Server,
  };
}

async function cryptoInteropProbe() {
  const first = generateKeyPairSync("x25519");
  const second = generateKeyPairSync("x25519");
  const imported = createPublicKey({
    key: second.publicKey.export({ type: "spki", format: "der" }),
    type: "spki", format: "der",
  });
  const key = Buffer.alloc(16, 7);
  const iv = Buffer.alloc(12, 2);
  const cipher = createCipheriv("aes-128-gcm", key, iv);
  const encrypted = Buffer.concat([cipher.update(Buffer.from("crypto-probe")), cipher.final()]);
  const tag = cipher.getAuthTag();
  const decipher = createDecipheriv("aes-128-gcm", key, iv);
  const decrypted = decipher.update(encrypted);
  decipher.setAuthTag(tag);
  const wrongTag = Buffer.from(tag);
  wrongTag[0] ^= 1;
  const bad = createDecipheriv("aes-128-gcm", key, iv);
  bad.update(encrypted);
  bad.setAuthTag(wrongTag);
  const missing = createDecipheriv("aes-128-gcm", key, iv);
  missing.update(encrypted);
  const converted = createSecretKey(key).toCryptoKey("AES-GCM", false, ["encrypt", "decrypt"]);
  const sealed = await crypto.subtle.encrypt({ name: "AES-GCM", iv }, converted, key);
  const roundTrip = await crypto.subtle.decrypt({ name: "AES-GCM", iv }, converted, sealed);
  const original = await crypto.subtle.importKey("raw", key, "AES-GCM", false, ["encrypt"]);
  const wrapped = KeyObject.from(original);
  return {
    importedDh: diffieHellman({ privateKey: first.privateKey, publicKey: imported }).equals(
      diffieHellman({ privateKey: second.privateKey, publicKey: first.publicKey })
    ),
    lateTag: Buffer.concat([decrypted, decipher.final()]).toString() === "crypto-probe",
    badTagRejected: !attempt(() => bad.final()).returned,
    missingTagRejected: !attempt(() => missing.final()).returned,
    webCryptoRoundTrip: Buffer.from(roundTrip).equals(key),
    exportRejected: await crypto.subtle.exportKey("raw", converted).then(() => false, () => true),
    extractabilityRetained: wrapped.toCryptoKey("AES-GCM", false, ["encrypt"]).extractable === false,
    escalationRejected: !attempt(() => wrapped.toCryptoKey("AES-GCM", true, ["encrypt"])).returned,
    invalidSizeRejected: !attempt(() => createSecretKey(Buffer.alloc(15)).toCryptoKey("AES-GCM", false, ["encrypt"])).returned,
    algorithmMismatchRejected: !attempt(() => generateKeyPairSync("ed25519").publicKey.toCryptoKey("X25519", true, [])).returned,
  };
}

async function rejectionReentryProbe() {
  const unhandled = Promise.withResolvers();
  const handled = Promise.withResolvers();
  let target;
  let handledEvents = 0;
  const onUnhandled = (event) => {
    if (event.promise !== target) return;
    event.preventDefault();
    unhandled.resolve();
  };
  const onHandled = (event) => {
    if (event.promise !== target) return;
    handledEvents += 1;
    if (handledEvents === 1) event.promise.catch(() => {});
    handled.resolve();
  };
  globalThis.addEventListener("unhandledrejection", onUnhandled);
  globalThis.addEventListener("rejectionhandled", onHandled);
  try {
    target = Promise.reject(new Error("expected native rejection reentry probe"));
    await unhandled.promise;
    target.catch(() => {});
    await handled.promise;
    await new Promise((resolve) => setTimeout(resolve, 10));
    return { handledEvents };
  } finally {
    globalThis.removeEventListener("unhandledrejection", onUnhandled);
    globalThis.removeEventListener("rejectionhandled", onHandled);
  }
}

function boundSocketProbe() {
  const bound = new BoundSocket({ host: "127.0.0.1", port: 0 });
  let address;
  let fd;
  let conflict;
  try {
    address = bound.address();
    fd = bound.fd();
    conflict = attempt(() => {
      const duplicate = new BoundSocket({ host: address.address, port: address.port });
      duplicate.close();
      return true;
    });
  } finally {
    bound.close();
  }
  const reused = new BoundSocket({ host: address.address, port: address.port });
  try {
    return {
      address: address.address,
      family: address.family,
      ephemeralPort: address.port >= 49152 && address.port <= 65535,
      fd,
      conflict,
      reused: reused.address().port === address.port,
    };
  } finally {
    reused.close();
  }
}

export default {
  async fetch(request) {
    switch (new URL(request.url).pathname) {
      case "/version": return Response.json({ version: process.version, node: process.versions.node });
      case "/capture": return Response.json(captureResource());
      case "/check": return Response.json(checkResource());
      case "/crypto": return Response.json(keyExportProbe());
      case "/crypto-interop": return Response.json(await cryptoInteropProbe());
      case "/url": return Response.json(urlProbe());
      case "/values": return Response.json(nodeValuesProbe());
      case "/rejection-reentry": return Response.json(await rejectionReentryProbe());
      case "/bound-socket": return Response.json(boundSocketProbe());
      default: return new Response(null, { status: 404 });
    }
  },
};
