import { prototypeGetter, validOwnerEndpointForService } from "./_wdl-owner-endpoint.js";
import { sanitizeRequestId } from "./_wdl-request-id.js";
import {
  DO_CONNECT_HEADERS,
  DO_FORWARD_HEADERS,
  DO_OWNER_CONTROL_HEADERS,
  DO_OWNER_HEADERS,
  encodeDoObjectNameHeader,
} from "./_wdl-do-scoped-request.js";
import {
  DO_OWNERSHIP_CODE,
  DO_OWNER_RACE_RETRY_CODES,
  doHostShardForObjectName,
  formatDoOwnerShardKey,
} from "do-runtime-protocol-wire-grammar";
import { INTERNAL_AUTH_HEADER } from "shared-internal-auth";

export const DO_INVOKE_URL = "http://do-runtime/internal/do/invoke";
export const DO_CONNECT_URL = "http://do-runtime/internal/do/connect";
export const DO_INVOKE_CONTENT_TYPE = "application/vnd.wdl.do-invoke";
export const MAX_DO_REQUEST_BODY_BYTES = 1024 * 1024;
export const MAX_DO_RPC_RESPONSE_BYTES = 1024 * 1024;
export const MAX_DO_INVOKE_ENVELOPE_BYTES = 2 * 1024 * 1024;
export const MAX_DO_REQUEST_HEADER_COUNT = 128;
export const MAX_DO_REQUEST_HEADER_BYTES = 128 * 1024;
const REQUEST_HEADER_UTF8_SCRATCH_BYTES = 2 * 1024;
export const DO_ACCEPT_OWNER_HINT_HEADER = DO_OWNER_CONTROL_HEADERS.acceptHint;
export const DO_OWNER_HINT_CONTROL_HEADER = DO_OWNER_HEADERS.hint;
const DO_OWNERSHIP_ERROR_CONTROL_HEADER = DO_OWNER_CONTROL_HEADERS.ownershipError;
export const DO_OWNER_HINT_CODE = "do_owner_hint";
const DO_OWNER_HINT_STRIP_HEADERS = [
  ...Object.values(DO_OWNER_HEADERS),
  DO_OWNERSHIP_ERROR_CONTROL_HEADER,
];
const DO_FETCH_STRIP_HEADERS = [
  ...DO_OWNER_HINT_STRIP_HEADERS,
  DO_ACCEPT_OWNER_HINT_HEADER,
  INTERNAL_AUTH_HEADER,
  ...Object.values(DO_FORWARD_HEADERS),
];
const DO_CONNECT_STRIP_HEADERS = [
  ...DO_FETCH_STRIP_HEADERS,
];
const OWNER_ENDPOINT_UNAVAILABLE_STATUSES = new Set([502, 503, 504]);
const OWNER_RACE_RETRY_CODES = new Set(DO_OWNER_RACE_RETRY_CODES);
const OWNER_HINT_STALE_CODES = new Set(Object.values(DO_OWNERSHIP_CODE));
const IntrinsicArray = Array;
const IntrinsicDataView = DataView;
const IntrinsicError = Error;
const IntrinsicHeaders = Headers;
const IntrinsicJSON = JSON;
const IntrinsicNumber = Number;
const IntrinsicObject = Object;
const IntrinsicRequest = Request;
const IntrinsicResponse = Response;
const IntrinsicTextDecoder = TextDecoder;
const IntrinsicUint8Array = Uint8Array;
const IntrinsicWeakSet = WeakSet;
const intrinsicReflectApply = Reflect.apply;
const intrinsicArrayIsArray = Array.isArray;
const intrinsicAbortSignalAbortedGet = /** @type {(this: AbortSignal) => boolean} */ (
  prototypeGetter(AbortSignal.prototype, "aborted")
);
const intrinsicAbortSignalThrowIfAborted = AbortSignal.prototype.throwIfAborted;
const intrinsicDataViewSetUint32 = DataView.prototype.setUint32;
const intrinsicEventTargetAddEventListener = EventTarget.prototype.addEventListener;
const intrinsicEventTargetRemoveEventListener = EventTarget.prototype.removeEventListener;
const intrinsicHeadersAppend = Headers.prototype.append;
const intrinsicHeadersDelete = Headers.prototype.delete;
const intrinsicHeadersForEach = Headers.prototype.forEach;
const intrinsicHeadersGet = Headers.prototype.get;
const intrinsicHeadersSet = Headers.prototype.set;
const intrinsicJsonParse = JSON.parse;
const intrinsicJsonStringify = JSON.stringify;
const intrinsicNumberIsFinite = Number.isFinite;
const intrinsicNumberIsSafeInteger = Number.isSafeInteger;
const intrinsicObjectCreate = Object.create;
const intrinsicObjectDefineProperty = Object.defineProperty;
const intrinsicObjectEntries = Object.entries;
const intrinsicObjectGetOwnPropertySymbols = Object.getOwnPropertySymbols;
const intrinsicObjectGetPrototypeOf = Object.getPrototypeOf;
const intrinsicObjectHasOwn = Object.hasOwn;
const intrinsicObjectSetPrototypeOf = Object.setPrototypeOf;
const intrinsicPromiseThen = Promise.prototype.then;
const intrinsicResponseJson = Response.json;
const intrinsicReadableStreamCancel = ReadableStream.prototype.cancel;
const intrinsicReadableStreamGetReader = ReadableStream.prototype.getReader;
const intrinsicReadableStreamReaderCancel = ReadableStreamDefaultReader.prototype.cancel;
const intrinsicReadableStreamReaderRead = ReadableStreamDefaultReader.prototype.read;
const intrinsicReadableStreamReaderReleaseLock = ReadableStreamDefaultReader.prototype.releaseLock;
const intrinsicSetHas = Set.prototype.has;
const intrinsicStringCharCodeAt = String.prototype.charCodeAt;
const intrinsicStringToLowerCase = String.prototype.toLowerCase;
const intrinsicStringToUpperCase = String.prototype.toUpperCase;
const intrinsicTextDecoderDecode = TextDecoder.prototype.decode;
const intrinsicTextEncoderEncode = TextEncoder.prototype.encode;
const intrinsicTextEncoderEncodeInto = TextEncoder.prototype.encodeInto;
const intrinsicUint8ArraySet = Uint8Array.prototype.set;
const intrinsicUint8ArrayBufferGet = /** @type {(this: Uint8Array) => ArrayBufferLike} */ (
  prototypeGetter(Uint8Array.prototype, "buffer")
);
const intrinsicUint8ArrayByteLengthGet = /** @type {(this: Uint8Array) => number} */ (
  prototypeGetter(Uint8Array.prototype, "byteLength")
);
const intrinsicWeakSetAdd = WeakSet.prototype.add;
const intrinsicWeakSetDelete = WeakSet.prototype.delete;
const intrinsicWeakSetHas = WeakSet.prototype.has;
const intrinsicRequestHeadersGet = /** @type {(this: Request) => Headers} */ (
  prototypeGetter(Request.prototype, "headers")
);
const intrinsicRequestBodyGet = /** @type {(this: Request) => ReadableStream<Uint8Array> | null} */ (
  prototypeGetter(Request.prototype, "body")
);
const intrinsicRequestMethodGet = /** @type {(this: Request) => string} */ (
  prototypeGetter(Request.prototype, "method")
);
const intrinsicRequestSignalGet = /** @type {(this: Request) => AbortSignal} */ (
  prototypeGetter(Request.prototype, "signal")
);
const intrinsicRequestUrlGet = /** @type {(this: Request) => string} */ (
  prototypeGetter(Request.prototype, "url")
);
const intrinsicResponseBodyGet = /** @type {(this: Response) => ReadableStream<Uint8Array> | null} */ (
  prototypeGetter(Response.prototype, "body")
);
const intrinsicResponseHeadersGet = /** @type {(this: Response) => Headers} */ (
  prototypeGetter(Response.prototype, "headers")
);
const intrinsicResponseStatusGet = /** @type {(this: Response) => number} */ (
  prototypeGetter(Response.prototype, "status")
);
const intrinsicResponseStatusTextGet = /** @type {(this: Response) => string} */ (
  prototypeGetter(Response.prototype, "statusText")
);
const intrinsicResponseWebSocketGet = /** @type {((this: Response) => WebSocket | null) | undefined} */ (
  prototypeGetter(Response.prototype, "webSocket")
);
const utf8Encoder = new TextEncoder();
const utf8Decoder = new IntrinsicTextDecoder("utf-8", { fatal: true });
/** @type {Uint8Array | undefined} */
let requestHeaderUtf8Scratch;

const RPC_RESERVED_METHODS = new Set(["fetch", "alarm"]);

/**
 * @typedef {{ ns: string, worker: string, version: string, doStorageId: string, className: string }} DoBindingProps
 * @typedef {{ ownerKey: string, taskId: string, endpoint: string, generation: number }} DoOwnerHint
 * @typedef {(url: string, init?: RequestInit) => Promise<Response>} DoFetch
 * @typedef {{
 *   get: (value: unknown) => unknown,
 *   set: (value: unknown, hint: unknown) => unknown,
 *   delete: (value: unknown) => unknown,
 * }} DoOwnerHintCache
 * @typedef {{
 *   routerFetch: DoFetch,
 *   routerUrl: string,
 *   ownerFetch: DoFetch | typeof fetch | null | undefined,
 *   ownerPath: string,
 *   init: RequestInit,
 *   cache: DoOwnerHintCache,
 *   hintKey: string,
 *   replayOwnerUnavailable?: boolean,
 * }} DoOwnerHintDispatchOptions
 */

/** @param {DoBindingProps} props @param {string} objectName */
export function doOwnerHintCacheKey(props, objectName) {
  return formatDoOwnerShardKey(
    props.doStorageId,
    props.className,
    doHostShardForObjectName(objectName)
  );
}

/** @param {Response} response */
export function staleDoOwnerHintResponse(response) {
  if (responseStatus(response) !== 503) return false;
  const code = responseHeader(response, DO_OWNERSHIP_ERROR_CONTROL_HEADER);
  return code !== null && setHas(OWNER_HINT_STALE_CODES, code);
}

/** @param {Uint8Array} target @param {Uint8Array} source @param {number} offset */
function setBytes(target, source, offset) {
  intrinsicReflectApply(intrinsicUint8ArraySet, target, [source, offset]);
}

/** @param {Uint8Array} value */
function byteArrayBuffer(value) {
  return intrinsicReflectApply(intrinsicUint8ArrayBufferGet, value, []);
}

/** @param {Uint8Array} value */
function byteArrayLength(value) {
  return intrinsicReflectApply(intrinsicUint8ArrayByteLengthGet, value, []);
}

/** @param {Headers} headers @param {string} name @param {string} value */
function headerAppend(headers, name, value) {
  intrinsicReflectApply(intrinsicHeadersAppend, headers, [name, value]);
}

/** @param {Headers} headers @param {string} name */
function headerDelete(headers, name) {
  intrinsicReflectApply(intrinsicHeadersDelete, headers, [name]);
}

/** @param {Headers} headers @param {string} name */
function headerValue(headers, name) {
  return intrinsicReflectApply(intrinsicHeadersGet, headers, [name]);
}

/** @param {Headers} headers @param {string} name @param {string} value */
function headerSet(headers, name, value) {
  intrinsicReflectApply(intrinsicHeadersSet, headers, [name, value]);
}

/** @param {Headers} source */
function copyHeaders(source) {
  const out = new IntrinsicHeaders();
  intrinsicReflectApply(intrinsicHeadersForEach, source, [
    /** @param {string} value @param {string} name */
    (value, name) => headerAppend(out, name, value),
  ]);
  return out;
}

/** @param {Headers} headers */
function headerEntries(headers) {
  /** @type {[string, string][]} */
  const out = [];
  intrinsicReflectApply(intrinsicHeadersForEach, headers, [
    /** @param {string} value @param {string} name */
    (value, name) => {
      out[out.length] = [name, value];
    },
  ]);
  return out;
}

/** @param {[string, string][]} headers */
function hardenHeaderEntriesForJson(headers) {
  for (let i = 0; i < headers.length; i++) {
    intrinsicReflectApply(intrinsicObjectSetPrototypeOf, IntrinsicObject, [headers[i], null]);
  }
  intrinsicReflectApply(intrinsicObjectSetPrototypeOf, IntrinsicObject, [headers, null]);
}

/** @template T @param {Set<T>} set @param {T} value */
function setHas(set, value) {
  return intrinsicReflectApply(intrinsicSetHas, set, [value]);
}

/** @param {string} value */
function stringToLowerCase(value) {
  return intrinsicReflectApply(intrinsicStringToLowerCase, value, []);
}

/** @param {string} value */
function stringToUpperCase(value) {
  return intrinsicReflectApply(intrinsicStringToUpperCase, value, []);
}

/** @param {Request} request */
function requestHeaders(request) {
  return intrinsicReflectApply(intrinsicRequestHeadersGet, request, []);
}

/** @param {Request} request */
function requestBody(request) {
  return intrinsicReflectApply(intrinsicRequestBodyGet, request, []);
}

/** @param {Request} request */
function requestMethod(request) {
  return intrinsicReflectApply(intrinsicRequestMethodGet, request, []);
}

/** @param {Request} request */
function requestSignal(request) {
  return intrinsicReflectApply(intrinsicRequestSignalGet, request, []);
}

/** @param {Request} request */
function requestUrl(request) {
  return intrinsicReflectApply(intrinsicRequestUrlGet, request, []);
}

/** @param {ReadableStream<Uint8Array>} stream */
function streamReader(stream) {
  return /** @type {ReadableStreamDefaultReader<Uint8Array>} */ (
    intrinsicReflectApply(intrinsicReadableStreamGetReader, stream, [])
  );
}

/** @param {ReadableStreamDefaultReader<Uint8Array>} reader */
function readStreamChunk(reader) {
  return intrinsicReflectApply(intrinsicReadableStreamReaderRead, reader, []);
}

/** @param {AbortSignal} signal */
function abortSignalAborted(signal) {
  return intrinsicReflectApply(intrinsicAbortSignalAbortedGet, signal, []);
}

/** @param {AbortSignal} signal */
function throwIfAborted(signal) {
  intrinsicReflectApply(intrinsicAbortSignalThrowIfAborted, signal, []);
}

/** @param {AbortSignal} signal @param {() => void} listener */
function addAbortListener(signal, listener) {
  intrinsicReflectApply(intrinsicEventTargetAddEventListener, signal, [
    "abort",
    listener,
    { once: true },
  ]);
}

/** @param {AbortSignal} signal @param {() => void} listener */
function removeAbortListener(signal, listener) {
  intrinsicReflectApply(intrinsicEventTargetRemoveEventListener, signal, ["abort", listener]);
}

/** @param {ReadableStreamDefaultReader<Uint8Array>} reader */
function releaseStreamReader(reader) {
  intrinsicReflectApply(intrinsicReadableStreamReaderReleaseLock, reader, []);
}

/** @param {ReadableStreamDefaultReader<Uint8Array>} reader */
function cancelStreamReader(reader) {
  try {
    const cancellation = intrinsicReflectApply(intrinsicReadableStreamReaderCancel, reader, []);
    intrinsicReflectApply(intrinsicPromiseThen, cancellation, [undefined, () => {}]);
  } catch {
    // Cancellation is best-effort; the caller-visible size or abort error must not wait on it.
  }
}

/** @param {Response} response */
function cancelResponseBody(response) {
  // Keep best-effort response cleanup local to the host transport.
  try {
    const body = responseBody(response);
    if (!body) return;
    const cancellation = intrinsicReflectApply(intrinsicReadableStreamCancel, body, []);
    intrinsicReflectApply(intrinsicPromiseThen, cancellation, [undefined, () => {}]);
  } catch {
    // Best-effort cleanup only; the replacement response owns behavior.
  }
}

/** @param {Response} response */
function responseBody(response) {
  return intrinsicReflectApply(intrinsicResponseBodyGet, response, []);
}

/** @param {Response} response */
function responseHeaders(response) {
  return intrinsicReflectApply(intrinsicResponseHeadersGet, response, []);
}

/** @param {Response} response */
function responseStatus(response) {
  return intrinsicReflectApply(intrinsicResponseStatusGet, response, []);
}

/** @param {Response} response */
function responseStatusText(response) {
  return intrinsicReflectApply(intrinsicResponseStatusTextGet, response, []);
}

/** @param {Response} response */
function responseWebSocket(response) {
  if (!intrinsicResponseWebSocketGet) return null;
  return intrinsicReflectApply(intrinsicResponseWebSocketGet, response, []);
}

/** @param {Response} response @param {string} name */
function responseHeader(response, name) {
  return headerValue(responseHeaders(response), name);
}

/** @param {string} value */
function encodeUtf8(value) {
  return intrinsicReflectApply(intrinsicTextEncoderEncode, utf8Encoder, [value]);
}

/** @param {unknown} value */
function numberValue(value) {
  return intrinsicReflectApply(IntrinsicNumber, undefined, [value]);
}

/** @param {unknown} value */
function stringifyJson(value) {
  return intrinsicReflectApply(intrinsicJsonStringify, IntrinsicJSON, [value]);
}

/** @returns {Record<string, unknown>} */
function jsonObject() {
  return /** @type {Record<string, unknown>} */ (
    intrinsicReflectApply(intrinsicObjectCreate, IntrinsicObject, [null])
  );
}

/**
 * @param {Error} error
 * @param {string} name
 * @param {unknown} value
 * @param {boolean} [mutable]
 */
function defineErrorField(error, name, value, mutable = false) {
  const descriptor = jsonObject();
  descriptor.value = value;
  if (mutable) {
    descriptor.configurable = true;
    descriptor.writable = true;
  }
  intrinsicReflectApply(intrinsicObjectDefineProperty, IntrinsicObject, [
    error,
    name,
    descriptor,
  ]);
}

/**
 * @param {string} metadataJson
 * @param {Uint8Array | null} [bodyBytes]
 * @returns {Uint8Array}
 */
function encodeDoInvokeEnvelopeJson(metadataJson, bodyBytes = null) {
  const metadataBytes = encodeUtf8(metadataJson);
  const body = bodyBytes == null ? new IntrinsicUint8Array() : bodyBytes;
  const metadataLength = byteArrayLength(metadataBytes);
  const bodyLength = byteArrayLength(body);
  const envelopeLength = 4 + metadataLength + bodyLength;
  if (envelopeLength > MAX_DO_INVOKE_ENVELOPE_BYTES) {
    throw new TypeError(`Durable Object invoke envelope exceeds ${MAX_DO_INVOKE_ENVELOPE_BYTES} bytes`);
  }
  const envelope = new IntrinsicUint8Array(envelopeLength);
  const view = new IntrinsicDataView(byteArrayBuffer(envelope), 0, envelopeLength);
  intrinsicReflectApply(intrinsicDataViewSetUint32, view, [0, metadataLength, false]);
  setBytes(envelope, metadataBytes, 4);
  setBytes(envelope, body, 4 + metadataLength);
  return envelope;
}

/**
 * @param {Record<string, unknown>} metadata
 * @param {Uint8Array | null} [bodyBytes]
 * @returns {Uint8Array}
 */
function encodeDoInvokeEnvelope(metadata, bodyBytes = null) {
  return encodeDoInvokeEnvelopeJson(stringifyJson(metadata), bodyBytes);
}

/** @param {string} value */
function byteLength(value) {
  return byteArrayLength(encodeUtf8(value));
}

/**
 * @param {string} value
 * @param {number} maxBytes
 */
function boundedRequestHeaderByteLength(value, maxBytes) {
  // UTF-8 never uses fewer bytes than UTF-16 code units.
  if (value.length > maxBytes) return maxBytes + 1;

  requestHeaderUtf8Scratch ??= new IntrinsicUint8Array(REQUEST_HEADER_UTF8_SCRATCH_BYTES);
  const result = intrinsicReflectApply(intrinsicTextEncoderEncodeInto, utf8Encoder, [
    value,
    requestHeaderUtf8Scratch,
  ]);
  let bytes = result.written;
  if (bytes > maxBytes || result.read === value.length) return bytes;

  for (let i = result.read; i < value.length; i += 1) {
    const code = intrinsicReflectApply(intrinsicStringCharCodeAt, value, [i]);
    if (code < 0x80) {
      bytes += 1;
    } else if (code < 0x800) {
      bytes += 2;
    } else if (code >= 0xd800 && code <= 0xdbff) {
      const next = intrinsicReflectApply(intrinsicStringCharCodeAt, value, [i + 1]);
      if (next >= 0xdc00 && next <= 0xdfff) {
        bytes += 4;
        i += 1;
      } else {
        bytes += 3;
      }
    } else {
      bytes += 3;
    }
    if (bytes > maxBytes) return maxBytes + 1;
  }
  return bytes;
}

/**
 * @param {Request} request
 * @param {AbortSignal} signal
 * @returns {Promise<Uint8Array>}
 */
async function readRequestBodyBytes(request, signal) {
  // Body admission belongs to the binding-scoped host transport.
  const contentLength = headerValue(requestHeaders(request), "content-length");
  if (contentLength != null && contentLength !== "") {
    const declared = numberValue(contentLength);
    if (intrinsicReflectApply(intrinsicNumberIsFinite, IntrinsicNumber, [declared]) && declared > MAX_DO_REQUEST_BODY_BYTES) {
      throw new TypeError(`Durable Object fetch body exceeds ${MAX_DO_REQUEST_BODY_BYTES} bytes`);
    }
  }
  const requestStream = requestBody(request);
  if (!requestStream) return new IntrinsicUint8Array();

  const reader = streamReader(requestStream);
  const abort = () => cancelStreamReader(reader);
  addAbortListener(signal, abort);
  if (abortSignalAborted(signal)) abort();
  /** @type {Uint8Array[]} */
  const chunks = [];
  let total = 0;
  try {
    throwIfAborted(signal);
    while (true) {
      const { done, value } = await readStreamChunk(reader);
      throwIfAborted(signal);
      if (done) break;
      total += byteArrayLength(value);
      if (total > MAX_DO_REQUEST_BODY_BYTES) {
        cancelStreamReader(reader);
        throw new TypeError(`Durable Object fetch body exceeds ${MAX_DO_REQUEST_BODY_BYTES} bytes`);
      }
      chunks[chunks.length] = value;
    }
  } finally {
    removeAbortListener(signal, abort);
    releaseStreamReader(reader);
  }

  const body = new IntrinsicUint8Array(total);
  let offset = 0;
  for (let i = 0; i < chunks.length; i++) {
    const chunk = chunks[i];
    setBytes(body, chunk, offset);
    offset += byteArrayLength(chunk);
  }
  return body;
}

function rpcResultUnknownError() {
  const err = new IntrinsicError("Durable Object RPC result is unavailable; request outcome may be unknown");
  defineErrorField(err, "code", "do_rpc_result_unknown");
  return err;
}

/**
 * @param {Response} response
 * @returns {Promise<Record<string, unknown>>}
 */
async function readRpcResponseEnvelope(response) {
  const contentLength = responseHeader(response, "content-length");
  if (contentLength != null && contentLength !== "") {
    const declared = numberValue(contentLength);
    if (
      intrinsicReflectApply(intrinsicNumberIsFinite, IntrinsicNumber, [declared]) &&
      declared > MAX_DO_RPC_RESPONSE_BYTES
    ) {
      cancelResponseBody(response);
      throw new TypeError("Durable Object RPC response exceeds its byte limit");
    }
  }

  const stream = responseBody(response);
  if (!stream) throw new TypeError("Durable Object RPC response body is missing");
  const reader = streamReader(stream);
  /** @type {Uint8Array[]} */
  const chunks = [];
  let total = 0;
  try {
    while (true) {
      const { done, value } = await readStreamChunk(reader);
      if (done) break;
      total += byteArrayLength(value);
      if (total > MAX_DO_RPC_RESPONSE_BYTES) {
        throw new TypeError("Durable Object RPC response exceeds its byte limit");
      }
      chunks[chunks.length] = value;
    }
  } catch (err) {
    cancelStreamReader(reader);
    throw err;
  } finally {
    releaseStreamReader(reader);
  }

  const bytes = new IntrinsicUint8Array(total);
  let offset = 0;
  for (let i = 0; i < chunks.length; i++) {
    const chunk = chunks[i];
    setBytes(bytes, chunk, offset);
    offset += byteArrayLength(chunk);
  }
  const text = intrinsicReflectApply(intrinsicTextDecoderDecode, utf8Decoder, [bytes]);
  const body = intrinsicReflectApply(intrinsicJsonParse, IntrinsicJSON, [text]);
  if (body === null || typeof body !== "object" || intrinsicArrayIsArray(body)) {
    throw new TypeError("Durable Object RPC response envelope is invalid");
  }
  intrinsicReflectApply(intrinsicObjectSetPrototypeOf, IntrinsicObject, [body, null]);
  return body;
}

/**
 * @param {unknown} value
 * @param {string} field
 * @param {WeakSet<object>} [seen]
 * @returns {unknown}
 */
function cloneJsonRpcData(value, field, seen = new IntrinsicWeakSet()) {
  if (value === null) return null;
  const type = typeof value;
  if (type === "string" || type === "boolean") return value;
  if (type === "number") {
    if (!intrinsicReflectApply(intrinsicNumberIsFinite, IntrinsicNumber, [value])) {
      throw new TypeError(`${field} must be a finite number`);
    }
    return value;
  }
  if (type === "bigint" || type === "function" || type === "symbol" || type === "undefined") {
    throw new TypeError(`${field} must be JSON data`);
  }
  if (type !== "object") throw new TypeError(`${field} must be JSON data`);
  const objectValue = /** @type {Record<string, unknown> | unknown[]} */ (value);
  if (intrinsicReflectApply(intrinsicWeakSetHas, seen, [objectValue])) {
    throw new TypeError(`${field} must not be circular`);
  }
  intrinsicReflectApply(intrinsicWeakSetAdd, seen, [objectValue]);
  try {
    if (intrinsicReflectApply(intrinsicArrayIsArray, IntrinsicArray, [objectValue])) {
      const arrayValue = /** @type {unknown[]} */ (objectValue);
      const length = arrayValue.length;
      const out = new IntrinsicArray(length);
      intrinsicReflectApply(intrinsicObjectSetPrototypeOf, IntrinsicObject, [out, null]);
      for (let i = 0; i < length; i++) {
        if (!intrinsicReflectApply(intrinsicObjectHasOwn, undefined, [arrayValue, i])) {
          throw new TypeError(`${field} must not be sparse`);
        }
        out[i] = cloneJsonRpcData(arrayValue[i], `${field}[${i}]`, seen);
      }
      return out;
    }
    const proto = intrinsicReflectApply(intrinsicObjectGetPrototypeOf, IntrinsicObject, [objectValue]);
    if (proto !== IntrinsicObject.prototype && proto !== null) {
      throw new TypeError(`${field} must be a plain JSON object`);
    }
    const symbols = intrinsicReflectApply(intrinsicObjectGetOwnPropertySymbols, IntrinsicObject, [objectValue]);
    if (symbols.length > 0) throw new TypeError(`${field} must not contain symbol keys`);
    const out = jsonObject();
    const entries = /** @type {[string, unknown][]} */ (
      intrinsicReflectApply(intrinsicObjectEntries, IntrinsicObject, [objectValue])
    );
    for (let i = 0; i < entries.length; i++) {
      const entry = entries[i];
      out[entry[0]] = cloneJsonRpcData(entry[1], `${field}.${entry[0]}`, seen);
    }
    return out;
  } finally {
    intrinsicReflectApply(intrinsicWeakSetDelete, seen, [objectValue]);
  }
}

/** @param {unknown} method */
function assertRpcMethod(method) {
  if (
    typeof method !== "string" ||
    !/^[A-Za-z_$][A-Za-z0-9_$]*$/.test(method)
  ) {
    throw new TypeError("rpc.method is not valid");
  }
  if (setHas(RPC_RESERVED_METHODS, method)) {
    throw new TypeError("rpc.method is reserved");
  }
}

/**
 * @param {DoBindingProps} props
 * @param {string} objectName
 * @param {string} method
 * @param {unknown[]} args
 * @returns {Uint8Array}
 */
export function rpcInvokeBody(props, objectName, method, args) {
  assertRpcMethod(method);
  if (!intrinsicReflectApply(intrinsicArrayIsArray, IntrinsicArray, [args])) {
    throw new TypeError("rpc.args must be an array");
  }
  const stableArgs = /** @type {unknown[]} */ (cloneJsonRpcData(args, "rpc.args"));
  const argsJson = stringifyJson(stableArgs);
  if (byteLength(argsJson) > MAX_DO_REQUEST_BODY_BYTES) {
    throw new TypeError(`rpc.args exceeds ${MAX_DO_REQUEST_BODY_BYTES} bytes`);
  }
  const metadataJson =
    `{"ns":${stringifyJson(props.ns)}` +
    `,"worker":${stringifyJson(props.worker)}` +
    `,"version":${stringifyJson(props.version)}` +
    `,"doStorageId":${stringifyJson(props.doStorageId)}` +
    `,"className":${stringifyJson(props.className)}` +
    `,"objectName":${stringifyJson(objectName)}` +
    `,"kind":"rpc","rpc":{"method":${stringifyJson(method)}` +
    `,"args":${argsJson}}}`;
  return encodeDoInvokeEnvelopeJson(metadataJson);
}

/**
 * @param {string | null | undefined} requestId
 * @returns {Record<string, string>}
 */
function binaryInvokeHeaders(requestId) {
  return {
    "content-type": DO_INVOKE_CONTENT_TYPE,
    ...(requestId ? { "x-request-id": requestId } : {}),
  };
}

/**
 * @param {DoBindingProps} props
 * @param {string} objectName
 * @param {Request} request
 * @param {string | null | undefined} requestId
 * @returns {Promise<RequestInit>}
 */
export async function fetchInvokeInit(props, objectName, request, requestId) {
  const { spec, bodyBytes } = await requestSpec(request, requestId);
  hardenHeaderEntriesForJson(spec.headers);
  const metadata = jsonObject();
  metadata.ns = props.ns;
  metadata.worker = props.worker;
  metadata.version = props.version;
  metadata.doStorageId = props.doStorageId;
  metadata.className = props.className;
  metadata.objectName = objectName;
  metadata.request = spec;
  return {
    method: "POST",
    // The caller's binding-scoped Fetcher owns redirect handling for the original URL.
    redirect: "manual",
    headers: binaryInvokeHeaders(requestId),
    body: /** @type {BodyInit} */ (encodeDoInvokeEnvelope(metadata, bodyBytes)),
  };
}

/**
 * @param {DoBindingProps} props
 * @param {string} objectName
 * @param {string} method
 * @param {unknown[]} args
 * @param {string | null | undefined} requestId
 * @returns {RequestInit}
 */
export function rpcInvokeInit(props, objectName, method, args, requestId) {
  return {
    method: "POST",
    redirect: "manual",
    headers: binaryInvokeHeaders(requestId),
    body: /** @type {BodyInit} */ (rpcInvokeBody(props, objectName, method, args)),
  };
}

/** @param {Response} response */
export async function rpcResultFromResponse(response) {
  let body;
  try {
    body = await readRpcResponseEnvelope(response);
  } catch {
    throw rpcResultUnknownError();
  }
  const status = responseStatus(response);
  if (status < 200 || status >= 300) {
    const message = typeof body.message === "string" && body.message
      ? body.message
      : `Durable Object RPC failed with status ${status}`;
    const err = new IntrinsicError(message);
    if (typeof body.name === "string" && body.name) {
      defineErrorField(err, "name", body.name, true);
    }
    if (typeof body.error === "string" && body.error) {
      defineErrorField(err, "code", body.error);
    }
    if (typeof body.stack === "string" && body.stack) {
      defineErrorField(err, "stack", body.stack, true);
    }
    throw err;
  }
  if (
    !intrinsicReflectApply(intrinsicObjectHasOwn, undefined, [body, "ok"]) ||
    body.ok !== true
  ) {
    throw rpcResultUnknownError();
  }
  return body.result;
}

/** @param {Response} response */
export function retryableOwnerRaceResponse(response) {
  if (responseStatus(response) !== 503) return false;
  const code = responseHeader(response, DO_OWNERSHIP_ERROR_CONTROL_HEADER);
  return code !== null && setHas(OWNER_RACE_RETRY_CODES, code);
}

/**
 * @param {Request} request
 * @param {string | null | undefined} requestId
 * @returns {Promise<{ spec: { method: string, url: string, headers: [string, string][] }, bodyBytes: Uint8Array | null }>}
 */
export async function requestSpec(request, requestId) {
  const signal = requestSignal(request);
  throwIfAborted(signal);
  const forwarded = new IntrinsicRequest(request, { signal });
  const forwardedHeaders = requestHeaders(forwarded);
  for (let i = 0; i < DO_FETCH_STRIP_HEADERS.length; i++) {
    headerDelete(forwardedHeaders, DO_FETCH_STRIP_HEADERS[i]);
  }
  headerDelete(forwardedHeaders, "x-request-id");
  const canonicalRequestId = sanitizeRequestId(requestId);
  if (canonicalRequestId) headerSet(forwardedHeaders, "x-request-id", canonicalRequestId);
  const method = stringToUpperCase(requestMethod(forwarded));
  const headers = headerEntries(forwardedHeaders);
  enforceRequestHeadersBudget(headers);
  const spec = jsonObject();
  spec.method = method;
  spec.url = requestUrl(forwarded);
  spec.headers = headers;
  let bodyBytes = null;
  if (method !== "GET" && method !== "HEAD") {
    const body = await readRequestBodyBytes(forwarded, signal);
    if (byteArrayLength(body) > 0) bodyBytes = body;
  }
  return {
    spec: /** @type {{ method: string, url: string, headers: [string, string][] }} */ (spec),
    bodyBytes,
  };
}

/** @param {[string, string][]} headers */
function enforceRequestHeadersBudget(headers) {
  if (headers.length > MAX_DO_REQUEST_HEADER_COUNT) {
    throw new TypeError(`Durable Object fetch headers exceed ${MAX_DO_REQUEST_HEADER_COUNT} entries`);
  }
  let total = 0;
  for (let i = 0; i < headers.length; i++) {
    const entry = headers[i];
    const name = entry[0];
    const value = entry[1];
    total += boundedRequestHeaderByteLength(name, MAX_DO_REQUEST_HEADER_BYTES - total);
    if (total > MAX_DO_REQUEST_HEADER_BYTES) {
      throw new TypeError(`Durable Object fetch headers exceed ${MAX_DO_REQUEST_HEADER_BYTES} bytes`);
    }
    total += boundedRequestHeaderByteLength(value, MAX_DO_REQUEST_HEADER_BYTES - total);
    if (total > MAX_DO_REQUEST_HEADER_BYTES) {
      throw new TypeError(`Durable Object fetch headers exceed ${MAX_DO_REQUEST_HEADER_BYTES} bytes`);
    }
  }
}

/** @param {Request} request */
export function isWebSocketUpgrade(request) {
  return stringToLowerCase(headerValue(requestHeaders(request), "Upgrade") || "") === "websocket";
}

/** @param {Request} request */
export function replayOwnerUnavailableForFetch(request) {
  const method = stringToUpperCase(requestMethod(request));
  return method === "GET" || method === "HEAD";
}

/**
 * @param {DoBindingProps} props
 * @param {string} objectName
 * @param {Request} request
 * @param {string | null | undefined} requestId
 */
export function connectHeaders(props, objectName, request, requestId) {
  const headers = copyHeaders(requestHeaders(request));
  for (let i = 0; i < DO_CONNECT_STRIP_HEADERS.length; i++) {
    headerDelete(headers, DO_CONNECT_STRIP_HEADERS[i]);
  }
  headerSet(headers, DO_CONNECT_HEADERS.ns, props.ns);
  headerSet(headers, DO_CONNECT_HEADERS.worker, props.worker);
  headerSet(headers, DO_CONNECT_HEADERS.version, props.version);
  headerSet(headers, DO_CONNECT_HEADERS.doStorageId, props.doStorageId);
  headerSet(headers, DO_CONNECT_HEADERS.className, props.className);
  headerSet(headers, DO_CONNECT_HEADERS.objectName, encodeDoObjectNameHeader(objectName));
  headerSet(headers, DO_CONNECT_HEADERS.requestUrl, requestUrl(request));
  headerDelete(headers, "x-request-id");
  const canonicalRequestId = sanitizeRequestId(requestId);
  if (canonicalRequestId) headerSet(headers, "x-request-id", canonicalRequestId);
  headerSet(headers, DO_ACCEPT_OWNER_HINT_HEADER, "1");
  return headers;
}

/**
 * @param {DoOwnerHint} owner
 * @param {string} pathname
 */
function ownerRequestUrl(owner, pathname) {
  if (!validOwnerEndpoint(owner.endpoint)) {
    throw new Error("Invalid DO owner endpoint");
  }
  return `http://${owner.endpoint}${pathname}`;
}

/**
 * @param {DoOwnerHint} owner
 * @param {{ control?: boolean }} [options]
 * @returns {Record<string, string>}
 */
export function ownerHintHeaders(owner, { control = false } = {}) {
  const headers = /** @type {Record<string, string>} */ ({
    [DO_OWNER_HEADERS.ownerKey]: owner.ownerKey,
    [DO_OWNER_HEADERS.taskId]: owner.taskId,
    [DO_OWNER_HEADERS.endpoint]: owner.endpoint,
    [DO_OWNER_HEADERS.generation]: String(owner.generation),
  });
  if (control) headers[DO_OWNER_HINT_CONTROL_HEADER] = "1";
  return headers;
}

/**
 * @param {Headers} headers
 * @returns {DoOwnerHint | null}
 */
export function ownerHintFromHeaders(headers) {
  const ownerKey = headerValue(headers, DO_OWNER_HEADERS.ownerKey);
  const taskId = headerValue(headers, DO_OWNER_HEADERS.taskId);
  const endpoint = headerValue(headers, DO_OWNER_HEADERS.endpoint);
  const rawGeneration = headerValue(headers, DO_OWNER_HEADERS.generation);
  if (rawGeneration == null || rawGeneration === "") return null;
  const generation = numberValue(rawGeneration);
  if (
    !ownerKey || !taskId || !validOwnerEndpoint(endpoint) ||
    !intrinsicReflectApply(intrinsicNumberIsSafeInteger, IntrinsicNumber, [generation]) || generation <= 0
  ) {
    return null;
  }
  return { ownerKey, taskId, endpoint: /** @type {string} */ (endpoint), generation };
}

/** @param {Response} response */
function ownerHintFromResponse(response) {
  return validOwnerHintControlResponse(response)
    ? ownerHintFromHeaders(responseHeaders(response))
    : null;
}

/** @param {Response} response */
function hasOwnerHintControlMarker(response) {
  return headerValue(responseHeaders(response), DO_OWNER_HINT_CONTROL_HEADER) !== null;
}

/** @param {Response} response */
function validOwnerHintControlResponse(response) {
  if (responseStatus(response) !== 409) return false;
  // Only do-runtime-authored headers are trusted. Tenant DO code controls the
  // response body and may intentionally return a do_owner_hint-shaped 409.
  return headerValue(responseHeaders(response), DO_OWNER_HINT_CONTROL_HEADER) === "1";
}

/** @param {unknown} endpoint */
function validOwnerEndpoint(endpoint) {
  return validOwnerEndpointForService(endpoint, 8788, "do-runtime");
}

function ownerUnavailableResponse() {
  return intrinsicReflectApply(intrinsicResponseJson, IntrinsicResponse, [
    {
      error: DO_OWNERSHIP_CODE.OWNER_UNAVAILABLE,
      message: "DO owner is unavailable; request outcome may be unknown"
    },
    { status: 503 }
  ]);
}

/** @param {Response} response */
function hasOwnershipErrorControlMarker(response) {
  return responseHeader(response, DO_OWNERSHIP_ERROR_CONTROL_HEADER) !== null;
}

/** @param {Response} response */
function publicOwnershipErrorResponse(response) {
  const candidate = responseHeader(response, DO_OWNERSHIP_ERROR_CONTROL_HEADER);
  const preserve = responseStatus(response) === 503 &&
    candidate !== null && setHas(OWNER_HINT_STALE_CODES, candidate);
  const code = preserve
    ? candidate
    : DO_OWNERSHIP_CODE.OWNER_UNAVAILABLE;
  cancelResponseBody(response);
  return intrinsicReflectApply(intrinsicResponseJson, IntrinsicResponse, [
    { error: code, message: "Durable Object ownership is unavailable" },
    { status: 503 }
  ]);
}

/**
 * @param {DoOwnerHintDispatchOptions} options
 * @param {boolean} retryOwnerRace
 */
async function dispatchDoWithHintCache({
  routerFetch,
  routerUrl,
  ownerFetch,
  ownerPath,
  init,
  cache,
  hintKey,
  replayOwnerUnavailable = false,
}, retryOwnerRace) {
  /** @param {DoOwnerHint} hint */
  const rememberHint = (hint) => hint.ownerKey === hintKey && cache.set(hintKey, hint);
  const clearHint = () => cache.delete(hintKey);
  const replayOrUnavailable = async () => replayOwnerUnavailable
    ? await routerFetch(routerUrl, init)
    : ownerUnavailableResponse();
  /** @param {Response} response */
  const finish = async (response) => {
    let result = response;
    if (retryOwnerRace && retryableOwnerRaceResponse(result)) {
      cancelResponseBody(result);
      clearHint();
      result = await routerFetch(routerUrl, init);
    }
    if (hasOwnerHintControlMarker(result)) {
      cancelResponseBody(result);
      clearHint();
      result = ownerUnavailableResponse();
    }
    if (hasOwnershipErrorControlMarker(result)) {
      clearHint();
      result = publicOwnershipErrorResponse(result);
    }
    const learned = ownerHintFromHeaders(responseHeaders(result));
    if (learned) rememberHint(learned);
    return stripOwnerHintHeaders(result);
  };

  let cachedHint = /** @type {DoOwnerHint | null} */ (cache.get(hintKey));
  if (cachedHint && cachedHint.ownerKey !== hintKey) {
    clearHint();
    cachedHint = null;
  }
  if (cachedHint && typeof ownerFetch === "function") {
    /** @type {Response} */
    let direct;
    try {
      direct = await ownerFetch(
        ownerRequestUrl(cachedHint, ownerPath),
        withOwnerFenceHeaders(init, cachedHint)
      );
    } catch {
      clearHint();
      return await finish(await replayOrUnavailable());
    }
    if (retryableOwnerRaceResponse(direct)) {
      if (retryOwnerRace) return await finish(direct);
      cancelResponseBody(direct);
      clearHint();
    } else if (hasOwnerHintControlMarker(direct)) {
      const movedOwner = ownerHintFromResponse(direct);
      cancelResponseBody(direct);
      clearHint();
      if (!movedOwner || movedOwner.ownerKey !== hintKey || retryOwnerRace) {
        return stripOwnerHintHeaders(ownerUnavailableResponse());
      }
      // A cached WebSocket owner can safely redirect only through one fresh
      // router lookup; the final 101 must still come from the resolved owner.
    } else if (hasOwnershipErrorControlMarker(direct)) {
      const replay = replayOwnerUnavailable && staleDoOwnerHintResponse(direct);
      clearHint();
      if (!replay) return await finish(direct);
      cancelResponseBody(direct);
    } else if (ownerEndpointUnavailableResponse(direct)) {
      cancelResponseBody(direct);
      clearHint();
      return await finish(await replayOrUnavailable());
    } else {
      return await finish(direct);
    }
  }

  const routed = await routerFetch(routerUrl, init);
  if (retryOwnerRace && retryableOwnerRaceResponse(routed)) {
    return await finish(routed);
  }

  const hasHintControl = hasOwnerHintControlMarker(routed);
  const hinted = hasHintControl ? ownerHintFromResponse(routed) : null;
  if (!hasHintControl) {
    return await finish(routed);
  }
  if (!hinted || hinted.ownerKey !== hintKey) {
    cancelResponseBody(routed);
    clearHint();
    return stripOwnerHintHeaders(ownerUnavailableResponse());
  }
  if (retryOwnerRace || typeof ownerFetch !== "function") {
    cancelResponseBody(routed);
    clearHint();
    return stripOwnerHintHeaders(ownerUnavailableResponse());
  }

  rememberHint(hinted);
  cancelResponseBody(routed);
  /** @type {Response} */
  let direct;
  try {
    direct = await ownerFetch(
      ownerRequestUrl(hinted, ownerPath),
      withOwnerFenceHeaders(init, hinted)
    );
    if (ownerEndpointUnavailableResponse(direct) &&
        !(retryOwnerRace && retryableOwnerRaceResponse(direct))) {
      cancelResponseBody(direct);
      throw new Error(`DO owner endpoint returned ${responseStatus(direct)}`);
    }
  } catch {
    clearHint();
    return await finish(await replayOrUnavailable());
  }
  if (retryOwnerRace && retryableOwnerRaceResponse(direct)) {
    return await finish(direct);
  }
  if (hasOwnerHintControlMarker(direct)) {
    cancelResponseBody(direct);
    clearHint();
    return stripOwnerHintHeaders(ownerUnavailableResponse());
  }
  return await finish(direct);
}

/** @param {DoOwnerHintDispatchOptions} options */
export async function dispatchDoInvokeWithHintCache(options) {
  return await dispatchDoWithHintCache(options, true);
}

/** @param {DoOwnerHintDispatchOptions} options */
export async function dispatchDoConnectWithHintCache(options) {
  return await dispatchDoWithHintCache({
    ...options,
    replayOwnerUnavailable: false,
  }, false);
}

/** @param {Response} response */
function ownerEndpointUnavailableResponse(response) {
  return setHas(OWNER_ENDPOINT_UNAVAILABLE_STATUSES, responseStatus(response)) &&
    !hasOwnershipErrorControlMarker(response) &&
    !ownerHintFromHeaders(responseHeaders(response));
}

/** @param {RequestInit} init @param {DoOwnerHint} owner */
function withOwnerFenceHeaders(init, owner) {
  const headers = init.headers instanceof IntrinsicHeaders
    ? copyHeaders(init.headers)
    : new IntrinsicHeaders(init.headers || {});
  for (const [name, value] of intrinsicReflectApply(intrinsicObjectEntries, IntrinsicObject, [
    ownerHintHeaders(owner),
  ])) {
    headerSet(headers, name, value);
  }
  return { ...init, headers };
}

/** @param {Response} response */
function stripOwnerHintHeaders(response) {
  const headers = copyHeaders(responseHeaders(response));
  for (let i = 0; i < DO_OWNER_HINT_STRIP_HEADERS.length; i++) {
    headerDelete(headers, DO_OWNER_HINT_STRIP_HEADERS[i]);
  }
  const status = responseStatus(response);
  const init = /** @type {ResponseInit & { webSocket?: WebSocket }} */ ({
    status,
    statusText: responseStatusText(response),
    headers,
  });
  const webSocket = responseWebSocket(response);
  if (webSocket) init.webSocket = webSocket;
  return new IntrinsicResponse(status === 101 ? null : responseBody(response), init);
}
