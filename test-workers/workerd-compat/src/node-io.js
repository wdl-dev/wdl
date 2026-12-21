import * as fs from "node:fs";
import { appendFile, mkdtempDisposable, open, readFile, writeFile } from "node:fs/promises";
import { Buffer, transcode } from "node:buffer";
import { constants, createBrotliCompress, gzipSync, gunzipSync, zstdCompressSync, zstdDecompressSync } from "node:zlib";
import { throws } from "node:assert";
import { promisify } from "node:util";
import { Readable, Writable, PassThrough, compose } from "node:stream";
import { bytes } from "node:stream/consumers";
import { finished, pipeline } from "node:stream/promises";
import { createServer, get } from "node:http";
import { connect } from "node:net";
import { httpServerHandler } from "cloudflare:node";

async function errorCode(callback) {
  try {
    await callback();
    return null;
  } catch (error) {
    return error.code ?? error.name;
  }
}

async function fileHandleProbe() {
  const directory = await mkdtempDisposable("/tmp/wdl-handle-");
  const path = directory.path + "/file";
  let contents;
  let updated;
  let missingUpdate;
  let size;
  try {
    missingUpdate = await errorCode(() => writeFile(path, "x", { flag: "r+" }));
    const handle = await open(path, "w+");
    try {
      await writeFile(handle, "ab");
      await handle.write(Buffer.from("cd"), 0, 2, -1);
      await appendFile(handle, "ef");
    } finally {
      await handle.close();
    }
    const editor = await open(path, "r+");
    try {
      contents = await readFile(editor, "utf8");
      await writeFile(path, "01", { flag: "r+" });
      await editor.write("58", 1, "hex");
      updated = await readFile(path, "utf8");
      await editor.truncate(-1);
      size = (await editor.stat()).size;
    } finally {
      await editor.close();
    }
  } finally {
    await directory[Symbol.asyncDispose]();
  }
  return { contents, updated, missingUpdate, size, removed: !fs.existsSync(directory.path) };
}

async function symlinkProbe(directory) {
  const target = `${directory}/real`;
  const link = `${directory}/link`;
  const nested = `${directory}/nested`;
  fs.mkdirSync(target);
  fs.writeFileSync(`${target}/item.txt`, "ok");
  fs.symlinkSync(target, link);
  fs.symlinkSync(link, nested);
  fs.symlinkSync(`${directory}/missing`, `${directory}/dangling`);
  return {
    canonical: fs.realpathSync(`${nested}/item.txt`) === `${target}/item.txt`,
    throughLink: fs.lstatSync(`${nested}/item.txt`).isFile(),
    finalLink: fs.lstatSync(nested).isSymbolicLink(),
    entries: fs.readdirSync(link),
    literal: fs.globSync("link/*.txt", { cwd: directory }),
    wildcard: fs.globSync("*/*.txt", { cwd: directory }),
    dangling: await errorCode(() => fs.realpathSync(`${directory}/dangling`)),
  };
}

async function filesystemProbe() {
  const directory = `/tmp/wdl-node-io-${crypto.randomUUID()}`;
  fs.mkdirSync(directory);
  const path = `${directory}/file`;
  const views = [];
  const truncation = [];
  const missing = [];
  try {
    for (const mode of ["sync", "callback", "promise"]) {
      const missingPath = `${directory}/missing-${mode}`;
      const code = await errorCode(async () => {
        if (mode === "promise") {
          const file = await open(missingPath, "r");
          await file.close();
        } else {
          const fd = mode === "sync"
            ? fs.openSync(missingPath, "r")
            : await promisify(fs.open)(missingPath, "r");
          fs.closeSync(fd);
        }
      });
      missing.push({ mode, code, created: fs.existsSync(missingPath) });
      fs.writeFileSync(path, "0123456789");
      const handle = await open(path, "r+");
      try {
        const read = mode === "sync"
          ? (buffer, options) => fs.readSync(handle.fd, buffer, options)
          : mode === "callback"
            ? (buffer, options) => promisify(fs.read)(handle.fd, buffer, options)
            : (buffer, options) => handle.read(buffer, options);
        const write = mode === "sync"
          ? (buffer, options) => fs.writeSync(handle.fd, buffer, options)
          : mode === "callback"
            ? (buffer, options) => promisify(fs.write)(handle.fd, buffer, options)
            : (buffer, options) => handle.write(buffer, options);
        const input = Buffer.from("!ABC?").subarray(1, 4);
        const output = Buffer.alloc(8, ".");
        await write(input, { offset: 1, length: 2, position: 0 });
        await read(output.subarray(2, 6), { offset: 1, length: 2, position: 0 });
        views.push({
          mode,
          input: input.toString(),
          output: output.toString(),
          stored: fs.readFileSync(path, "utf8"),
          readBounds: await errorCode(() => read(output.subarray(2, 6), { offset: 3, length: 2, position: 0 })),
          writeBounds: await errorCode(() => write(input, { offset: 2, length: 2, position: 0 })),
        });
      } finally {
        await handle.close();
      }
      for (const flags of ["w", "w+", fs.constants.O_WRONLY | fs.constants.O_TRUNC]) {
        fs.writeFileSync(path, "must be truncated");
        if (mode === "promise") {
          const file = await open(path, flags);
          try {
            truncation.push({ mode, flags, size: (await file.stat()).size });
          } finally {
            await file.close();
          }
        } else {
          const fd = mode === "sync" ? fs.openSync(path, flags) : await promisify(fs.open)(path, flags);
          try {
            truncation.push({ mode, flags, size: fs.fstatSync(fd).size });
          } finally {
            fs.closeSync(fd);
          }
        }
      }
    }
    const missingParent = await errorCode(() =>
      fs.closeSync(fs.openSync(`${directory}/missing-parent/file`, "w")));
    const parentCreated = fs.existsSync(`${directory}/missing-parent`);

    const writeStreams = [];
    for (const flags of [undefined, "a", "wx"]) {
      fs.writeFileSync(path, "previous");
      const stream = fs.createWriteStream(path, flags === undefined ? {} : { flags });
      const completion = errorCode(() => finished(stream));
      stream.end("next");
      writeStreams.push({ flags: flags ?? "default", code: await completion,
        value: fs.readFileSync(path, "utf8") });
    }

    const source = `${directory}/source`;
    fs.writeFileSync(source, "renamed");
    const renameCode = await errorCode(() => fs.renameSync(source, path));
    const renameValue = fs.readFileSync(path, "utf8");
    const sourceRemains = fs.existsSync(source);
    fs.writeFileSync(source, "copied");
    const copyCode = await errorCode(() => fs.copyFileSync(source, path));
    const copyValue = fs.readFileSync(path, "utf8");
    fs.writeFileSync(source, "must not replace");
    const exclusiveCode = await errorCode(() => fs.copyFileSync(source, path, fs.constants.COPYFILE_EXCL));
    return { views, truncation, missing, missingParent, parentCreated, writeStreams,
      fileHandle: await fileHandleProbe(),
      symlinks: await symlinkProbe(directory),
      replacement: { renameCode, renameValue, sourceRemains, copyCode, copyValue,
        exclusiveCode, afterExclusive: fs.readFileSync(path, "utf8") } };
  } finally {
    fs.rmSync(directory, { recursive: true, force: true });
  }
}

async function streamsProbe() {
  const piped = [];
  await pipeline(
    new ReadableStream({ start(controller) {
      controller.enqueue(Buffer.from("one"));
      controller.enqueue(Buffer.from("two"));
      controller.close();
    } }),
    new PassThrough({ highWaterMark: 1 }),
    new WritableStream({ write(chunk) { piped.push(Buffer.from(chunk).toString()); } })
  );

  const batched = [];
  const writable = Writable.fromWeb(new WritableStream({
    write(chunk) { batched.push(Buffer.from(chunk).toString()); },
  }));
  const completed = finished(writable);
  writable.cork();
  writable.write(Buffer.from("first"));
  writable.write(Buffer.from("second"));
  writable.end();
  await completed;

  // A Node tail keeps this composition within the default C++ stream surface.
  const composed = compose(
    new PassThrough(),
    new TransformStream({ transform(chunk, controller) {
      controller.enqueue(Buffer.from(Buffer.from(chunk).toString().toUpperCase()));
    } }),
    new PassThrough()
  );
  const collected = (async () => {
    const chunks = [];
    for await (const chunk of composed) chunks.push(chunk);
    return Buffer.concat(chunks).toString();
  })();
  composed.end("compose");
  const consumed = await bytes(new Blob([Uint8Array.of(0, 255)]).stream());
  return { piped: piped.join(""), batched, composed: await collected,
    bytes: [...consumed], plainArray: consumed.constructor === Uint8Array };
}

async function transcodeProbe() {
  const source = Buffer.from("!A\u00e9\u754c\ud83d\ude00?").subarray(1, -1);
  const utf16 = transcode(source, "utf8", "utf16le");
  return {
    utf16: utf16.toString("hex"),
    roundtrip: transcode(utf16, "utf16le", "utf8").toString(),
    latin1: transcode(Buffer.from([65, 233]), "latin1", "utf8").toString("hex"),
    source: source.toString(),
    invalidEncoding: await errorCode(() => transcode(source, "base64", "utf8")),
    oddUtf16: await errorCode(() => transcode(Buffer.from([65]), "utf16le", "utf8")),
  };
}

async function compressionProbe() {
  const input = Buffer.alloc(1024 * 1024 + 17);
  for (let index = 0; index < input.length; index += 1) input[index] = index % 251;
  const encoded = await new Response(
    new Blob([input]).stream().pipeThrough(new CompressionStream("gzip"))
  ).arrayBuffer();
  const decoded = await new Response(
    new Blob([encoded]).stream().pipeThrough(new DecompressionStream("gzip"))
  ).arrayBuffer();
  const nodeEncoded = gzipSync(input);
  const nodeDecoded = await new Response(
    new Blob([nodeEncoded]).stream().pipeThrough(new DecompressionStream("gzip"))
  ).arrayBuffer();
  const invalid = await errorCode(() => new Response(
    new Blob([Uint8Array.of(0, 1, 2)]).stream().pipeThrough(new DecompressionStream("gzip"))
  ).arrayBuffer());

  const reader = new Blob([encoded]).stream()
    .pipeThrough(new DecompressionStream("gzip")).getReader();
  let firstBytes;
  try {
    firstBytes = (await reader.read()).value.byteLength;
    await reader.cancel("probe complete");
  } finally {
    reader.releaseLock();
  }
  const brotli = createBrotliCompress({ params: { [constants.BROTLI_PARAM_QUALITY]: 1 } });
  try {
    const bytes = new Uint8Array(256);
    throws(() => brotli._handle.writeSync(
      constants.BROTLI_OPERATION_FINISH, bytes, 0, 128, bytes, 64, 128
    ), { message: "Input and output buffers must not overlap" });
  } finally {
    brotli.close();
  }
  // Zstd's stable input/output buffer modes cannot be honored by this adapter.
  for (const parameter of [1006, 1007]) {
    throws(() => zstdCompressSync(input, { params: { [parameter]: 1 } }),
      /Unsupported Zstd compression parameter/);
  }
  // Deterministic noise keeps Zstd's final frame larger than its output buffer.
  const noise = Buffer.alloc(128 * 1024);
  let seed = 0x12345678;
  for (let index = 0; index < noise.length; index += 1) {
    seed ^= seed << 13;
    seed ^= seed >>> 17;
    seed ^= seed << 5;
    noise[index] = seed & 0xff;
  }
  const zstdEncoded = zstdCompressSync(noise);
  return {
    inputBytes: input.length,
    webRoundtrip: Buffer.from(decoded).equals(input),
    nodeToWebRoundtrip: Buffer.from(nodeDecoded).equals(input),
    webToNodeRoundtrip: gunzipSync(new Uint8Array(encoded)).equals(input),
    invalid,
    cancelledAfterRead: firstBytes > 0,
    overlappingBuffersRejected: true,
    stableBufferModesRejected: true,
    zstdRoundtrip: zstdEncoded.length > 40 * 1024 && zstdDecompressSync(zstdEncoded).equals(noise),
    utf16Slice: Buffer.from([0xff, 0x41, 0, 0x42, 0, 0xac, 0x20, 0xee])
      .subarray(1, 7).toString("utf16le"),
  };
}

async function streamFailuresProbe() {
  let cancelled = false;
  const failure = new Error("probe sink failed");
  const destinationError = await pipeline(
    new ReadableStream({
      start(controller) { controller.enqueue(Buffer.from("one")); },
      cancel() { cancelled = true; },
    }),
    new WritableStream({ write() { throw failure; } })
  ).then(() => null, (error) => error.message);

  const started = Promise.withResolvers();
  const controller = new AbortController();
  let abortedSource = false;
  const sink = new Writable({ write(_chunk, _encoding, callback) { callback(); } });
  const aborted = pipeline(new ReadableStream({
    pull() { started.resolve(); },
    cancel() { abortedSource = true; },
  }), sink, { signal: controller.signal }).then(() => null, (error) => error.name);
  await started.promise;
  controller.abort();
  const abortName = await aborted;

  const locked = new WritableStream();
  const writer = locked.getWriter();
  let lockedDestination;
  try {
    lockedDestination = await errorCode(() => pipeline(Readable.from(["one"]), locked));
  } finally {
    writer.releaseLock();
  }
  const failedSink = new Writable({ write(_chunk, _encoding, callback) { callback(); } });
  const sourceError = await pipeline(new ReadableStream({
    start(source) { source.error(new Error("probe source failed")); },
  }), failedSink).then(() => null, (error) => error.message);
  return { destinationError, cancelled, abortName, abortedSource, sinkDestroyed: sink.destroyed,
    lockedDestination, sourceError, failedSinkDestroyed: failedSink.destroyed };
}

function networkProbe(request) {
  const url = new URL(request.url);
  const target = new URL(url.searchParams.get("target"));
  return new Promise((resolve) => {
    const failed = (error) => resolve({ outcome: "threw", name: error.name, message: error.message });
    const client = url.pathname === "/network/http"
      ? get(target, (response) => {
        response.resume();
        resolve({ outcome: "ok", status: response.statusCode });
      })
      : connect({ host: target.hostname, port: Number(target.port) }, () => {
        client.destroy();
        resolve({ outcome: "ok" });
      });
    client.once("error", failed);
    client.setTimeout(5000, () => client.destroy(new Error("network probe timed out")));
  });
}

const server = createServer(async (request, response) => {
  if (request.url === "/http/reject") throw new Error("expected async Node HTTP listener failure");
  if (request.url === "/http/echo" || request.url === "/http/no-length") {
    response.setHeader("x-probe-framing", request.headers["transfer-encoding"] ?? "missing");
    await pipeline(request, response);
    return;
  }
  if (request.url === "/http/buffer") {
    const chunk = new TextEncoder().encode("before");
    response.flushHeaders();
    response.write(chunk, () => {
      chunk.fill(120);
      response.end("after");
    });
    return;
  }
  response.end("node-http-ok");
});
const nodeHandler = httpServerHandler(server);

export default {
  async fetch(request, env, ctx) {
    const path = new URL(request.url).pathname;
    if (path === "/http/no-length") {
      const unframed = new Request(request.url, { method: "POST", body: "unframed" });
      return nodeHandler.fetch(unframed, env, ctx);
    }
    if (path.startsWith("/http/")) return await nodeHandler.fetch(request, env, ctx);
    if (path.startsWith("/network/")) return Response.json(await networkProbe(request));
    if (path === "/fs") return Response.json(await filesystemProbe());
    if (path === "/streams") return Response.json(await streamsProbe());
    if (path === "/compression") return Response.json(await compressionProbe());
    if (path === "/transcode") return Response.json(await transcodeProbe());
    if (path === "/stream-failures") return Response.json(await streamFailuresProbe());
    return new Response(null, { status: 404 });
  },
};
