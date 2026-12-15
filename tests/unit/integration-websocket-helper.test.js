import assert from "node:assert/strict";
import { Socket } from "node:net";
import { test } from "node:test";

import {
  encodeClientBinaryFrame,
  encodeClientCloseFrame,
  encodeClientTextFrame,
  readOneServerBinaryFrame,
  readOneServerCloseFrame,
  readOneServerTextFrame,
} from "../integration/helpers/websocket.js";

/** @param {Buffer} frame */
function decodeClientFrame(frame) {
  assert.equal((frame[1] & 0x80) !== 0, true);
  let length = frame[1] & 0x7f;
  let offset = 2;
  if (length === 126) {
    length = frame.readUInt16BE(offset);
    offset += 2;
  } else if (length === 127) {
    length = Number(frame.readBigUInt64BE(offset));
    offset += 8;
  }
  const mask = frame.subarray(offset, offset + 4);
  offset += 4;
  const payload = Buffer.alloc(length);
  for (let index = 0; index < length; index += 1) {
    payload[index] = frame[offset + index] ^ mask[index % 4];
  }
  assert.equal(frame.length, offset + length);
  return payload;
}

test("integration WebSocket helper encodes short and extended client frames", () => {
  for (const length of [125, 126, 65_536]) {
    const payload = Buffer.alloc(length, length % 251);
    assert.deepEqual(decodeClientFrame(encodeClientBinaryFrame(payload)), payload);
  }
  assert.equal(decodeClientFrame(encodeClientTextFrame("agent tool output")).toString(), "agent tool output");
});

test("integration WebSocket helper keeps control frames within RFC 6455 bounds", () => {
  assert.throws(
    () => encodeClientCloseFrame(1000, "x".repeat(124)),
    /control frame payload exceeds 125 bytes/
  );
});

test("unexpected WebSocket close reports the code and complete reason across TCP chunks", async (t) => {
  const socket = new Socket();
  t.after(() => { socket.destroy(); });
  const reason = Buffer.from("upstream reconnect failed");
  const result = readOneServerTextFrame(socket);
  socket.emit("data", Buffer.from([0x88, 2 + reason.length]));
  socket.emit("data", Buffer.from([0x03, 0xf3]));
  socket.emit("data", reason);
  await assert.rejects(result, /expected text frame, got opcode 8.*1011.*upstream reconnect failed/);
});

test("WebSocket close without status is distinct from a server-supplied close code", async (t) => {
  const socket = new Socket();
  t.after(() => { socket.destroy(); });
  const frame = Buffer.from([0x88, 0]);
  const unexpected = readOneServerBinaryFrame(socket);
  socket.emit("data", frame);
  await assert.rejects(unexpected, /expected binary frame, got opcode 8.*code=null.*reason=""/);

  const expected = readOneServerCloseFrame(socket);
  socket.emit("data", frame);
  assert.deepEqual(await expected, { code: null, reason: "" });
});
