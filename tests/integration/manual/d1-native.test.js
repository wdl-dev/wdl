import { test } from "node:test";
import assert from "node:assert/strict";
import { call, D1_COMPAT_WORKER } from "../helpers/d1-runtime.js";
import { adminPost, assertStatus, deployAndPromote, setupIntegrationSuite, uniqueNs } from "../helpers/index.js";
import { composeRun } from "../helpers/compose.js";
import { parseStdoutJson } from "../helpers/json-payload.js";

setupIntegrationSuite();

/** @param {string} entrypoint @param {string} [protocol] */
function nativeResults(entrypoint, protocol = "*") {
  // A failed multi-statement exec may leave locks behind. Each case gets a
  // fresh container-local disk, with separate HTTP and RPC database IDs.
  const output = composeRun("user-runtime", [
    "test", "--experimental", "-d", "storage=/tmp", "-b",
    "/app/dist/workerd-configs/d1-native-test.bin", `${protocol}:${entrypoint}`,
  ]);
  const results = output.trim().split(/\r?\n/u).map((line) => parseStdoutJson(line, entrypoint));
  assert.deepEqual(results.map((item) => item.protocol).sort(), protocol === "*" ? ["http", "rpc"] : [protocol]);
  return results;
}

/**
 * Native exec splits on newlines. Isolate each single-line failure: SQLITE_BUSY
 * is visible only in the workerd log, not in the binding's "internal error".
 * @param {string} entrypoint
 * @param {{ protocol: string, op: string, value: any }} newline
 */
function compareSingleLine(entrypoint, { protocol, op, value }) {
  const expected = op === "exec-select-drop" ? "SQLITE_LOCKED" : "SQLITE_BUSY";
  let result;
  try {
    [result] = nativeResults(entrypoint, protocol);
  } catch (err) {
    if (!(err instanceof Error) ||
        !err.message.includes(`[ FAIL ] ${protocol}:${entrypoint} `) ||
        !err.message.includes("D1_EXEC_ERROR:") || !err.message.includes(expected)) throw err;
    return expected;
  }
  assert.equal(result.op, op);
  // The native statement count can reflect the number of lines instead.
  if (op === "exec-select-drop") assert.equal(result.value.remaining, value.remaining);
  else assert.deepEqual(result.value.rows, value.rows);
  return "completed";
}

const cases = {
  blob: "blob",
  raw: "raw",
  batchError: "batch-error",
  sqlDefaults: "sql-defaults",
  execSelectDrop: "exec-select-drop",
  execReturningInsert: "exec-returning-insert",
};

for (const [entrypoint, op] of Object.entries(cases)) {
  test(`D1 native HTTP and RPC comparison: ${op}`, async (t) => {
    const ns = uniqueNs("d1compare");
    const db = await adminPost(`/ns/${ns}/d1/databases`, { databaseName: "compare" });
    assertStatus(db, 201, "create comparison database");
    await deployAndPromote(ns, "compat", {
      mainModule: "worker.js",
      modules: { "worker.js": D1_COMPAT_WORKER },
      bindings: { DB: { type: "d1", databaseId: "compare" } },
    });
    const wdl = await call(ns, "compat", { op });
    const cursor = op === "exec-select-drop" || op === "exec-returning-insert";
    for (const result of nativeResults(cursor ? `${entrypoint}Newline` : entrypoint)) {
      const { protocol, value } = result;
      assert.equal(result.op, op);
      if (cursor) {
        if (op === "exec-select-drop") {
          assert.deepEqual(wdl, { selectedCount: 2, remaining: 0 });
          assert.deepEqual(value, wdl);
        } else {
          assert.equal(wdl.rollbackError, "sql-error");
          assert.deepEqual(wdl.rows, [{ id: 1 }, { id: 2 }, { id: 3 }]);
          assert.deepEqual(value.rows, wdl.rows);
        }
        t.diagnostic(`${protocol} ${op} single line: ${compareSingleLine(entrypoint, result)}`);
      } else if (op === "blob") {
        assert.deepEqual(value.rows, wdl.rows);
        for (const key of ["selectedBlob", "rawBlob"]) {
          assert.deepEqual(value[key].bytes, wdl[key].bytes);
          t.diagnostic(`${protocol} ${key} isUint8Array: ${value[key].isUint8Array}, WDL: ${wdl[key].isUint8Array}`);
        }
      } else if (op === "batch-error") {
        assert.match(value.error.message, /UNIQUE/i);
        assert.equal(wdl.error.code, "batch-statement-error");
        assert.deepEqual(wdl.rows, []);
        assert.deepEqual(value.rows, wdl.rows);
      } else if (op === "sql-defaults") {
        assert.ok(value.error && wdl.error);
        assert.equal(value.allowed.value, wdl.allowed.value);
        assert.equal(value.blockedRows, wdl.blockedRows);
      } else {
        assert.deepEqual(value, wdl);
      }
    }
  });
}
