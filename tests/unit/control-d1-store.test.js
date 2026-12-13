import { afterEach, test } from "node:test";
import assert from "node:assert/strict";
import { controlSharedHarnessUrl, installControlHandlerState } from "../helpers/control-handler-harness.js";
import { compileControlGraph } from "../helpers/load-control-lib.js";
import { controlD1StoreDataUrl } from "../helpers/load-d1-protocol.js";
import { createFakeRedis, resetFakeRedisState, sharedRedisStubUrl } from "../helpers/mocks/fake-redis.js";

const redis = createFakeRedis();
installControlHandlerState("__d1StoreTestState", { redis });
const { libUrl } = await compileControlGraph();
const {
  commitDatabaseMetadata,
  deleteDatabaseMetadata,
  markDatabaseReady,
  resolveDatabaseRef,
  resolveDatabaseRefFrom,
  rollbackProvisionalDatabaseMetadata,
} = await import(controlD1StoreDataUrl(libUrl, controlSharedHarnessUrl("__d1StoreTestState"), sharedRedisStubUrl()));

afterEach(() => resetFakeRedisState(redis.state));

test("D1 store: create writes provisional metadata then flips ready", async () => {
  const created = await commitDatabaseMetadata("demo", "main", "d1_main", "2026-01-01T00:00:00.000Z");
  assert.deepEqual(created, { ok: true, databaseId: "d1_main" });
  assert.deepEqual(
    redis.commands.filter(([command]) => command === "exists" || command === "existsMany"),
    []
  );
  const keys = [
    "d1:database-name:demo:main", "d1:database:demo:main", "d1:database-tombstone:demo:main",
    "d1:database:demo:d1_main", "d1:database-name:demo:d1_main", "d1:database-tombstone:demo:d1_main",
  ];
  assert.deepEqual(redis.commands.filter(([cmd]) => cmd === "watchAndExistsMany"), [
    ["watchAndExistsMany", keys, keys],
  ]);
  const provisional = redis.hashes.get("d1:database:demo:d1_main");
  assert.ok(provisional);
  assert.equal(provisional.state, "provisional");
  assert.equal(await resolveDatabaseRefFrom(redis, "demo", "main"), null);

  redis.commands.length = 0;
  const ready = await markDatabaseReady("demo", { databaseId: "d1_main", databaseName: "main" }, "2026-01-01T00:00:01.000Z");
  assert.deepEqual(ready, { ok: true });
  assert.deepEqual(
    redis.commands.filter(([command]) =>
      command === "watchAndHGetAllAndGet" ||
      String(command).startsWith("hGetAll") ||
      command === "get"),
    [[
      "watchAndHGetAllAndGet",
      ["d1:database:demo:d1_main", "d1:database-name:demo:main"],
      "d1:database:demo:d1_main",
      "d1:database-name:demo:main",
    ]]
  );
  const readyRecord = redis.hashes.get("d1:database:demo:d1_main");
  assert.ok(readyRecord);
  assert.equal("provisionalUntil" in readyRecord, false);
  redis.commands.length = 0;
  const resolved = await resolveDatabaseRefFrom(redis, "demo", "main");
  assert.equal(resolved.databaseId, "d1_main");
  assert.equal(resolved.state, "ready");
  assert.deepEqual(redis.commands, [
    ["hGetAllAndGet", "d1:database:demo:main", "d1:database-name:demo:main"],
    ["hGetAllMany", ["d1:database:demo:d1_main", "d1:database-tombstone:demo:main"]],
  ]);
});

test("D1 store: a legacy alias cannot take over a provisional, ready or deleted physical ID", async () => {
  const now = "2026-01-01T00:00:00.000Z";
  const original = { databaseName: "main", databaseId: "d1_main" };
  await commitDatabaseMetadata("demo", original.databaseName, original.databaseId, now);
  redis.strings.set("d1:database-name:demo:d1_main", "d1_other");
  redis.hashes.set("d1:database:demo:d1_other", {
    databaseId: "d1_other", databaseName: "d1_main", state: "ready",
  });

  redis.commands.length = 0;
  assert.equal(await resolveDatabaseRefFrom(redis, "demo", "d1_main"), null);
  assert.deepEqual(redis.commands, [
    ["hGetAllAndGet", "d1:database:demo:d1_main", "d1:database-name:demo:d1_main"],
  ]);
  await markDatabaseReady("demo", original, now);
  assert.equal((await resolveDatabaseRef("demo", "d1_main")).database.databaseId, "d1_main");
  await deleteDatabaseMetadata("demo", original, now, "delete");
  const missing = await resolveDatabaseRef("demo", "d1_main");
  assert.equal(missing.response?.status, 404);
  assert.equal((await resolveDatabaseRef("demo", "d1_other")).database.databaseId, "d1_other");
});

test("D1 store: creation keeps names and physical IDs disjoint within a namespace", async () => {
  const now = "2026-01-01T00:00:00.000Z";
  const id = "d1_" + "a".repeat(32);
  const original = { databaseName: "main", databaseId: id };
  assert.ok((await commitDatabaseMetadata("demo", "main", id, now)).ok);
  const nameTaken = { ok: false, reason: "name-exists" };
  const idTaken = { ok: false, reason: "id-collision" };
  assert.deepEqual(await commitDatabaseMetadata("demo", id, "d1_other", now), nameTaken);
  assert.deepEqual(await commitDatabaseMetadata("demo", "other", "main", now), idTaken);
  assert.deepEqual(await commitDatabaseMetadata("demo", "same", "same", now), idTaken);
  await markDatabaseReady("demo", original, now);
  await deleteDatabaseMetadata("demo", original, now, "delete");
  assert.deepEqual(await commitDatabaseMetadata("demo", id, "d1_other", now), nameTaken);
  assert.deepEqual(await commitDatabaseMetadata("demo", "other", id, now), idTaken);
  assert.ok((await commitDatabaseMetadata("demo", "main", "d1_new", now)).ok);
  assert.ok((await commitDatabaseMetadata("another", id, "d1_other", now)).ok);
  await markDatabaseReady("another", { databaseName: id, databaseId: "d1_other" }, now);
  assert.equal((await resolveDatabaseRef("another", id)).database.databaseId, "d1_other");
});

test("D1 store: concurrent creates cannot use the same reference as both a name and an ID", async () => {
  const now = "2026-01-01T00:00:00.000Z";
  const results = await Promise.all([
    commitDatabaseMetadata("demo", "main", "d1_first", now),
    commitDatabaseMetadata("demo", "d1_first", "d1_second", now),
  ]);
  assert.equal(results.filter((result) => result.ok).length, 1);
  assert.equal(redis.sets.get("d1:databases:demo")?.size, 1);
});

test("D1 store: rollback removes only provisional metadata", async () => {
  await commitDatabaseMetadata("demo", "main", "d1_main", "2026-01-01T00:00:00.000Z");
  redis.commands.length = 0;
  const rolledBack = await rollbackProvisionalDatabaseMetadata("demo", { databaseId: "d1_main", databaseName: "main" });
  assert.deepEqual(rolledBack, { rolledBack: true });
  assert.deepEqual(
    redis.commands.filter(([command]) =>
      command === "watchAndHGetAllAndGet" ||
      String(command).startsWith("hGetAll") ||
      command === "get"),
    [[
      "watchAndHGetAllAndGet",
      [
        "d1:database:demo:d1_main",
        "d1:database-name:demo:main",
        "d1:database-referrers:demo:d1_main",
      ],
      "d1:database:demo:d1_main",
      "d1:database-name:demo:main",
    ]]
  );
  assert.equal(redis.hashes.has("d1:database:demo:d1_main"), false);
  assert.equal(redis.strings.has("d1:database-name:demo:main"), false);
});

test("D1 store: delete writes tombstone before removing active metadata", async () => {
  await commitDatabaseMetadata("demo", "main", "d1_main", "2026-01-01T00:00:00.000Z");
  await markDatabaseReady("demo", { databaseId: "d1_main", databaseName: "main" }, "2026-01-01T00:00:01.000Z");

  redis.commands.length = 0;
  const deleted = await deleteDatabaseMetadata(
    "demo",
    { databaseId: "d1_main", databaseName: "main", state: "ready" },
    "2026-01-01T00:01:00.000Z",
    "rid-delete"
  );

  assert.equal(deleted.deleted, true);
  assert.deepEqual(
    redis.commands.filter(([command]) =>
      command === "watchAndHGetAllGetSMembers" ||
      String(command).startsWith("hGetAll") ||
      command === "get" ||
      command === "sMembers"),
    [[
      "watchAndHGetAllGetSMembers",
      [
        "d1:database:demo:d1_main",
        "d1:database-name:demo:main",
        "d1:database-referrers:demo:d1_main",
        "d1:database-tombstone:demo:d1_main",
      ],
      "d1:database:demo:d1_main",
      "d1:database-name:demo:main",
      "d1:database-referrers:demo:d1_main",
    ]]
  );
  assert.equal(redis.hashes.has("d1:database:demo:d1_main"), false);
  assert.equal(redis.strings.has("d1:database-name:demo:main"), false);
  assert.equal(redis.sets.has("d1:databases:demo"), false);
  assert.deepEqual(redis.hashes.get("d1:database-tombstone:demo:d1_main"), {
    namespace: "demo",
    databaseId: "d1_main",
    databaseName: "main",
    dbKey: "demo:d1_main",
    storageNamespace: "wdl-d1-storage-v1",
    state: "tombstoned",
    deletedAt: "2026-01-01T00:01:00.000Z",
    updatedAt: "2026-01-01T00:01:00.000Z",
    requestId: "rid-delete",
    ownerReleaseState: "pending",
    ownerReleaseError: "",
  });
  const tombstoneSet = redis.sets.get("d1:database-tombstones:demo");
  assert.ok(tombstoneSet);
  assert.equal(tombstoneSet.has("d1_main"), true);
});
