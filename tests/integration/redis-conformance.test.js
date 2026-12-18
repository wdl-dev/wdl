import { test } from "node:test";
import assert from "node:assert/strict";
import { redisConformanceCases } from "../helpers/redis-conformance-cases.js";
import { queueStreamKey, setupIntegrationSuite, uniqueNs } from "./helpers/index.js";
import { composeExec } from "./helpers/compose.js";
import {
  redisCommand,
  redisCopy,
  redisDel,
  redisExists,
  redisExistsCount,
  redisExpireAt,
  redisExpireTime,
  redisHDel,
  redisHGet,
  redisHGetAll,
  redisHMGet,
  redisHSet,
  redisHStrLen,
  redisSAdd,
  redisSCard,
  redisSIsMember,
  redisSMembers,
  redisSRem,
  redisSet,
  redisSetIfEq,
  redisDelIfEq,
  redisXAdd,
  redisXGroupCreate,
  redisXLen,
  redisXPendingCount,
  redisXReadGroup,
  redisZAdd,
  redisZRange,
} from "./helpers/redis.js";

setupIntegrationSuite();

/**
 * @param {string} prefix
 * @returns {import("../helpers/redis-conformance-cases.js").RedisConformanceAdapter}
 */
function realRedisConformanceAdapter(prefix) {
  return {
    key: (suffix) => `${prefix}:${suffix}`,
    del: async (...keys) => {
      for (const key of keys) redisDel(key);
    },
    exists: async (key) => redisExists(key),
    existsCount: async (...keys) => redisExistsCount(keys),
    hSet: async (key, fields) => redisHSet(key, fields),
    hGet: async (key, field) => redisHGet(key, field),
    hMGet: async (key, fields) => redisHMGet(key, fields),
    hGetAll: async (key) => redisHGetAll(key),
    hStrLenMany: async (pairs) => pairs.map(([key, field]) => redisHStrLen(key, field)),
    hDel: async (key, ...fields) => redisHDel(key, fields),
    set: async (key, value) => redisSet(key, value),
    setIfEq: async (key, value, expected) => redisSetIfEq(key, value, expected),
    delIfEq: async (key, expected) => redisDelIfEq(key, expected),
    sAdd: async (key, members) => redisSAdd(key, members),
    sRem: async (key, members) => redisSRem(key, members),
    sMembers: async (key) => redisSMembers(key),
    sIsMember: async (key, member) => redisSIsMember(key, member),
    sCard: async (key) => redisSCard(key),
    sCardMany: async (keys) => keys.map((key) => redisSCard(key)),
    zAdd: async (key, score, member) => redisZAdd(key, score, member),
    zRange: async (key, start, stop) => redisZRange(key, start, stop),
    copy: async (src, dst, opts = {}) => redisCopy(src, dst, { replace: opts.REPLACE === true }),
    expireAt: async (key, unixSeconds) => redisExpireAt(key, unixSeconds),
    expireTime: async (key) => redisExpireTime(key),
  };
}

for (const conformanceCase of redisConformanceCases) {
  test(`real redis conformance: ${conformanceCase.name}`, async () => {
    const prefix = uniqueNs(`redisconf-${conformanceCase.id}`);
    await conformanceCase.run(realRedisConformanceAdapter(prefix));
  });
}

test("real redis conformance: HSET clears an existing hash field TTL", () => {
  const key = uniqueNs("redisconf-hset-ttl");
  redisCommand(["HSETEX", key, "EX", "60", "FIELDS", "1", "value", "old"]);
  assert.ok(Number(redisCommand(["HPTTL", key, "FIELDS", "1", "value"])) > 0);

  redisHSet(key, { value: "new" });

  assert.equal(redisHGet(key, "value"), "new");
  assert.equal(Number(redisCommand(["HPTTL", key, "FIELDS", "1", "value"])), -1);
});

test("real Valkey: XACKDEL only removes pending IDs and KEEPREF preserves other groups", () => {
  const key = uniqueNs("redisconf-ack");
  const db = { db: 1 };
  const ack = (/** @type {string} */ group, /** @type {string[]} */ ids) =>
    redisCommand(["XACKDEL", key, group, "KEEPREF", "IDS", String(ids.length), ...ids], db)
      .split("\n").map(Number);

  assert.deepEqual(ack("first", ["0-0"]), [-1]);
  assert.equal(redisExists(key, db), false, "the startup probe must not create a stream");
  const pending = redisXAdd(key, { data: "pending" }, db);
  const unread = redisXAdd(key, { data: "unread" }, db);
  for (const group of ["first", "second"]) {
    redisXGroupCreate(key, group, db);
    redisXReadGroup(key, group, "reader", db);
  }
  assert.deepEqual(ack("first", ["0-0", pending, unread, pending]), [-1, 1, -1, -1]);
  assert.equal(redisXPendingCount(key, "first", db), 0);
  assert.equal(redisXPendingCount(key, "second", db), 1);
  assert.deepEqual(ack("second", [pending]), [1]);
  assert.equal(redisXLen(key, db), 1, "the unread message stays in the stream");
});

test("Scheduler refuses startup when XACKDEL is allowed only on business queues", () => {
  const user = uniqueNs("queue-acl");
  const password = crypto.randomUUID();
  const stream = queueStreamKey(user, "jobs");
  assert.equal(redisCommand([
    "ACL", "SETUSER", user, "reset", "on", `>${password}`, "+@connection", "+xackdel", `~${stream}`,
  ]), "OK");
  try {
    assert.equal(redisCommand([
      "ACL", "DRYRUN", user, "XACKDEL", stream, "wdl-scheduler", "KEEPREF", "IDS", "1", "0-0",
    ]), "OK");
    // The running Scheduler owns the health port. The probe must fail before bind;
    // skipping it would give an address-in-use error instead of NOPERM.
    assert.throws(() => composeExec("scheduler", ["/scheduler"], {
      env: { DATA_REDIS_URL: `redis://${user}:${password}@redis:6379/1` },
    }), /Scheduler requires XACKDEL on 'queue:__system__:scheduler-probe:s'.*\b(?:NoPerm|NOPERM)\b/);
  } finally {
    redisCommand(["ACL", "DELUSER", user]);
  }
});
