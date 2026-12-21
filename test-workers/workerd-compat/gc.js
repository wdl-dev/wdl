// Copyright (c) 2026 Cloudflare, Inc.
// Licensed under the Apache 2.0 license found in the LICENSE file or at:
// https://opensource.org/licenses/Apache-2.0
// Adapted from workerd's ALS, socket, pending stream and SQL cursor GC tests.

import { deepStrictEqual, strictEqual } from "node:assert";
import { AsyncLocalStorage } from "node:async_hooks";
import { DurableObject } from "cloudflare:workers";

export default {
  async connect() {
    // Let open complete and clear temporary references before the peer disconnects.
    for (let i = 0; i < 2; i++) {
      await scheduler.wait(1);
      globalThis.gc();
    }
  },
};

export const socketClosedSurvivesCollection = {
  async test(_controller, env) {
    const { opened, closed } = env.SELF.connect("localhost:1");
    await opened;
    await closed;
  },
};

async function assertCyclesCollected(label, allocate) {
  const count = 40;
  let finalized = 0;
  const registry = new FinalizationRegistry(() => {
    finalized++;
  });
  // Allocate in a separate call frame so no loop local retains the final cycle.
  for (let i = 0; i < count; i++) allocate(registry);
  for (let i = 0; i < 12 && finalized < count; i++) {
    globalThis.gc();
    // Finalization callbacks need a turn after each collection.
    await scheduler.wait(1);
  }
  strictEqual(finalized, count, `${label}: collected ${finalized}/${count} cycles`);
}

export const storeReachingResponseIsCollected = {
  async test() {
    const als = new AsyncLocalStorage();
    await assertCyclesCollected("ALS store/Response", (registry) => {
      const store = {};
      registry.register(store, undefined);
      als.run(store, () => {
        // Response captures the native async frame, which retains this store.
        store.response = new Response(null);
      });
    });
  },
};

export const backpressuredChunkCycle = {
  async test() {
    await assertCyclesCollected("backpressured TransformStream chunk", (registry) => {
      const stream = new TransformStream();
      registry.register(stream, undefined);
      // No reader: the queued chunk points back to its stream. Awaiting the
      // write, draining, or aborting would hang or dismantle the cycle under test.
      void stream.writable.getWriter().write(stream).catch(() => {});
    });
  },
};

export const iteratorCycle = {
  async test() {
    await assertCyclesCollected("ReadableStream.values iterator/reader", (registry) => {
      const stream = new ReadableStream();
      const iterator = stream.values();
      // The iterator's native reader retains the stream; do not release its lock.
      stream.iterator = iterator;
      registry.register(iterator, undefined);
    });
  },
};

export const pendingReads = {
  async test() {
    let producer;
    const pending = new ReadableStream({
      start(controller) { producer = controller; },
    }).getReader().read();
    // Leave reads pending without retaining the controller or the result promise.
    await assertCyclesCollected("pending stream read", (registry) => {
      const stream = new ReadableStream();
      registry.register(stream, undefined);
      void stream.getReader().read();
    });
    await assertCyclesCollected("pending BYOB read", (registry) => {
      const reader = new ReadableStream({ type: "bytes" }).getReader({ mode: "byob" });
      registry.register(reader, undefined);
      void reader.read(new Uint8Array(8));
    });
    producer.enqueue("live");
    producer.close();
    deepStrictEqual(await pending, { done: false, value: "live" });
  },
};

export class CursorProbe extends DurableObject {
  async check() {
    const query = "SELECT 1 AS x UNION ALL SELECT 2";
    for (const raw of [false, true]) {
      const iterate = (cursor) => raw ? cursor.raw() : cursor[Symbol.iterator]();
      const live = iterate(this.ctx.storage.sql.exec(query));
      await assertCyclesCollected(raw ? "raw cursor" : "row cursor", (registry) => {
        const cursor = this.ctx.storage.sql.exec(query);
        registry.register(cursor, undefined);
        // The iterator holds a native reference back to its unfinished cursor.
        cursor.iterator = iterate(cursor);
      });
      deepStrictEqual([...live], raw ? [[1], [2]] : [{ x: 1 }, { x: 2 }]);
    }
  }
}

export const cursorIteratorCycle = {
  async test(_controller, env) {
    await env.CURSORS.get(env.CURSORS.idFromName("gc")).check();
  },
};
