import assert from "node:assert/strict";
import { proxyFetch, RedisProxyRedirectError } from "runtime-bindings-proxy";

export const fixedProxyDestination = {
  async test(_controller, env) {
    await assert.rejects(
      proxyFetch("https://fixture.test/proxy", {
        method: "POST", body: "fixture-body", redirect: "follow",
      }, { WDL_INTERNAL_AUTH_TOKEN: "fixture" }),
      (error) => error instanceof RedisProxyRedirectError && error.status === 307
    );
    assert.equal(await env.PEER.followed(), 0);
  },
};

export const redirectError = {
  async test(_controller, env) {
    const request = () => new Request("https://fixture.test/redirect", { redirect: "error" });
    if (env.MODERN) {
      await assert.rejects(fetch(request()), TypeError);
      await assert.rejects(fetch("https://fixture.test/redirect-no-location", { redirect: "error" }), TypeError);
    } else {
      assert.throws(request, TypeError);
    }
    assert.equal(await env.PEER.followed(), 0);
  },
};

export const webSocketUrl = {
  async test(_controller, env) {
    if (env.MODERN) {
      assert.throws(() => new WebSocket("ws://fixture.test/", ["echo", "Echo"]), { name: "SyntaxError" });
    } else {
      assert.throws(() => new WebSocket("http://fixture.test/"), { name: "SyntaxError" });
    }
    const socket = new WebSocket(env.MODERN ? "http://FIXTURE.test/a/../echo" : "ws://fixture.test/echo");
    const echo = new Promise((resolve, reject) => {
      socket.addEventListener("open", () => socket.send("ready"), { once: true });
      socket.addEventListener("message", (event) => resolve(event.data), { once: true });
      socket.addEventListener("error", (event) => reject(event.error), { once: true });
    });
    try {
      assert.equal(socket.url, "ws://fixture.test/echo");
      assert.equal(await echo, "ready");
      assert.equal(socket.protocol, env.MODERN ? "" : null);
    } finally {
      socket.close();
    }
  },
};
