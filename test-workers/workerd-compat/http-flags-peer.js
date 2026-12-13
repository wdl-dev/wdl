import { WorkerEntrypoint } from "cloudflare:workers";

let followCount = 0;
export default class extends WorkerEntrypoint {
  followed() { return followCount; }
  fetch(request) {
    const path = new URL(request.url).pathname;
    if (path === "/proxy") {
      if (request.headers.get("x-wdl-internal-auth") !== "fixture") return new Response(null, { status: 401 });
      return new Response("private", { status: 307, headers: { location: "https://other.test/after" } });
    }
    if (path === "/redirect") return new Response(null, { status: 302, headers: { location: "/after" } });
    if (path === "/redirect-no-location") return new Response(null, { status: 302 });
    if (path === "/after") followCount++;
    if (request.headers.get("upgrade") === "websocket") {
      const [client, server] = Object.values(new WebSocketPair());
      server.accept();
      server.addEventListener("message", (event) => server.send(event.data));
      return new Response(null, { status: 101, webSocket: client });
    }
    return new Response("ok");
  }
}
