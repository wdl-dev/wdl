import { DurableObject } from "cloudflare:workers";

export class RedirectProbe extends DurableObject {
  visits = { starts: 0, targets: 0 };

  async fetch(request) {
    const url = new URL(request.url);
    if (url.pathname === "/visits") return Response.json(this.visits);
    if (url.pathname === "/base/target") {
      this.visits.targets++;
      return new Response(`${request.method}:${await request.text()}`);
    }
    this.visits.starts++;
    return new Response("redirect", {
      status: Number(url.searchParams.get("status")),
      headers: url.searchParams.has("missing") ? {} : { location: "target" },
    });
  }
}

export default {
  async fetch(_request, env) {
    const stub = env.PROBE.get(env.PROBE.idFromName("main"));
    const results = [];
    for (const redirect of ["error", "manual", "follow"]) {
      for (const query of ["302", "307", "302&missing"]) {
        const url = "https://do.internal/base/start?status=" + query;
        try {
          const response = await stub.fetch(url, { redirect, method: "POST", body: "payload" });
          results.push([response.status, response.headers.get("location"), response.redirected, await response.text()]);
        } catch (err) {
          results.push(err.name);
        }
      }
    }
    const visits = await (await stub.fetch("https://do.internal/visits")).json();
    return Response.json({ results, visits });
  },
};
