import worker from "./worker.js";

function probe(op, newline = false) {
  return {
    async test(_controller, env) {
      const protocol = Cloudflare.compatibilityFlags.d1_binding_jsrpc ? "rpc" : "http";
      const request = new Request(`https://d1.test/?op=${op}${newline ? "&newline" : ""}`);
      const result = await worker.fetch(request, env);
      if (!result.ok) throw new Error(`${op} returned ${result.status}`);
      console.log(JSON.stringify({ protocol, op, value: await result.json() }));
    },
  };
}

export const blob = probe("blob");
export const raw = probe("raw");
export const batchError = probe("batch-error");
export const sqlDefaults = probe("sql-defaults");
export const execSelectDrop = probe("exec-select-drop");
export const execSelectDropNewline = probe("exec-select-drop", true);
export const execReturningInsert = probe("exec-returning-insert");
export const execReturningInsertNewline = probe("exec-returning-insert", true);
