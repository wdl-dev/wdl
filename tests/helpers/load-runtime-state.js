import assert from "node:assert/strict";
import { importSpecifierReplacements, repositoryFileUrl, repositoryModuleDataUrl } from "./load-shared-module.js";
import { RUNTIME_METRICS_NOOP_URL } from "./mocks/runtime-metrics.js";
import { runtimeProxyBindingStubUrl } from "./runtime-proxy-stub.js";

const observability = repositoryFileUrl("shared/observability.js");

export const RUNTIME_STATE_URL = repositoryModuleDataUrl("runtime/runtime.js", importSpecifierReplacements({
  "shared-observability": observability,
  "shared-errors": repositoryFileUrl("shared/errors.js"),
  "shared-request-scope": repositoryModuleDataUrl("shared/request-scope.js", importSpecifierReplacements({
    "shared-observability": observability,
    "shared-respond": repositoryFileUrl("shared/respond.js"),
  })),
  "shared-worker-id": repositoryFileUrl("shared/worker-id.js"),
  "shared-workerd-compat-flags": repositoryFileUrl("shared/workerd-compat-flags.js"),
  "runtime-bindings-proxy": runtimeProxyBindingStubUrl(),
  "runtime-load-wrapper-generate": repositoryFileUrl("runtime/load/wrapper-generate.js"),
  "runtime-metrics": RUNTIME_METRICS_NOOP_URL,
}));

// Named workerd stubs share their startup result, including a rejected factory.
/** @param {(remove: () => void) => void | Promise<void>} [onAbort] */
export function namedLoader(onAbort = (remove) => remove()) {
  /** @type {Map<string, Promise<any>>} */
  const cache = new Map();
  return {
    cache,
    get(/** @type {string} */ name, /** @type {() => Promise<unknown>} */ factory) {
      const ready = cache.get(name) ?? Promise.resolve().then(factory);
      cache.set(name, ready);
      return {
        name,
        ready,
        getEntrypoint(/** @type {string} */ entry) {
          assert.equal(entry, "__WdlAbort__");
          return {
            async ready() { await ready; },
            async abort() {
              const code = await ready;
              assert.match(code.modules[code.mainModule], /class __WdlAbort__/);
              await onAbort(() => {
                if (cache.get(name) === ready) cache.delete(name);
              });
              throw new Error("internal error; reference = cleanup");
            },
          };
        },
      };
    },
  };
}
