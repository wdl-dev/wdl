// workflow-step and tests share one replay-cache module instance so tests can
// reset the owning state.

import {
  moduleDataUrl,
  repositoryFileUrl,
  repositoryModuleDataUrl,
  runtimeLibModuleDataUrl,
} from "./load-shared-module.js";
import { runtimeProxyBindingStubUrl, sharedInternalAuthUrl } from "./runtime-proxy-stub.js";

const PROXY_BINDING_URL = runtimeProxyBindingStubUrl();
const SHARED_INTERNAL_AUTH_URL = sharedInternalAuthUrl();
const RESPOND_URL = repositoryFileUrl("shared/respond.js");
const BOUNDED_BODY_URL = repositoryFileUrl("shared/bounded-body.js");
const SHARED_ERRORS_URL = repositoryFileUrl("shared/errors.js");
const SHARED_UTF8_URL = repositoryFileUrl("shared/utf8.js");
const RUNTIME_LIB_URL = runtimeLibModuleDataUrl();
const RUNTIME_INFRASTRUCTURE_ERROR_URL = repositoryFileUrl("runtime/infrastructure-error.js");
const RUNTIME_LOAD_MODULE_REWRITE_URL = repositoryFileUrl("runtime/load/module-rewrite.js");
const CLOUDFLARE_WORKERS_URL = moduleDataUrl(`
export class WorkerEntrypoint {
  constructor(ctx, env) {
    this.ctx = ctx;
    this.env = env;
  }
}
`);
const METRICS_MOCK_URL = moduleDataUrl(`
export const metrics = {
  increment() {},
  setGauge() {},
};
`);

/** @type {Promise<Record<string, any>> | null} */
let dispatchPromise = null;

/** @returns {Promise<Record<string, any>>} */
export async function loadRuntimeDispatch() {
  if (dispatchPromise) return dispatchPromise;
  dispatchPromise = (async () => {
    const workflowJsonUrl = repositoryModuleDataUrl("runtime/dispatch/workflow-json.js", [
      [/from "shared-utf8";/, `from ${JSON.stringify(SHARED_UTF8_URL)};`],
    ]);
    const workflowReplayCacheUrl = repositoryModuleDataUrl("runtime/dispatch/workflow-replay-cache.js", [
      [/from "runtime-metrics";/, `from ${JSON.stringify(METRICS_MOCK_URL)};`],
      [/from "shared-utf8";/, `from ${JSON.stringify(SHARED_UTF8_URL)};`],
    ]);
    const workflowStepUrl = repositoryModuleDataUrl("runtime/dispatch/workflow-step.js", [
      [/from "shared-bounded-body";/, `from ${JSON.stringify(BOUNDED_BODY_URL)};`],
      [/from "shared-internal-auth";/, `from ${JSON.stringify(SHARED_INTERNAL_AUTH_URL)};`],
      [/from "shared-respond";/, `from ${JSON.stringify(RESPOND_URL)};`],
      [/from "runtime-infrastructure-error";/, `from ${JSON.stringify(RUNTIME_INFRASTRUCTURE_ERROR_URL)};`],
      [/from "runtime-dispatch-workflow-json";/g, `from ${JSON.stringify(workflowJsonUrl)};`],
      [/from "runtime-dispatch-workflow-replay-cache";/g, `from ${JSON.stringify(workflowReplayCacheUrl)};`],
    ]);
    const tailForwarderUrl = repositoryModuleDataUrl("runtime/tail-forwarder.js", [
      [/from "runtime-bindings-proxy";/, `from ${JSON.stringify(PROXY_BINDING_URL)};`],
      [/from "shared-errors";/, `from ${JSON.stringify(SHARED_ERRORS_URL)};`],
      [/from "shared-utf8";/, `from ${JSON.stringify(SHARED_UTF8_URL)};`],
    ]);

    const runtimeDispatchUrl = repositoryModuleDataUrl("runtime/dispatch.js", [
      [/from "cloudflare:workers";/, `from ${JSON.stringify(CLOUDFLARE_WORKERS_URL)};`],
      [/from "shared-respond";/, `from ${JSON.stringify(RESPOND_URL)};`],
      [/from "shared-bounded-body";/, `from ${JSON.stringify(BOUNDED_BODY_URL)};`],
      [/from "shared-errors";/, `from ${JSON.stringify(SHARED_ERRORS_URL)};`],
      [/from "shared-internal-auth";/, `from ${JSON.stringify(SHARED_INTERNAL_AUTH_URL)};`],
      [/from "runtime-lib";/, `from ${JSON.stringify(RUNTIME_LIB_URL)};`],
      [/from "runtime-infrastructure-error";/, `from ${JSON.stringify(RUNTIME_INFRASTRUCTURE_ERROR_URL)};`],
      [/from "runtime-load-module-rewrite";/, `from ${JSON.stringify(RUNTIME_LOAD_MODULE_REWRITE_URL)};`],
      [/from "runtime-load-wrapper-generate";/, `from ${JSON.stringify(repositoryFileUrl("runtime/load/wrapper-generate.js"))};`],
      [/from "runtime-metrics";/, `from ${JSON.stringify(METRICS_MOCK_URL)};`],
      [/from "runtime-dispatch-workflow-json";/g, `from ${JSON.stringify(workflowJsonUrl)};`],
      [/from "runtime-dispatch-workflow-step";/g, `from ${JSON.stringify(workflowStepUrl)};`],
      [/from "runtime-tail-forwarder";/, `from ${JSON.stringify(tailForwarderUrl)};`],
    ]);
    const [runtimeInfrastructureError, runtimeDispatchWorkflowReplayCache, runtimeDispatchWorkflowStep, runtimeDispatch] = await Promise.all([
      import(RUNTIME_INFRASTRUCTURE_ERROR_URL),
      import(workflowReplayCacheUrl),
      import(workflowStepUrl),
      import(runtimeDispatchUrl),
    ]);
    return {
      runtimeDispatchUrl,
      runtimeDispatch,
      runtimeDispatchWorkflowReplayCache,
      runtimeDispatchWorkflowStep,
      runtimeInfrastructureError,
    };
  })();
  return dispatchPromise;
}
