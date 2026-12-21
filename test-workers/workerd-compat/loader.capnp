using Workerd = import "/workerd/workerd.capnp";

const config :Workerd.Config = (
  services = [
    (name = "host", worker = (
      compatibilityDate = "2026-04-24",
      compatibilityFlags = [
        "nodejs_compat", "no_nodejs_global_timers", "enable_request_signal",
        "rpc_dispose_cancels_call"
      ],
      modules = [
        (name = "worker", esModule = embed "loader.js"),
        (name = "runtime-state", esModule = embed "../../runtime/runtime.js"),
        (name = "runtime-dispatch", esModule = embed "../../runtime/dispatch.js"),
        (name = "runtime-dispatch-workflow-json", esModule = embed "../../runtime/dispatch/workflow-json.js"),
        (name = "runtime-dispatch-workflow-replay-cache", esModule = embed "../../runtime/dispatch/workflow-replay-cache.js"),
        (name = "runtime-dispatch-workflow-step", esModule = embed "../../runtime/dispatch/workflow-step.js"),
        (name = "runtime-infrastructure-error", esModule = embed "../../runtime/infrastructure-error.js"),
        (name = "runtime-lib", esModule = embed "../../runtime/lib.js"),
        (name = "runtime-tail-forwarder", esModule = embed "../../runtime/tail-forwarder.js"),
        (name = "runtime-load-module-rewrite", esModule = embed "../../runtime/load/module-rewrite.js"),
        (name = "runtime-load-wrapper-generate", esModule = embed "../../runtime/load/wrapper-generate.js"),
        (name = "runtime-bindings-proxy", esModule = embed "../../runtime/bindings/proxy.js"),
        (name = "runtime-metrics", esModule = embed "../../runtime/metrics.js"),
        (name = "shared-errors", esModule = embed "../../shared/errors.js"),
        (name = "errors.js", esModule = embed "../../shared/errors.js"),
        (name = "hex.js", esModule = embed "../../shared/hex.js"),
        (name = "shared-internal-auth", esModule = embed "../../shared/internal-auth.js"),
        (name = "shared-observability", esModule = embed "../../shared/observability.js"),
        (name = "shared-request-scope", esModule = embed "../../shared/request-scope.js"),
        (name = "shared-respond", esModule = embed "../../shared/respond.js"),
        (name = "shared-base64", esModule = embed "../../shared/base64.js"),
        (name = "shared-bounded-body", esModule = embed "../../shared/bounded-body.js"),
        (name = "shared-ns-pattern", esModule = embed "../../shared/ns-pattern.js"),
        (name = "shared-utf8", esModule = embed "../../shared/utf8.js"),
        (name = "shared-worker-contract", esModule = embed "../../shared/worker-contract.js"),
        (name = "shared-worker-id", esModule = embed "../../shared/worker-id.js"),
        (name = "ns-pattern.js", esModule = embed "../../shared/ns-pattern.js"),
        (name = "worker-contract.js", esModule = embed "../../shared/worker-contract.js"),
        (name = "shared-workerd-compat-flags", esModule = embed "../../shared/workerd-compat-flags.js"),
      ],
      bindings = [
        (name = "SELF", service = "host"),
        (name = "LOADER", workerLoader = (id = "loader-test")),
      ],
    )),
  ],
);
