using Workerd = import "/workerd/workerd.capnp";

# Only the opt-in differential test runs this config, in a disposable container.
const config :Workerd.Config = (
  tracing = (),
  services = [
    (name = "storage", disk = (writable = true)),
    (name = "d1", worker = (
      compatibilityDate = "2026-04-24",
      modules = [(name = "d1.js", bundled = "/workerd/d1.js")],
      durableObjectNamespaces = [
        (className = "D1Database", uniqueKey = "wdl-native-d1-test", enableSql = true),
      ],
      durableObjectStorage = (localDisk = "storage"),
      bindings = [(name = "DATABASE", durableObjectNamespace = "D1Database")],
    )),
    (name = "http", worker = (
      compatibilityDate = "2026-04-24",
      modules = .modules,
      bindings = [(name = "DB", wrapped = (
        moduleName = "cloudflare-internal:d1-api",
        innerBindings = [(name = "fetcher", service = (
          name = "d1", props = (json = "{\"database\":\"http\"}"),
        ))],
      ))],
    )),
    (name = "rpc", worker = (
      compatibilityDate = "2026-04-24",
      compatibilityFlags = ["d1_binding_jsrpc"],
      modules = .modules,
      bindings = [(name = "DB", wrapped = (
        moduleName = "cloudflare-internal:d1-api",
        innerBindings = [(name = "fetcher", service = (
          name = "d1", props = (json = "{\"database\":\"rpc\"}"),
        ))],
      ))],
    )),
  ],
);

const modules :List(Workerd.Worker.Module) = [
  (name = "native.js", esModule = embed "native.js"),
  (name = "worker.js", esModule = embed "src/index.js"),
];
