using Workerd = import "/workerd/workerd.capnp";

const providerWorker :Workerd.Worker = (
  # This static local service is not a tenant isolate.
  limits = (memoryMb = 0),
  modules = [
    (name = "worker", esModule = embed "src/index.js"),
  ],
  compatibilityDate = "2026-04-24",
);
