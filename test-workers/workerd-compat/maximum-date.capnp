using Workerd = import "/workerd/workerd.capnp";

# Deliberately too new: validation reports the binary's limit separately from today.
const config :Workerd.Config = (
  tracing = (),
  services = [
    (name = "maximum-date", worker = (
      compatibilityDate = "2099-01-01",
      modules = [(name = "probe.js", esModule = "export default { test() {} };")],
    )),
  ],
);
