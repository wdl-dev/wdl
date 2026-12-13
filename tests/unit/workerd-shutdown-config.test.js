import { test } from "node:test";
import assert from "node:assert/strict";
import { extractBraceBlock, yamlDocuments } from "../helpers/style-contract-scanner.js";
import { readRepoFile, withoutLineComments } from "../helpers/source-scan.js";

const WORKERD_SERVICES = ["gateway", "user-runtime", "system-runtime"];
const SHUTDOWN_ENV = "WORKERD_SHUTDOWN_DELAY_MS";
const SHUTDOWN_DELAY_MS = "10000";
const MINIMUM_GRACE_SECONDS = 40;
const TERRAFORM_RUNTIMES = [
  ["user-runtime", "runtime_service.tf"],
  ["system-runtime", "system_runtime_service.tf"],
];

/** @param {string} service */
function kubernetesPodSpec(service) {
  const resources = /** @type {Array<Record<string, any>>} */ (
    yamlDocuments(`deploy/kubernetes/base/${service}.yaml`).map((document) => document.toJS())
  );
  const workload = resources.find((resource) =>
    ["Deployment", "StatefulSet"].includes(resource.kind) && resource.metadata?.name === service
  );
  assert.ok(workload?.spec?.template?.spec, `${service} workload must exist`);
  const pod = /** @type {{
   *   containers: Array<Record<string, any>>,
   *   initContainers?: Array<Record<string, any>>,
   *   terminationGracePeriodSeconds?: number,
   * }} */ (workload.spec.template.spec);
  return pod;
}

/** @param {string} source @param {string} name */
function terraformContainer(source, name) {
  // Scope the HCL checks to one container, not its sibling proxy or ECS service.
  const start = new RegExp(`\\{\\s*name\\s*=\\s*"${RegExp.escape(name)}"`).exec(source);
  assert.ok(start, `${name} Terraform container must exist`);
  const container = extractBraceBlock(source, start.index);
  assert.ok(container, `${name} Terraform container must be complete`);
  return container;
}

test("Kubernetes workerd processes have native shutdown delay and a bounded Pod grace", () => {
  for (const service of WORKERD_SERVICES) {
    const pod = kubernetesPodSpec(service);
    const workerd = pod.containers.find((container) => container.name === service);
    assert.ok(workerd, `${service} app container must exist`);
    assert.deepEqual(workerd.command, ["workerd"], service);
    assert.deepEqual(
      workerd.env?.filter((/** @type {Record<string, any>} */ env) => env.name === SHUTDOWN_ENV),
      [{ name: SHUTDOWN_ENV, value: SHUTDOWN_DELAY_MS }],
      service,
    );
    assert.ok(Number.isInteger(pod.terminationGracePeriodSeconds), service);
    assert.ok((pod.terminationGracePeriodSeconds ?? 0) >= MINIMUM_GRACE_SECONDS, service);
    assert.equal(workerd.lifecycle?.preStop, undefined, `${service} uses native SIGTERM handling`);
  }
});

test("Kubernetes runtime proxies start healthy and terminate after workerd", () => {
  for (const service of ["user-runtime", "system-runtime"]) {
    const pod = kubernetesPodSpec(service);
    assert.equal(pod.containers.some((container) => container.name === "redis-proxy"), false, service);
    const proxies = pod.initContainers?.filter((container) => container.name === "redis-proxy") ?? [];
    assert.equal(proxies.length, 1, service);
    const [proxy] = proxies;
    assert.equal(proxy.restartPolicy, "Always", service);
    assert.deepEqual(proxy.command, ["/redis-proxy"], service);
    for (const probe of ["startupProbe", "readinessProbe", "livenessProbe"]) {
      assert.deepEqual(proxy[probe]?.exec?.command, ["/redis-proxy", "healthcheck"], `${service} ${probe}`);
    }
    assert.equal(proxy.lifecycle?.preStop, undefined, service);
    assert.equal(
      proxy.env?.some((/** @type {Record<string, any>} */ env) => env.name === SHUTDOWN_ENV) ?? false,
      false,
      `${service} delay belongs to workerd only`,
    );
  }
});

test("ECS ALB Gateway omits the workerd delay and keeps a 20-second stop timeout", () => {
  const source = withoutLineComments(readRepoFile("terraform/modules/compute/gateway_service.tf"));
  const gateway = terraformContainer(source, "gateway");
  assert.match(gateway, /entryPoint\s*=\s*\["workerd"\]/);
  assert.doesNotMatch(source, /WORKERD_SHUTDOWN_DELAY_MS/);
  assert.match(gateway, /stopTimeout\s*=\s*20\b/);
  assert.match(source, /target_group_arn\s*=\s*aws_lb_target_group\.gateway\.arn/);
});

test("ECS runtime containers keep their delay inside stopTimeout and preserve proxy ordering", () => {
  for (const [service, file] of TERRAFORM_RUNTIMES) {
    const source = withoutLineComments(readRepoFile(`terraform/modules/compute/${file}`));
    const workerd = terraformContainer(source, service);
    assert.match(workerd, /entryPoint\s*=\s*\["workerd"\]/, service);
    assert.match(workerd, /\{\s*name\s*=\s*"WORKERD_SHUTDOWN_DELAY_MS",\s*value\s*=\s*"10000"\s*\}/, service);
    assert.equal([...source.matchAll(/name\s*=\s*"WORKERD_SHUTDOWN_DELAY_MS"/g)].length, 1, service);
    const timeout = /stopTimeout\s*=\s*(\d+)\b/.exec(workerd);
    assert.ok(timeout, `${service} explicit stopTimeout`);
    assert.ok(Number(timeout[1]) >= MINIMUM_GRACE_SECONDS, service);
    assert.ok(Number(timeout[1]) <= 120, `${service} Fargate stopTimeout maximum`);
    assert.match(workerd, /dependsOn\s*=\s*\[\{\s*containerName\s*=\s*"redis-proxy"\s*condition\s*=\s*"HEALTHY"\s*\}\]/, service);
    const proxy = terraformContainer(source, "redis-proxy");
    assert.match(proxy, /healthCheck\s*=\s*local\.redis_proxy_health_check/, service);
    assert.match(proxy, /stopTimeout\s*=\s*20\b/, service);
    assert.doesNotMatch(proxy, /WORKERD_SHUTDOWN_DELAY_MS/, service);
  }
});

test("Compose limits shutdown delay to unsupervised workerd and keeps dependencies alive", () => {
  const [document] = yamlDocuments("docker-compose.yml");
  const { services } = /** @type {{ services: Record<string, any> }} */ (document.toJS());
  for (const service of WORKERD_SERVICES) {
    const workerd = services[service];
    assert.deepEqual(workerd.entrypoint, ["workerd"], service);
    assert.equal(workerd.environment?.[SHUTDOWN_ENV], SHUTDOWN_DELAY_MS, service);
    assert.equal(workerd.stop_grace_period, "40s", service);
  }
  for (const [service, proxy] of [
    ["user-runtime", "redis-proxy-user"],
    ["system-runtime", "redis-proxy-system"],
  ]) {
    assert.equal(services[service].depends_on?.[proxy]?.condition, "service_healthy", service);
  }
  for (const service of ["user-runtime", "system-runtime", "envoy"]) {
    assert.equal(services.gateway.depends_on?.[service]?.condition, "service_healthy", service);
  }
  for (const [service, config] of Object.entries(services)) {
    if (!WORKERD_SERVICES.includes(service)) {
      assert.equal(config.environment?.[SHUTDOWN_ENV], undefined, service);
    }
  }
});

test("D1 and DO keep supervisor-owned shutdown without inheriting the workerd delay", () => {
  for (const service of ["d1-runtime", "do-runtime"]) {
    const pod = kubernetesPodSpec(service);
    for (const container of [...pod.containers, ...(pod.initContainers ?? [])]) {
      assert.equal(
        container.env?.some((/** @type {Record<string, any>} */ env) => env.name === SHUTDOWN_ENV) ?? false,
        false,
        `${service}/${container.name}`,
      );
    }
  }
  for (const file of ["locals.tf", "d1_runtime_service.tf", "do_runtime_service.tf"]) {
    assert.doesNotMatch(readRepoFile(`terraform/modules/compute/${file}`), /WORKERD_SHUTDOWN_DELAY_MS/, file);
  }
  for (const file of [
    "deploy/kubernetes/base/kustomization.yaml",
    "deploy/kubernetes/overlays/local/kustomization.yaml",
  ]) {
    assert.doesNotMatch(readRepoFile(file), /WORKERD_SHUTDOWN_DELAY_MS/, file);
  }
});
