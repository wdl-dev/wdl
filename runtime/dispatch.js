// Worker-event dispatch helpers for runtime. This module owns loaded-worker
// fetch plus _scheduled/_queued body parsing, handler dispatch, tail
// invocation events, and outcome response shaping; runtime/index.js delegates
// worker-event routes here.

import { WorkerEntrypoint } from "cloudflare:workers";
import { internalErrorResponse, jsonError, jsonResponse } from "shared-respond";
import { BodyTooLargeError, readBoundedText } from "shared-bounded-body";
import { withInternalAuthEntries } from "shared-internal-auth";
import { errorMessage } from "shared-errors";
import {
  decodeQueuedDispatchMessages,
  normalizeWorkflowNotifyBody,
  normalizeWorkflowRunBody,
  normalizeQueuedDispatchBody,
  normalizeScheduledDispatchBody,
} from "runtime-lib";
import {
  emitRuntimeTailEvent,
  fetchTailFields,
  startTailEnvelope,
} from "runtime-tail-forwarder";
import {
  workflowJsonResponse,
  workflowStepError,
} from "runtime-dispatch-workflow-json";
import {
  createStepController,
  isWorkflowInfrastructureError,
  isWorkflowSuspensionSignal,
  WORKFLOW_BACKEND_UNAVAILABLE_CODE,
  WORKFLOW_BACKEND_UNAVAILABLE_MESSAGE,
  workflowError,
  workflowInFlightSettleTimeoutError,
  workflowInfrastructureError,
  workflowInfrastructureLogError,
} from "runtime-dispatch-workflow-step";
import {
  KV_READ_INFRASTRUCTURE_ERROR_CODE,
  WORKFLOW_INFRASTRUCTURE_REPORT_ORIGIN,
} from "runtime-infrastructure-error";
import { WORKFLOW_INFRASTRUCTURE_REPORTER_PROP } from "runtime-load-module-rewrite";
import { BUNDLE_LOAD_FAILURE_MESSAGE } from "runtime-load-wrapper-generate";

const WORKFLOW_INFRASTRUCTURE_REPORT_ID_PROP =
  `${WORKFLOW_INFRASTRUCTURE_REPORTER_PROP}Id`;
const WORKFLOW_INFRASTRUCTURE_REPORT_FAILURE_PREFIX =
  `${WORKFLOW_INFRASTRUCTURE_REPORTER_PROP}:`;

/**
 * @typedef {{ respond(response: Response): Response, markError(err: unknown): void, requestId: string }} DispatchScope
 * @typedef {{ fetch(request: Request): Promise<Response>, scheduled?(controller: unknown): Promise<unknown>, queue?(queueName: string, messages: unknown[]): Promise<unknown>, run?(event: unknown, step: unknown): Promise<unknown> & Disposable }} LoadedEntrypoint
 * @typedef {{ getEntrypoint(name?: string, options?: { props?: Record<string, unknown> }): LoadedEntrypoint }} LoadedWorkerStub
 * @typedef {{ namespace: string, workerName: string, workerId: string, requestId: string | null }} RuntimeIdentity
 * @typedef {{ waitUntil?(promise: Promise<unknown>): void, exports?: unknown }} RuntimeCtx
 * @typedef {{ WORKFLOWS_BACKEND?: { fetch(input: RequestInfo | URL, init?: RequestInit): Promise<Response> } | null, WDL_INTERNAL_AUTH_TOKEN?: unknown, [key: string]: unknown }} RuntimeEnv
 * @typedef {{ ns: string, worker: string, frozenVersion: string, workflowName: string, workflowKey: string, className: string, instanceId: string, generation: number, runToken: string, createdAtMs: number, dispatchDeadlineMs: number, event: unknown }} WorkflowRunDispatch
 * @typedef {() => import("runtime-state").BundleFailure | null} LoadFailure
 * @typedef {{ request: Request, scope: DispatchScope, env: RuntimeEnv, ctx: RuntimeCtx, identity: RuntimeIdentity }} WorkerDispatchArgs
 * @typedef {{ stub: LoadedWorkerStub, keepStartupAlive(): void, loadFailure: LoadFailure }} InternalWorker
 * @typedef {() => Promise<InternalWorker>} LoadWorker
 */

const SMALL_DISPATCH_JSON_BODY_BYTES = 256 * 1024;
// Workflow run dispatch carries instance params, capped by Rust's
// MAX_WORKFLOW_PARAMS_BYTES (1MiB), plus identity framing. Event notify uses a
// separate smaller payload cap and stays on SMALL_DISPATCH_JSON_BODY_BYTES.
const WORKFLOW_RUN_DISPATCH_JSON_BODY_BYTES = 2 * 1024 * 1024;
const WORKFLOW_DISPATCH_RESPONSE_HEADROOM_MS = 1000;
// Queue dispatch bodies carry base64-encoded message bodies. The scheduler may
// dispatch up to 100 messages, each with a 128KB raw body, so this private
// endpoint needs a larger cap than control-ish scheduled/workflow notify bodies.
const QUEUE_DISPATCH_JSON_BODY_BYTES = 20 * 1024 * 1024;

/** @param {RuntimeEnv} env */
function workflowBackendForStep(env) {
  const backend = env?.WORKFLOWS_BACKEND;
  if (!backend || typeof backend.fetch !== "function") return backend;
  return {
    async fetch(
      /** @type {RequestInfo | URL} */ input,
      /** @type {RequestInit} */ init = {}
    ) {
      return await backend.fetch(input, {
        ...init,
        headers: withInternalAuthEntries(init?.headers, env),
      });
    },
  };
}

/** @param {number} deadlineMs @param {string} diagnostic */
function assertWorkflowDispatchDeadline(deadlineMs, diagnostic) {
  if (Date.now() >= deadlineMs) {
    throw workflowInfrastructureError(diagnostic);
  }
}

/**
 * @param {Promise<unknown> & Disposable} call
 * @param {number} deadlineMs
 */
async function runWorkflowBeforeDeadline(call, deadlineMs) {
  const deadline = Promise.withResolvers();
  const timeout = setTimeout(() => {
    // Keep the deadline authoritative even if disposal rejects the native
    // call with AbortError or the RPC session has already closed.
    deadline.reject(workflowInfrastructureError(
      "Workflow dispatch deadline expired before terminal outcome"
    ));
    try { call[Symbol.dispose](); } catch {}
  }, Math.max(0, deadlineMs - Date.now()));
  try {
    return await Promise.race([call, deadline.promise]);
  } finally {
    clearTimeout(timeout);
  }
}

/** @type {Map<string, { reported: boolean }>} */
const workflowInfrastructureReports = new Map();

/** @param {unknown} props @param {unknown} code */
function recordWorkflowInfrastructureReport(props, code) {
  if (code !== KV_READ_INFRASTRUCTURE_ERROR_CODE) {
    throw new TypeError("Workflow infrastructure report code is invalid");
  }
  const reportId = /** @type {Record<string, unknown> | null | undefined} */ (props)?.reportId;
  const state = typeof reportId === "string"
    ? workflowInfrastructureReports.get(reportId)
    : undefined;
  if (!state) {
    throw new TypeError("Workflow infrastructure report is closed or invalid");
  }
  state.reported = true;
}

/** @param {unknown} error @param {string} reportId */
function isWorkflowInfrastructureReportFailure(error, reportId) {
  if (error === null || (typeof error !== "object" && typeof error !== "function")) {
    return false;
  }
  try {
    return /** @type {Record<string, unknown>} */ (error).message ===
      `${WORKFLOW_INFRASTRUCTURE_REPORT_FAILURE_PREFIX}${reportId}`;
  } catch {
    return false;
  }
}

export class WorkflowInfrastructureReporter extends WorkerEntrypoint {
  /** @param {Request} request */
  fetch(request) {
    const url = new URL(request.url);
    if (
      request.method !== "GET" ||
      url.origin !== WORKFLOW_INFRASTRUCTURE_REPORT_ORIGIN ||
      url.pathname !== `/${KV_READ_INFRASTRUCTURE_ERROR_CODE}`
    ) {
      throw new TypeError("Workflow infrastructure report request is invalid");
    }
    recordWorkflowInfrastructureReport(this.ctx.props, KV_READ_INFRASTRUCTURE_ERROR_CODE);
    return new Response(null, { status: 204 });
  }
}

function beginWorkflowInfrastructureReport() {
  let id;
  do {
    id = crypto.randomUUID();
  } while (workflowInfrastructureReports.has(id));
  const state = { reported: false };
  workflowInfrastructureReports.set(id, state);
  return {
    id,
    /** @param {unknown} [error] */
    reported: (error) => {
      if (!state.reported && isWorkflowInfrastructureReportFailure(error, id)) {
        state.reported = true;
      }
      return state.reported;
    },
    close: () => workflowInfrastructureReports.delete(id),
  };
}

/** @param {unknown} result */
function queueDispatchResult(result) {
  if (
    result === null ||
    typeof result !== "object" ||
    Array.isArray(result)
  ) {
    throw new TypeError("queue handler returned an invalid result envelope");
  }
  const record = /** @type {Record<string, unknown>} */ (result);
  /** @type {Record<string, unknown>} */
  const out = {};
  if (!Object.hasOwn(record, "outcome") || typeof record.outcome !== "string") {
    throw new TypeError("queue handler returned an invalid outcome");
  }
  out.outcome = record.outcome;
  if (Object.hasOwn(record, "ackAll")) {
    if (typeof record.ackAll !== "boolean") {
      throw new TypeError("queue handler returned an invalid ackAll value");
    }
    out.ackAll = record.ackAll;
  }
  if (Object.hasOwn(record, "explicitAcks")) {
    if (!Array.isArray(record.explicitAcks)) {
      throw new TypeError("queue handler returned invalid explicitAcks");
    }
    out.explicitAcks = record.explicitAcks;
  }
  if (Object.hasOwn(record, "retryMessages")) {
    if (!Array.isArray(record.retryMessages)) {
      throw new TypeError("queue handler returned invalid retryMessages");
    }
    out.retryMessages = record.retryMessages;
  }
  if (Object.hasOwn(record, "retryBatch")) {
    if (
      record.retryBatch === null ||
      typeof record.retryBatch !== "object" ||
      Array.isArray(record.retryBatch)
    ) {
      throw new TypeError("queue handler returned an invalid retryBatch");
    }
    out.retryBatch = record.retryBatch;
  }
  return out;
}

/** @param {Request} request @param {number} maxBytes */
async function readJsonBody(request, maxBytes) {
  try {
    return { body: JSON.parse(await readBoundedText(request, maxBytes)) };
  } catch (err) {
    if (err instanceof BodyTooLargeError) {
      return {
        response: jsonError(
          413,
          "request_body_too_large",
          `Body exceeds ${maxBytes} byte limit`
        ),
      };
    }
    return {
      response: jsonError(400, "invalid_json", "Body must be valid JSON"),
    };
  }
}

/** @param {{ scheduledTime: number, cron: string }} scheduled */
function scheduledTailFields(scheduled) {
  return {
    scheduled_time: scheduled.scheduledTime,
    cron: scheduled.cron,
  };
}

/** @param {{ queueName: string }} queued @param {number} batchSize */
function queueTailFields(queued, batchSize) {
  return {
    queue: queued.queueName,
    batch_size: batchSize,
  };
}

/** @param {{ workflowName: string, workflowKey: string, className: string, instanceId: string, generation: number }} run */
function workflowTailFields(run) {
  return {
    workflow: run.workflowName,
    workflow_key: run.workflowKey,
    workflow_class: run.className,
    instance_id: run.instanceId,
    generation: run.generation,
  };
}

/** @param {WorkerDispatchArgs & { stub: LoadedWorkerStub, keepStartupAlive(): void }} args */
export async function handleFetchDispatch({ request, stub, keepStartupAlive, scope, env, ctx, identity }) {
  let tail;
  try {
    tail = startTailEnvelope({
      env, ctx, identity,
      event: "worker_fetch",
      fields: () => fetchTailFields(request),
    });
    const response = await stub.getEntrypoint().fetch(request);
    tail.finish({
      outcome: "ok",
      status: response.status,
    });
    return scope.respond(response);
  } catch (err) {
    keepStartupAlive();
    scope.markError(err);
    tail?.finishError(err);
    return scope.respond(internalErrorResponse(502, "runtime_error", "Runtime error", scope.requestId));
  }
}

/** @param {Request} request */
export async function readWorkflowRunDispatch(request) {
  const parsed = await readJsonBody(request, WORKFLOW_RUN_DISPATCH_JSON_BODY_BYTES);
  if (parsed.response) return parsed;
  try {
    return { body: normalizeWorkflowRunBody(parsed.body) };
  } catch (err) {
    return {
      response: jsonError(400, "invalid_workflow_run_body", errorMessage(err)),
    };
  }
}

/** @param {Request} request */
export async function readWorkflowNotifyDispatch(request) {
  const parsed = await readJsonBody(request, SMALL_DISPATCH_JSON_BODY_BYTES);
  if (parsed.response) return parsed;
  try {
    return { body: normalizeWorkflowNotifyBody(parsed.body) };
  } catch (err) {
    return {
      response: jsonError(400, "invalid_workflow_notify_body", errorMessage(err)),
    };
  }
}

/** @param {{ run: WorkflowRunDispatch, loadWorker: LoadWorker, scope: DispatchScope, env: RuntimeEnv, ctx: RuntimeCtx, identity: RuntimeIdentity }} args */
export async function handleWorkflowRunDispatch({ run, loadWorker, scope, env, ctx, identity }) {
  const startedAt = Date.now();
  const siblingSettleDeadlineMs = run.dispatchDeadlineMs - WORKFLOW_DISPATCH_RESPONSE_HEADROOM_MS;
  const fields = workflowTailFields(run);
  const startTailEvent = emitRuntimeTailEvent({
    env, ctx, identity,
    event: "worker_workflow",
    phase: "start",
    fields,
  });
  const infrastructureReport = beginWorkflowInfrastructureReport();
  /** @type {InternalWorker | null} */
  let worker = null;
  /** @type {ReturnType<typeof createStepController> | null} */
  let step = null;
  /** @param {unknown} error */
  const finishInfrastructureFailure = (error) => {
    const durationMs = Date.now() - startedAt;
    scope.markError(isWorkflowInfrastructureError(error) ? workflowInfrastructureLogError(error) : error);
    emitRuntimeTailEvent({
      env, ctx, identity,
      event: "worker_workflow",
      phase: "finish",
      after: startTailEvent,
      fields: {
        ...fields,
        outcome: "error",
        error: WORKFLOW_BACKEND_UNAVAILABLE_MESSAGE,
        duration_ms: durationMs,
      },
    });
    return scope.respond(internalErrorResponse(
      503,
      WORKFLOW_BACKEND_UNAVAILABLE_CODE,
      WORKFLOW_BACKEND_UNAVAILABLE_MESSAGE,
      scope.requestId
    ));
  };
  const finishDeadlineFailure = () => finishInfrastructureFailure(
    workflowInfrastructureError(
      "Workflow dispatch deadline expired before terminal outcome"
    )
  );
  try {
    assertWorkflowDispatchDeadline(
      run.dispatchDeadlineMs,
      "Workflow dispatch deadline expired before tenant execution"
    );
    const runtimeExports = /** @type {{ WorkflowInfrastructureReporter?: (options: { props: { reportId: string } }) => unknown }} */ (
      ctx.exports
    );
    if (typeof runtimeExports?.WorkflowInfrastructureReporter !== "function") {
      throw workflowInfrastructureError(
        "Workflow infrastructure reporter binding is unavailable"
      );
    }
    const reporter = runtimeExports.WorkflowInfrastructureReporter({
      props: { reportId: infrastructureReport.id },
    });
    worker = await loadWorker();
    assertWorkflowDispatchDeadline(run.dispatchDeadlineMs, "Workflow dispatch deadline expired during worker lookup");
    const entry = worker.stub.getEntrypoint(run.className, {
      props: {
        [WORKFLOW_INFRASTRUCTURE_REPORTER_PROP]: reporter,
        [WORKFLOW_INFRASTRUCTURE_REPORT_ID_PROP]: infrastructureReport.id,
      },
    });
    const stepController = createStepController(
      run,
      workflowBackendForStep(env),
      scope.requestId,
      infrastructureReport.reported
    );
    step = stepController;
    const runEntrypoint = entry.run;
    if (typeof runEntrypoint !== "function") {
      throw workflowStepError("workflow_invalid_step", `workflow class ${run.className} does not expose run()`);
    }
    assertWorkflowDispatchDeadline(
      run.dispatchDeadlineMs,
      "Workflow dispatch deadline expired before tenant execution"
    );
    // Call the receiver-independent method directly: an async wrapper would
    // replace the native RPC promise and drop its disposer.
    const output = await runWorkflowBeforeDeadline(
      runEntrypoint(run.event, stepController.facade),
      run.dispatchDeadlineMs
    );
    step.closeForRunReturn();
    if (step.hasInFlightSteps()) {
      throw workflowStepError("workflow_invalid_step", "workflow run returned while workflow steps were still in flight");
    }
    if (step.hasTerminalStepFailure()) throw step.terminalStepFailure();
    if (step.isSuspended()) {
      throw workflowStepError("workflow_invalid_step", "workflow run returned after a step suspension was registered");
    }
    assertWorkflowDispatchDeadline(
      run.dispatchDeadlineMs,
      "Workflow dispatch deadline expired before terminal outcome"
    );
    const durationMs = Date.now() - startedAt;
    const response = workflowJsonResponse(
      200,
      "{\"outcome\":\"completed\",",
      "output",
      output ?? null,
      "output",
      durationMs
    );
    if (Date.now() >= run.dispatchDeadlineMs) return finishDeadlineFailure();
    emitRuntimeTailEvent({
      env, ctx, identity,
      event: "worker_workflow",
      phase: "finish",
      after: startTailEvent,
      fields: {
        ...fields,
        outcome: "completed",
        duration_ms: durationMs,
      },
    });
    return scope.respond(response);
  } catch (err) {
    if (!worker) return finishInfrastructureFailure(err);
    // Only the host factory knows whether a missing class came from the
    // cleanup worker. Never infer a retry from a tenant-controlled exception.
    const failure = worker.loadFailure();
    if (failure === "unavailable") {
      return finishInfrastructureFailure(workflowInfrastructureError("Workflow bundle read failed"));
    }
    let caught = failure ? new Error(BUNDLE_LOAD_FAILURE_MESSAGE) : err;
    const caughtSuspended = Boolean(
      step?.isSuspended() && isWorkflowSuspensionSignal(caught)
    );
    // A deadline or a synchronous dispatch failure can return a response
    // before the native loader has called back. Suspension proves delivery.
    if (!caughtSuspended) worker.keepStartupAlive();
    if (step?.hasInFlightSteps()) {
      const caughtTrackedStepFailure = step.isTrackedStepFailure(caught);
      if (caughtSuspended || caughtTrackedStepFailure) {
        step.closeStepAdmission();
      } else {
        step.closeForRunReturn();
      }
      const settleBudgetMs = Math.max(0, siblingSettleDeadlineMs - Date.now());
      const settled = await step.waitForInFlightSteps(settleBudgetMs);
      if (!settled) {
        step.closeForRunReturn();
        caught = workflowInFlightSettleTimeoutError();
      }
    }
    step?.closeForRunReturn();
    if (infrastructureReport.reported(caught)) {
      caught = workflowInfrastructureError(
        "Runtime KV infrastructure failure escaped tenant boundary"
      );
    }
    if (!isWorkflowInfrastructureError(caught) && Date.now() >= run.dispatchDeadlineMs) {
      caught = workflowInfrastructureError(
        "Workflow dispatch deadline expired before terminal outcome"
      );
    }
    let terminalStepError = null;
    if (step?.hasTerminalStepFailure()) {
      const recordedFailure = step.terminalStepFailure();
      if (
        isWorkflowInfrastructureError(recordedFailure) ||
        !isWorkflowInfrastructureError(caught)
      ) {
        caught = recordedFailure;
        terminalStepError = step.terminalStepError();
      }
    }
    const caughtIsSuspension = Boolean(
      !terminalStepError &&
      step?.isSuspended() &&
      isWorkflowSuspensionSignal(caught)
    );
    if (isWorkflowInfrastructureError(caught)) {
      return finishInfrastructureFailure(caught);
    }
    if (caughtIsSuspension) {
      const durationMs = Date.now() - startedAt;
      const response = jsonResponse(200, {
        outcome: "suspended",
        duration_ms: durationMs,
      });
      if (Date.now() >= run.dispatchDeadlineMs) return finishDeadlineFailure();
      emitRuntimeTailEvent({
        env, ctx, identity,
        event: "worker_workflow",
        phase: "finish",
        after: startTailEvent,
        fields: {
          ...fields,
          outcome: "suspended",
          duration_ms: durationMs,
        },
      });
      return scope.respond(response);
    }
    const durationMs = Date.now() - startedAt;
    const error = terminalStepError ?? workflowError(caught);
    let response;
    try {
      response = workflowJsonResponse(
        200,
        "{\"outcome\":\"failed\",",
        "error",
        error,
        "error",
        durationMs
      );
    } catch (serializeErr) {
      response = workflowJsonResponse(
        200,
        "{\"outcome\":\"failed\",",
        "error",
        workflowError(serializeErr),
        "error",
        durationMs
      );
    }
    if (Date.now() >= run.dispatchDeadlineMs) return finishDeadlineFailure();
    scope.markError(caught);
    emitRuntimeTailEvent({
      env, ctx, identity,
      event: "worker_workflow",
      phase: "finish",
      after: startTailEvent,
      fields: {
        ...fields,
        outcome: "failed",
        error: error.message,
        duration_ms: durationMs,
      },
    });
    return scope.respond(response);
  } finally {
    try {
      step?.closeForRunReturn();
    } finally {
      infrastructureReport.close();
    }
  }
}

/** @param {{ notify: unknown, loadWorker: LoadWorker, scope: DispatchScope }} args */
export async function handleWorkflowNotifyDispatch({ notify, loadWorker, scope }) {
  let worker;
  try {
    const request = new Request("https://runtime.local/internal/workflows/notify", {
      method: "POST",
      headers: { "content-type": "application/json", "x-request-id": scope.requestId },
      body: JSON.stringify(notify),
    });
    worker = await loadWorker();
    const response = await worker.stub.getEntrypoint("__WdlWorkflowNotify__").fetch(request);
    if (!response.ok) {
      return scope.respond(jsonError(502, "workflow_callback_failed", "Workflow callback failed"));
    }
    return scope.respond(new Response(null, { status: 204 }));
  } catch (err) {
    worker?.keepStartupAlive();
    scope.markError(err);
    return scope.respond(internalErrorResponse(502, "workflow_callback_failed", "Workflow callback failed", scope.requestId));
  }
}

/**
 * @param {DispatchScope} scope
 * @param {ReturnType<typeof startTailEnvelope>} tail
 * @param {ReturnType<LoadFailure>} loadFailure
 * @param {unknown} [error]
 */
function finishEventFailure(scope, tail, loadFailure, error) {
  // Lookup diagnostics belong in the host log, never in the tail or response.
  scope.markError(loadFailure && error === undefined ? new Error(BUNDLE_LOAD_FAILURE_MESSAGE) : error);
  const result = {
    outcome: "error",
    error: loadFailure ? BUNDLE_LOAD_FAILURE_MESSAGE : errorMessage(error),
    ...(loadFailure ? { error_code: "worker_load_failed" } : {}),
  };
  const durationMs = tail.finish(result);
  return scope.respond(jsonResponse(200, { ...result, duration_ms: durationMs }));
}

/** @param {WorkerDispatchArgs & { loadWorker: LoadWorker }} args */
export async function handleScheduledDispatch({ request, loadWorker, scope, env, ctx, identity }) {
  const parsed = await readJsonBody(request, SMALL_DISPATCH_JSON_BODY_BYTES);
  if (parsed.response) return scope.respond(parsed.response);

  let scheduled;
  try {
    scheduled = normalizeScheduledDispatchBody(parsed.body);
  } catch (err) {
    return scope.respond(jsonError(400, "invalid_scheduled_body", errorMessage(err)));
  }

  const tail = startTailEnvelope({
    env, ctx, identity,
    event: "worker_scheduled",
    fields: scheduledTailFields(scheduled),
  });
  let worker;
  let failure;
  try {
    worker = await loadWorker();
    const entry = worker.stub.getEntrypoint();
    if (typeof entry.scheduled !== "function") {
      throw new Error("worker does not expose scheduled()");
    }
    // workerd can resolve with a failed event outcome instead of throwing.
    const { outcome, error } = /** @type {{ outcome: string, error?: string }} */ (
      await entry.scheduled(scheduled)
    );
    if (outcome === "ok") {
      const durationMs = tail.finish({ outcome: "ok" });
      return scope.respond(jsonResponse(200, { outcome: "ok", duration_ms: durationMs }));
    }
    failure = error ?? (outcome === "exception" ? "scheduled handler threw" : `scheduled handler failed: ${outcome}`);
  } catch (err) {
    worker?.keepStartupAlive();
    failure = err;
  }
  // Never turn a failed cron event into a transient HTTP error that invites retries.
  return finishEventFailure(scope, tail, worker ? worker.loadFailure() : "unavailable", failure);
}

/** @param {WorkerDispatchArgs & { loadWorker: LoadWorker }} args */
export async function handleQueuedDispatch({ request, loadWorker, scope, env, ctx, identity }) {
  const parsed = await readJsonBody(request, QUEUE_DISPATCH_JSON_BODY_BYTES);
  if (parsed.response) return scope.respond(parsed.response);

  let queued;
  try {
    queued = normalizeQueuedDispatchBody(parsed.body);
  } catch (err) {
    return scope.respond(jsonError(400, "invalid_queue_body", errorMessage(err)));
  }

  let decoded;
  try {
    // Match workerd's native queue dispatch: Object / String / Uint8Array
    // cross the isolate boundary unchanged after Redis wire decoding.
    decoded = decodeQueuedDispatchMessages(queued.messages);
  } catch (err) {
    return scope.respond(jsonError(
      400,
      "queue_message_decode_failed",
      `queue message decode failed: ${errorMessage(err)}`
    ));
  }

  const tail = startTailEnvelope({
    env, ctx, identity,
    event: "worker_queue",
    fields: queueTailFields(queued, decoded.length),
  });
  let worker;
  try {
    worker = await loadWorker();
    const entry = worker.stub.getEntrypoint();
    if (typeof entry.queue !== "function") {
      throw new Error("worker does not expose queue()");
    }
    const resp = await entry.queue(queued.queueName, decoded);
    const loadError = worker.loadFailure();
    if (loadError) return finishEventFailure(scope, tail, loadError);
    const result = queueDispatchResult(resp);
    // Native dispatch can resolve with a failed handler (including exceededMemory).
    // Keep the inner outcome intact so Scheduler can classify the whole batch.
    let failure;
    if (result.outcome !== "ok") {
      failure = result.outcome === "exception" ? "queue handler threw" : `queue handler failed: ${result.outcome}`;
      scope.markError(failure);
    }
    const durationMs = tail.finish(failure ? { outcome: "error", error: failure } : { outcome: "ok" });
    return scope.respond(jsonResponse(200, {
      outcome: "ok",
      result,
      duration_ms: durationMs,
    }));
  } catch (err) {
    worker?.keepStartupAlive();
    return finishEventFailure(scope, tail, worker ? worker.loadFailure() : "unavailable", err);
  }
}
