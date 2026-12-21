# Runtime Loader And Bindings

## Purpose

Runtime loads immutable worker versions from Redis, builds tenant-facing `env` bindings,
dispatches fetch/scheduled/queue/workflow events, and keeps user-runtime and
system-runtime trust boundaries separate.

## Current Implementation

The shared runtime source serves both user-runtime and system-runtime. The entrypoints
are:

- `runtime/index.js`: tenant fetch loader socket `:8081`.
- `runtime/internal.js`: internal dispatch socket `:8088`.
- `runtime/load.js` and `runtime/load/*`: bundle assembly, module rewriting, env
  construction, wrapper generation.
- `runtime/runtime.js`: workerLoader cache bookkeeping and sibling eviction.
- `runtime/dispatch.js` and `runtime/dispatch/*`: fetch/scheduled/queue/workflow
  dispatch helpers.

Runtime loads Workers by immutable id `<ns>:<worker>:<version>`. Promotion selects
an existing version. A cache hit after promotion or rollback reuses the isolate
without evicting other versions.

The two runtime pools use the same image and source but different capnp configs:

- `runtime/config-user.capnp` pins loaded-worker outbound to public-only networking.
- `runtime/config-system.capnp` hosts loader, control, auth, and tail worker on a
  private+public network service so loaded `__system__` workers can reach platform mesh
  services.

That privilege asymmetry lives in capnp, not in Terraform or Kubernetes egress policy.
`env.SERVICE_NAME` is a capnp literal (`user-runtime` or `system-runtime`) and is used
for logs/metrics so the two pools do not collapse into one observability stream.

The bundled workerd uses its Rust server and Hyper transport. External HTTP and
network services retain outbound connection pools for their service lifetime;
public-only and internal network services retain their distinct address filters.
This does not change WDL's immutable loader identity or host-binding ownership.

After an eligible reused-connection failure before response headers, the native
HTTP client may resend bodyless idempotent requests, including empty PUT/DELETE
and WebSocket GET upgrades. The first attempt may already have executed; no
application frames are replayed by this handshake retry. JavaScript retry counts
are not wire-attempt limits. WDL keeps its deadlines and owner fences, which do
not deduplicate requests or roll back completed mutations. Ordinary DO/RPC and
D1 internal envelopes use POST and are outside this added native resend policy.

The upstream native `CodeCacheStore` is not connected by the standalone server;
WDL does not gain a process-wide bundle compilation cache from it. Existing live
Worker reuse and builtin module caches remain separate mechanisms.

workerd config wiring has a few non-obvious constraints:

- `workerd serve` takes config and service binding arguments as separate argv tokens;
  do not collapse them into colon-separated strings.
- Cap'n Proto `external.http` and `external.https` are for HTTP-capable peers;
  `external.tcp` supports `connect()` but not `fetch()`. WDL's Redis connections
  use a `network` service and `connect()`.
- HTTPS fetches through a `network` service require
  `tlsOptions = (trustBrowserCas = true)`, and runtime images must include
  `ca-certificates`.
- workerd embedded module names cannot contain `..`; shared embedded modules therefore
  use flat names such as `shared-redis`.
- Some support sources are used under two names: a flat capnp module name for normal
  workerd modules, and a `.js` module name for generated loaded-worker modules. For
  example D1 embeds the same `shared/d1-data-field.js` source as `shared-d1-data-field`
  for workerd modules and `_wdl-d1-data-field.js` for tenant WorkerCode modules.
- user-runtime keeps both `internal-network` for platform plumbing and
  `public-network` for tenant outbound. Loaded user workers get only
  `public-network`; platform wrappers keep the private reach they need.

## Interfaces

- Loader socket `:8081`: gateway-routed tenant fetch traffic.
- Internal socket `:8088`: `GET /_healthz`, `GET /_metrics`, workflow run/notify,
  scheduled dispatch, and queue dispatch only.
- `redis-proxy` sidecar: cold-load, tenant secret envelope decrypt, KV, queue producer,
  AI provider resolution/model discovery, and log-tail active checks and appends.
- Host-side stateful binding transport: generic D1, DO, and workflows backend Fetchers
  remain in the loader realm, while loaded-worker env receives declaration-scoped host
  adapters. The DO host adapter performs owner direct forwarding through runtime's
  internal-network outbound; there is no loaded-worker owner-network Fetcher.
- Env-backed bindings: queues and KV call `redis-proxy`; R2 signs S3-compatible requests;
  AI resolves encrypted namespace credentials through redis-proxy and uses a
  public-only network service; ASSETS uses deploy-time metadata to generate tokenized
  CDN URLs rather than hidden Fetchers.

Tenant-visible bindings include KV, R2, D1, Durable Objects, Queues, AI, ASSETS,
service bindings, platform bindings, and workflows.

## Binding Implementation Model

workerd supplies the isolate, module evaluation, named entrypoint, and JSRPC machinery.
WDL supplies the platform bindings that Cloudflare normally backs with external
services. Runtime therefore treats bindings as adapters:

- Pure data bindings such as KV and queue producers call the colocated redis-proxy
  sidecar. The loaded worker sees a Cloudflare-shaped object, but method calls cross
  back to runtime through workerd JSRPC and then to redis-proxy over HTTP.
- Secret values also cross redis-proxy on cold-load. Runtime receives plaintext
  `ns_secrets` and `worker_secrets` in the internal load envelope after redis-proxy
  decrypts `WDL-ENC:` values; tenant-facing `env` shape stays unchanged. Env
  materialization merges in fixed precedence: bundle vars, then namespace secrets, then
  worker secrets. A worker-level secret with the same name wins over a namespace-level
  secret, which wins over a var. Control enforces a headroomed estimate of workerd's
  `workerLoader` serialized env budget during deploys and secret mutations. That
  estimate calls the same `buildWorkerEnv()` materializer as cold-load with shape-only
  factories, then measures user vars/secrets plus runtime-injected binding env values,
  including required caller secret copies in platform/service binding props, so an
  over-large env fails in the control plane instead of during runtime cold-load.
- Stateful bindings such as D1, Durable Objects, and Workflows call dedicated backend
  services through binding-scoped host adapters. Immutable props restrict each adapter
  to the declared database, object namespace, or workflow; loaded workers never receive
  a generic authenticated DO or Workflows Fetcher.
- R2 is an S3-compatible object-storage adapter: runtime signs requests with platform
  credentials and sends them to the configured endpoint.
- AI is a host binding plus generated tenant-realm facade. Runtime asks redis-proxy for
  an atomic provider/credential snapshot, revalidates the exact official destination,
  and uses the public-only `AI_NETWORK` service. Provider credentials never enter the
  loaded Worker env. See [`ai.md`](ai.md) for the protocol and lifecycle contract.
- ASSETS is a deploy-artifact URL helper: control uploads assets to S3-compatible
  storage during deploy, while runtime reads `__meta__.assets` plus `ASSETS_CDN_BASE`
  and only exposes `env.ASSETS.url(path)` for tokenized CDN URLs.
- Service and platform bindings use workerd JSRPC/fetch machinery, but control metadata
  decides which worker, namespace, version, and entrypoint are allowed.

Root module names beginning `_wdl-` are reserved for WDL-generated modules. Control
rejects new bundles that use the prefix, and runtime/do-runtime fail closed when
cold-loading a persisted version that contains one. Existing versions must rename the
module and redeploy; WDL does not provide a compatibility alias. Generated module
exports are implementation details and not a tenant import surface. The reservation is
root-only: a path such as `src/_wdl-helper.js` remains a tenant module name.

KV is the simplest example. The runtime exports `KV` as a named entrypoint and
instantiates one object per binding with `{ ns, id }` props. `get`, `put`, `delete`,
`list`, batch `get`, and metadata calls all go to redis-proxy DB 1. redis-proxy stores
each namespace/id in 32 hash buckets named `kvh:<ns>:<id>:b:<bucket>`; value fields are
`v:<key>` and metadata fields are `m:<key>`. Put uses `HSET`/`HSETEX` plus hash-field
expiration, delete removes both value and metadata fields, list scans bucket fields with
an opaque cursor, and batch/list metadata paths enforce aggregate raw value/metadata byte
budgets before base64 response encoding.

WDL does not configure workerd's bundled native KV service; its KV storage remains
owned by redis-proxy, not native Durable Object SQLite or blob storage.

## Binding Surface Contracts

KV supports the common `KVNamespace` calls: `get`, batch `get`, `getWithMetadata`, batch
`getWithMetadata`, `put`, `delete`, and `list`. `get` supports text, JSON, arrayBuffer,
and stream result shapes; batch reads support text and JSON. Values are capped at 25 MiB
in the runtime shim before proxying, and stream values are read with the same cap. Keys
are capped at 512 UTF-8 bytes at the redis-proxy boundary for all KV operations,
including list prefixes and batch reads. `put()` expiration and expiration-TTL values
must be positive JavaScript safe integers; the proxy applies an expiring value-only
write and stale-metadata removal atomically. redis-proxy validates metadata bytes with
the same Rust JSON parser used by metadata reads before persisting them; unsupported JSON
cannot turn a later metadata read into a permanent host failure. The serialized metadata
JSON is capped at 1024 UTF-8 bytes before Runtime Base64/header allocation and again before
redis-proxy persistence. Persisted reads independently enforce the same cap and fail closed
on oversized legacy or repair-written metadata.
`list()` is backed by Redis `HSCAN`, not a Cloudflare ordered B-tree: keys are not
sorted, cursors are opaque WDL cursors, and concurrent writes may appear out of order or
be re-seen. A page with `list_complete: false` may contain fewer than `limit` keys,
including zero; callers must continue with the returned cursor until `list_complete` is
true. `limit` is capped at 1000. `cacheTtl` is accepted only as API shape; there is no
Cloudflare edge read cache or global eventual-consistency window.

R2 bindings map `bucket_name` to a namespace-scoped virtual bucket under the platform
S3-compatible bucket: `r2/<ns>/<bucket_name>/<object-key>`. Workers in the same
namespace using the same `bucket_name` intentionally share data; different namespaces
are isolated by prefix. Runtime supports the common `head`, `get`, `put`, `delete`, and
`list` paths. `get()` returns a streaming body, and convenience readers enforce the
25 MiB cap. `bodyUsed` reflects disturbance of the exposed stream; convenience readers
reject after tenant code reads from that stream even if its reader later releases the
lock. `put(stream, ...)` currently buffers and sends one S3 PUT with the same cap;
multipart upload, SSE-C, and checksum selection are not supported. Conditional requests
and range GETs implement the common R2 behavior. `list({ include: [...] })` performs
extra HEAD requests for metadata fields and applies a concurrency cap. Tenant-supplied
`Headers` metadata must carry a canonical IMF-fixdate `Expires` value when that header
is present; malformed write metadata is rejected before the host binding call.
R2 validates BufferSource internal slots before writing. Blob PUT bodies are checked
against the object limit and passed as immutable Blobs through JSRPC to the signer,
without first materializing a tenant-side byte array. Native RPC still copies the
Blob data; this is not end-to-end zero-copy. The signer reuses the immutable Blob for
transient retries without buffering a stream, retaining the existing retry budget.
Only `httpMetadata` sets the uploaded content type, not the input Blob's MIME type.
Arbitrary streams are still buffered and checked before RPC and before any S3 write:
their native `expectedLength` is caller-controlled and cannot establish completeness.
Buffered stream readers snapshot each delivered chunk before retaining it across
the next read. Raw GET streams retain zero-copy normalization for chunks backed by
fixed `ArrayBuffer`s and snapshot resizable or shared backing before exposure.
`ReadableStreamDefaultController.enqueue()` queues object references, so producer
mutations after enqueue can change bytes before WDL receives them. Direct `Uint8Array`
PUT bodies backed by a fixed `ArrayBuffer` retain zero-copy normalization. Detached or
out-of-bounds fixed views are rejected before the host binding call.
Tenant-facing R2 errors expose operation/status plus virtual object keys where useful,
but not raw S3 response bodies or physical `r2/<ns>/<bucket>/...` keys. Control-plane
R2 admin errors may retain backend detail for operators.

Host R2 operations have a 60-second total S3 deadline, including signing, retry
waits, response reads, and result construction. A list operation shares that budget
with its metadata HEADs; a batch delete shares it across all batches. The clock
starts in the host adapter, after any tenant-side PUT buffering. A successful GET
has no fixed total body duration while data continues to flow. Its body is reclaimed
after five minutes without forwarding a non-empty chunk, starting when the body is
handed off; empty chunks do not extend this idle deadline. A separate 30-second
timeout applies only while a read waits on upstream data. Consumer backpressure
does not count as an upstream read stall, but five minutes without consumption or
data progress still causes idle cleanup. A pre-registered `waitUntil` task owns cleanup;
EOF, cancellation, errors, and expiry release readers and timers, and failure aborts
the upstream request. Expiry does not depend on delivery of a caller disconnect.
These are WDL limits, not S3 platform limits. A timed-out PUT or DELETE may already
have taken effect; WDL rejects the call without claiming rollback or adding a retry
beyond the existing idempotent S3 retry policy.

AI accepts at most one `{ type: "ai" }` binding. Generated wrapper code exposes
`fetch()`, `run()`, and `models()` through positional handler/entrypoint env. When
importable env is enabled, invocation-time reads from the imported env proxy see the
same facade. The host entrypoint itself exposes only `fetch()`. The virtual raw origin
is `https://ai.wdl`; provider aliases, official destinations, Redis shapes, byte/time
bounds, WebSocket rules, and non-goals are owned by [`ai.md`](ai.md).

Object default exports preserve their other enumerable own properties without evaluating
unrelated getters. Forwarded getters and setters remain lazy and use the original
default-export object as their receiver. Host wrappers snapshot `fetch`, `scheduled`,
`queue`, and `tail` once, including absent or non-function values, so later reads cannot
re-evaluate those accessors. Other custom function-valued properties are passed through
without adapting their RPC invocation ABI. Object wrappers do not provide a general
custom-RPC env facade; class-based `WorkerEntrypoint` methods receive generated binding
facades through `this.env`. Frozen exports remain supported, and no event routing is
added.

Generated host-facade wrappers preserve the Worker's importable-env compatibility
contract. With importable env enabled, tenant modules may retain the imported env proxy
at module scope and read bindings from that proxy during an invocation. Capturing an
individual binding during module evaluation is not a facade contract: evaluation
precedes wrapper invocation and can observe only the raw binding-scoped host adapter.
With `disallow_importable_env`, imported env remains empty at module scope and during
invocations, while positional env still receives generated facades. Bundles that
declare both Workflow classes and KV bindings statically wrap those invocation-provided
KV bindings, so a facade cached by an ordinary handler remains wrapped when reused by a
Workflow. A generated support module captures the native `ServiceStub` prototype chain,
its `fetch` method, `RpcPromise.then`, and `Promise.prototype.then` before tenant module
evaluation. With importable env enabled it also binds one WDL-owned KV RPC trampoline at
that point. With `disallow_importable_env`, each facade materialization binds that
trampoline from its invocation-provided KV adapter before entering the tenant handler or
constructor while excluding properties on the saved native prototype chain. Each facade
then uses only its closed-over trampoline. Tenant code that directly captures and invokes
the raw adapter remains outside the facade contract, and those failures are ordinary
binding errors.

ASSETS is a deploy-artifact helper, not a full Cloudflare Pages asset pipeline. Control
uploads files to `assets/<ns>/<worker>/<token>/<path>`, injects an `ASSETS` binding, and
runtime exposes `env.ASSETS.url(path)`. Tenant code awaits the JSRPC result; the
host-side URL construction is IO-free and returns a CDN-facing URL using
`ASSETS_CDN_BASE`. Path segments are split on `/`, empty
segments plus `.` and `..` are rejected, and each segment is percent-encoded. Version is
bound at load time, so rollback flips asset URLs. If workers need auth or rewrite logic
for static bytes, they should keep files in the bundle instead of using declared
`assets`.

R2 and ASSETS deliberately have different lifecycle semantics. ASSETS are deploy
artifacts and version/worker deletion stages `worker-delete-s3-cleanup` work. R2 is
tenant runtime data and worker deletion never deletes R2 objects.

Service bindings are frozen at caller deploy time. Control resolves target namespace,
worker, version, and entrypoint, stores them in caller metadata, and runtime loads that
exact target version on first use. Promoting the target later does not move existing
callers; caller redeploy is the refresh boundary. This version pinning makes rollback
and version delete referrer checks deterministic. Runtime revalidates the persisted
pinned version with the canonical positive JavaScript-safe-integer grammar before
materializing the binding.

Service RPC deserializes `Request` values under each receiver's compatibility flags.
The static user/system/do-runtime hosts enable `fetch_redirect_error` so they can
forward `redirect: "error"` arguments and results without changing them. Each tenant
receiver must independently enable this behavior by flag or compatibility date
(`2026-12-22` or later, unless explicitly disabled).
Existing `follow` and `manual` request behavior is unchanged.

The same hosts enable `enable_abortsignal_rpc` to reserialize signals in both
directions. Each tenant sending an explicit signal must opt in, including a
target returning one. A received signal does not keep either request alive.
An incoming fetch request's own signal is omitted from a serialized `Request`
unless the sender also enables `request_signal_passthrough`.

Cross-namespace service bindings require a target `[[exports]]` entry for the bound
entrypoint, including `entrypoint = "default"` for the default export. The entry's
`allowed_callers` controls cross-namespace access; `["*"]` opens the entrypoint to any
namespace, and an empty list closes it to cross-namespace callers. Targets without
`[[exports]]` expose only their default entrypoint to same-namespace callers.
Same-namespace callers bypass ACLs but still obey strict entrypoint visibility once the
target declares `[[exports]]`. ACL changes are deploy-time, not call-time; existing
callers remain pinned until redeploy.

Service and platform bindings reserve `scheduled` and `queue` for authenticated
internal dispatch. The host rejects either RPC method with a `TypeError` before
loading the target, even for same-namespace callers and named entrypoints.

Platform bindings are WDL-specific service bindings into platform-tier namespaces such
as `__platform__`. Callers declare `[[platform_bindings]]`; control resolves the
`SCREAMING_SNAKE_CASE` symbol against active `[[exports]] as = "..."` entries, freezes
the target, and forwards only target-declared `required_caller_secrets` from the
caller. Raw `[[services]] ns = <platform-tier-ns>` is rejected, and gateway rejects
public traffic for platform-tier namespaces before Redis lookup.

## Redis / Storage Contracts

Runtime reads immutable bundle and metadata keys from DB 0 through `redis-proxy`.
The Runtime and DO loaders, KV, Queue, AI resolver and live-tail clients send
authenticated requests only to the configured proxy. They use `redirect: "manual"`
and reject every 3xx, even without `Location`, discarding the body before decoding.
The loaders and AI resolver do not retry this protocol failure. KV reads classify
it as an infrastructure failure, writes and sends fail without replay, and tail
forwarding remains best-effort. Tenant fetch and Service Binding redirects are
independent of this policy.

Storage and binding contracts:

- Each redis-proxy keeps two physical connection managers in its control logical pool
  and two in its data logical pool, selecting one manager per operation in round-robin
  order. Split deployments normally map those pools to DB 0 and DB 1; when
  `DATA_REDIS_URL` is absent, the data pool reuses the `REDIS_URL` endpoint and database.
  A command, transaction, Lua invocation, or packed pipeline never crosses managers;
  the second connection limits small-request head-of-line blocking behind a large
  ordered Redis reply.
- Secret hash values in DB 0 are envelope ciphertext. redis-proxy decrypts them during
  runtime-load and fails closed when provider configuration or envelope validation
  fails.
- Runtime decodes bundle entries as views over the bounded cold-load envelope. Text and
  JSON modules are decoded from those views; wasm and data modules receive standalone
  byte copies so tenant-visible buffers cannot expose adjacent modules or secrets.
- Loaded host-binding wrappers cache only the stripped template for a stable workerd env
  object. Default object/function handlers receive a fresh top-level env copy and fresh
  facade instances per event. Persistent class entrypoints receive one wrapped env and
  facade set at construction and reuse it; only their request-id context is refreshed
  per invocation as described below.
- KV and queue producers use the data logical pool through `redis-proxy`. Split
  deployments map it to DB 1; without `DATA_REDIS_URL`, it reuses the control database.
- Runtime applies a fixed 32 MiB aggregate wire-byte admission budget per task before
  materializing KV response bodies. On identity-encoded responses, a valid
  `Content-Length` reserves its advertised bytes up to the full budget; missing, larger,
  or non-identity-encoded lengths reserve the whole budget.
  Concurrent excess reads fail closed and cancel their upstream body. Redis-proxy owns
  canonical scalar `get()` responses: values enter through the 25 MiB write bound and the
  producer sends an exact `Content-Length`. Runtime uses workerd's native body consumer
  for that shape under the read-operation abort signal, then verifies the resulting byte
  length before returning it. Missing-length and non-identity `Content-Encoding` scalar
  responses use the defensive reader under the same 25 MiB value cap. JSON envelope
  routes use a separate 36 MiB wire cap for Base64 and structural overhead; a larger
  declared or streamed body is cancelled. The canonical colocated redis-proxy hop is
  identity-encoded. An intermediary that adds compression forces conservative full-budget
  admission and should be disabled on that internal hop. Runtime keeps JSON/Base64 result
  construction inside the lease and starts one 5-second total deadline before each host
  read. Request/header wait, response-body consumption, and synchronous result construction
  share that deadline; an absolute check after construction rejects work that crosses the
  budget before returning it. The deadline rejects independently of best-effort fetch or
  stream cancellation and releases any reservation.
  The complete bounded read is registered with `ctx.waitUntil()` before waiting for
  headers, so caller return cannot strand a later response's lease or its deadline.
  A lease does not own a separate keepalive task.
  Capacity rejection, read deadline/body failure, malformed host envelopes, host proxy
  URL/configuration failure, internal-auth `401`, fixed read-route `404`/`405`, and read
  proxy transport or 5xx failure carry one host-owned infrastructure code. Tenant-input
  `400`/`413` responses and tenant value decoding, including `type: "json"`, remain
  ordinary errors.
  Batch envelopes must match requested key count and order; only scalar `get()` treats
  proxy `404` as a missing value. The generated facade first projects supported KV read
  arguments into accessor-free plain shapes, invokes a prototype-independent bound RPC
  method, and settles the returned `RpcPromise` through the pre-captured native `then`
  without exposing an intermediate native Promise assimilation step. Reporter completion
  likewise uses the captured `Promise.prototype.then` without consulting tenant Promise
  constructor or species hooks. The facade privately associates the exact Error rejected
  by that host call with its bound KV capability. If that same Error identity escapes a
  Workflow `run()` Promise or wrapped `step.do()` callback Promise, the wrapper reports
  only when the capability also belongs to the current Workflow env. It uses the
  pre-captured native `ServiceStub.fetch` trampoline and Runtime returns retryable 503; a
  callback report is observed before `commit-step-error`. If the reporter transport
  rejects before recording the failure, the wrapper encodes the active report nonce in
  the boundary Error's standard message; Runtime accepts only an exact active-nonce
  match and sets the same failure latch. The tenant receives an explicit
  null-prototype step facade, so reflection and `dup()` cannot recover the raw
  reverse-JSRPC target. Catching the Error
  inside the corresponding boundary and returning a fallback permits that fallback to
  commit. Once an Error escapes a step callback, catching the rejected `step.do()` in
  outer `run()` does not undo the report.
  Detaching a Promise likewise only keeps its settlement outside the current boundary;
  neither action erases the private Error-to-capability association. A replacement,
  wrapper, `cause`, or `AggregateError` does not inherit provenance. Rethrowing the exact
  Error may report under the same capability-membership check. No fixed message or
  tenant-created error code is trusted by itself.
- Workflow bindings call `workflows`; runtime does not read DB 2 directly. Frozen
  Workflow identity exists once in binding-scoped host props. The generated facade
  carries only public operation fields, and Node-compatible `process.env` cannot expose
  the props.
- D1 and DO bindings call their dedicated runtime services.
- R2/ASSETS use S3-compatible object storage.

Runtime must treat Redis bundle metadata as control-authored, but still revalidates
reserved runtime entrypoint and binding names when materializing older stored metadata.
It also fails closed if older metadata has a `compatibilityDate` before `2026-04-01`,
contains Python module entries or upstream experimental compatibility flags, disables
WDL's required enhanced error serialization, or violates another WDL-owned metadata
contract. The date floor and enhanced-serialization requirement are WDL forward-only
policy. Positive flags already enabled by date are accepted; workerd remains responsible
for rejecting incompatible upstream flag combinations during cold load.

## Ownership / Concurrency / Failure Semantics

- The native per-loop LRU for lazily compiled configuration Workers in
  `--multithreaded` mode does not manage dynamic `workerLoader` isolates. WDL
  does not enable that mode. Cold loads for Gateway fetch, scheduled and queue
  events trigger best-effort eviction of other versions of the same Worker.
  Pinned Service Binding calls and frozen Workflow runs do not trigger eviction.
- Runtime validates Cron and Queue events, decodes Queue messages and rejects
  already-expired Workflow runs before looking up the Worker. Rejected requests
  therefore do not start a cold load or evict siblings.
- workerd may unload a registered Worker without notifying Runtime. On a cold load,
  an HTTP disconnect or an early return after lookup but before dispatch, Runtime
  holds the request context until the reserved `__WdlAbort__.ready()` RPC settles.
  A rejected fetch also triggers this probe, even if the tenant handler threw on
  a cache hit. Successful HTTP cache hits need no probe. Cleanup probes also
  survive caller disconnects.
- Service RPC has no disconnect signal. For an already registered Worker, Runtime
  holds the context immediately but defers the probe for 25 ms. A successful call
  before then cancels the timer and releases the hold immediately. A native cache
  miss or a rejected call starts the probe early. Each lookup needs at most one
  probe. The timer is not a call timeout: expiry triggers the probe without
  releasing the hold or replaying the call. Forced context termination can still
  interrupt cleanup or startup.
- If workerd has already unloaded the target, Runtime logs `evict_skipped` with
  reason `factory_called` without loading tenant code again.
- If the host cannot read or prepare a bundle, Runtime logs `loader_failed`. Default
  Service Binding fetch and RPC calls report `Worker bundle could not be loaded`;
  named Service Binding calls retain workerd's missing-entrypoint error. A call
  blocked on unconfirmed cleanup reports `Worker load cleanup is still pending`.
  A later call can reload the same version. Runtime does not replay the failed
  call. Tenant module initialization follows workerd's startup semantics.
- Cron and Queue report Worker lookup failures, unconfirmed cleanup and bundle
  failures as an outer `outcome: "error"` with `error_code: "worker_load_failed"`.
  Cron consumes the slot; Queue retries the batch. A failed lookup, unconfirmed
  cleanup or a transient bundle read failure returns `503 workflow_backend_unavailable`
  for a frozen Workflow run so Workflows can retry the same instance. The host
  logs the original lookup error; responses and tail events omit its details.
- Both Runtime pools enable `rpc_dispose_cancels_call` on the loader host. Only
  the Workflow dispatch timer disposes the original pending `run()` RPC. This
  best-effort cancellation leaves Worker startup, claim release and commit fences
  intact. It does not change tenant compatibility flags or cancel other events.
- Wrapper generation hides raw env from unwrapped entrypoints whenever privileged
  internal Fetchers are injected. Its host-wrapper runtime evaluates before tenant
  modules and captures the intrinsics used to decide handler or env wrapping, so tenant
  top-level prototype mutation cannot bypass the env boundary.
- Generated wrappers pass request ids directly to per-request facade objects. Persistent
  class instances keep a small mutable diagnostic context that is refreshed when a
  wrapped handler starts; concurrent or deliberately re-entrant calls may therefore
  observe another invocation's id. Propagation is best-effort observability, not a
  security or correctness boundary, and Runtime does not rewrite tenant compatibility
  flags to support it. Request ids must never authorize, fence, or deduplicate work.
  Request-id syntax remains owned by the injected canonical request-id module.
- Request context wrappers swap facade objects into env and propagate request id where
  that event class can carry it. do-runtime alarm and RPC calls enter through private
  fetch dispatches carrying the outer request id, without adding platform metadata to
  tenant method arguments.
- An uncaught tenant `fetch()` exception maps to a platform `502 runtime_error`
  response with the request id. Exception details are emitted to structured logs/live
  tail and are not copied into the client body. Tail formatting cannot replace the
  original throwable when its string conversion fails.
- Internal scheduled, queue, and workflow dispatch routes use result envelopes for
  handler outcomes. A tenant handler error is represented as outcome state for the
  scheduler/workflow protocol, not as a generic platform transport error.
- Gateway supplies the selected version. Runtime has no route-cache invalidation
  protocol. A replacement isolate's native cache name may have a suffix in workerd
  diagnostics. It does not change routing, Redis keys, binding props or WDL worker ids.
- `runtime/tail-worker.js` is attached to tenant loads through `workerCode.tails`.
  It always emits structured stdout; forwarding into `wdl tail` only happens after the
  shared tail forwarder sees an active subscription.

### Isolate Memory Limits

The [user pool limit](infra.md#user-worker-memory) is off by default. With it
enabled, concurrent calls sharing the same immutable version's isolate share its
budget. Other versions and replicas have separate budgets. The limit is not per
request or namespace and does not apply to `system-runtime` or DO facets.

workerd accounts for heap and external memory, including ArrayBuffers and Wasm.
It may temporarily exceed the limit. If GC cannot reclaim enough, a native unload
can fail **all** in-flight calls in that isolate, unlike sibling eviction. A fetch
failure before headers returns `502 runtime_error`. A later request can cold-load
the same version. WDL does not replay the failed request or undo side effects.
Keep host admission budgets and container limits; a process can still run out of
memory.

## Security Boundaries

- user-runtime loaded workers receive public-only outbound. Runtime itself keeps
  internal outbound for Redis and S3-compatible storage work.
- AI provider traffic uses an explicit public-only `AI_NETWORK` service. The host
  binding may use internal outbound only for its authenticated colocated redis-proxy
  resolve call; tenant code never receives either hidden capability or the credential.
- system-runtime loaded `__system__` workers intentionally receive private+public
  outbound.
- Privileged runtime endpoints must be added to `runtime/internal.js` on `:8088`, not to
  the gateway-facing loader socket.
- Reserved bindings matching `__WDL_*__` and reserved entrypoints matching `__Wdl*__`
  are platform-owned.
- Raw env values observable during tenant module evaluation are restricted to their
  declared binding identity. DO and Workflow adapters attach internal auth only after
  replacing caller-supplied identity; generic authenticated backend Fetchers are never
  placed in loaded-worker env.
- Owner hints for D1/DO are trusted only when authored by runtime services, not from
  tenant response bodies.

## Observability

Workflow replay publishes retained, active, detached, and in-flight read byte views,
plus total working-set and process-lifetime high-water gauges. The 64 MiB working-set
budget includes retained/detached serialized records and replay response reservations;
it is not an RSS measurement. Saturation uses the existing retryable dispatch failure
path. See [Workflow observability](workflows.md#observability) for exact metric names
and overlap/accounting rules.

Runtime emits request logs and metrics for loading, binding operations, AI pool state,
`redis-proxy` calls, workflow replay cache, loader evictions, and dispatch envelopes. Tail worker
emits structured stdout for console/exception capture and forwards to `wdl tail` only
when a matching active tail session exists. This buffered tail pipeline does not export
tracing spans; WDL configures no streaming-tail span sink and explicitly disables
native OTLP with `tracing = ()`. See the [telemetry environment contract](infra.md#observability)
before enabling automatic instrumentation for the containers.
`tail_worker_user_spans` is obsolete and would not supply that sink.

Native per-call JSRPC tracing is active in the bundled workerd implementation; it
does not turn the buffered tail pipeline into a span exporter.

KV response admission exposes
`wdl_kv_read_capacity_events_total{service,outcome}` with fixed outcomes `acquired`,
`saturated`, `completed`, `deadline`, and `setup_error`, plus the current
`wdl_kv_read_in_flight_bytes{service}` and process-lifetime
`wdl_kv_read_in_flight_high_water_bytes{service}` gauges. Scraping does not reset the
high-water mark; it resets only when the Runtime task restarts. `completed` means the
lease released before its deadline, not that value parsing or the binding operation
succeeded; binding-operation metrics own that result.

Cold-load duration metrics use workerd's request clock. The
`bundle_load_stage_duration_ms` series covers only the awaited `redis_proxy_load` stage.
`bundle_load_duration_ms` covers end-to-end request-visible load latency, including
synchronous bundle decode, env construction, and wrapper generation under stock workerd's
advancing request clock; it remains one aggregate rather than a per-stage CPU profile.

## Deployment / Rollout Notes

- Runtime/Control contract changes follow the reader-before-writer procedure in the
  [infra rollout notes](infra.md#deployment--rollout-notes); do not rely on an
  uncoordinated simultaneous roll.
- Runtime does not enable workerd's broad `experimental` flag for loaded workers.
  Historical-version eviction injects `__WdlAbort__`, but `abortIsolate()` is
  available without that flag in the bundled workerd baseline. The current upstream
  implementation removes the loader cache identity while allowing outstanding calls to
  drain. On workerd upgrades, reverify both eviction and in-flight call draining.
  Run [runtime-eviction.test.js](../../tests/integration/runtime-eviction.test.js),
  which runs the [cancellation probes](../../test-workers/workerd-compat/loader.capnp)
  in the user-runtime container. Canceled HTTP and RPC calls must not prevent the
  same version from loading again.
- Bundled workerd returns `0` from `Date.now()`, zero-argument `new Date()`, and
  `performance.now()` outside an active request, including dynamic module evaluation.
  Generated wrappers pass through the request-owned `ExecutionContext`, so
  `ctx.abort(reason?)`, `ctx.tracing.startSpan()`, `ctx.tracing.getActiveSpan()`,
  `Span.recordException()`, span attribute setters, `Span.updateName()`,
  `Span.setStatus()`, and `Span.spanContext()` are available without a WDL shim. The
  tracing methods need no additional tracing flag, but their availability does not imply
  span export; `Span.spanContext()` returns ids generated for the current invocation,
  which are never exported. `ctx.abort()` terminates only the current stateless
  invocation; it is unrelated to `abortIsolate()`, which a loaded worker can
  also call to retire its own isolate.
- At compatibility date `2026-08-04` or later, workerd enables both `nodejs_compat` and
  `nodejs_compat_v2` by default. A tenant that needs neither surface must specify both
  `no_nodejs_compat` and `no_nodejs_compat_v2`.
- WDL preserves explicit positive compatibility flags even when the selected date already
  enables them. Workerd 2026-08-25 accepts that redundant spelling because it produces the
  same compiled flag set; WDL does not duplicate upstream's date-to-flag table.
- `spec_compliant_dispatch_exceptions` is a supported non-experimental explicit
  opt-in at an earlier valid date. It defaults on for a selected compatibility date
  of `2026-09-15` or later unless explicitly disabled; the calendar does not enable
  it. Control still rejects future UTC dates; the bundled maximum is recorded in
  [compatibility](../compatibility.md). WDL static workers use `2026-04-24` without
  this opt-in. Native autogates remain at their defaults.
- Control rejects upstream `$experimental` compatibility enable flags and WDL's explicit
  `allow_irrevocable_stub_storage`, `new_module_registry`, `no_rpc`, and
  `streams_disable_constructors` deny policy at deploy; runtime rejects retained metadata
  containing either class. The new module registry graduated upstream, but WDL keeps it
  disabled because every dynamic Worker runs through `_wdl-wrapper.js`, which would make
  tenant `import.meta.main` false. The shared loader explicitly adds
  `legacy_module_registry` at every compatibility date, including dates where upstream
  defaults to the new registry; stored metadata and other date defaults are unchanged.
  This also applies to do-runtime. WDL requires Fetcher RPC for generated binding
  facades. Static host workers omit the irrevocable-stub flag. Disable-style flags such
  as `no_*` are not part of the experimental mirror unless WDL explicitly rejects them
  or upstream marks the enable flag itself experimental.
- Python Workers modules are not supported. Upstream's `python_workers_314` flag is
  non-experimental and is implied by `python_workers` at compatibility dates on or
  after `2026-09-08`; `auto_inject_python_workers` is experimental and
  `python_workers_20260817` is removed. Control rejects new `py` module manifests and
  runtime/do-runtime reject retained metadata that contains them instead of letting
  workerd bootstrap Pyodide during cold load.
- Since WDL's 2026-07-01 workerd pin, runtime processes have used process-level
  `--experimental` because upstream gates `workerLoader` bindings on that switch.
  Do not add the `experimental` compatibility flag or `allowExperimental` to loaded
  WorkerCode unless another upstream API explicitly requires it.
- Since WDL's 2026-07-01 workerd pin, Control has enforced upstream's 64 MiB dynamic
  worker code cap and 1 MiB serialized dynamic env cap. It estimates final WorkerCode
  once before version allocation, including runtime/do-runtime-injected wrapper/client
  modules and workflow import rewrites. Materialized D1 ids, DO storage ids, Workflow
  keys, and version identity live in host props rather than generated source, so WATCH
  retries do not repeat that code estimate. Vars, namespace/worker secrets, and
  runtime-injected binding env values are checked against a headroomed `workerLoader`
  env budget in watched commit and secret-mutation paths. Workflow identity is part of
  runtime-injected binding env and is covered by the env budget. Commit and
  secret-mutation paths check the actual version they will load. Deploy and
  namespace-secret mutations use the version they can load; worker secret mutations
  also recheck the forced bump inside the WATCH/COPY transaction so the allocated bump
  version is covered before routing flips. The estimate starts from JSON bytes and adds
  V8 two-byte string overhead for non-Latin-1 strings, so mixed ASCII plus CJK or emoji
  secrets do not slip past control and fail later at cold-load.
- Bundled workerd restores an async response stream's `cancel()` callback when an
  observed client disconnect drops the native response pump. Cleanup is still
  best-effort: context teardown or the absence of an incoming request can prevent it.
  Incoming `request.signal` defaults on from compatibility date `2026-11-17` unless
  `disable_request_signal` is set; earlier dates require `enable_request_signal`.
  It does not guarantee disconnect propagation through every intermediary. Streaming
  and SSE workers should retain independent deadlines, idle limits, or application
  close paths.
- workerd upgrades can still change default or compatibility-flagged runtime
  surfaces; review the exposed surface, not only the loader/abort path.

RPC readable cancellation also propagates to an idle origin, and an unended
native writable dropped by its receiver aborts its sink. R2 GET cancellation can
therefore release the host S3 reader before its independent deadline. KV stream
PUT size rejection can cancel the producer before any Redis write. KV GET already
consumes the backend value before returning its stream, so cancellation does not
undo or interrupt that completed read. These signals do not replace the existing
admission release paths, timers, or request-context cleanup.

## Tests That Protect This Module

- `tests/unit/runtime-load.test.js`
- `tests/unit/runtime-eviction.test.js`
- `tests/unit/runtime-binding-surface.test.js`
- `tests/unit/runtime-kv-binding.test.js`
- `tests/unit/runtime-wrapper-generate.test.js`
- `tests/unit/runtime-dispatch-handlers.test.js`
- `tests/unit/runtime-dispatch-workflows.test.js`
- `tests/unit/runtime-service-binding.test.js`
- `tests/unit/runtime-queue-producer.test.js`
- `tests/unit/runtime-d1-client.test.js`
- `tests/unit/runtime-do-client.test.js`
- `tests/unit/runtime-bindings-do.test.js`
- `tests/unit/runtime-r2-client.test.js`
- `tests/unit/runtime-r2-host.test.js`
- `tests/unit/runtime-workflows-client.test.js`
- `tests/integration/worker-modules.test.js`
- `tests/integration/runtime-eviction.test.js`
- `tests/integration/service-bindings.test.js`
- `tests/integration/service-bindings-rpc.test.js`
- `tests/integration/platform-bindings.test.js`
- Queue integration file group: `tests/integration/queues-delivery.test.js`,
  `tests/integration/queues-retry-and-delay.test.js`,
  `tests/integration/queues-orphan-and-control.test.js`,
  `tests/integration/queues-batch-and-isolation.test.js`
- `tests/integration/cron-triggers.test.js`
- Workflow integration file group: `tests/integration/workflows-runtime-core.test.js`,
  `tests/integration/workflows-runtime-scheduler.test.js`,
  `tests/integration/workflows-runtime-pausing.test.js`,
  `tests/integration/workflows-runtime-retention.test.js`
- `tests/integration/d1-binding.test.js`
- `tests/integration/durable-objects-core.test.js`

## Known Constraints And Non-Goals

- Eviction does not guarantee that the active version stays cached. Runtime does
  not compare version numbers or recheck the active route in Redis. A cold load
  of the previous version can start late or finish after the new version loads,
  evicting the new version. This affects cache residency, not request routing.
- Eviction is asynchronous. In the bundled workerd, `abortIsolate()` removes the
  cache entry without aborting outstanding calls. An admitted request or WebSocket
  can retain the isolate until it finishes or the container recycles.
- During promotion's brief stale-route window, an ordinary request can still be admitted
  to the previous immutable version and complete there. Gateway WebSocket lifecycle
  snapshots reject a stale initial upgrade and do not reload an inactive pinned version
  after backend loss; they do not add an active-version lookup to ordinary Runtime calls.
- Workflow replay cache is advisory only.
- A pending Promise whose creating request has ended rejects when awaited from
  another request under the default cross-request resolution policy. This does
  not make request-owned in-flight work safe to retain in global caches.
- Runtime is not the control-plane authorization boundary.
- Service-binding cold loads do not evict siblings, but their pinned historical versions
  can themselves be evicted by an active-version cold load. A later call reloads the
  same pinned version on a cache miss. Container recycle remains the backstop for
  retained isolates and process memory growth outside sibling eviction.
