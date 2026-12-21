# Queues And Cron

## Purpose

Queues and cron are the scheduler-facing work-dispatch features. Queues provide durable,
at-least-once background delivery for Worker `queue()` handlers. Cron provides
Cloudflare-compatible minute-aligned `scheduled()` events with best-effort delivery and
no missed-fire replay.

Both features are configured by worker deploy metadata, materialized by control into
Redis projections, and dispatched by `scheduler` to runtime's private internal socket on
`:8088`.

## Current Implementation

Control validates deploy payloads and freezes queue/cron metadata into the immutable
bundle metadata. Promotion is the boundary where that metadata becomes active:

- `control/handlers/deploy.js` parses `crons` and `queueConsumers`.
- `control/routing.js` promotes cron projections, queue consumer projections, route
  state, and lifecycle indexes inside the active-version WATCH/MULTI path.
- `control/lifecycle-indexes.js` owns the JS-side Redis key helpers for cron worker
  hashes, cron slot refs, cron discovery index updates, and queue consumer projections.

Runtime has two separate roles:

- Queue producer bindings are materialized from `runtime/bindings/queue.js`.
  `env.MY_QUEUE.send()` and `sendBatch()` build bounded queue envelopes and send them
  through the Rust `redis-proxy` sidecar to the data-plane Redis database.
- Queue and cron consumer dispatch enters runtime through `runtime/internal.js` on
  `:8088`, then `runtime/dispatch.js` invokes workerd's native `scheduled()` and
  `queue()` entrypoints.

Scheduler owns runtime delivery:

- Cron code lives under `rust/scheduler/src/cron/`.
- Queue registry, consume, delayed delivery, DLQ, and orphan handling live under
  `rust/scheduler/src/queue/`.
- Before constructing a cron runtime worker id, scheduler revalidates the projection's
  route namespace, worker name, and version with the canonical `wdl-rust-common`
  grammar. Invalid cron refs are removed before slot advance or runtime dispatch, and
  cron sweep does not recreate refs from malformed worker metadata. Queue consumer
  dispatch identities are also revalidated before use. A noncanonical identity makes
  the projection unusable and follows absent-consumer handling, so queued backlog may
  move to the orphan stream.
- Scheduler defaults to one replica in deployment. Multiple replicas require compatible
  dispatch protocols, cron semantics and time-zone rules. Extra replicas improve runtime
  concurrency; Terraform uses start-before-stop replacement for compatible updates.

## Interfaces

User-facing queue interfaces:

- Wrangler producers: `[[queues.producers]]`
- Wrangler consumers: `[[queues.consumers]]`
- Runtime producer API: `env.<BINDING>.send(body, opts?)`
- Runtime producer API: `env.<BINDING>.sendBatch(messages, opts?)`
- Producer limits are 128,000 bytes per message, 100 messages per batch, and 256,000
  bytes total per batch.
- The private `POST /queue/send` request is capped at 512 KiB including Base64
  and JSON overhead. The proxy rejects larger bodies with HTTP 413 and decodes
  at most 100 actions before validating the batch and writing to Redis.
- The envelope builder checks string lower bounds and binary byte lengths against
  both the message limit and the remaining batch budget before Base64 allocation.
  Obviously oversized strings are rejected before UTF-8 encoding; accepted strings
  receive an exact encoded-byte check. JSON uses native serialization without an
  object prewalk. A rejected batch writes none of its messages.
- Runtime consumer handler: `export default { async queue(batch, env, ctx) {} }`
- Producer `delivery_delay` is supported as the default delay for sends on that binding.
- Consumer `retry_delay` is supported as the default delay for retries without an
  explicit `delaySeconds`.
- Consumer `max_concurrency` is currently rejected.

User-facing cron interfaces:

- Wrangler simple form: `[triggers] crons = [...]`
- Runtime handler: `export default { async scheduled(event, env, ctx) {} }`
- In `[[triggers.schedules]]`, `timezone` defaults to `UTC`. Use an IANA name
  supported by both workerd and Scheduler, such as `America/Los_Angeles` or
  `Asia/Shanghai`. Bare offsets like `+08:00` and unsupported abbreviations like
  `PST` and `CST` are rejected. For fixed UTC+08:00, use `Etc/GMT-8`.
- Use `?` only in the day-of-month and day-of-week fields. Use `*` instead in
  the minute, hour and month fields.
- Stepped ranges must end within the field's bounds, even if the step skips
  the endpoint. For odd minutes use `1-59/2`, not `1-60/2`.
- A single weekday can use `5L` or `5#L`. Weekday ranges and steps require `#L`
  for last occurrences: use `1-5#L` or `*/2#L`, not `1-5L` or `*/2L`.

Deploy and promote reject violations with `400 invalid_request`. For affected
retained versions, correct the schedule and deploy a new version.

Internal runtime dispatch interfaces:

- `POST /_scheduled` on runtime internal socket `:8088`
- `POST /_queued` on runtime internal socket `:8088`

These internal paths are socket-private architecture, not gateway path reservations. A
tenant worker may still define public paths named `/_scheduled` or `/_queued`; gateway
traffic goes to the normal loader socket, not to `:8088`.

Cron triggers and queue consumers are dispatch features, so deploys may declare them
only for routeable namespaces: ordinary tenant namespaces and the narrow reserved
route namespace `__system__`. Platform-tier workers are cold-load targets selected by
`[[platform_bindings]]`; they are not public/runtime dispatch targets and may not
declare cron triggers or queue consumers.

## Scheduler Dispatch Model

Scheduler is not a general job runner. It turns Redis projections into runtime calls and
lets Redis state decide whether a piece of work is still current.

Cron uses wall-clock minute slots:

1. `wait_ms_until_next_slot()` sleeps until the next UTC minute boundary. The tick loop
   then scans the current `cron-slot:<slot_ms>` bucket and the previous bucket. The
   previous-bucket scan covers refs inserted near a minute rollover.
2. A separate sweep/reconcile path reads active cron hashes from `cron:index:workers`,
   computes each entry's next fire time with croner and the configured timezone, rounds
   it to the minute slot, and writes refs into slot buckets. This is repair logic, not
   the authority. Control uses JavaScript `croner` only for the initial promote-time
   slot placement; scheduler uses Rust `croner` for repair and advancement. Worker
   hashes without canonical identity or metadata are skipped instead of reseeding
   invalid refs, and emit a bounded `invalid_identity` or `invalid_meta` reason.
   Before the backfill marker exists, scheduler scans legacy `crons:*` hashes once and
   seeds the discovery index. After that point, supported promotion and deletion writes
   maintain the hash and index together in DB 0, so an empty index means no discovered
   cron workers and does not trigger recurring keyspace scans. Queue discovery differs:
   it spans independently mutable control-plane consumer hashes, data-plane streams and
   delayed sets, plus Redis consumer-group state. Its periodic repair is therefore an
   ongoing recovery contract rather than a legacy migration step.
3. Cron refs carry the entry generation. At fire time scheduler reads
   `crons:<ns>:<worker>` and compares `gen`; missing metadata, corrupt JSON, or
   generation mismatch makes the ref stale and removes it from the slot.
4. The atomic claim compares the exact metadata and entry snapshot again before taking
   the lease or changing either slot. A concurrent configuration change causes one
   bounded re-read and recalculation. If it changes again, scheduler leaves the source
   ref untouched for a later tick and records `config_changed_deferred`.
5. Scheduler atomically leases the ref, removes it from the current slot, and adds it to
   the next slot before calling runtime. This ordering gives single-fire-per-slot
   behavior and prevents a runtime/network failure from turning into an automatic cron
   retry.
6. Scheduler verifies the current slot against the cron occurrence under its time-zone
   rules before firing. A missed slot or a projection that no longer matches is
   atomically advanced to the next future slot without firing. This skips missed
   events after downtime and stale projections after time-zone rule updates.
   Validation uses the same occurrence search as advancement, including DST gap
   compensation and repeated-hour policy, rather than matching clock fields alone.
7. The `scheduledTime` sent to runtime is the slot timestamp, not the POST time.
   `cron_queue_lag_ms` measures how late scheduler was relative to that slot.

Cron therefore follows Cloudflare-style best-effort scheduled events: minute aligned, no
catch-up replay, overlap allowed, and user-handler failure reported as an outcome rather
than retried by scheduler.

Control and Scheduler share the cases in `tests/fixtures/cron-parity.json`. A fixed
local time inside a spring-forward gap runs at the first valid time after the gap
on that day. A fixed time before the gap is not repeated when the gap ends.
A repeated fixed local time during fall-back runs once, at its first occurrence;
interval patterns can run in both occurrences of the repeated hour. These rules
do not change Scheduler's no-catch-up policy for missed slots during an outage.
In the day-of-week field, both `0L` and `7L` select the last Sunday of the month, and
`SUN-SUN` selects Sundays only. In the day-of-month field, `L,LW` selects the last
calendar day and the last weekday, with one occurrence if they coincide.

Rust Croner uses Jiff with a bundled IANA time-zone database. Scheduler therefore
does not require operating-system zoneinfo files in its scratch image. Control
checks names case-insensitively against that database's name list but keeps the
original spelling in the cron ID. The `control_timezones_match_jiff` test reports
the replacement module if a Jiff update changes the list.
Updates to cron semantics or time-zone data can change future UTC firing times
without changing expressions or generations. Do not overlap Scheduler versions
that compute different occurrences for the same expression and time zone.
Follow the [Scheduler rollout procedure](#deployment--rollout-notes). Obsolete
projections are advanced when visited, without flushing cron definitions or retaining
a second time-zone database.

Scheduler streams both cron and queue Runtime responses through a fixed 256 KiB body
limit before JSON parsing. A response over that limit is a cron dispatch error or a
Queue retry-all transport failure, except that an already received HTTP 413 remains
authoritative even when its diagnostic body cannot be retained: a multi-message Queue
batch is split and a single message is terminal. Tenant error text cannot make Scheduler
buffer an unbounded response.

Queue dispatch is stream-driven rather than wall-clock driven:

1. Producers write message envelopes into DB 1 streams, or into delayed ZSETs when
   `delivery_delay` / retry delay is non-zero.
2. Scheduler repairs `queue:index:*` discovery sets from authoritative hashes, streams,
   and delayed ZSETs at startup and every `SCHEDULER_SWEEP_MS` (five minutes by
   default). The 1.5-second reconcile loop reads those indexes, removes stale members,
   creates the fixed `wdl-scheduler` consumer group for newly registered streams, and
   keeps an in-memory set of known delayed queues. Existing registered streams retain
   their group without repeating `XGROUP CREATE`; an observed `NOGROUP` forces a
   synchronous group repair before the consume loop retries. Writers remain responsible
   for updating the indexes on normal writes; periodic repair bounds recovery from an
   interrupted data-plus-index write without putting a keyspace scan on the reconcile
   hot path.
   Missing optional consumer fields default to
   `max_batch_size=10`, `max_batch_timeout_ms=5000`, `max_retries=3`,
   `retry_delay_secs=0`, and no `dead_letter_queue`. Present malformed/out-of-range
   fields or an invalid dead-letter queue make that consumer projection unusable. Group
   creation isolates errors per stream,
   continues later bounded chunks, refreshes healthy in-memory consumers, and reports
   any aggregate reconcile failure after that healthy work is retained.
3. The consume loop uses `XREADGROUP` to read main streams and dispatches batches up to
   `max_batch_size`, which must be in `[1, 100]`; out-of-range projections are rejected.
   The shared readiness read caps `COUNT` to the smallest current consumer batch-size
   snapshot in the active stream set. A stream that fills this shared probe may perform
   one non-blocking, single-stream read to fill its own larger cap. These optional
   top-ups share a 100-entry in-flight budget per Scheduler replica; unavailable budget
   never delays entries already returned by the readiness probe. Redis applies `COUNT`
   per stream, so the base readiness reply still scales with the number of simultaneously
   non-empty streams; the top-up budget does not bound that reply. The consume loop keeps
   at most one batch in flight per stream on each Scheduler replica, but continues
   polling and dispatching other streams under the shared queue semaphore instead of
   waiting for a slow runtime handler. While any stream is in flight, reads over the
   remaining stream set are non-blocking; an empty read waits for dispatch completion
   or a bounded 100 ms poll before rebuilding the set. PEL reap uses the same
   per-consumer cap when the consumer still exists; missing-consumer orphan movement
   may still page up to the hard cap. Consume and PEL reap can dispatch streams in
   parallel under the queue semaphore. Before each dispatch path sends messages to
   runtime, scheduler re-reads the authoritative `queue-consumer` hash for that stream
   and updates the in-memory registry, so a promoted consumer version does not wait for
   the next reconcile tick once messages are selected.
   `max_batch_timeout_ms` is not a batching wait window in the current model.
4. Runtime returns a queue outcome envelope. Scheduler resolves explicit and implicit
   acknowledgements and per-message or batch retries. Acknowledged IDs in each batch
   share one `XACKDEL ... KEEPREF` command. It removes only entries pending in the
   `wdl-scheduler` group. IDs already retired by another dispatch or orphan cleanup
   do not increment the ack counter. Retry and DLQ transitions execute
   as independent atomic scripts inside one transport pipeline: all target writes
   complete before the source entry is acknowledged and deleted. A target-side error
   therefore retains that source entry and does not prevent healthy transitions later
   in the same batch from completing. Platform failures that cannot become valid by
   retrying the same bytes, such as queue-message decode failures or invalid queue
   dispatch bodies, go directly to DLQ without consuming the retry budget. Aggregate
   request-body-too-large responses are split and retried with smaller batches first.
   Only a successful HTTP response with outer and inner `outcome: "ok"` can reach
   ack/retry resolution. Native `exception` and `exceededMemory` outcomes retry
   the full batch under its normal retry and DLQ policy, even after partial acks.
   Except for the 400 and 413 cases above, any non-success status, missing or unknown
   outer outcome, non-object result, or unknown inner outcome retries the complete
   batch rather than implicitly acknowledging an unrecognized protocol state. Before
   any destructive acknowledgement, Scheduler requires the complete workerd result:
   inner `outcome`, `ackAll`, `explicitAcks`, `retryMessages`, and
   `retryBatch.retry`. It validates their nested ids, booleans, and integer delays in
   `[0, 86400]` and requires every decision id to belong to the current batch; missing
   or malformed decisions, including the same message appearing in both explicit ack
   and retry sets, retry the complete batch.
5. The delayed loop wakes from `queue-delayed-wake` and from wall-clock sleeps until the
   next due delayed member. Each pass reads authoritative consumer projections and
   lightweight delayed head scores in bounded pipelines. Eligible queues in each
   128-key chunk share one pipelined member read and an allocation derived from
   `QUEUE_SWEEP_BATCH_SIZE`, with at least one slot per eligible queue and unused
   allocation redistributed from shallow queues. The default therefore materializes at
   most 128 members per chunk. That chunk enters claim/mutation before the next chunk is
   loaded, so full message bodies remain bounded and active member reads do not add one
   round trip per queue. A queue whose batched consumer projection is missing is a
   destructive orphan candidate; immediately before claim, Scheduler re-reads that
   queue's authoritative projection and keeps its members delayed if a consumer has
   appeared. Each due member takes a
   `queue-delayed-claim:*` lease sized to `SCHEDULER_FIRE_TIMEOUT_MS + 5000ms`; the
   winner moves it back to the main stream, or to the orphan stream if the consumer
   vanished.
6. Orphan/Pending-Entry cleanup is diagnostic and protective. It prevents consumer
   deletion or scheduler crash paths from silently losing messages, but the main queue
   stream remains the durable backlog and is intentionally not trimmed. Delayed ZSET and
   orphan stream-tail mutations are individually paged by `QUEUE_SWEEP_BATCH_SIZE`
   (default `100`); this is separate from the cross-queue member-read allocation above.

## Redis / Storage Contracts

Valkey DB split:

- DB 0: control-plane metadata, cron config/projections, queue consumer config.
- DB 1: queue data-plane streams, delayed queues, orphan streams, log-tail streams.

Cron keys:

```text
crons:<ns>:<worker>               Hash, authoritative live cron config
cron:seq:<ns>:<worker>            String, permanent generation high-water mark
cron:index:workers                Set, non-authoritative discovery index of crons hashes
cron:index:workers:backfilled     String, one-time legacy backfill marker
cron-slot:<slot_ms>               Set, minute-bucket consumption index, expiring around slot+10min
cron-lease:<slot_ms>:<ref>        String EX, per-ref single-fire lease
```

Queue keys:

```text
queue-consumer:<ns>:<queue>       Hash, authoritative active consumer projection
queue:index:consumers             Set, discovery index of queue-consumer hashes
queue:index:streams               Set in DB 1, discovery index of main queue streams
queue:index:delayed               Set in DB 1, discovery index of delayed ZSETs
queue:<ns>:<queue>:s              Stream, main at-least-once message stream
queue-delayed:<ns>:<queue>        ZSET, delayed visibility queue
queue-delayed-claim:<hash>        String PX, per-member delayed promotion lease
queue:<ns>:<queue>:dlq            Stream, dead-letter diagnostic stream
queue-orphaned:<ns>:<queue>       Stream, messages whose consumer disappeared
queue-delayed-wake                Stream, wake signal for delayed ZSET dispatcher
```

`wdl-rust-common::queue_keys` owns the wake stream and its `delayed_key` / `visible_at`
entry fields so the redis-proxy producer and scheduler consumer cannot drift.

Indexes are not authority. Writers add index entries, and scheduler reconcile owns stale
cleanup after proving the referenced key is absent.

## Ownership / Concurrency / Failure Semantics

If Worker lookup fails, cleanup of a previous failed load is unconfirmed, or
the host cannot read or prepare the bundle, no tenant handler runs. Runtime
returns HTTP 200 with outer `outcome: "error"` and `error_code: "worker_load_failed"`.
The tail finish event reports the same failure without the host exception.
Cron consumes the slot without retrying. Queue retries the entire batch under the
consumer's retry and DLQ policy; no message is acknowledged as delivered.

Cron:

- `crons:<ns>:<worker>` is authority.
- `cron:seq:<ns>:<worker>` is the sole permanent generation allocator. It survives empty
  projections and whole-worker deletion, and new allocations start at `1024`.
- Cron projection metadata stores only the active worker version used for dispatch.
- `cron:index:workers` is only discovery. `cron:index:workers:backfilled` marks that the
  scheduler crossed pre-index legacy state; after that, an empty index means no cron
  workers.
- `cron-slot:<slot_ms>` is a rebuildable consumption index. The current bucket plus the
  previous bucket are checked so near-rollover writes are not delayed by a full minute.
- Cron refs are shaped as `<ns>:<worker>:<cron_id>:<gen>`.
- `gen` fences stale bucket refs. Removing and re-adding the same cron, including after
  whole-worker deletion, gets a fresh generation.
- Scheduler leases and advances a ref before firing. If the runtime call fails, that
  slot is still consumed. This preserves Cloudflare-style best-effort cron semantics
  rather than retrying scheduled events.
- Stranded old slots advance without firing. Missed cron events are skipped after
  outage.
- Only a native scheduled outcome of `ok` is successful. Handler exceptions,
  rejected `waitUntil()` tasks and native limit failures return `outcome:"error"`
  with HTTP 200 so Scheduler does not retry the event.

Queues:

- Main streams are durable and at-least-once. They are not server-side trimmed.
- DLQ and orphan streams are diagnostic channels and may use bounded approximate trim.
  Defaults are 10k entries each, controlled by `SCHEDULER_MAX_DLQ_LEN` and
  `SCHEDULER_MAX_ORPHANED_LEN`.
- The consumer group is fixed to `wdl-scheduler`.
- One queue has one active consumer worker. Promotion replaces the full queue-consumer
  projection so removed optional fields disappear.
- `max_batch_size` is enforced before runtime dispatch and also bounds ordinary
  `XREADGROUP` / PEL reclaim reads for live consumers. `max_batch_timeout_ms` is
  currently configuration metadata, not a Cloudflare-style aggregation window.
- Internal retry count starts at 0; Worker-facing `Message.attempts` starts at 1.
- `maxRetries = N` means the handler can observe at most `N + 1` attempts before DLQ.
- Platform-detected permanent dispatch failures (`queue_message_decode_failed` or
  invalid queue dispatch body) are terminal for the affected batch and move messages
  to DLQ immediately. If runtime rejects an aggregate queue request as too large,
  scheduler splits the batch and retries smaller requests; only a single-message
  request that still exceeds the runtime body cap becomes terminal. Auth failures
  and unknown application `4xx` responses keep the existing retry behavior unless
  they are explicitly mapped.
- Explicit `delaySeconds` on retry overrides consumer `retry_delay_secs`, including `0`
  for immediate retry.
- Delayed promotion claims use the same timeout horizon as runtime dispatch plus a 5s
  margin, so a loaded scheduler does not lose its delayed-member claim before the
  move/drop Lua owner check runs.
- Delayed retry wakeups are best-effort hints. A scheduler that misses the wake stream
  will still discover due delayed messages on the next delayed-loop reconcile/sleep
  interval; this is a bounded latency tradeoff, not a correctness fence.
- If a consumer disappears, existing stream messages move to the orphan stream rather
  than being dropped.

## Security Boundaries

- Runtime dispatch paths for cron and queues are reachable only on the private runtime
  internal socket `:8088`.
- Gateway must not path-filter tenant `/_scheduled` or `/_queued`; the socket split is
  the security boundary.
- Queue producer bindings go through the runtime `redis-proxy` sidecar and enforce message/batch
  caps before writing.
- Queue names use the shared queue name grammar. `:` is forbidden because queue keys are
  colon-delimited.
- Scheduler posts normal worker ids to user-runtime and literal `__system__:` worker ids
  to system-runtime.

## Observability

Scheduler emits structured logs and Prometheus metrics for cron and queue outcomes.

Important cron signals:

- `cron_fires{outcome=...}`
- `cron_fire_duration_ms{outcome=...}`
- `cron_queue_lag_ms{outcome=...}`
- `cron_bucket_size`
- `cron_stale_refs_cleaned`
- `cron_sweep_entries_skipped`
- `cron_sweep_workers_skipped`
- Logs: `cron_fired`, `cron_lease_lost`, `cron_config_changed_deferred`,
  `cron_ref_stale`, `cron_ref_stale_advanced`, `cron_sweep_entry_skipped`,
  `cron_sweep_worker_skipped`, `cron_reconcile`

Important queue signals:

- `queue_messages{outcome=...}`
- `queue_dispatch_failures{kind=...}`
- Worker lookup and bundle load failures use `kind="loader_error"` and log
  `queue_dispatch_loader_error` with reason `worker_load_failed`.
- `queue_batch_duration_ms{outcome=...}` and `queue_batch_dispatched` report
  `error` for a failed handler even when the dispatch envelope is `ok`. The
  Scheduler warning reason for `exceededMemory` is `inner_outcome_exceeded_memory`.
- `queue_delayed_wake_read_errors`
- Logs around reconcile, `XREADGROUP`, delayed sweep, PEL reap, DLQ, and orphan
  movement, including `queue_batch_dispatched`, `queue_dispatch_transport_error`,
  `queue_dispatch_handler_error`, and `queue_consumer_projection_invalid`. The handler
  warning carries the bounded fail-closed decision reason without adding it as a metric
  label.

Runtime tail logs also emit `worker_scheduled` and `worker_queue` start/finish events
for loaded worker execution.

## Deployment / Rollout Notes

Upgrade the queue data endpoint (`DATA_REDIS_URL`, falling back to `REDIS_URL`)
to Valkey 9.2 or later before rolling Scheduler. Preserve existing streams, consumer
groups and pending entries during the upgrade.

Roll Scheduler before the Runtime pools to distinguish `worker_load_failed`
from handler failures in logs and metrics. Older Schedulers still retry the
whole batch.

Scheduler's Valkey ACL must allow `XACKDEL` on both the business queue streams and
the fixed probe key `queue:__system__:scheduler-probe:s`. If the ACL excludes that
key, Valkey returns `NOPERM` and Scheduler exits before health checks or dispatch
begin. Look for the probe key and `NoPerm: No permissions to access a key` in
Scheduler's stderr. The probe uses the reserved ID `0-0`, so it creates no stream
and cannot acknowledge a real message.

If a release changes how Scheduler evaluates cron expressions or time zones,
pause Scheduler alone. Before upgrading, compare the old and new UTC firing times
for each affected local cron occurrence near the cutover. Where possible, finish
the switch before both times or start it after both. Leases are per UTC slot, so
even without overlapping Scheduler versions, switching between the two times can
run the same local occurrence twice if it moves later, or skip it if it moves earlier.

On ECS, override the normal start-before-stop rollout:

1. Record the Scheduler count and apply the new image configuration together with
   `scheduler_desired_count = 0`.
2. Wait until no Scheduler task is running or pending, all old Scheduler tasks have
   stopped, and the service selects the new Scheduler revision.
3. Restore the previous Scheduler count immediately, then verify startup
   reconciliation and dispatch. Other protocol-compatible services need not finish
   rolling before Scheduler resumes.

Other services can retain their normal rollout. This Scheduler-only pause delays
cron, queue, Workflow and DO alarm dispatch; missed cron events are not replayed.
Use new cron syntax only after both Control and Scheduler support it.
If a release also changes Scheduler's runtime or backend call protocols, follow its
reader-before-writer gates before restoring Scheduler.

- Cross-tier queue and cron contract changes follow the reader-before-writer procedure
  in the [infra rollout notes](infra.md#deployment--rollout-notes).
- Cron discovery index has a one-time backfill path. After
  `cron:index:workers:backfilled` exists, control writers own the discovery projection.
- Queue indexes are non-authoritative and repairable. New writers that create queue
  streams, delayed queues, or consumer projections must add the matching index member.
- Scheduler has separate cron and queue dispatch semaphores:
  `SCHEDULER_CRON_MAX_CONCURRENCY` and `SCHEDULER_QUEUE_MAX_CONCURRENCY`, both
  defaulting from `SCHEDULER_MAX_CONCURRENCY`.

## Tests That Protect This Module

Representative test anchors:

- `tests/unit/control-lib.test.js`: cron and queue manifest parsing.
- `tests/unit/control-routing.test.js`: promotion projections for cron and queue
  consumers.
- `tests/unit/control-lifecycle-indexes.test.js`: JS cron/queue key helpers and
  projection staging.
- `tests/fixtures/queue-key-parse.json`: shared JS/Rust queue discovery-key parser
  contract.
- `tests/unit/runtime-lib.test.js`: internal dispatch body normalization.
- `tests/unit/runtime-dispatch-handlers.test.js`: scheduled and queue dispatch behavior, tail
  event envelope behavior.
- `tests/unit/style-contracts.test.js`: cross-tier Redis key/layout drift checks.
- `rust/scheduler/src/cron/` unit tests.
- `rust/scheduler/src/queue/*` unit tests.
- `tests/integration/cron-triggers.test.js`
- Queue integration file group: `tests/integration/queues-delivery.test.js`,
  `tests/integration/queues-retry-and-delay.test.js`,
  `tests/integration/queues-orphan-and-control.test.js`,
  `tests/integration/queues-batch-and-isolation.test.js`
- `tests/integration/queue-native-dispatch.test.js`
- `tests/integration/redis-conformance.test.js`: `XACKDEL KEEPREF` behavior for
  unread messages, duplicate IDs and other consumer groups, plus startup refusal
  when the Scheduler ACL excludes the probe key.
- `tests/integration/scheduler-shutdown-drain.test.js`: in-flight acknowledgements
  during shutdown.

## Known Constraints And Non-Goals

- Cron is minute-aligned and best-effort. There is no missed-fire replay.
- If a DST gap ends at midnight, Control can skip a fixed time in the gap while
  Scheduler can project the next midnight if the new day matches. Scheduler owns
  actual dispatch.
- Cron overlap is allowed.
- Queue `max_batch_timeout_ms` is not yet a true aggregation window.
- Queue `contentType = "v8"` is rejected.
- Queue consumer `max_concurrency` is rejected.
- Main queue streams are intentionally untrimmed; backlog is an operational signal.
- Scheduler multi-replica safety is covered by integration tests for cron due-ref
  claiming, cron sweep recovery, queue reconcile plus consumer-group delivery, delayed
  queue promotion, PEL reap, and workflow ticks. The Workflows service drives Durable
  Object alarms; scheduler does not. Any new scheduler dispatch path must be audited for
  its own Redis lease/fence semantics before assuming replica safety.
