# Runtime Loader 和 Bindings

## 目的

Runtime 从 Redis 加载不可变 worker version，构建 tenant-facing `env` bindings，dispatch fetch/scheduled/queue/workflow event，并保持 user-runtime 与 system-runtime 的信任边界分离。

## 当前实现

同一套 runtime 源码同时服务 user-runtime 和 system-runtime。主要入口：

- `runtime/index.js`：tenant fetch loader socket `:8081`。
- `runtime/internal.js`：internal dispatch socket `:8088`。
- `runtime/load.js` 和 `runtime/load/*`：bundle assembly、module rewrite、env construction、wrapper generation。
- `runtime/runtime.js`：workerLoader cache bookkeeping 和 sibling eviction。
- `runtime/dispatch.js` 和 `runtime/dispatch/*`：fetch/scheduled/queue/workflow dispatch helper。

Runtime 按不可变 id `<ns>:<worker>:<version>` 加载 Worker。Promote 选择已有版本。Promote 或回滚后若命中缓存，Runtime 会复用该 isolate，不会驱逐其他版本。

两个 runtime pool 使用同一个 image 和源码，但 capnp config 不同：

- `runtime/config-user.capnp` 把 loaded-worker outbound 固定为 public-only networking。
- `runtime/config-system.capnp` 把 loader、control、auth 和 tail worker 放在 private+public network service 上，因此 loaded `__system__` worker 可以访问平台 mesh service。

这条 privilege asymmetry 存在于 capnp，而不是 Terraform 或 Kubernetes egress policy。`env.SERVICE_NAME` 是 capnp literal（`user-runtime` 或 `system-runtime`），用于日志/metrics，避免两个 pool 的观测流混在一起。

Bundled workerd 使用 Rust server 和 Hyper transport。External HTTP 与 network service 在各自的 service lifetime 内保留 outbound connection pool；public-only 与 internal network service 继续使用独立的地址过滤规则。这不改变 WDL 的 immutable loader identity 或 host-binding ownership。

Standalone server 尚未接入上游原生 `CodeCacheStore`，WDL 不会因此自动获得进程级 bundle 编译缓存。现有 live Worker 复用和 builtin module cache 是独立机制。

workerd config wiring 有几条不明显的约束：`workerd serve` 的 config 和 service binding 参数必须是分开的 argv token，不要压成 colon-separated string；Cap'n Proto 的 `external.http` 和 `external.https` 用于 HTTP-capable peer，`external.tcp` 支持 `connect()` 但不支持 `fetch()`；WDL 的 Redis 连接使用 `network` service 和 `connect()`；通过 `network` service 做 HTTPS fetch 需要 `tlsOptions = (trustBrowserCas = true)`，runtime image 必须带 `ca-certificates`；workerd embedded module name 不能包含 `..`，因此共享嵌入模块使用 `shared-redis` 这类扁平名称；部分 support source 会以两个名字使用：普通 workerd module 用 capnp 扁平名，generated loaded-worker module 用 `.js` module 名；例如 D1 会把同一个 `shared/d1-data-field.js` 源码作为 `shared-d1-data-field` 提供给 workerd module，同时作为 `_wdl-d1-data-field.js` 注入 tenant WorkerCode；user-runtime 同时保留 platform plumbing 用的 `internal-network` 和 tenant outbound 用的 `public-network`，loaded user worker 只能拿到 `public-network`，platform wrapper 保留自己需要的 private reach。

复用连接在 response headers 返回前发生符合条件的失败时，native HTTP client 可能重发无 body 的幂等请求，包括空 PUT/DELETE 和 WebSocket GET upgrade。第一次请求可能已经执行；该 handshake retry 不会重放应用 frame。JavaScript retry count 不等于 wire attempt 上限。WDL 保留 deadline 和 owner fence，但它们不提供请求去重，也不能回滚已完成的 mutation。普通 DO/RPC 和 D1 内部 envelope 使用 POST，不属于这条新增 native resend 策略。

## 接口

- Loader socket `:8081`：gateway-routed tenant fetch 流量。
- Internal socket `:8088`：只处理 `GET /_healthz`、`GET /_metrics`、workflow run/notify、scheduled dispatch 和 queue dispatch。
- `redis-proxy` sidecar：cold-load、tenant secret envelope decrypt、KV、queue producer、AI provider resolve/model discovery、log-tail active check 和 append。
- Host-side stateful binding transport：通用 D1、DO 和 workflows backend Fetcher 留在 loader realm，loaded-worker env 只接收声明级 scoped host adapter。DO host adapter 通过 runtime 的 internal-network outbound 完成 owner direct forwarding，不存在 loaded-worker owner-network Fetcher。
- Env-backed binding：queues 和 KV 调 `redis-proxy`；R2 签名 S3-compatible request；AI 通过 redis-proxy 解析加密的 namespace credential，并使用 public-only network service；ASSETS 使用 deploy-time metadata 生成 tokenized CDN URL，不是隐藏 Fetcher。

Tenant 可见 binding 包括 KV、R2、D1、Durable Objects、Queues、AI、ASSETS、service bindings、platform bindings 和 workflows。

## Binding 实现模型

workerd 提供 isolate、module evaluation、named entrypoint 和 JSRPC 机制。Cloudflare 生产平台通常在外部服务里实现的 binding 后端，则由 WDL 自己补齐。因此 runtime 把 binding 当作 adapter：

- KV、queue producer 这类纯数据 binding 调 colocated redis-proxy sidecar。Loaded worker 看到 Cloudflare-shaped object，但 method call 会先通过 workerd JSRPC 回到 runtime，再经 HTTP 调 redis-proxy。
- Secret value 也在 cold-load 时经过 redis-proxy。redis-proxy 解密 `WDL-ENC:` value 后，runtime 在 internal load envelope 中收到 plaintext `ns_secrets` 和 `worker_secrets`；tenant-facing `env` 形状保持不变。Env materialization 使用固定优先级：bundle vars，然后 namespace secrets，然后 worker secrets。同名 worker-level secret 覆盖 namespace-level secret，namespace-level secret 覆盖 var。Control 会在 deploy 和 secret mutation 过程中用 shape-only factory 调用 cold-load 同一个 `buildWorkerEnv()` materializer，再用留有 headroom 的预算估算完整 workerLoader env，包括用户 vars/secrets、runtime 注入的 binding env value，以及 platform/service binding props 中复制的 required caller secret，避免超限配置拖到 runtime cold-load 才失败。
- D1、Durable Objects、Workflows 这类 stateful binding 通过 binding-scoped host adapter 调专门 backend service。不可变 props 把每个 adapter 限定到声明的 database、object namespace 或 workflow；loaded worker 不会拿到通用的 authenticated DO 或 Workflows Fetcher。
- R2 是 S3-compatible object-storage adapter：runtime 使用平台 credential 签名请求，并发送到配置的 endpoint。
- AI 是 host binding 加 generated tenant-realm facade。Runtime 从 redis-proxy 读取原子的 provider/credential snapshot，重新校验精确官方 destination，再通过 public-only `AI_NETWORK` service 出站。Provider credential 不进入 loaded Worker env。Protocol 与 lifecycle 合同见 [`ai.zh.md`](ai.zh.md)。
- ASSETS 是 deploy artifact URL helper：control 在 deploy 时把 assets 上传到 S3-compatible storage；runtime 读取 `__meta__.assets` 和 `ASSETS_CDN_BASE`，只暴露 `env.ASSETS.url(path)` 用来生成 tokenized CDN URL。
- Service 和 platform binding 使用 workerd JSRPC/fetch 机制，但 control metadata 决定允许访问哪个 worker、namespace、version 和 entrypoint。

以 `_wdl-` 开头的 root module name 由 WDL generated module 保留。Control 会拒绝使用该前缀的新 bundle，runtime/do-runtime 在 cold-load 包含该名称的 persisted version 时 fail closed。既有 version 必须重命名 module 并重新部署；WDL 不提供 compatibility alias。Generated module export 是实现细节，不属于 tenant import surface。该保留规则只作用于 root，`src/_wdl-helper.js` 这类路径仍是合法 tenant module name。

KV 是最直接的例子。Runtime 把 `KV` 导出成 named entrypoint，并用 `{ ns, id }` props 为每个 binding 实例化一个对象。`get`、`put`、`delete`、`list`、batch `get` 和 metadata 调用都进入 redis-proxy DB 1。redis-proxy 把每个 namespace/id 拆成 32 个 hash bucket，key 形如 `kvh:<ns>:<id>:b:<bucket>`；value field 是 `v:<key>`，metadata field 是 `m:<key>`。Put 使用 `HSET`/`HSETEX` 和 hash-field expiration，delete 同时删除 value 和 metadata field，list 用 opaque cursor 扫 bucket field，batch/list metadata 路径会在 base64 response encoding 前检查 aggregate raw value/metadata byte budget。

WDL 不配置 workerd 自带的 native KV service；KV 存储仍由 redis-proxy 拥有，不使用 native Durable Object SQLite 或 blob storage。

## Binding Surface 合同

KV 支持常用 `KVNamespace` 调用：`get`、batch `get`、`getWithMetadata`、batch `getWithMetadata`、`put`、`delete` 和 `list`。`get` 支持 text、JSON、arrayBuffer 和 stream 形状；batch read 支持 text 和 JSON。Runtime shim 在 proxy 前把 value 限制到 25 MiB，stream value 也用同一个 cap 读取。所有 KV 操作的 key 都在 redis-proxy 边界限制为 512 个 UTF-8 字节，包括 list prefix 和 batch read。`put()` 的 expiration 与 expiration-TTL 必须是正的 JavaScript safe integer；proxy 会原子执行带过期时间的 value-only 写入与 stale metadata 删除。redis-proxy 会在持久化 metadata 前使用 metadata reader 同一个 Rust JSON parser 校验其 bytes，不支持的 JSON 不会把后续 metadata read 变成永久 host failure。Serialized metadata JSON 在 Runtime Base64/header allocation 前以及 redis-proxy persistence 前都会限制为 1024 个 UTF-8 bytes；persisted read 会独立执行同一上限，并对超限的 legacy 或 repair-written metadata fail closed。`list()` 基于 Redis `HSCAN`，不是 Cloudflare 有序 B-tree：key 不排序，cursor 是 opaque WDL cursor，并发写可能乱序出现或被再次看到。`list_complete: false` 的页面可能少于 `limit` 个 key，甚至为空；调用方必须使用返回的 cursor 继续分页，直到 `list_complete` 为 true。`limit` 上限是 1000。`cacheTtl` 只是 API shape；没有 Cloudflare edge read cache 或 global eventual-consistency window。

R2 binding 把 `bucket_name` 映射到平台 S3-compatible bucket 下的 namespace-scoped virtual bucket：`r2/<ns>/<bucket_name>/<object-key>`。同一个 namespace 中使用同一 `bucket_name` 的 worker 会有意共享数据；不同 namespace 通过前缀隔离。Runtime 支持常用 `head`、`get`、`put`、`delete` 和 `list` 路径。`get()` 返回 streaming body，便捷 reader 执行 25 MiB cap。`bodyUsed` 反映 exposed stream 的 disturbed 状态；tenant code 从该 stream 读取后，即使 reader 随后释放 lock，便捷 reader 仍会拒绝再次读取。`put(stream, ...)` 目前会先 buffer，再发单个 S3 PUT，并使用同一个 cap；不支持 multipart upload、SSE-C 和 checksum selection。Conditional requests 和 range GET 实现常用 R2 行为。`list({ include: [...] })` 为 metadata fields 额外执行 HEAD，并使用并发 cap。Tenant 提供的 `Headers` metadata 如果包含 `Expires`，其值必须是 canonical IMF-fixdate；malformed write metadata 会在 host binding call 前被拒绝。R2 会在写入前校验 BufferSource internal slots；Blob PUT body 会先执行 object-size 预检，再以不可变 Blob 经 JSRPC 交给 signer，不先分配 tenant-side byte array。原生 RPC 仍会复制 Blob 数据，因此这不是端到端 zero-copy；signer 会在原有 transient retry 预算内复用 Blob，不把 stream 重新缓冲。上传的 content type 仍只由 `httpMetadata` 决定，不读取输入 Blob 的 MIME type。任意 stream 仍会在 RPC 和任何 S3 写入前完成有界读取及校验，因为其原生 `expectedLength` 由 caller 控制，不能证明数据完整性。Buffered stream reader 会在保留 chunk 并继续下一次 read 前取得 snapshot。Raw GET stream 对 fixed `ArrayBuffer` backing 的 chunk 保留 zero-copy normalization，并在暴露前 snapshot resizable 或 shared backing。`ReadableStreamDefaultController.enqueue()` 保存的是 object reference，因此 producer 在 enqueue 后的 mutation 可能在该 snapshot 前改变 delivered bytes。Direct fixed `ArrayBuffer` backing 的 `Uint8Array` PUT body 继续走 zero-copy normalization。Detached 或 out-of-bounds fixed view 会在 host binding call 前被拒绝。Tenant-facing R2 error 只暴露 operation/status，以及有帮助的 virtual object key；不会暴露原始 S3 response body 或 physical `r2/<ns>/<bucket>/...` key。Control-plane R2 admin error 可以为 operator 保留 backend detail。

Host R2 操作使用 60 秒 S3 总期限，覆盖签名、retry 等待、响应读取和结果构造。List 与 metadata HEAD 共用预算，batch delete 的所有批次共用预算。计时从 host adapter 开始，不包含此前 tenant-side PUT buffering。成功 GET 在持续传输数据时没有固定的 body 总时长上限；从 body 交付开始计时，连续五分钟没有转发非空 chunk 才会回收，空 chunk 不延长空闲期限。只有等待上游数据的 read 才受独立的 30 秒超时约束。Consumer backpressure 不计为上游 read stall，但连续五分钟未消费或没有数据进展仍会触发空闲清理。预先注册的 `waitUntil` task 负责 stream cleanup；EOF、取消、错误和到期均释放 reader 与 timer，失败时中止上游请求，不依赖 caller disconnect 是否送达。这些是 WDL 限制，不是 S3 平台限制。超时的 PUT 或 DELETE 可能已经生效；WDL 拒绝调用，但不承诺回滚，也不在现有幂等 S3 retry policy 之外新增重试。

AI 最多接受一个 `{ type: "ai" }` binding。Generated wrapper 通过 positional handler/entrypoint env 暴露 `fetch()`、`run()` 和 `models()`；启用 importable env 时，invocation 内对 imported env proxy 的实时读取会看到同一个 facade。Host entrypoint prototype 本身只暴露 `fetch()`。Virtual raw origin 是 `https://ai.wdl`；provider alias、官方 destination、Redis shape、byte/time bound、WebSocket 规则和非目标由 [`ai.zh.md`](ai.zh.md) 拥有。

Object default export 保留其余可枚举 own property，不会求值无关 getter。透传的 getter 和 setter 保持惰性，并以原始 default-export 对象为 receiver。Host wrapper 对 `fetch`、`scheduled`、`queue` 和 `tail`（包括缺失或非函数值）只读取一次并保存快照，后续读取不会再次求值这些 accessor。其余自定义函数属性保持透传，不改写其 RPC 调用 ABI。对象式 wrapper 不提供通用的自定义 RPC env facade；class-based `WorkerEntrypoint` 方法通过 `this.env` 获得 generated binding facade。继续支持 frozen export，不新增事件路由。

Generated host-facade wrapper 保留 Worker 的 importable-env compatibility contract：启用 importable env 时，tenant module 可以在 module scope 保存 imported env proxy，并在 invocation 中从 proxy 实时读取 binding；module evaluation 期间直接缓存单个 binding 不属于 facade contract，因为 module evaluation 早于 wrapper invocation，只可能观察到 binding-scoped raw host adapter。设置 `disallow_importable_env` 后，module scope 和 invocation 中的 imported env 都保持为空，positional env 仍然获得 generated facade。同时声明 Workflow class 与 KV binding 的 bundle 会静态包装 invocation 提供的 KV binding，因此普通 handler 缓存的 facade 在 Workflow 中复用时仍保持包装。Generated support module 会在 tenant module evaluation 前捕获原生 `ServiceStub` prototype chain、`fetch`、`RpcPromise.then` 和 `Promise.prototype.then`；启用 importable env 时也会在此时绑定一个 WDL-owned KV RPC trampoline，设置 `disallow_importable_env` 时则在每次 facade materialization 时排除已保存原生 prototype chain 上的遮蔽属性，并在进入 tenant handler 或 constructor 前从当次 invocation-provided KV adapter 绑定同一 trampoline。每个 facade 后续只调用自己的闭包 trampoline。Tenant 直接捕获并调用 raw adapter 仍在 facade contract 外；其 failure 是普通 binding error。

ASSETS 是 deploy-artifact helper，不是完整 Cloudflare Pages asset pipeline。Control 把文件上传到 `assets/<ns>/<worker>/<token>/<path>`，注入 `ASSETS` binding，runtime 暴露 `env.ASSETS.url(path)`。Tenant code 会 await 这次 JSRPC 调用；host 侧 URL 构造不做 IO，并用 `ASSETS_CDN_BASE` 返回浏览器可访问的 CDN URL。Path 按 `/` 切段，空段、`.` 和 `..` 被拒绝，每段会 percent-encode。Version 在 load 时绑定，因此 rollback 会切换 asset URL。需要对静态文件做 auth 或 rewrite 的 worker 应把文件留在 bundle 里，而不是使用 declared `assets`。

R2 和 ASSETS 生命周期语义故意不同。ASSETS 是 deploy artifact，version/worker delete 会 stage `worker-delete-s3-cleanup` work。R2 是 tenant runtime data，worker delete 永远不删除 R2 object。

Service binding 在 caller deploy 时冻结。Control 解析 target namespace、worker、version 和 entrypoint，存入 caller metadata，runtime 第一次使用时加载该精确 target version。之后 target promote 不会移动已有 caller；caller redeploy 才是 refresh 边界。这种 version pinning 让 rollback 和 version delete referrer check 都是确定的。Runtime 会在 materialize binding 前用 canonical positive JavaScript-safe-integer grammar 重新校验 persisted pinned version。

Service RPC 按每个接收方的 compatibility flags 反序列化 `Request`。Static user/system/do-runtime 宿主启用 `fetch_redirect_error`，以原样转发 `redirect: "error"` 参数和返回值。每个租户接收方都需要独立地通过 flag 或 compatibility date 启用该行为（`2026-12-22` 起默认启用，除非显式关闭）。既有 `follow` 和 `manual` Request 行为不变。

这些宿主也启用 `enable_abortsignal_rpc`，以便双向重新序列化信号。每个显式发送信号的租户都要自行启用该 flag，包括在返回值中发送信号的目标 Worker。持有接收到的信号不会延长任一端的请求生命周期。序列化入站 fetch 的 `Request` 时，默认忽略请求自带的信号，除非发送端还启用了 `request_signal_passthrough`。

Cross-namespace service binding 要求 target 为被绑定的 entrypoint 声明 `[[exports]]` entry；default export 也要声明 `entrypoint = "default"`。该 entry 的 `allowed_callers` 控制 cross-namespace 访问；`["*"]` 对所有 namespace 开放，空数组则关闭 cross-namespace caller。没有 `[[exports]]` 的 target 只向 same-namespace caller 暴露 default entrypoint。Same-namespace caller 绕过 ACL，但 target 一旦声明 `[[exports]]`，仍受 strict entrypoint visibility 约束。ACL 变化是 deploy-time，不是 call-time；既有 caller 会保持 pin，直到 redeploy。

Service binding 和 platform binding 将 `scheduled`、`queue` 保留给经过鉴权的内部派发。宿主在加载目标之前就会以 `TypeError` 拒绝这两个 RPC 方法，即使调用方与目标位于同一 namespace 或绑定的是具名 entrypoint 也不例外。

Platform binding 是 WDL-specific、指向 platform-tier namespace（例如 `__platform__`）的 service binding。Caller 声明 `[[platform_bindings]]`；control 根据 active `[[exports]] as = "..."` entries 解析 `SCREAMING_SNAKE_CASE` symbol，冻结 target，并只从 caller 转发 target 声明的 `required_caller_secrets`。Raw `[[services]] ns = <platform-tier-ns>` 会被拒绝，gateway 也会在 Redis lookup 前拒绝 platform-tier namespace 的 public traffic。

## Redis / Storage 合同

Runtime 通过 `redis-proxy` 从 DB 0 读取不可变 bundle 和 metadata。Runtime 和 DO 加载器、KV、Queue、AI resolver 及实时日志转发只向配置的代理发送带内部认证的请求。它们使用 `redirect: "manual"`，即使没有 `Location` 也拒绝所有 3xx，在解码前丢弃响应体。加载器和 AI resolver 不会重试此类协议错误。KV 读取将其归为基础设施故障，写入和发送失败后不重放，日志转发仍为 best-effort。租户 fetch 和 Service Binding 的重定向策略不受影响。

存储与 binding 合同：

- 每个 redis-proxy 在 control 逻辑 pool 和 data 逻辑 pool 中各保留两个物理 connection manager，并按 operation 轮询选择一个 manager。拆分部署通常把两者分别映射到 DB 0 和 DB 1；未设置 `DATA_REDIS_URL` 时，data pool 会复用 `REDIS_URL` 的 endpoint 与数据库。单条 command、transaction、Lua invocation 或 packed pipeline 不会跨 manager；第二条连接用于限制小请求排在大型有序 Redis reply 后面的队头阻塞。
- DB 0 中的 secret hash value 是 envelope ciphertext。redis-proxy 在 runtime-load 时解密；provider 配置或 envelope 校验失败时 fail closed。
- Runtime 将 bundle entry 解码为指向有界 cold-load envelope 的 view。Text 和 JSON module 直接从 view 解码；wasm 和 data module 获得独立 byte copy，tenant 可见 buffer 无法暴露相邻 module 或 secret。
- Loaded host-binding wrapper 只为稳定的 workerd env object 缓存完成 stripping 的 template。Default object/function handler 每个 event 都获得新的顶层 env copy 和 facade instance；持久 class entrypoint 则在构造时获得一组 wrapped env/facade 并持续复用，只有 request-id context 会在每次 invocation 时刷新。
- KV 和 queue producer 通过 `redis-proxy` 使用 data 逻辑 pool。拆分部署把它映射到 DB 1；未设置 `DATA_REDIS_URL` 时则复用 control 数据库。
- Runtime 在 materialize KV response body 前执行每 task 固定 32 MiB 的聚合 wire-byte admission。Identity-encoded response 的合法 `Content-Length` 按声明字节数预留至完整预算；缺失、更大或 non-identity-encoded 的长度占用完整预算。并发超额读取会 fail closed 并取消 upstream body。Redis-proxy 拥有 canonical scalar `get()` response：value 只能通过 25 MiB write bound 进入，producer 发送精确 `Content-Length`。Runtime 在 read-operation abort signal 下使用 workerd native body consumer，并在返回前校验实际 byte length。缺失长度或带 non-identity `Content-Encoding` 的 scalar response 使用同一 25 MiB value cap 下的 defensive reader。JSON envelope route 使用独立的 36 MiB wire cap，为 Base64 与结构开销保留空间；声明或实际流式 body 超限时取消 upstream。Canonical colocated redis-proxy hop 使用 identity encoding；若 intermediary 增加压缩，该读取会保守占用完整 admission budget，因此应在该内部 hop 禁用压缩。Runtime 让 JSON/Base64 result construction 留在 lease 内，并在每次 host read 之前启动一个 5 秒总 deadline；request/header wait、response-body consumption 和同步 result construction 共享该 deadline，construction 后的绝对时间检查会在返回前拒绝已经越过预算的结果。Deadline 不依赖 best-effort fetch/stream cancellation 即可拒绝读取，并释放任何 reservation。Capacity rejection、read deadline/body failure、malformed host envelope、host proxy URL/configuration failure、internal-auth `401`、固定 read route 的 `404`/`405`，以及 read proxy transport/5xx failure 携带一个 host-owned infrastructure code；tenant-input `400`/`413` 和 tenant value decode（包括 `type: "json"`）仍是普通 error。Batch envelope 必须与请求 key 的数量及顺序精确一致；只有 scalar `get()` 会把 proxy `404` 解释为 missing value。Generated facade 会先把受支持的 KV read 参数投影为无 accessor 的 plain shape，通过不受 prototype masking 影响的已绑定 RPC method 发起调用，并用预捕获的原生 `RpcPromise.then` 结算结果，不再暴露中间 native Promise assimilation；reporter completion 同样使用预捕获的 `Promise.prototype.then`，且不读取 tenant Promise constructor 或 species hook。Facade 随后把 host call 拒绝的精确 Error identity 与 bound KV capability 一并私有记录；只有同一 Error 穿出 Workflow `run()` Promise 或经过包装的 `step.do()` callback Promise，且该 capability 也属于当前 Workflow env 时，wrapper 才通过预捕获的原生 `ServiceStub.fetch` trampoline 报告。Runtime 返回 retryable 503，并在 `commit-step-error` 前观察 callback report。若 reporter transport 在记录失败前拒绝，wrapper 会把 active report nonce 编码到 boundary Error 的标准 message；Runtime 只接受与当前 active registry 精确匹配的 nonce，并设置同一 failure latch。Tenant 收到的是显式 null-prototype step facade，reflection 和 `dup()` 都不能恢复 raw reverse-JSRPC target。在对应边界内捕获 Error 并返回 fallback 时，该 fallback 可以提交；Error 一旦穿出 step callback，即使 outer `run()` 捕获 rejected `step.do()`，report 也不会撤销。让 Promise 脱离 boundary settlement 也只会使当前 boundary 不观察结果；这两种行为都不会删除私有的 Error-to-capability 关联。替换或包装后的 Error、`cause` 或 `AggregateError` 不会继承 provenance。之后重新抛出原始 Error 时仍须满足相同的 capability-membership 检查。Runtime 不会仅凭固定 message 或 tenant 创建的同名 code 建立信任。
- 完整的有界 KV read 会在等待 headers 前注册到 `ctx.waitUntil()`，因此 caller 返回不会使后续 response 的 lease 或 deadline 失去执行机会；lease 不单独持有 keepalive task。
- Workflow binding 调用 `workflows`；runtime 不直接读取 DB 2。
- D1 和 DO binding 调用专门 runtime service。
- R2/ASSETS 使用 S3-compatible object storage。

Runtime 可以把 Redis bundle metadata 视为 control-authored，但 materialize 旧 metadata 时仍会重新校验 reserved runtime entrypoint 和 binding name。旧 metadata 如果包含早于 `2026-04-01` 的 `compatibilityDate`、Python module entry、上游 experimental compatibility flag、禁用 WDL 要求的 enhanced error serialization，或违反其他由 WDL 拥有的 metadata contract，也会 fail closed。日期下限与 enhanced serialization 要求是 WDL 的 forward-only policy；已由日期启用的 positive flag 可以显式保留，不兼容的上游 flag 组合仍由 workerd 在 cold load 时拒绝。

## Ownership / 并发 / 失败语义

- `--multithreaded` 模式下的原生 LRU 按事件循环管理延迟编译的配置 Worker，不管理 `workerLoader` 动态加载的 isolate。WDL 未启用该模式。Gateway 转发的 fetch 请求以及 scheduled、queue 事件触发冷加载时，Runtime 会尽力驱逐同一 Worker 的其他版本。固定版本的 Service Binding 调用和冻结版本的 Workflow 不触发驱逐。
- Runtime 在查找 Worker 之前校验 Cron 和 Queue 事件、解码 Queue 消息，并拒绝已过期的 Workflow 派发。这些被拒绝的请求不会触发冷加载或驱逐其他版本。
- workerd 可能在不通知 Runtime 的情况下卸载已登记的 Worker。冷加载、HTTP 断开或查找后未派发就提前返回时，Runtime 会保留请求上下文，直到预留的 `__WdlAbort__.ready()` RPC 结束。转发的 fetch 被拒绝时也会触发探测，包括缓存命中但租户 handler 抛错的情况。成功的 HTTP 热命中不需要探测。调用方断开后，Runtime 也会为清理探测保活。
- Service RPC 没有断开信号。查找已登记的 Worker 时，Runtime 立即为请求上下文保活，将探测推迟 25 ms。在此之前调用成功会取消定时器并立即结束保活。原生缓存未命中或调用被拒绝时会提前探测。每次查找最多探测一次。定时器不是调用超时：到期只触发探测，不结束保活，也不重放调用。强制终止上下文仍可能中断清理或启动。
- 如果 workerd 已经卸载了驱逐目标，Runtime 会记录 `evict_skipped`，原因为 `factory_called`，不会重新加载租户代码。
- 如果宿主读取或构造 bundle 失败，Runtime 会记录 `loader_failed`。Service Binding 默认入口的 fetch 和 RPC 调用会收到 `Worker bundle could not be loaded`，具名 Service Binding 调用仍收到 workerd 原生的入口不存在错误。因清理未确认而受阻的调用会收到 `Worker load cleanup is still pending`。后续调用可以重新加载同一版本。Runtime 不会重放失败的调用。租户模块自身的初始化仍按 workerd 原生启动语义处理。
- Cron 和 Queue 将 Worker 查找失败、清理未确认和 bundle 加载失败报告为外层 `outcome: "error"`，错误码为 `error_code: "worker_load_failed"`。Cron 消耗本次 slot，Queue 整批重试。派发冻结版本的 Workflow 时若查找失败、清理未确认或读取 bundle 遇到临时故障，Runtime 返回 `503 workflow_backend_unavailable`，由 Workflows 重试同一实例。原始查找异常只记入宿主日志，不进入响应或 tail 事件。
- 两个 Runtime 池的 loader 宿主均启用 `rpc_dispose_cancels_call`。只有 Workflow 派发定时器到期时，宿主才会对尚未完成的原始 `run()` RPC 调用 dispose。该操作只尽力取消本次调用，不影响 Worker 启动、claim 释放和提交校验，不改变租户兼容开关，也不取消其他事件。
- 只要注入 privileged internal Fetcher，wrapper generation 就会避免 raw env 暴露给未包装 entrypoint。Host-wrapper runtime 会在 tenant module 前执行，并捕获参与 handler/env wrapping 决策的 intrinsic，因此 tenant 顶层 prototype mutation 不能绕过 env 边界。
- Generated wrapper 会把 request id 直接传给每次请求创建的 facade。持久 class instance 使用一个小型 mutable diagnostic context，并在 wrapped handler 开始时刷新；并发或有意重入的调用因此可能观察到另一次 invocation 的 id。该传播只属于 best-effort observability，不是安全或正确性边界，Runtime 也不会为它重写 tenant compatibility flags。Request id 不能用于授权、fence 或去重；其语法仍由 injected canonical request-id module 拥有。
- Request context wrapper 会把 facade object 换进 env，并在事件类型允许时传播 request id。do-runtime alarm 和 RPC 通过携带外层 request id 的私有 fetch dispatch 进入，不会把平台 metadata 加入 tenant method argument。
- Tenant `fetch()` 未捕获异常会映射为平台 `502 runtime_error` response，并带 request id。异常细节输出到结构化日志/live tail，不复制进客户端 body；throwable 自身无法转成字符串时，tail formatting 也不能反向覆盖原始异常。
- Internal scheduled、queue 和 workflow dispatch route 使用 result envelope 表达 handler outcome。Tenant handler error 是 scheduler/workflow 协议中的 outcome state，不是 generic platform transport error。
- Gateway 传入选中的版本，Runtime 没有路由缓存失效协议。替代 isolate 的原生缓存名在 workerd 诊断日志里可能带有后缀，但不影响路由、Redis key、binding props 或 WDL Worker id。
- `runtime/tail-worker.js` 通过 `workerCode.tails` 附加到租户 Worker。它总是输出结构化 stdout；只有 shared tail forwarder 看到 active subscription 后，才转发到 `wdl tail`。

### Isolate 内存限额

[用户池限额](infra.zh.md#用户-worker-内存)默认关闭。启用后，在同一不可变版本的同一个 isolate 上执行的并发调用共享额度。其他版本和副本分别计量。该限额不按请求或 namespace 分配，也不作用于 `system-runtime` 或 DO facet。

workerd 会计入堆和外部内存，包括 ArrayBuffer 和 Wasm，允许暂时超过限额。与历史版本主动驱逐不同，如果 GC 无法回收足够内存，原生卸载可能使该 isolate 上**所有**在途调用失败。响应头发出前的 fetch 失败返回 `502 runtime_error`。后续请求可冷加载同一版本。WDL 不会因此自动重放失败请求或撤回已发生的副作用。仍需保留宿主准入预算和容器限制，进程依然可能耗尽内存。

## 安全边界

- user-runtime loaded worker 只拿 public-only outbound。Runtime 自身保留 internal outbound，用于 Redis 和 S3-compatible storage 相关工作。
- AI provider traffic 使用显式 public-only `AI_NETWORK` service。Host binding 只有 authenticated colocated redis-proxy resolve 调用可以使用 internal outbound；tenant code 不会拿到 hidden capability 或 credential。
- system-runtime loaded `__system__` worker 刻意拥有 private+public outbound。
- 新增 privileged runtime endpoint 必须加到 `runtime/internal.js` 的 `:8088`，不能加到 gateway-facing loader socket。
- 匹配 `__WDL_*__` 的 binding 和匹配 `__Wdl*__` 的 entrypoint 属于平台保留。
- Tenant module evaluation 可观察到的 raw env value 被限定到其声明的 binding identity。DO 与 Workflow adapter 会先覆盖 caller 提供的 identity，再附加 internal auth；loaded-worker env 永远不放置通用 authenticated backend Fetcher。
- D1/DO owner hint 只信任 runtime service 生成的 header，不信任 tenant response body。
- Workflow binding 通过 `workflows` service；冻结 identity 只存在于 binding-scoped host props。Generated facade 只携带公开 operation field，Node-compatible `process.env` 不会暴露这些 props。

## 可观测性

Workflow replay 输出 retained、active、detached、在途 read bytes，以及总 working-set 和进程级 high-water gauges。64 MiB working-set 预算覆盖 retained/detached serialized record 与 replay response reservation，不是 RSS 测量；容量不足沿现有 retryable dispatch failure 路径处理。指标名与视图重叠规则见 [Workflow 可观测性](workflows.zh.md#可观测性)。

Runtime 为 loading、binding operation、AI pool state、`redis-proxy` call、workflow replay cache、loader eviction 和 dispatch envelope 输出日志/metrics。Tail worker 总是为 console/exception capture 输出结构化 stdout；只有匹配的 active tail session 存在时才转发到 `wdl tail`。该 buffered tail pipeline 不导出 tracing span；WDL 未配置 streaming-tail span sink，并通过 `tracing = ()` 显式关闭原生 OTLP exporter。为 container 启用自动 instrumentation 前应先阅读 [telemetry 环境变量合同](infra.zh.md#可观测性)。`tail_worker_user_spans` 已废弃，启用它也不会提供该 sink。

Bundled workerd 实现中原生 per-call JSRPC tracing 已启用，但这不会把 buffered tail pipeline 变成 span exporter。

KV response admission 暴露 `wdl_kv_read_capacity_events_total{service,outcome}`，固定 outcome 为 `acquired`、`saturated`、`completed`、`deadline` 和 `setup_error`，并暴露当前值 `wdl_kv_read_in_flight_bytes{service}` 及进程生命周期 high-water `wdl_kv_read_in_flight_high_water_bytes{service}` gauge。Scrape 不会重置 high-water；只有 Runtime task 重启才会清零。`completed` 表示 lease 在 deadline 前释放，不表示 value parse 或 binding operation 成功；后者由 binding-operation metrics 拥有。

Cold-load duration metric 使用 workerd request clock。`bundle_load_stage_duration_ms` 只覆盖发生 await 的 `redis_proxy_load` 阶段；`bundle_load_duration_ms` 则覆盖 request 可观察的端到端 load latency，在 stock workerd 会计入同步 bundle decode、env construction 和 wrapper generation，但它仍是一个 aggregate，不是 per-stage CPU profile。

## 部署 / Rollout 注意事项

- Runtime/Control 合同变化遵循 [infra rollout 注意事项](infra.zh.md#部署--rollout-注意事项)中的 reader-before-writer 流程，不能依赖未协调的同时 rolling。
- Runtime 不为 loaded worker 开启 workerd 的宽泛 `experimental` flag。Historical-version eviction 会注入 `__WdlAbort__`；当前 bundled workerd baseline 的 `abortIsolate()` 不需要该 flag，并且当前 upstream 实现只移除 loader cache identity，同时允许在途调用自然结束。升级 workerd 时必须重新核对驱逐和在途调用行为，并运行 [runtime-eviction.test.js](../../tests/integration/runtime-eviction.test.js)。该测试在 user-runtime 容器内运行[加载器取消探针](../../test-workers/workerd-compat/loader.capnp)，确认 HTTP 或 RPC 调用取消后仍能重新加载同一版本。
- Bundled workerd 在 active request 外（包括 dynamic module evaluation）调用 `Date.now()`、无参数 `new Date()` 或 `performance.now()` 时都返回 `0`。Generated wrapper 原样传递 request-owned `ExecutionContext`，因此无需 WDL shim 即可使用 `ctx.abort(reason?)`、`ctx.tracing.startSpan()`、`ctx.tracing.getActiveSpan()`、`Span.recordException()`、span attribute setter、`Span.updateName()`、`Span.setStatus()` 和 `Span.spanContext()`。Tracing method 不需要额外 tracing flag，但方法可用不代表 span 会被导出；`Span.spanContext()` 返回当前 invocation 生成、不会被导出的 id。`ctx.abort()` 只终止当前 stateless invocation，与 `abortIsolate()` 不同；后者也可由已加载的 Worker 主动调用，卸载自身的 isolate。
- compatibility date 不早于 `2026-08-04` 时，workerd 默认同时启用 `nodejs_compat` 和 `nodejs_compat_v2`。Tenant 如果不需要这两层 surface，必须同时指定 `no_nodejs_compat` 与 `no_nodejs_compat_v2`。
- WDL 会保留显式 positive compatibility flag，即使所选日期已经启用它。Workerd 2026-08-25 会接受这种产生相同 compiled flag set 的冗余写法；WDL 不复制上游 date-to-flag 映射表。
- `spec_compliant_dispatch_exceptions` 是受支持的 non-experimental 显式 opt-in，可用于较早的合法日期。所选 compatibility date 不早于 `2026-09-15` 且未显式禁用时默认启用，不会随日历日期自动切换。Control 仍拒绝未来 UTC 日期，bundled 最大日期见 [compatibility](../compatibility.zh.md)。WDL static worker 使用 `2026-04-24`，未显式启用该 flag；native autogate 保持默认值。
- Control 会在 deploy 时拒绝上游 `$experimental` compatibility enable flags 和 WDL 显式禁止的 `allow_irrevocable_stub_storage`、`new_module_registry`、`no_rpc`、`streams_disable_constructors`，runtime 也会拒绝包含任一类 flag 的 retained metadata。New Module Registry 虽已从上游 experimental 毕业，但 WDL 的每个 dynamic Worker 都通过 `_wdl-wrapper.js` 执行，无法保持 tenant `import.meta.main`，因此继续明确禁用。共享 loader 在所有 compatibility date 下都会显式加入 `legacy_module_registry`，包括上游默认启用新 registry 的日期；持久化 metadata 和其他日期默认行为不变，do-runtime 也遵循该策略。Generated binding facade 还要求 Fetcher RPC。Static host worker 同样不会启用不可撤销 stub flag。`no_*` 这类 disable-style flag 不属于 experimental mirror，除非 WDL 显式拒绝或上游把对应 enable flag 本身标为 experimental。
- Python Workers modules 不受支持。上游 `python_workers_314` flag 是 non-experimental，在 compatibility date 不早于 `2026-09-08` 时由 `python_workers` 隐式启用；`auto_inject_python_workers` 是 experimental，`python_workers_20260817` 已移除。Control 会拒绝新的 `py` module manifest，runtime/do-runtime 也会拒绝 retained metadata 中的 `py` module，而不是让 workerd 在 cold load 时 bootstrap Pyodide。
- 从 WDL 的 2026-07-01 workerd pin 开始，runtime 进程使用进程级 `--experimental`，因为上游用它 gate `workerLoader` binding。不要给 loaded WorkerCode 加 `experimental` compatibility flag 或 `allowExperimental`，除非新的上游 API 明确需要。
- 从 WDL 的 2026-07-01 workerd pin 开始，Control 执行上游的 64 MiB dynamic worker code 上限和 1 MiB serialized dynamic env 上限。Control 在分配 version 前估算一次最终 WorkerCode，包含 runtime/do-runtime 注入的 wrapper/client modules 和 workflow import rewrite。Materialized D1 id、DO storage id、Workflow key 与 version identity 位于 host props，不进入 generated source，因此 WATCH retry 不重复该代码估算。Vars、namespace/worker secrets、runtime 注入的 binding env value 会在 Redis WATCH commit 和 secret mutation 路径里按 headroomed `workerLoader` env budget 做权威检查；Workflow identity 同样由该 env budget 覆盖。Commit 与 secret mutation 路径按各自实际要加载的 version 检查；deploy 和 namespace-secret mutation 使用其实际可加载 version，worker-secret mutation 还会在 WATCH/COPY bump 事务内重新检查 forced bump，确保 routing flip 前覆盖已分配的 bump version。估算以 JSON bytes 为基底，并对非 Latin-1 字符串补上 V8 two-byte string overhead，因此 ASCII 混 CJK 或 emoji 的 secret 不会绕过 control 后在 cold-load 才失败。
- Bundled workerd 已恢复异步 response stream 的 `cancel()` callback：观测到客户端断开并丢弃 native response pump 时会调用它。清理仍是 best-effort，context teardown 或已没有 incoming request 时可能无法执行。Incoming `request.signal` 从 compatibility date `2026-11-17` 起默认启用，除非设置 `disable_request_signal`；更早日期需要 `enable_request_signal`。这不保证断线信号贯穿所有中间层。Streaming/SSE worker 应保留独立 deadline、idle limit 或应用层 close path。
- workerd 升级仍可能改变默认或 compatibility-flagged runtime surface；升级时要审 exposed surface，而不只审 loader/abort path。

RPC readable cancellation 也会传播到 idle origin；receiver 丢弃未正常结束的 native writable 时会 abort 其 sink。因此 R2 GET 取消可在独立 deadline 到期前释放 host S3 reader，KV stream PUT 的大小拒绝可在任何 Redis write 前取消 producer。KV GET 在返回 stream 前已消费 backend value，因此取消不会撤销或中断已完成的读取。这些信号不替代既有 admission release、timer 或 request-context cleanup。

## 保护该模块的测试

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
- Queue 集成测试文件组：`tests/integration/queues-delivery.test.js`、
  `tests/integration/queues-retry-and-delay.test.js`、
  `tests/integration/queues-orphan-and-control.test.js`、
  `tests/integration/queues-batch-and-isolation.test.js`
- `tests/integration/cron-triggers.test.js`
- Workflow 集成测试文件组：`tests/integration/workflows-runtime-core.test.js`、
  `tests/integration/workflows-runtime-scheduler.test.js`、
  `tests/integration/workflows-runtime-pausing.test.js`、
  `tests/integration/workflows-runtime-retention.test.js`
- `tests/integration/d1-binding.test.js`
- `tests/integration/durable-objects-core.test.js`

## 已知约束和非目标

- 驱逐不保证活动版本常驻缓存。Runtime 不比较版本号，也不向 Redis 复核活动路由。旧版本可能因请求晚到才开始冷加载，也可能先开始却比新版本更晚加载完成，从而驱逐新版本。这只影响缓存驻留，不改变请求路由。
- 驱逐异步执行。当前 bundled workerd 的 `abortIsolate()` 只移除缓存项，不中止在途调用。已接收的请求或 WebSocket 可以让该 isolate 保留到调用结束或容器重启。
- Promote 的短暂 stale-route window 内，普通请求仍可能被 admission 到前一个 immutable version 并在那里完成。Gateway WebSocket lifecycle snapshot 会拒绝 stale initial upgrade，并在 backend loss 后避免重新加载已非 active 的 pinned version；它不会给普通 Runtime call 增加 active-version lookup。
- Workflow replay cache 只是 advisory。
- 默认跨请求 resolution 策略下，创建者 request 已结束的 pending Promise 在另一个 request 中被 await 时会拒绝；这不代表 request-owned 的在途工作可以安全保存在全局 cache 中。
- Runtime 不是 control-plane 授权边界。
- Service-binding cold load 不会驱逐 sibling，但它固定的 historical version 自身仍可能被 active-version cold load 驱逐。后续调用在 cache miss 时重新加载同一个 pinned version。Sibling eviction 未覆盖的 isolate 保留和 process memory 增长仍以 container recycle 作为 backstop。
