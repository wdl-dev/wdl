# Workers 兼容矩阵

本文回答的问题不是“代码在哪里”，而是“WDL 对 Cloudflare Workers 的某个 surface 兼容到什么程度，以及哪些部分是 WDL 自己补出来的”。

当前代码和测试仍然是事实来源。本文是 WDL 作为开源 Workers 平台时的当前兼容性合同。

每一行都拆成四类兼容性声明：

- **workerd 提供什么**：WDL 复用的上游 runtime surface。
- **WDL 增强 / 新增什么**：WDL 在裸 workerd surface 外补上的平台能力或 guardrail。
- **与 Cloudflare 的模型差异**：有意的模型差异，不必然代表更强或更弱。
- **未实现 / 缺口**：缺失的 Cloudflare 行为或不支持的配置形态。

## 状态说明

- **Supported**：普通 WDL tenant 应用应能使用，并有 unit 或 integration 测试保护。
- **Partial**：按 WDL 当前模型实现，但缺少 Cloudflare 的全局边缘语义或较少见配置形态。
- **Not supported**：deploy/config 时拒绝，或明确不实现。
- **Internal**：平台内部接口，不是 tenant API 兼容面。

## Runtime 和语言 surface

| Surface | 状态 | workerd 提供什么 | WDL 增强 / 新增什么 | 与 Cloudflare 的模型差异 | 未实现 / 缺口 |
|---|---|---|---|---|---|
| WebAssembly modules | Supported | 原生 Wasm 编译与执行，包括 compact imports、显式 opt-in 的 js-string builtins 和 source URL。 | CLI/Control 在 immutable bundle 存储和 `workerLoader` 之间保留 Wasm module 字节。 | 每个 Worker version 按自己的 compatibility flags 编译。 | WDL 不提供 WASI runtime；动态代码生成限制仍然适用。 |
| ES module Workers 和 `fetch()` | Supported | Module evaluation、request dispatch、`Response`/`Request`、service binding JSRPC 机制。 | Dynamic `workerLoader`、immutable version id、wrapper 生成 `env`、gateway routing、request logs、public/private outbound 隔离。 | 以 `_wdl-` 开头的 root module name 由平台保留；新 deploy 会被拒绝，retained version 在 cold load 时 fail closed。Tenant `fetch()` 未捕获异常会映射为平台 `502 runtime_error`；异常细节进入结构化日志/live tail，不进客户端 body。 | WDL 不模拟每个 compatibility date 的历史行为；workerd 按平台启用的 flags 运行。 |
| WebSocket upgrade | Supported | workerd 内的 WebSocket API 和 101 response 处理。 | Gateway 在本地终结公开 WebSocket pair，并通过有界 backend reconnect 和 client-frame buffer 直接转发到 runtime/do-runtime。 | Cloudflare 在部署新代码时会断开全部 WebSocket。除非 worker 选择了 `sessionPolicy: "restart"`（其 session 在 promote 时即关闭），WDL 在 promote 后只要 pinned version 的 backend 仍健康就保留 gateway-proxied 连接；仅当该 backend 丢失后，Gateway 才复核 active route，若 pinned version 已不活跃则以 `1012` 关闭，让 client 升级到 active version。 | Gateway rolling 仍会断开物理 client socket；应用级 resume 未实现。重连由应用负责：WebSocket 协议和裸 API 都没有定义会触发重连的 close code。 |
| `compatibility_date` / `compatibility_flags` | Partial | capnp 中启用的 workerd feature flags 和兼容行为。 | Dynamic Worker 会拒绝早于 `2026-04-01` 的显式 `compatibility_date`；Control 还会校验该值是真实的 `YYYY-MM-DD` 日期，且不晚于当前 UTC 日期和当前 bundled workerd 支持的最大日期，并拒绝上游 `$experimental` enable flags（例如 `experimental` / `unsafe_module`）、`legacy_error_serialization`、`allow_irrevocable_stub_storage`、`new_module_registry`、`no_rpc` 和 `streams_disable_constructors`。已由日期启用且生成相同 compiled flag set 的冗余 positive flag 会被保留并接受；其它不兼容组合仍由 workerd 在 cold load 时校验。 | WDL 把 compatibility metadata 当成部署期平台 metadata，不承诺完整 per-worker 历史行为模拟层。 | 没有 per-worker 模拟所有 Cloudflare 历史行为；tenant worker 不能 opt into 上游 experimental-only flags、禁用 WDL 要求的 enhanced error serialization、Fetcher RPC 或标准 stream constructors、持久化不可撤销的 capability stub，或启用与 WDL generated main wrapper 冲突的 module registry identity。 |
| `nodejs_compat` | Partial | workerd 提供 Node.js compatibility module 和 global。从 compatibility date `2026-08-04` 开始，`nodejs_compat` 与 `nodejs_compat_v2` 都默认启用。 | CLI 把 compatibility flags 带入 metadata。需要恢复 `2026-08-04` 之前 surface 的 worker 必须同时设置 `no_nodejs_compat` 和 `no_nodejs_compat_v2`；只关闭前者仍会保留独立默认启用的 V2 surface。 | WDL 暴露 workerd 已启用的兼容 surface，而不是单独 Node.js runtime。 | 不承诺超出 workerd 已启用 surface 的完整 Node.js 平台能力。`net.BoundSocket` 只预留 isolate 内的虚拟 endpoint，不绑定 OS listener，也不设置底层连接的 source address。 |
| Execution context 与 module time | Partial | workerd 暴露 `ctx.abort(reason?)`、`ctx.tracing.startSpan()`、`ctx.tracing.getActiveSpan()`、`Span.recordException()`、链式 span attribute setter、`Span.updateName()`、`Span.setStatus()` 和 `Span.spanContext()`，并模拟生产 request time。在 active request 外（包括 module 顶层求值），`Date.now()`、无参数 `new Date()` 和 `performance.now()` 都返回 `0`。 | WDL generated wrapper 原样传递 native execution context，不在 module evaluation 时模拟 wall clock。 | `ctx.abort()` 只终止当前 stateless invocation，与 WDL host-only historical-isolate eviction 不同。 | WDL buffered live tail 不导出 span；WDL 未配置 streaming-tail span sink 或可选的原生 OTLP exporter。`Span.spanContext()` 返回为当前 invocation 生成的 id，`traceFlags` 为 `0`；inbound `traceparent` 不会设置这些 id，它们也不会被导出。 |
| Python Workers modules | Not supported | workerd 的 `python_workers_314` 是 non-experimental，在 compatibility date 不早于 `2026-09-08` 时由 `python_workers` 隐式启用；`auto_inject_python_workers` 是 experimental，`python_workers_20260817` 已移除。 | Control 用 `python_workers_unsupported` 拒绝 `py` module manifest；runtime 和 do-runtime 对 retained metadata 中的 `py` module 也 fail closed。 | WDL 保持 tenant bundle 只包含 JavaScript/WebAssembly/data，不允许 cold-load 时触发 Pyodide bootstrap。 | 不支持 Python Workers 和 JS/Python 混合 bundle。 |

WDL 通常不保证 workerd 降级。作为 best-effort 参考，目标 binary 只能 cold-load 其支持的 `compatibility_date` 对应的 retained Dynamic Worker version；具体说明见 [infra rollout 注意事项](modules/infra.zh.md#部署--rollout-注意事项)。

`ctx.mapVirtualHost(fetcher, port)` 无需 experimental flag 即可使用。它将已持有的 native Fetcher 映射为供 socket client 使用的虚拟 host 和 port，不会授予新的网络可达性，也不会把 JavaScript binding facade 变成 TCP backend。

启用完整 Node process surface 后，`process.version` 和 `process.versions.node` 默认报告 Node `22.23.4`。Non-experimental 的 `nodejs_process_version_24` opt-in 改为报告 `24.22.2`，对应 negative flag 为 `no_nodejs_process_version_24`。它的默认启用日期是 `2026-11-24`。这些只是 compatibility identifier，不代表单独的 Node runtime，也不保证完整 Node 24 API。`node:crypto` 提供 `randomUUIDv7()`，`node:url.URLPattern` 与全局 `URLPattern` 是同一个构造器。被识别的 `node:net` read/write failure 提供 Node 风格的 `code`、`errno` 和 `syscall` 字段；未被识别的 failure 保留原平台错误。公开的 `cloudflare:sockets` error surface 不变。

使用标准 URL 实现且启用 Node 兼容时，`URL` 构造器和 `href` setter 遇到无效 URL 会抛出 `TypeError`，带有 `code: "ERR_INVALID_URL"`、原始 `input` 和传入的 `base`（若有）。传给 `URLSearchParams` 的名称值对格式错误时，错误码为 `ERR_INVALID_TUPLE`。未启用 Node 兼容时仍为普通类型错误。`node:diagnostics_channel` 的 `unsubscribe()` 返回布尔值。Tracing channel 会移除所有匹配的 handler，但只要有一个未订阅就返回 false。

Node 全局 timer 会把超过 `2^31 - 1` 毫秒的延迟缩短到 1 毫秒。Control 和 user、system、DO 静态宿主使用 Web timer，避免平台长时限提前到期。加载的 Worker 保留自己的 timer 设置。

以下三个 Node 开关的默认生效日期均晚于 bundled workerd 支持的最大日期：

- `node_events_args_standard`（2027-01-12）按 Node 错误类型校验 emitter 和 listener 数量限制参数。
- `zlib_string_utf8_standard`（2027-01-19）将一次性压缩函数及 `crc32()` 输入字符串中的孤立代理项替换为 U+FFFD。
- `node_assert_loose_equality`（2027-01-26）让 `node:assert` 使用宽松比较，不改变 `node:assert/strict`。

Node 文件系统调用中，向 `truncate` 或 `ftruncate` 传入负整数长度会把文件截断到零字节。这与文件读写的 position 参数传 `-1` 不同，后者表示使用并推进当前偏移量。

按路径调用的 `readFile` 和 `writeFile` 遵守打开文件时的 flag：`readFile` 使用 `w+` 可能截断文件，`writeFile` 使用 `r+` 要求文件已存在且会保留未覆盖的尾部。对于既没有长度头也没有传输编码头的请求体，`node:http` 服务端适配器会在 `IncomingMessage` 中标为 chunked。

Node 文件系统操作会跟随中间目录的符号链接。`lstat` 仍检查路径末尾的链接本身，`readdir` 会跟随目录链接，`realpath` 会逐级解析符号链接，遇到悬空链接返回 `ENOENT`。只有路径段直接写出目录链接名，且之前没有 `**` 时，`glob` 才会进入该链接。

Node stdio 在首次访问时使用上游 TypeScript 实现初始化，并在多次 write 之间缓冲不完整的行。WDL 不增加 eager initialization 或独立 stdio 实现；部署后的 Node probe 覆盖正常初始化和后续 request 复用。

`ctx.tracing.withActiveSpan(span, callback, ...args)` 在指定 active span 下调用 callback，并原样返回结果，包括保持 Promise identity。Callback 返回或抛错后恢复 caller 的 active span，异步 continuation 则保留所选 span。它不会结束该 span，也不会为 WDL 增加 span export。

`Span.addLink()`、`addLinks()` 和有界 array attribute 无需 opt-in 即可使用。WDL 未配置 streaming-tail span sink 或 workerd 可选的原生 OTLP exporter。

发布配置显式设置 `tracing = ()`，阻止环境变量自动开启原生导出。注入的非法 telemetry 配置仍可能阻止启动，详见 [telemetry 环境变量合同](modules/infra.zh.md#可观测性)。

`spec_compliant_dispatch_exceptions` 是 non-experimental flag，允许在较早的合法 compatibility date 下显式 opt-in。它阻止 listener exception 从 `dispatchEvent()` 传播给 caller，并允许后续 listener 继续执行。它在 worker compatibility date 不早于 `2026-09-15` 且未显式禁用时默认启用，不会随日历日期自动切换。Bundled workerd 的最大日期为 `2026-12-31`，以锁定 tag 的 `maximum-compatibility-date.txt` 为准。Control 仍拒绝晚于当前 UTC 日期的值。WDL static worker 使用 `2026-04-24`，未显式启用该 flag。

Incoming `Request.signal` 从 compatibility date `2026-11-17` 起默认启用，除非设置 `disable_request_signal`；更早日期需要 `enable_request_signal`。这不保证断线信号贯穿所有 proxy 或 wrapper。虽然上游也在该日期默认启用 `new_module_registry`，WDL 会为每个 loaded Worker 显式加入 `legacy_module_registry`，而不修改持久化 metadata。User-runtime、system-runtime 和 do-runtime 共用这一策略，因为注入的 main wrapper 无法保持 tenant `import.meta.main`。显式 `new_module_registry` 仍会被拒绝；其他按日期启用的行为不受影响。

在所有受支持的日期下，WDL 都不提供原生 `import.meta.url`、`import.meta.resolve` 和 `import.meta.main`；构建工具仍可转换这些表达式。

WDL 拒绝实验性 `import_defer` flag。TypeScript 应在上传前编译；已失效的 `typescript_strip_types` 仍标为实验性，也会被拒绝。

原生不超过 32 位的整数转换通常先截断小数再检查范围。`Blob.slice()` 改用 WebIDL clamp 语义，对小数舍入并钳制越界值；stream length 校验不变。`Blob` 和 `File` 支持对 string part 使用 `endings: "native"`。显式启用 `blob_string_parts_usvstring`（`2027-01-26` 起默认启用）后，孤立代理项会被替换为 U+FFFD，不再保留其 WTF-8 字节，字节数不变。

原生 `structuredClone()` 接受可迭代的 transfer 列表；如果其中包含非对象元素，会在转移任何 buffer 前抛出 `TypeError`。`DOMException` 和 `QuotaExceededError` 是原生错误。跨 runtime 版本持久化前，请参阅 [DO 存储升级说明](modules/durable-objects.zh.md#部署--rollout-注意事项)。

`auto_grpc_convert` 是 non-experimental flag，可以作为 compatibility metadata 使用，但不会为 WDL 增加 Cloudflare edge gRPC conversion service。

`durable_object_io_tasks_prevent_eviction` 是 non-experimental flag，在 compatibility date 不早于 `2026-10-01` 时默认启用。Stock workerd 不读取该 flag，因此它不改变 WDL actor 驻留行为；`DO_PREVENT_EVICTION` 仍负责驻留控制。

`webcrypto_modern_algorithms` 是允许使用的 non-experimental 显式 opt-in，暴露 workerd 原生的 ML-KEM、ML-DSA、`ChaCha20-Poly1305`、`MLKEM768-X25519`、`SHA3-256`、`SHA3-384`、`SHA3-512`、`cSHAKE256`（仅 SHAKE256 模式）、`TurboSHAKE256`（仅默认 domain）和相关 WebCrypto helper。上游 API 遵循仍在演进的草案；WDL 不默认启用它，也不使用它处理平台 secret。

`wasm_esm_integration_builtins` 是允许使用的 non-experimental 显式 opt-in。它在编译 worker 的 Wasm module 时启用 js-string builtin 和 `wasm:js/string-constants` import；未 import `wasm:*` namespace 的 module 不受影响。WDL 以字节形式把 Wasm module 交给 `workerLoader`，因此每个 version 都按自己的 flag 编译。

`wasm_source_url_support` 在原生 Wasm stack frame 中保留 module path，包括传入结构化 live tail 的错误；未启用时 frame 使用匿名 `wasm://wasm/` URL。`temporal` 暴露原生 `Temporal` API。两者都是允许使用的 non-experimental 显式 opt-in，从 compatibility date `2026-12-01` 起默认启用；WDL static workers 均未启用。

原生 `Response` constructor 的默认 `statusText` 是空字符串，并会立即拒绝 locked body stream。不启用 `pedantic_wpt` 时显式状态文本也可以包含水平制表符，但不允许 CR 或 LF。HTTP status code 仍是 wire contract。

`websocket_standard_url_and_extensions` 是允许使用的 non-experimental opt-in，没有 date default。它规范化绝对 URL、将 HTTP(S) 映射为 WS(S)，并在未协商 protocol/extension 时返回空字符串；相对 URL 仍不合法。原生 WebSocket 支持 Blob message、event-handler attribute 和 `bufferedAmount`；该计数既不是送达确认，也不是 Gateway 独立的 reconnect queue budget。

`fetch_invalid_response_type_error` 是没有 date default 的 opt-in：非法 response head 及 DNS/TLS 连接失败由 `Error` 改为 `TypeError`。`fetch_redirect_error` 启用 `redirect: "error"`，即使没有 Location header 也拒绝 redirect response。从 compatibility date `2026-12-22` 起默认启用，可通过 `no_fetch_redirect_error` 关闭。Service RPC 往返要求租户两端均按日期或 flag 启用。Static user/system/do-runtime 转发宿主显式启用该 flag，不改变 loaded worker 自身的 flags。`DurableObjectStub.fetch()` 由调用方的原生 Fetcher 执行重定向策略，DO 内部各跳不跟随重定向。

`webcrypto_ed25519_spec_verify` 将错误长度的 Ed25519 signature 从 `OperationError` 改为返回 `false`，date default 为 `2027-01-12`。启用 `pedantic_wpt` 时，WebCrypto 还会拒绝缺少或错误声明曲线的 EC JWK，以及公钥部分与私钥不匹配的 Ed25519/X25519 私钥 JWK。

Bundled workerd 同时接受 compact WebAssembly import-section 编码，无需 opt-in。WDL 不改写 Wasm module 字节，直接转发给 workerd。

`pipe_to_backward_propagation` 是允许使用的 non-experimental 显式 opt-in，使 `pipeTo()` 和 `pipeThrough()` 将 JavaScript-backed destination 的错误和关闭反向传播给 source，并处理取消 source 时的失败。`cache_option_preserves_cache_control` 同样允许使用，它阻止调用方 `fetch()` 的 cache option 自动生成 `cf.cacheControl`，而 `no-cache` 仍设置 `cacheForceRevalidate`。从 `cf.cacheTtl` 合成的行为不变：`no-store` 请求再经过一次 service-binding fetch 时，其 `cacheTtl: -1` 仍可能重新生成 `cacheControl: "no-store"`。这不会为 WDL 增加 CDN cache。两者都从 compatibility date `2026-11-17` 开始默认启用；WDL static worker 均未启用它们。

Node.js TLS 行为跟随 bundled workerd binary。从 WDL 的 2026-07-01 workerd pin 开始，compatibility date 不早于 2026-06-16 的 worker 会拿到 `throw_on_not_implemented_tls_options`：`node:tls` 中尚未实现的选项（例如 `checkServerIdentity`）会从“静默忽略”变为抛 `ERR_OPTION_NOT_IMPLEMENTED`。另外，workerd 的 `servername` / expected-certificate-hostname 行为变化不受任何 compatibility flag 门控，因此所有日期的证书 hostname 校验都跟随 bundled workerd 行为。

从 WDL 的 2026-08-11 workerd pin 开始，byte-stream BYOB read 会使用实时 `ArrayBufferView` 边界，而不是缓存的 offset 和 length，包括 buffer resize 或 transfer 后的情况。同一 pin 采用 ada-url 4：以 `xn--` 开头、但无法解码为有效 UTS #46 label 的 ASCII hostname label 会被保留并转为小写，而不是被拒绝。只要这类 label 同时满足 `shared/ns-pattern.js` 中的 ASCII DNS grammar，WDL 就会把它作为 literal route label 接受；`control/topology.js` 仍执行 numeric-host canonicalization，Unicode route name 仍不受支持。对于 compatibility date 不早于 `2026-08-11` 的 worker，workerd 还会默认启用 `workflows_enable_fast_engine_creation`，改变其原生 Workflow engine 分配 instance ID 的方式。WDL 不使用该 engine；WDL 自有 facade 和由 DB 2 支撑的 workflows service 继续持有 instance identity 与 lifecycle 语义。

## Compatibility Flag 策略

Compatibility flag 是架构工具，不是统一禁止的 surface。WDL 按代码由谁执行以及 flag 新增什么 capability 来评估：

- 平台自有 static worker 应主动评估显式 flag；当原生 workerd 行为可以删除 WDL 代码、缩小信任边界或避免平行实现时，应优先考虑采用。Flag 必须在 owning Cap'n Proto service 中显式 pin，审计上游实现与未来兼容性影响，并用真实 workerd 测试覆盖启用后的行为。
- Tenant Dynamic Worker flag 刻意采取更保守的策略。启用 flag 会改变任意 tenant code 和 retained version 的公开执行合同，因此需要明确产品决策、Control 与 retained-state policy、generated wrapper 和 binding isolation 交互审查，以及必要的 rollout plan。
- 必须按 flag 的完整 capability 和 trust-zone blast radius 判断，不能只看它是否让一个 call site 更容易。平台专用 flag 可以在对应 tenant flag 被拒绝时仍然合理；反过来，也不能为了狭窄 host plumbing 问题而暴露宽泛 tenant capability。

Bundled workerd 允许 `Fetcher` 和 Durable Object class stub 在不启用 experimental flag 的情况下作为 opaque JSRPC 参数传递。WDL 把持有这种 stub 视为 capability delegation：接收方可以按 stub 内由 host 写入的 caller properties 调用目标，但不能改写这些 properties，也不能取出隐藏的平台 backend capability。该委托可以在内存中保留。当前设计下，WDL 会在 deploy 和 retained-state load 时拒绝 `allow_irrevocable_stub_storage`，static host worker 也不会启用它，因为 tenant-visible persistent-stub surface 宽于 WDL 当前 binding contract。这是上述策略下的 scoped capability decision，不是反对平台 worker 使用 compatibility flag 的 blanket rule。

已经连接的 `cloudflare:sockets` socket 也可以通过 service-binding JSRPC 传递。这会委托现有连接及其 readable/writable stream，但不会授予接收方任意建立新连接的权限；创建连接时仍受创建方的 outbound 限制。特权 worker 不得向不可信代码委托私网连接。

`enable_abortsignal_rpc`（`2027-01-12` 起默认启用）允许发送端通过 Service RPC 传递 `AbortSignal`，既能直接传递，也能放在 `Request` 等值中。未启用时，序列化显式信号会抛出 `DataCloneError`。接收端可观察取消及其原因，但需自行停止工作。这与 dispose RPC promise 相互独立，也不会扩展 WDL 自定义 DO RPC 可传递的值类型。

`rpc_dispose_cancels_call` 是允许使用的 non-experimental opt-in，date default 为 `2027-01-12`。启用后 dispose 进行中的 native RPC promise 会让 caller 收到 `AbortError`，但不会回滚写入或停止已经运行的 Durable Object method。WDL 自定义 DO/D1/R2/Workflow promise facade 不暴露 native disposer；取消 service-binding call 也不保证取消其 host forwarder 发出的每个下游调用。Runtime 宿主单独启用该开关，在派发超时时尝试取消尚未完成的 Workflow `run()` 调用，不会为租户 Worker 启用该开关。

在 EOF 前取消经 RPC 传递的 readable stream 会通知其 source，包括尚无数据的 idle source。丢弃未正常结束的 native writable stream 会 abort 其 sink，正常 close 不会；仅释放 reader lock 不等于取消。这些生命周期信号不会回滚已完成的操作，也不保证 context teardown 时仍能清理，WDL 保留独立 deadline 和预算。经过 native pump 转发时，取消原因可能被替换为通用的断线错误。

## Bindings 和存储

| Surface | 状态 | workerd 提供什么 | WDL 增强 / 新增什么 | 与 Cloudflare 的模型差异 | 未实现 / 缺口 |
|---|---|---|---|---|---|
| KV namespace | Supported | 通过 workerd entrypoint/JSRPC 机制把 binding object 暴露给用户代码。 | Runtime `KV` facade 调 redis-proxy；redis-proxy 在 DB 1 hash bucket `kvh:<ns>:<id>:b:<bucket>` 存 value/metadata，字段为 `v:<key>` 和 `m:<key>`，支持 512-byte key/list-prefix cap、1024-byte serialized metadata cap、25 MiB value cap、batch raw-byte budget、TTL/EXAT、prefix list cursor。 | KV storage 是 WDL deployment 内的 Redis-backed、namespace-scoped 存储；`cacheTtl` 不是存储新鲜度合同。 | 没有 Cloudflare 全局边缘复制 / eventual consistency 模型。 |
| R2 bucket | Supported | workerd 的 fetch/stream primitives。 | Runtime R2 facade 用平台 credentials 签 S3-compatible request；CLI 解析 `[[r2_buckets]]`。 | Bucket lifecycle/placement 由 S3-compatible backend 负责。`Headers` 形态的 `httpMetadata` 只接受 canonical IMF-fixdate `Expires`，malformed value 会在 host call 前被拒绝。 | 不支持 `preview_bucket_name` 和 `jurisdiction`。 |
| Workers AI binding | Partial | workerd 提供 WorkerEntrypoint/JSRPC、Fetcher、stream 和 WebSocket。 | WDL 增加 namespace-scoped 加密 BYO credential、OpenAI/xAI/DeepSeek 官方 adapter、`fetch()`/`run()`/`models()`、OpenAI-compatible JSON/SSE、Responses 与 Realtime WebSocket、public-only egress 和有界 host pool。 | 这是 namespace 自有的 provider registry 与 credential boundary，不是 Cloudflare Workers AI 基础设施或 WDL managed catalog。Model id 使用 `<provider>/<alias>`，raw surface 使用 `https://ai.wdl/v1`。 | 不支持任意 endpoint、managed catalog、平台共享 credential、usage/quota/billing、`toMarkdown()`、异步 batch、background Responses、WebRTC 或自动 tool execution；DeepSeek 仅支持 HTTP/SSE。 |
| ASSETS | Partial | Worker 可接收平台提供的 binding object。 | CLI 把 assets 上传到 S3-compatible storage；runtime 暴露 WDL 的 `env.ASSETS.url(path)` helper，用于生成 tokenized CDN URL。 | WDL assets 是 S3/CDN helper 模型，不是 Cloudflare Pages asset hosting。 | 不是完整 Cloudflare Pages assets pipeline，也不提供 fetch-style assets binding 合同。 |
| D1 database | Partial | workerd 可承载 D1-like facade 和 localDisk-backed SQLite actor 代码；bundled SQLite 包含 R*Tree virtual table 和 `rtreecheck()`。 | WDL 实现 control-plane metadata、d1-runtime、owner lease/generation fencing、migrations、SQL execution、drain/renew、deploy-time alias freezing，并在 SQLite work 或 response emission 前限制 query body、decoded statement payload、row 和 result bytes。 | D1 storage 是 WDL-owned SQLite + owner routing，不是 Cloudflare global D1；metadata delete 不删除物理 SQLite 文件。 | 没有 Cloudflare global replication/bookmark 语义。workerd 会大小写不敏感地拒绝 reserved `_cf_` namespace 下的 SQLite 名称。 |
| Durable Objects | Partial | Native Durable Object class execution、facet identity、支持 R*Tree virtual table 的 SQLite-backed `ctx.storage.sql`、facet 内 WebSocket hibernation API。 | WDL 实现 runtime facade、do-runtime owner routing、shard leases、Redis generation fencing、由 Workflows-backed due/retry jobs 驱动的 alarm shim、gateway-managed public WebSocket forwarding、storage id、cleanup tombstone，以及由 bundle 拥有的 `preserve`/`restart` session policy。`preserve` 是默认值；`restart` 会以 `1012` 关闭已 supersede 的 public WebSocket，并在不删除 SQLite 的前提下 lazy abort stale facet。部署级 `DO_PREVENT_EVICTION` 默认是 `true`，会保持 host actor resident；显式 `false` 允许 idle actor 重建，同时保留 SQLite 与静默 hibernatable socket state。 | WDL DO identity、owner routing、session policy、cleanup 和 residency policy 由 WDL 管理，不兼容 Cloudflare migration 模型。`restart` 与 Cloudflare 的默认行为一致——部署新代码会重启每个 Durable Object 并断开其 WebSocket；`preserve` 是 WDL 默认值，Cloudflare 没有对应选项。后续 `preserve` promotion 可以 supersede 尚未被观察到的 restart work。 | 只支持同 worker class；不支持 `script_name`、rename/delete migrations 和平台级 WebSocket session recovery。Actor-local JavaScript state 不会跨 eviction 保留。Tenant `ctx.storage.deleteAll()` 是 WDL best-effort KV/SQL/Workflows sequence，不是 Cloudflare atomic storage operation；reject 可能留下部分结果，且不支持 concurrent mutation。Alarm mutation 横跨 object SQLite 与 Workflows DB 2；backend mutation 开始后，reject 的 `setAlarm()` 或 `deleteAlarm()` 最终状态未知，需要成功完成与操作意图一致的重试。`getAlarm()` repair 只是 best effort，不确认 backend state。Native `ctx.abort(..., { retryAlarm: false })` 不会禁止 WDL Workflows-backed alarm retry。当前 workerd 仍可能在 actor eviction 期间静默丢失在途 hibernatable WebSocket application send 或 close，因此 eviction 保持显式 opt-in；workerd 2026-08-25 已修复此前的在途 auto-response 遗留。workerd 会大小写不敏感地拒绝 reserved `_cf_` namespace 下的 SQLite 名称。 |
| Queues producer/consumer | Partial | loaded worker 中的 queue handler surface。 | Runtime producer facade 经 redis-proxy 写 DB 1；scheduler 负责 consumer dispatch、retry、DLQ、orphan、delayed queues，并会拆分过大的 dispatch body batch。 | `max_batch_timeout_ms` 是配置 metadata，不是真正 aggregation window；dispatch concurrency 由 scheduler 拥有。 | `max_concurrency` 被拒绝。 |
| Cron triggers | Supported | worker 的 `scheduled()` handler surface。 | Control 存 cron config；scheduler 拥有 indexed discovery、cron-slot bucket、due dispatch 和可修复 projection。 | Control 和 scheduler 使用 JS/Rust `croner` 引擎，并通过测试和模块文档约束行为。 | 新增 scheduler dispatch 路径仍必须单独审计 Redis lease/fence。 |
| Workflows | Partial | 用户 workflow class code 在 runtime dispatch 时运行在 loaded worker 内。 | workflows 拥有 DB 2 instance state、step/event/sleep commit、runtime-observed `step.do` DAG edges（包括 `Promise.all` sibling）、generation/run-token fence、lifecycle API、progress callback 和 scheduler tick。 | Payload 是受 WDL byte cap 约束的 JSON data；永久失败的 `step.do` 即使被捕获也会让 run terminal failed；单个 step 最多记录 1000 条 dependency edge。 | WDL 自有 facade 不暴露原生 workerd 的 `WorkflowInstance.delete()`、`Workflow.deleteBatch()`、instance event subscription（`subscribe()`）、rollback API 和从指定 step 重启（`restart({ from: ... })`）。Rollback 和 restart-from options 会被拒绝，不会降级执行普通操作。也不支持 `locationHint`、`script_name`、跨 worker workflow 和 Cloudflare 的源码 AST visualizer。 |
| Service bindings | Supported | workerd service binding JSRPC 和 fetch dispatch。 | WDL 解析 target worker metadata，cold-load immutable version，在可用时传播 request id，并通过 control metadata 做 namespace/action ACL。 | Frozen-version service target 按设计不 evict active siblings。 | Service binding 和 platform binding 将 RPC 方法名 `scheduled`、`queue` 保留给内部派发。对象式自定义 RPC 不提供通用的 generated env facade；需要 binding facade 时，使用 class-based `WorkerEntrypoint` 方法中的 `this.env`。 |
| Platform bindings | Supported | workerd named entrypoint/JSRPC 机制。 | WDL 从 control metadata 展开 ACL-checked platform bindings。 | Platform bindings 是 WDL-specific。 | 不是 Cloudflare tenant portability feature。 |
| Vars 和 secrets | Supported | Env values 可 materialize 到 worker `env`。 | Control 存 worker vars/secrets metadata，把 secret value 加密成 at-rest `WDL-ENC:` envelope；redis-proxy 在 cold-load 时解密；deploy/secret mutation 过程中按留有 headroom 的 workerd 1 MiB `workerLoader` serialized env budget 校验用户 vars/secrets、runtime 注入的 binding env value 和 binding-scoped Workflow identity props，并计入非 Latin-1 字符串的 V8 two-byte storage；worker secret 改变时 promote immutable version。 | Secrets 由 WDL 平台管理；at-rest envelope provider 是 WDL 部署关注点。 | 不是 Cloudflare account secrets。 |
| Worker code size | Supported | Dynamic worker module bodies 可由 `workerLoader` 接受，直到 workerd 的 64 MiB 上限。 | Control 会在写入 deploy 产生的 version 前估算最终 WorkerCode，包含 runtime/do-runtime 注入的 wrapper/client modules 和 workflow import rewrite。 | WDL 的 deploy JSON body limit 对普通 inline deploy 更低。 | 大型 server-side bundle assembly 路径必须保留这道 guard。 |

D1 和 Durable Object SQL `DEFAULT` expression 遵循 workerd 既有的 function authorization，包括 retained schema 中的 default。详见 [D1](modules/d1.zh.md#redis--storage-合同) 和 [Durable Objects](modules/durable-objects.zh.md#redis--storage-合同) storage 合同。

## 控制面和开发工具

| Surface | 状态 | workerd 提供什么 | WDL 增强 / 新增什么 | 与 Cloudflare 的模型差异 | 未实现 / 缺口 |
|---|---|---|---|---|---|
| Wrangler project parsing | Partial | 无。 | WDL CLI 解析支持的 `wrangler.toml` / JSONC 子集：KV、D1、R2、AI、services、DO、workflows、queues、vars、assets、routes，以及显式 `workers_dev` platform-domain opt-out。 | 不支持的字段会拒绝，而不是静默模拟。Cloudflare 用 `workers_dev` 控制 Worker 的 `*.workers.dev` route；版本化 preview URL 由独立的 `preview_urls` 控制，后者默认跟随 `workers_dev`。WDL 把 `workers_dev` 映射到 namespace 的常规服务路径 `<ns>.<platform-domain>/<worker>/`，不支持 `preview_urls`。因此一个关闭 Cloudflare `*.workers.dev` route 的项目，在这里关掉的是生产入口；WDL 要求至少有一条 route pattern 才接受该 opt-out。 | 上面的各 binding 行列出了主要拒绝形态。 |
| Worker deploy/promote/delete | Supported | workerd 加载平台提供的 worker。 | Control/auth 负责 bundle commit、route promotion、WATCH/MULTI fence、lifecycle indexes、retained versions、secrets 和 async S3 cleanup intent。 | WDL API/CLI 是管理面。 | 不以 Cloudflare API parity 为目标。 |
| Log tail | Supported | runtime tail worker 可获得 worker console output 和位置对应的 `Error` metadata。 | Runtime 输出有界 structured log，并把 workerd `errorInfo` 保留为 `error_info`；control 授权 tail session，redis-proxy 存 bounded stream。 | Tail activation 有时间边界。 | 与 activation 竞争的消息可能丢失；buffered live tail 不导出 tracing span。 |
| Metrics/health | Supported | 服务代码可以暴露 HTTP endpoint。 | Gateway、runtime、d1-runtime、do-runtime、scheduler、workflows、redis-proxy 暴露各自 probes/metrics。 | Metrics socket 按服务拆分。 | Control/auth 没有独立公开 metrics socket。 |

## 不支持或尚未建模的 Cloudflare surface

这些条目故意显式列出，避免兼容缺口藏在模块文档之间：

| Surface | Status | 当前 WDL 立场 |
|---|---|---|
| Cache API / Cloudflare edge cache 语义 | Not supported | `caches.default` 不是 WDL 暴露的 stock workerd surface，WDL 也没有实现 Cloudflare edge cache tier 或 `ctx.cache.purge()` / `invalidate()` 所需的 embedder service。Tenant code 不应把它们当成持久化或 CDN 合同。 |
| Vectorize、Analytics Engine / Analytics SQL、Browser Rendering、Hyperdrive、Email Workers、Artifacts、Flagship、Cloudflare Stream、联邦凭据（含 Azure） | Not supported | WDL 没有对应 binding facade、control-plane metadata 或后端服务。 |
| R2 multipart upload、customer-provided encryption keys 和 Cloudflare-specific checksum 行为 | Not supported | 当前 R2 facade 面向 WDL worker/assets 所需的 S3-compatible object 操作。高级 Cloudflare R2 行为需要先设计，才能写成兼容合同。 |
| Queue `contentType = "v8"` 和 per-consumer `max_concurrency` | Not supported | Queue message 支持文档化的 `json`、`text` 和 `bytes` content type；只有 `v8` 会被拒绝。Dispatch concurrency 仍由 scheduler 拥有，`max_concurrency` 会被拒绝，而不是静默忽略。 |
| Incoming TCP/UDP `connect()` handler | Not supported | WDL 没有配置 tenant raw-TCP 或 raw-UDP ingress。Non-experimental 的 `udp_ingress` flag 从 `2026-12-16` 起默认启用，但不会创建 ingress listener。 |
| 出站 UDP | Not supported | WDL 在部署和冷加载时拒绝实验性 `udp_egress` 开关。未开启时，`connect(address, { protocol: "udp" })` 仍会选择 TCP。出站 TCP 和通过 JSRPC 委托 TCP socket 仍受支持。 |
| 上游 experimental 和 WDL 显式拒绝的 compatibility flags | Not supported | Tenant `compatibility_flags` 中属于上游 workerd `$experimental` 的 enable flag，以及 WDL 显式拒绝的 `allow_irrevocable_stub_storage`、`new_module_registry`、`no_rpc` 和 `streams_disable_constructors`，会在 deploy 和 runtime decode 阶段被拒绝。New Module Registry 虽已在上游毕业，但 WDL generated wrapper 是实际 dynamic-loader main module，无法保持 tenant `import.meta.main`；WDL runtime facade 还要求 Fetcher RPC 和标准 stream constructor。 |
| Python Workers | Not supported | WDL 拒绝 Python module manifest，而不是让 workerd 在 cold-load 时失败。 |
| Durable Object cross-script binding 和 migration rename/delete 语义 | Not supported | WDL DO class 仅支持 same-worker。Storage identity、owner routing 和 delete cleanup 由 WDL 管理，不兼容 Cloudflare migration 模型。 |
| Durable Object snapshot 和用户配置的原生 retry | Not supported | 原生 `snapshot()` / `onNextSessionRestore()` 需要被拒绝的 `durable_object_snapshots` 或总开关 `experimental` flag，以及 embedder storage 实现。Native workerd 会识别 per-stub retry policy 和 `retryable()` 标记，但 WDL namespace facade 不转发 retry option，自定义 facet fetch/RPC dispatch 也不使用这些标记。WDL 保留自己的 owner-fenced fetch/RPC 和 alarm 合同。 |
| Workflow `createBatch({ count, ... })` / `createBatch({ instances })` | Not supported | WDL 只接受非空数组形式，在 backend I/O 前拒绝对象 overload。原生 partial-success 对象结果不是 WDL 合同。 |
| Cloudflare account API parity | Not supported | WDL 暴露自己的 CLI/control API。Cloudflare API 兼容不是目标。 |

## 设计原则

workerd 已经提供 isolate 内编程模型时，WDL 尽量保留 tenant 可见的模型。Cloudflare 生产平台提供外部服务的地方，WDL 必须补上外部部分：control metadata、Redis/S3 storage adapter、owner routing、scheduler dispatch 或 lifecycle cleanup。因此任何兼容性工作都应同时说明两半：复用了哪个 workerd surface，以及由哪个 WDL 服务补了平台行为。
