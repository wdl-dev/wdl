# 测试

本文记录 WDL 当前测试合同。代码和测试仍然是事实来源；本文说明现有测试层级、它们覆盖的 artifact，以及支持的 runner flag。

## 测试层级

| 层级 | 命令 | 范围 |
| --- | --- | --- |
| Lint | `npm run lint` | JavaScript 源码和测试的 ESLint flat-config 检查。 |
| Typecheck | `npm run typecheck` | 使用 Workers declarations 对宽泛 workerd 产品 surface 执行 `tsc --noEmit`。 |
| Strict typecheck | `npm run typecheck:strict` | 对相同 workerd 产品 tier 执行更严格的 JSDoc gate。 |
| Node typecheck | `npm run typecheck:node` | 使用纯 Node declarations 严格检查脚本、测试及其真实 import 到的生产源码。 |
| Unit tests | `npm run test:unit` | helper、protocol contract、style contract 和本地 harness 的纯 Node 测试。不需要 Docker stack。 |
| Integration tests | `npm run test:integration` | 基于 Docker Compose 的端到端测试，使用已编译 workerd config 和预构建本地镜像。 |
| CLI integration subset | `npm run test:integration:cli` | 带 `// @wdl-cli-integration` 标记的测试子集，使用同一个 pool runner 和错开的端口段。 |
| 原生 D1 对照 | `npm run test:d1:native` | 可选测试，对比 workerd 内置 D1 的 HTTP 和 RPC 实现。 |
| Full local gate | `npm run test:all` | 快速检查加 integration tests。 |

`npm run test` 是快速 pre-push gate：lint、两层 workerd typecheck、Node-only typecheck 和 unit tests。它不跑 Docker integration tests。

三套 typecheck 命令使用原生 TypeScript 7 编译器。Source-discovery 测试使用 OXC 解析可执行的 import 和 re-export，不依赖编译器 API；注释和源码字符串不构成依赖边。

两层 workerd typecheck 只使用 Workers ambient declarations 覆盖 runtime/control JavaScript tier。Node-only typecheck 覆盖 `tests/` 下的 JavaScript-like 测试源码（`.js`、`.cjs` 和 `.mjs`）以及 `scripts/` 下的维护脚本（`.js` 和 `.mjs`），并通过正常 module resolution 继续检查它们实际 import 的生产源码。JSON payload、Markdown、Cap'n Proto fixture 文件等非 JS fixture 不进入 TypeScript。

## 无用代码分析边界

`npm run lint:unused`、Rust compiler warning、Clippy 和 `cargo-deny` 在各自声明的图内仍然有用，但全部为绿色并不能证明每个随产物交付的 surface 都可达。Review 和仓库专用合同必须考虑六个已知边界：

| Gate | 边界 | 必要补充 |
| --- | --- | --- |
| Knip | `ignoreExportsUsedInFile` 会有意把被本文件使用的 export 视为存活，即使它没有外部 consumer。 | 修改 public surface 或 entrypoint module 时核对外部 consumer；精确 export 集合本身是合同时，保留窄的 surface contract。 |
| Knip | 测试 import 也算 consumer，因此只被测试触达的生产 export 或路径仍会显示为已使用。 | 从生产 root 检查可达性；runtime availability 是合同时，运行拥有该路径的 cold-load 或 integration gate。 |
| Knip | re-export chain 可能通过实现 owner 让无人消费的 barrel member 保持存活。 | 直接核对 barrel consumer；有界的稳定 barrel 应使用值级 surface guard。 |
| Knip | Cap'n Proto `text = embed` module 和生成源码字符串中的 JavaScript 不在普通静态 import graph 内。 | 保持 executable workerd module 从 root 反向可达，把 string-literal dynamic import 纳入该 graph，拒绝 WDL-owned embedded module 中的 computed dynamic import，验证 injected source 重写后的依赖，编译所有受影响 config，并执行 loaded-worker 路径。 |
| Rust compiler 和 Clippy | `dead_code` 不会仅因 workspace 内没有 consumer 就把公开的 `pub` item 判为死代码。 | 从 crate/deployable root 核对公开项；必须存在的公开合同应保留行为或 surface 测试。 |
| `cargo-deny` | 它检查 advisory、license、source 和 ban，不检查 direct Cargo dependency 是否未使用。 | 修改 manifest 时按当前源码和 feature tree 复核；`cargo machete --with-metadata` 是补充性的本地检查，不能替代该 review。 |

这些是覆盖边界，不是替换既有 gate 的理由。对已证明的盲区增加最窄的派生检查，不要在仓库测试中再造一套通用 linter。

回归 tripwire 必须具有可达的失败模式。新增或实质修改 tripwire 时，应临时引入被禁止的形状或改变一个预期 golden value，确认聚焦测试失败，再在提交前撤销该变异。优先使用从已解析配置或已导入值推导出的断言，不要固定源代码文本的拼写形状。

## Artifact 模型

所有 workerd 路径都由已编译的 `dist/workerd-configs/*.bin` 引导启动：

- 本地 Docker Compose 和 integration tests 使用 `gateway-local.bin`、`user-runtime-local.bin`、`system-runtime-local.bin`，DO 则使用 resident `do-runtime-local.bin` 或 evictable `do-runtime-local-evictable.bin`。这些变体通过本地 Envoy mesh 路由 private service hop。
- Non-local/production-mesh 部署使用 `gateway.bin`、`user-runtime.bin`、`system-runtime.bin`，DO 则使用 resident `do-runtime.bin` 或 evictable `do-runtime-evictable.bin`。ECS Service Connect 和 Kubernetes service DNS 都使用这一制品族。
- D1 没有 local-routing 变体，始终使用 `d1-runtime.bin`。
- Source bind mounts 不是 runtime 合同。workerd-side JavaScript 和 Cap'n Proto 修改必须先编译进 `.bin` artifacts，stack 才会观察到。

integration runner 在启动 shard 前统一准备这些 artifacts：

1. `node scripts/compile-workerd-configs.js --local`
2. `docker compose build gateway workflows`

pool 管理的 shard 随后用 `--no-build` 启动 compose service，避免并发 shard 抢 Docker build。直接手跑单个 integration 文件时，也会在第一次启动 stack 前执行同样的 prepare。

## PR Integration Gate

Docker Compose integration job 需要 Docker Hub 和 Build Cloud credential，所以 CI 不在 pull request 上运行它。它只在 trusted push event 上运行。Protocol、runtime、Redis shape 或 state-machine 变化在 merge-ready 前仍应由 maintainer 本地跑定向或完整 integration。

push PR 前仍建议先跑定向 local integration：

| 改动区域 | 完整 gate 前建议的定向 integration |
| --- | --- |
| Gateway/admin routing 或 auth | `tests/integration/gateway.test.js`、`tests/integration/auth-worker.test.js`，或覆盖该 control route 的 integration 文件 |
| Deploy、promote、delete、lifecycle 或 S3 cleanup | 覆盖该路径的 deploy/delete/control lifecycle integration 文件 |
| Runtime binding metadata 或 facade 行为 | 对应 binding 的 focused integration 文件，加 runtime/load 单测 |
| 动态 Worker 加载、驱逐或 isolate 内存限额 | `tests/unit/runtime-eviction.test.js` 和 `tests/integration/runtime-eviction.test.js`；后者验证调用方取消、Redis 代理恢复、固定版本调用和回滚，并在独立的 user-runtime 容器里通过 `workerd serve` 验证按需启用的 256 MiB 限额 |
| AI binding、provider resolution、streaming 或 WebSocket | `tests/integration/ai-binding.test.js`、AI host/client 单测，以及 `cargo test --locked -p redis-proxy ai::` |
| D1 或 DO owner/state 行为 | focused D1/DO integration 文件；ownership 变化时包含 multi-runtime profile 测试 |
| DO actor residency 或 workerd eviction 行为 | `tests/integration/durable-objects-eviction.test.js`；该测试会验证默认 `true` 与显式 `false` 的选择，测试 eviction 与多 runtime owner 往返，然后恢复 resident 默认值 |
| Scheduler、queues、cron 或 workflows | focused queue/cron/workflows integration 文件，加触碰 Rust crate 的 tests |
| Redis key 或 payload shape | 覆盖该 key family writer/reader pair 的所有 integration 文件 |

`docs/protocol-contracts.zh.md` 拥有更宽的协议 review matrix。本文档拥有命令和 CI runner 行为。

## Integration Runner

`scripts/run-integration-tests.js` 是默认 integration 入口。它把选中的测试文件放进 FIFO 队列，并分配给彼此独立的 slot。

每个 slot 都有自己的：

- Docker Compose project：`wdl-it-<slot>`
- Gateway host port：`18080 + slot`
- s3mock host port：`29500 + slot`
- Valkey 容器和数据卷

所有选中的测试文件运行结束后，统一清理通过的 slot stack。失败的 slot 默认保留供调试，除非显式开启失败清理。

slot 的第一个文件会支付依赖序 stack startup/restart 成本。该 slot 的后续文件走 `WDL_INTEGRATION_SLOT_PREPPED=1` 快路径；调用方承诺这个 slot 已经拾取最新编译 config 和预构建镜像。

## 运行集成测试

完整 integration：

```bash
npm run test:integration
```

单个 integration 文件：

```bash
node --test tests/integration/<file>.test.js
```

直接手跑单文件路径会自动准备本地 artifact，除非设置了 `WDL_INTEGRATION_SKIP_PREPARE=1`。

R2 integration 还会在 workerd 容器内运行 `test-workers/r2-lifetime/config.capnp`。它通过原生 JSRPC 使用生产 R2 adapter 和 SigV4 client，以本地 service 模拟 S3，验证真实 header/body deadline、结果不确定的 PUT 失败、取消和慢消费者，也覆盖 Blob replay、25 MiB 边界，以及带有误导性原生 `expectedLength` 的 stream 必须在任何 backend write 前完成完整校验。本地 config preparation 会编译该 fixture；生产镜像不包含它。

取消探针让 upstream GET 保持 idle，通过 tenant R2 facade 取消并检查 backend cancellation count；tee 只有在两个分支都取消后才释放 source。Service-binding integration 覆盖 idle readable 参数和返回值，以及 native writable 的 abort 和正常 close；KV integration 验证超限 stream PUT 会取消 source，且不会存入 value。

Worker-module integration 会核对 Control 的最大兼容日期与容器内 workerd 二进制的上限。仅供本地测试的 `maximum-date.capnp` 故意指定一个遥远的未来日期。拒绝信息必须包含与锁定值一致的二进制上限，仅报告日期晚于今天不能通过测试。

Worker-module integration 还会在容器内的独立 workerd 进程中运行 `test-workers/workerd-compat/config.capnp`，验证 console formatting exception，以及不强制 GC 时持续分配短命 native wrapper 的回收行为。它还会在不启用实验性流实现的情况下，验证跨已完成 request context 的 byte-stream 终态重入；响应 body 开始被拉取后 abort 必须拒绝该读取，但后续请求仍应正常。这个仅供本地测试的 fixture 保护进程存活，不向生产 runtime 增加测试 hook，也不进入生产镜像。

该 fixture 还验证循环 module loading、link 失败后的恢复、JavaScript 重入期间的 stdio buffer ownership、Node BlockList 地址匹配和原生整数转换边界。这些 case 都在独立测试进程运行，原生崩溃会使门禁失败，而不会终止共享的集成 runtime。

同一 fixture 验证 orphaned cross-request Promise 会在有界调用内拒绝，以及过长的 native exception metadata 在到达 WDL tail worker 前已经满足 UTF-8 和字节上限。部署的 Node probe 覆盖首次 request 的 stdio 初始化与复用、导入公钥的 DH、延迟设置 GCM tag，以及保留不可导出属性的 KeyObject-to-CryptoKey 转换和相应拒绝路径。还会检查 FileHandle 读写、目录符号链接、临时目录释放、文件 URL 原始字节、diagnostics channel 名称及取消订阅结果，以及 Web stream 字节读取。同时对比启用和未启用 Node 兼容时的 URL 错误字段。

Web probe 验证 `reportError()` 报告 Error 对象和不带调用栈的字符串时，事件文件名均指向租户模块。还覆盖状态文本校验、Blob 转换和换行处理、Brotli、event capture、MessageChannel/EventSource 投递、可迭代的 structured-clone transfer 列表、user-timing detail、`pedantic_wpt` 下的 JWK 曲线校验和按日期启用的 native API。原生 HTTP probe 对比 legacy 与 opt-in 的 WebSocket URL 和 redirect 拒绝语义。两组 flag 都会验证 Redis 代理客户端遇到 307 时不会向第二个地址发送请求。Service/DO 测试覆盖 critical-section callback 重复调用、caller-side RPC dispose 和 SQL cursor 释放；Gateway 验证 Blob frame 转发。

原生探针还覆盖宿主长时限。默认与 opt-in 部署对比 Blob/File 和 zlib 的孤立代理项编码、Node events 参数校验和宽松断言。Web 探针也验证原生异常克隆、TextEncoder 在指定视图内写入，以及已取消信号的等待行为。

Request RPC 往返验证 user、system 和 DO 转发宿主保留显式信号。实时取消用例等接收端注册监听器后才发送取消；dispose 测试使用显式 release gate 保持目标未完成，不依赖时序窗口。

`runtime-eviction.test.js` 运行的 loader fixture 会阻塞一次 Workflow 冷加载，直到 Runtime 返回 503 且原生 `run()` RPC 以 `AbortError` 拒绝，再验证重试复用这次加载，并且是第一次实际执行的调用。

HTTP-to-RPC pipe probe 通过 TCP 读取运行中 user-runtime 的 `/_healthz`，检查完整传输与单次 close，包括 `preventClose` 路径。Integration runner 同时检查捕获的 native diagnostics：重复 stream `end()` 可能只记录内部错误，即使断言与进程退出状态都成功。

独立的 `gc` service 验证下列对象循环引用的回收：AsyncLocalStorage store 与 Response、背压状态下的 TransformStream、ReadableStream 迭代器、被遗弃的普通和 BYOB 读取，以及与行迭代器或 raw 迭代器相互引用的 SQLite 游标。仍有引用的 controller 必须能完成挂起的读取，仍有引用的迭代器必须能继续使用游标。每次回收检查注册 40 个对象，最多进行 12 轮强制 GC，每轮之间通过 scheduler 让出一个执行轮次，并断言所有注册对象均已完成 finalization。另一个用例让进程内对端在断连前强制 GC，确认仅等待 `Socket.closed` 的调用方仍能恢复。只有这个本地测试 config 启用 V8 的 `--expose-gc`：hook 对整个进程可见，只有 `gc.js` 调用它。lifecycle 和 stream-reentry 测试不强制 GC，以保留依赖分配压力触发回收的验证。fixture 和 GC hook 均不进入生产 config 或镜像。

无需 Docker，仅运行 native GC gate，并为 SQLite 测试对象提供临时目录：

```bash
node_modules/.bin/workerd test -d gc-storage="$(mktemp -d)" \
  test-workers/workerd-compat/config.capnp gc
```

CLI 子集：

```bash
npm run test:integration:cli
```

CLI 子集已经包含在 `npm run test:integration` 中；只在聚焦 CLI 路径时单独运行。

CLI integration 默认使用 `PATH` 上的 `wdl` executable。本地运行应安装 `.github/workflows/ci.yml` 顶层 `WDL_CLI_PACKAGE` pin 住的已发布 CLI 版本：

```bash
npm install -g @wdl-dev/cli@1.9.4
```

验证未发布 CLI 变更时，优先 link 或包装 checkout，让 `wdl` 出现在 `PATH` 上。`WDL_CLI_BIN` 只保留给少数需要绕过 `PATH` 解析的聚焦 run。

如果选中的 CLI binary 不存在，integration runner 会在 preflight 阶段带 `WDL_CLI_BIN` 提示失败，而不是跳过 CLI 覆盖。

### 原生 D1 对照

复核 workerd 升级时运行 `npm run test:d1:native`。该命令显式选择 `tests/integration/manual/d1-native.test.js`，不进入默认集成套件。同一份兼容性 Worker 分别在 WDL 及 workerd 内置 D1 的 HTTP、RPC 两条路径运行。每个用例使用新的 WDL 数据库和一次性测试容器，两个原生协议各用独立的数据库 ID。仅原生对照进程为内置 D1 模块和 RPC binding flag 启用 `--experimental`。

对照结果包括 raw 行列、BLOB 字节、SQL 默认值和批处理回滚，BLOB 容器类型另行报告。独立验证 `SELECT; DROP TABLE` 和 `INSERT RETURNING; INSERT`。两组用例在 WDL 以及按换行分隔语句的原生 D1 上都必须成功。仅原生单行调用对应的 `SQLITE_LOCKED` 和 `SQLITE_BUSY` 分别作为诊断信息，上游修复后也应通过。WDL 仍必须在写入失败时回滚。WDL 特有的限制和错误结构由常规 D1 集成套件验证。

## 支持的 Flags

### 用户入口

| Flag | 默认值 | 含义 |
| --- | --- | --- |
| `WDL_INTEGRATION_SHARDS` | `4` | 完整 integration runner 的并行 slot 数。调试单个 stack 时可设为 `1`。 |
| `WDL_INTEGRATION_CLI_SHARDS` | `2` | CLI integration 子集的并行 slot 数。 |
| `WDL_KEEP_INTEGRATION_STACK=1` | 未设置 | run 结束后保留所有 slot stack。 |
| `WDL_TEARDOWN_INTEGRATION_STACK_ON_FAILURE=1` | 未设置 | 失败的 slot 也清理，而不是保留供调试。 |

### 高级入口

| Flag | 默认值 | 含义 |
| --- | --- | --- |
| `WDL_INTEGRATION_DURATIONS_FILE` | `.integration-test-durations.json` | 用于测试排序的历史耗时输入，改善 shard 平衡。 |
| `WDL_INTEGRATION_SKIP_PREPARE=1` | 未设置 | 跳过 compile/build preflight。只有确认编译产物和镜像已最新时才使用。 |
| `WDL_CLI_BIN` | `PATH` 上的 `wdl` | 需要绕过 `PATH` 解析的聚焦 integration run 使用的可选 executable override。 |

### Runner 内部

下面这些是 pool runner 和 integration helper 之间的实现细节。测试可以读取，但不应作为常规用户旋钮。

| Flag | 含义 |
| --- | --- |
| `WDL_INTEGRATION_NO_BUILD=1` | shared preflight build 后，让 compose helper 路径加上 `--no-build`。 |
| `WDL_INTEGRATION_SLOT_PREPPED=1` | 标记该 slot 已经支付完整 startup/restart prepare 成本。 |
| `WDL_GATEWAY_HOST_PORT` | runner 注入的每 slot gateway host port。 |
| `WDL_S3MOCK_HOST_PORT` | runner 注入的每 slot s3mock host port。 |

## Helper 与 Fixture

测试代码按所有权分三棵树：

### Helper 选型速查

优先选择和 response 或 fixture 来源最贴合的窄 helper：

| 测试需求 | 使用 | 说明 |
| --- | --- | --- |
| Unit test 读取真实或 fake JSON `Response` | `tests/helpers/response-json.js` 的 `readJsonResponse(...)` / `assertJsonResponse(...)` | 同时检查 status，并提供带 label 的 JSON parse/status 诊断。 |
| Integration HTTP JSON status + body | `tests/integration/helpers/http-response.js` 的 `readIntegrationJson(...)` / `assertIntegrationJson(...)` | 用于 Fetch `Response` 或收集好的 `{ status, body }` response，需要同时断言 status 和 JSON body 诊断时使用。 |
| Integration HTTP helper response JSON | `tests/integration/helpers/http-response.js` 的 `responseJson(...)` / `responseJsonOrNull(...)` | 用于已经单独断言 status 的 `{ status, body }` response，以及安装了 `.json()` / `.jsonOrNull()` 的 wrapper。 |
| Integration HTTP status 断言 | `tests/integration/helpers/assertions.js` 的 `assertStatus(...)`、`assertStatusIn(...)` 或 `assertNotStatus(...)` | response 带结构化诊断，或 status 失败时需要稳定 body 输出时使用。 |
| Integration Redis state | `tests/integration/helpers/redis.js` 的 typed helpers | 使用 `redisHGet(...)`、`redisXAdd(...)`、`redisPublish(...)`、`redisFlushAll(...)` 和 `db` option，不新增 direct `redis-cli` 字符串。 |
| Integration stack lifecycle | `tests/integration/helpers/stack.js` 的 `setupIntegrationSuite(...)` | 文件有额外 setup 时用 `afterStackUp` / `beforeEachReset` / `reset: false`，不要手写 `before(ensureStackUp)` + `beforeEach(resetStack)`。 |
| Integration queue scenarios | `tests/integration/helpers/queue-scenarios.js` 的 worker source 和 helpers | 用于 queue producer/consumer source、queue-specific stack setup 和重复 send/read helper；协议断言仍留在测试文件内。 |
| Integration workflow scenarios | `tests/integration/helpers/workflows-scenarios.js` 的 worker source 和 DB2 helpers | 用于 workflow demo source、workflow state keys、ready-shard helper 和直接 runtime replay helper；workflow 断言仍留在测试文件内。 |
| Integration fetch worker source wrapper | `tests/integration/helpers/worker-source.js` 的 `workerFetchCallerSource(...)` | 多个测试需要相同 `export default { async fetch(req, env) { try { ... } } }` caller 外壳时使用；业务 body 仍留在测试内联可读。 |
| Unit control handler module graph | `tests/helpers/control-handler-harness.js` 的 `createControlHandlerState(...)` / `importControlHandler(...)` | 用于需要 `control-shared` state、logs、env、metrics、Redis 或 backend service stub 的 `control/handlers/*` 测试。 |
| Unit Control shared module graph | `tests/helpers/load-control-shared.js` 的 `compileControlSharedGraph(...)` / `compileControlSharedDependencies(...)` | 用于测试 `control/shared.js` 和 synthetic shared stub，不重复构建其 production-backed dependency graph。 |
| Unit runtime R2 binding module graph | `tests/helpers/load-runtime-r2-binding.js` 的 `makeR2Bucket(...)` 和 fetch installer | 用于 `runtime/bindings/r2.js` host-surface 测试，不在每个文件里重建 R2 module replacement graph。 |
| Unit runtime AI binding module graph | `tests/helpers/load-runtime-ai-binding.js` | 用于 `runtime/bindings/ai.js` host lifecycle、provider forwarding、deadline、stream 和 WebSocket 测试。 |
| Unit D1/DO owner-client module graph | `tests/helpers/load-d1-owner-client.js` 和 `tests/helpers/load-do-owner-client.js` 的 `loadD1OwnerClient(...)` / `loadDoOwnerClient(...)` | 用于 owner forwarding client 测试，不在每个文件里重建 state、protocol、internal-auth 和 owner-forwarder replacement graph。 |
| Unit auth entrypoint harness state | `tests/helpers/load-auth-index.js` 的 `authMockState(...)` 和 `lastAuthLog(...)` | 测试不直接读写 `globalThis.__authMockState`；该 global 只是 harness 内联 module mock 的私有存储。 |
| Unit/integration Redis command parity | `tests/helpers/redis-conformance-cases.js` 的 `redisConformanceCases` | fake Redis 和真实 integration Redis wrapper 必须对齐某个 command 语义时，加共享 case。运行 `tests/unit/fake-redis.test.js` 和聚焦 Redis conformance integration 文件。 |
| 记录 mocked `fetch` 调用 | `tests/helpers/mock-fetch.js` 的 `makeRecordingFetch(...)` / `withRecordingFetch(...)` | 测试需要自定义 call record shape 时使用 `capture`。 |
| 临时替换 global 或 property | `tests/helpers/mock-global.js` 的 `withMockedGlobal(...)`、`withMockedProperty(...)` 和 `withMockedPropertyDescriptor(...)` | 只有文件拥有 before/after cleanup 时才用 install-style helper。 |
| 捕获 console 或 stream 输出 | `tests/helpers/output-capture.js` 的 `withCapturedConsole(...)`、`installConsoleMethodCapture(...)` 或 `installStreamWriteCapture(...)` | 测试文件不要直接替换 `console.*` 或 `process.stderr/stdout.write`。 |
| Sleep、轮询或有界 Promise observation | `tests/helpers/timing.js` 的 `delay(...)`、`waitUntil(...)` 和 `settlementWithin(...)`；integration `stack.js` 只 re-export `delay(...)` 和 `waitUntil(...)` | cleanup 不能被无限等待时使用 `settlementWithin(...)`；不要替换 tenant worker source string 里的 sleep，那是被测 fixture 代码。 |
| 临时目录 | `tests/helpers/temp-dir.js` 的 `withTempDir(...)` | 优先用 scoped cleanup，不手写 `mkdtemp` / `rm` `finally` 块。 |
| 仓库 JSON fixture 文件 | `tests/helpers/load-shared-module.js` 的 `readRepositoryJson(...)` | 保持 fixture 读取带 label，并相对仓库路径定位。 |

- 被 JavaScript 和 Rust 两侧测试共同读取的 cross-language JSON fixture 放在 `tests/fixtures/`。JavaScript 测试用 `readRepositoryJson(...)`；Rust 测试用 `include_str!(...)` 读取同一个文件。这类 fixture 只 pin 测试合同和 drift guard，不新增 runtime shared owner。
- `tests/helpers/` 是 unit test helper 的归属：
  - 包含 `load-*.js` ESM data-URL loader 家族（每个被测 repo 模块一份 loader，例如 `load-auth-lib.js`、`load-control-lib.js`、`load-runtime-dispatch.js`）、共享 fixture（`runtime-dispatch-fixtures.js`、`control-shared-stub.js`）、静态分析工具（`source-scan.js`），以及 mock 化 Cloudflare runtime 表面的 `mocks/`。
  - `load-shared-module.js` 负责仓库模块源码读取、data-URL 构造和 import specifier rewrite helper；`shared/worker-contract.js`、`shared/ns-pattern.js` 这类无 import 的 contract owner 应通过 `repositoryFileUrl(...)` 直接加载，不在 stub 中重写其 grammar。测试需要重写 repo module import 时，用它代替手写 `readFileSync(...).replace(...)` 链。局部 source rewrite 使用 `readRepositoryFile(...)` 加 `applyModuleReplacements(...)`；需要读取 repo module source 并一次性应用 replacements 时用 `readRepositoryModuleSource(...)`；可复用 repo module 用 `repositoryModuleDataUrl(...)`；import-map 形态的 stub 用 `importSpecifierReplacements(...)`。这是被测试锁住的约定：`tests/unit/test-helper-style-contracts.test.js` 会拒绝共享 loader helper 之外新增的 source-producer `.replace(...)` module rewrite 链，包括直接链、变量中转形态，以及对 `applyModuleReplacements(...)` 产物的二次 rewrite。
  - `control-handler-harness.js` 负责 `control/handlers/*` unit tests 共用的 `control-shared` harness；handler 遵循 shared control entrypoint 形态时，用它注入 state/env/log/metrics/backend service 和 Redis，不再新增 file-local `control-shared` data-URL stub。`load-control-shared.js` 负责真实 `control/shared.js` 测试和 synthetic harness stub 共用的 production-backed dependency graph；stub 本地只保留 state-bound wiring 和 test instrumentation。
  - `load-runtime-r2-binding.js` 负责 `runtime/bindings/r2.js` host binding module graph，包括 SigV4Client/fetch 记录钩子；新增 R2 host 测试时扩展这个 loader，不把 replacement graph 复制回测试文件。`load-auth-index.js` 负责 auth entrypoint mock state accessor；测试使用 `authMockState(...)` 和 `lastAuthLog(...)`，不直接触碰 `globalThis.__authMockState`。
  - `mocks/fake-redis.js` 负责 unit tests 可复用的 in-memory Redis session/multi 子集，并为读写、batch helper 和 multi ops 提供 command trace；多个测试需要同一 Redis command shape 时扩展它，不再新增 file-local mock。Data-URL `shared-redis` replacement 使用 `sharedRedisStubUrl(...)`，共享 fake `WatchError` constructor 和 production `decodeBulk` semantics；只追加 graph-specific state 或 client exports。
  - `request-body.js` 负责 mock backend 捕获 `RequestInit.body` 时的 typed JSON request-body 解析；这类测试不要再直接手写 `JSON.parse(...)`。`do-envelope.js` 负责 Durable Object binary invoke envelope 的测试解码，不再新增 file-local `decodeDoEnvelope()`。style-contract 套件会拒绝新的直接 mock request-body `JSON.parse(...)` 和 file-local DO envelope decoder。
  - `mock-global.js` 负责临时替换 global 和 global property；单个 lexical async scope 用 `withMockedGlobal(...)` / `withMockedProperty(...)`，只有文件需要 before/after hook 所有权时才用 install-style helper。`mock-fetch.js` 是这套 helper 的 typed fetch wrapper。style-contract 套件会扫描仓库作者维护的 `.js` 测试，并拒绝这些 helper 之外新增的直接非 `__` `globalThis.<name> = ...` 赋值、直接 `console.log/warn/error/info = ...` 赋值，以及测试常用 built-in/global property hook（`process.stderr.*`、`AbortSignal.*`、`Object.*`、`JSON.*`、`Headers.prototype.*`、`Array.prototype.*`、`Function.prototype.*`）的直接赋值。Built-in prototype descriptor mock 使用 `withMockedPropertyDescriptor(...)`，不手写 `Object.defineProperty(...)` save/restore。
  - unit tests 不起 Docker，通过这些 loader 导入。
- `tests/integration/helpers/` 是 integration helper 的归属：
  - Buffered HTTP transport helper 必须在 response stream 或 request 失败时 reject；仅收到 headers 不代表 buffered request 已完成。
  - 每个关注点独占子模块：`admin-http.js`、`cli.js`、`compose.js`、`env.js`、`gateway-http.js`、`internal-http.js`、`http-response.js`、`websocket.js`、`stack.js`、`runtimes.js`、`redis.js`、`prometheus.js`、`misc.js`、`worker-source.js`，再加 tier 专用的 `d1-runtime.js` 和 `durable-objects.js`。`index.js` 是供 consumer 用的 barrel re-export。
  - helper 自己内部 import 走具体子模块，不绕 barrel。barrel 有意只收通用 helper。
  - tier 专用 fixture 模块（`d1-runtime.js`、`durable-objects.js`）保持 deep import，因为它们在 import 期跑 top-level `await` 编译 protocol graph，只有 D1/DO 测试该付这个成本。
  - 聚焦型的 `redis.js` 和 `prometheus.js` 同理走 deep import——测试只在断言 Redis 或 metrics 时才拉进来。`redis.js` 是 integration tests 共享的 Redis CLI wrapper；DB 1 / DB 2 断言通过它的 `db` option 选择数据库，不再添加 tier-local `redis-cli -n ...` wrapper。常用命令走 `redisFlushAll(...)`、`redisPublish(...)`、`redisXAdd(...)`、`redisHSet(...)`、`redisSetEx(...)` 等 typed helper；direct `redis-cli` 和 `composeExec("redis", ...)` 只允许出现在这个 helper 内。
  - `http-response.js` 负责 cached integration response JSON accessor：`readIntegrationJson(...)` / `assertIntegrationJson(...)` 把 status 断言和带 label 的 JSON parse 合在一起，支持 Fetch `Response` 和收集好的 `{ status, body }` response。status 已单独断言时用 `responseJson(...)` 要求 body 必须是 JSON；空 body 需要显式视为 `null` 时用 `responseJsonOrNull(...)`。integration tests 不直接 `await response.json()`；改用共享 helper，让失败信息带上 status/body 上下文。HTTP helpers 会在合适的 response 对象上挂 `.json()` / `.jsonOrNull()`。integration tests 不再手写解析 HTTP response 的 body/text，也不在本地 wrapper 里手写 `.json()` accessor；改用 `readIntegrationJson(...)`、`assertIntegrationJson(...)`、`responseJson(...)`、`responseJsonOrNull(...)` 或 `withResponseJsonAccessors(...)`。`json-payload.js` 负责其他带 label 的结构化 integration payload 解析，包括 command/stdout JSON 和 base64 JSON body。WebSocket text-frame JSON 走 `websocket.js` 的 `frameJson(...)` / `readJsonServerFrame(...)`；Redis 存储的 schema JSON 走 typed Redis helpers（`redisHGetJson(...)`、`redisHashJsonField(...)`、`redisJsonMember(s)(...)`）或 `readMeta(...)` 这类 domain helper。非共享协议的 stream event JSON 保持在对应测试域内（例如 log-tail SSE）。style-contract 套件会拒绝这些来源上的新增直接 JSON parse。
  - `worker-source.js` 负责小型 integration worker source 外壳，例如 `workerFetchCallerSource(...)`；它只去掉重复 wrapper boilerplate，被测 fetch body 仍应内联留在测试文件中。
  - 标准 Docker-backed 测试在 module scope 调用一次 `setupIntegrationSuite()`，不要重复写 `before(ensureStackUp)` + `beforeEach(resetStack)`；文件有 one-time setup、额外 per-test reset 或跳过默认 reset 时，通过 `afterStackUp`、`beforeEachReset` 或 `reset: false` 组合，不再手写 stack lifecycle。
- `test-workers/` 保存 integration tests 直接部署、读取或作为 hermetic workerd service 嵌入的 fixture。三种结构并存且有意：完整 Wrangler workspace、source-only worker，以及带 `config.capnp` 的 embedded service。按用法挑选；详见 `test-workers/README.zh.md`。`ai-binding`、`ai-openai-sdk` 和 `ai-provider` fixtures 分别拥有 tenant facade、SDK compatibility 和本地 official-provider protocol simulation。
- `examples/` 保存手动 demo 和参考项目。integration tests 不应静默依赖这些路径；需要测试拥有形态时，应迁到 `test-workers/`。
- `tests/integration/manual/` 放 `*.manual.mjs` 复现脚本，**故意不被 runner 发现**。
- CLI integration tests 必须在文件顶部加入 `// @wdl-cli-integration` 标记，供 CLI subset runner 发现。
- 多个 crate 共用的 Rust test helper 放在 `wdl-rust-common/test-support` 后；共享 RESP packed-command parser 是其中一例。只有单个 crate 拥有的行为仍把 helper 放在该 crate 的 `#[cfg(test)]` module 中，不为局部需求扩大 common test surface。

### 哪些保留 inline

两棵 helper 树**有意不当抽屉**。以下情况留在测试文件内：

- 该文件域内的单 caller 工具；
- 带字面 argv 载荷的 Redis 写操作；
- 另一个测试文件不共享的一次性 Redis mock command；
- DB 1 / DB 2 上 typed Redis helper 尚未暴露的 stream 协议命令（如 `XADD`、`XPENDING`、`XREADGROUP`）；
- 跨两个 caller 但实现语义分叉（如不同 header、不同 request shape）。

升级为 helper 的触发条件：非平凡 helper 在 ≥2 文件里字节相同地重复出现，或某 fixture 的 inline 源码超过约 35 行且**只是作为字符串加载**。

### Tripwire

`tests/helpers/style-contract-scanner.js` 负责 style-contract tests 共用的源码扫描和字面量提取 helper。生产/跨 tier tripwire 留在 `tests/unit/style-contracts.test.js`，它断言 workerd config 归属、service anchor、grammar mirror、Redis key convention、active-doc parity 等跨源码契约。测试 helper/style tripwire 放在 `tests/unit/test-helper-style-contracts.test.js`；该文件递归扫描两棵 helper 树，守住 `load-shared-module.js` data-URL 构造、module rewrite、response JSON helper、Redis CLI wrapper 和上面的 module-loader 约定。repo module source rewrite 应继续集中在 `load-shared-module.js`，不要漂回 file-local source-reader 或 source-producer `.replace(...)` 链。共享 source scanner 会跳过生成的 dependency 和 worker build 目录（`node_modules`、`.deploy-dist`、`.wrangler`）。因此这些 tripwire 覆盖的是仓库作者维护的源码，而不是本地安装 churn。重命名或移动 helper 而忘记更新 tripwire，unit 套件即跳。

## 持续集成

WDL 使用分开的验证和 release workflow：

- GitHub Actions 是 pull request 和 `main` 的验证 gate：JavaScript、Rust 和 hygiene checks 在 PR 和 push 上运行。
- Docker Compose integration 只在 trusted push event 运行，因为它需要 Docker Hub 和 Build Cloud credential。
- GitHub release workflow 从 `wdl.*` tag push build/push release image；release tag 必须匹配 `VERSION` 并在 `CHANGELOG.md` 有对应 notes，manual run 可验证或发布同一条 build path。

`.github/workflows/ci.yml` 只在 trusted push event 运行 integration 套件。`integration` job `needs` `node`、`rust`、`rust-supply-chain` 和 `ci-hygiene` job，因此 lint、typecheck、unit、Rust、dependency 或 hygiene 检查失败时不会浪费 Build Cloud 额度，也不会启动整套 stack。npm audit gate 检查本仓 lock 里的依赖；已发布 CLI 只在 integration job 里全局安装，不进入本仓 package lock。

CI 在同一台 runner 上并行运行两个 slot（`WDL_INTEGRATION_SHARDS=2`）。每个 slot 使用独立的 Docker Compose 项目和宿主机端口，每次从共享的慢文件优先队列中取一个测试文件执行。整个 job 的 75 分钟超时包含镜像准备、测试和清理。本地运行仍默认使用四个 slot。

镜像构建 offload 给 Docker Build Cloud。`docker/setup-buildx-action` 创建一个 `driver: cloud` builder，workflow 把 `docker compose build gateway workflows` 指向它，于是 `wdl-workerd:dev` 与 `wdl-rust:dev` 会在云端构建、共享 cargo/layer 缓存，并把镜像 load 回 runner；hosted runner 不在本地编译 Rust。Docker Hub credentials 存在临时 `DOCKER_CONFIG` 中，并在 image prep 后删除。随后 integration runner 设置 `WDL_INTEGRATION_SKIP_PREPARE=1`，因此 CLI tests 会在 Docker credentials 已经被丢弃后运行。

CI 会在 integration job 前以禁用 npm lifecycle scripts 的方式全局安装 `.github/workflows/ci.yml` 顶层 `WDL_CLI_PACKAGE` pin 住的 `@wdl-dev/cli` package，CLI integration 测试默认 exec 这个 `wdl` 命令。本地验证未发布 CLI 变更时也应让 `wdl` 从 `PATH` 解析；`WDL_CLI_BIN` 只作为聚焦 executable override。slow-first 顺序通过 `actions/cache` 用上一轮的 `.integration-test-durations.json` 做种子；cache miss 时回退到 runner 内置的 slow-first 列表。新跑出来的文件会重新入 cache 并作为 artifact 上传。

仓库设置里需要配置的 CI 配置项：

| 类型 | 名称 | 用途 |
| --- | --- | --- |
| variable | `DOCKER_USER` | Build Cloud 登录用的 Docker Hub 用户名。 |
| secret | `DOCKER_PAT` | Build Cloud 登录用的 Docker Hub access token。 |
| environment | `release` | Docker image 发布的 tag-restricted deployment 记录。 |

Build Cloud 的 builder endpoint（`getwdl/builder`）直接写在 workflow 里。

## 运维注意

- Node 的 `fetch()` 会抹掉 `Host` header。需要 gateway subdomain routing 时，integration helper 使用原生 `http` 模块，例如 `Host: admin.test`。
- D1 和 DO 多 runtime 测试使用 compose profile（`d1-multi`、`do-multi`），返回前必须恢复 single-runtime baseline。
- D1 test-hook endpoint 默认关闭，只能用于一次性 integration run。
- 如果 run 被中断，用对应的 `COMPOSE_PROJECT_NAME` 执行 `docker compose down -v` 清理受影响的 compose project。
