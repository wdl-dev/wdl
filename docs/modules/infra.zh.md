# Infra 和 Deployment

## 目的

Infra 文档描述 local compose、Terraform-managed environment 和 Kubernetes manifests 如何把平台服务映射到 Redis、local Envoy mesh、ECS Service Connect、EFS、S3/R2-compatible storage 和 release pipeline。

## 当前实现

当前有两套主要 infra family：

- `terraform/`：可复用的 AWS ECS/Fargate template，同时也是 WDL hosted preview 的实现。
- `deploy/kubernetes/`：Kubernetes-shaped self-hosting 的 Kustomize template 与 cluster smoke baseline。

Terraform 既是 checked-in reference deployment，也是 hosted preview 使用的实现；operator 通过各自环境的输入执行。Kubernetes manifests 是 cluster-shaped self-hosting 的 release artifact 与起始模板。两种路径的最终容量、区域和 rollout policy 都由目标环境的 operator workflow 决定。

本地开发使用 `docker-compose.yml`，以及 `d1-multi`、`do-multi` 等 profile。

服务 family：

- workerd pools：gateway、user-runtime、system-runtime
- stateful runtimes：d1-runtime、do-runtime
- Rust services：scheduler、workflows、redis-proxy sidecars、supervisors
- 对象存储：ASSETS 和 R2 使用的 S3 兼容存储桶
- 状态存储：Valkey 逻辑库和 D1/DO 各自的 `localDisk` 挂载（ECS 使用 EFS，Kubernetes 使用 ReadWriteMany 卷）

Local compose 是开发便利环境，不是 production delivery contract。它用本地端口、Valkey、`s3mock` 和 Envoy mesh 启动同一组 service family；`d1-multi`、`do-multi` 等 profile 用于定向测试本地多副本行为。Production-shaped delivery example 是 Terraform 和 `deploy/kubernetes/` 下的 Kubernetes manifests。

这些交付路径保留 runtime module 依赖的 service boundary、私有 mesh 假设、image contract、health/metrics endpoint，以及 ownership/failover 规则。Kubernetes tree 是面向用户的模板与 smoke baseline；Terraform 是可复用的 ECS profile，同时支撑 hosted preview。两者都不定义通用 WDL production-capacity contract。Operator 仍然需要选择具体容量、managed Redis/Valkey durability、S3-compatible storage、EFS 或等价 localDisk persistence、ingress protection 和区域级 backup/restore 策略。

除 co-located sidecar 外，app service 有意保持一个可部署服务一个 container boundary：

- user-runtime、system-runtime 和 do-runtime 各自使用本地 `redis-proxy`。
- d1-runtime 和 do-runtime 通过 Rust `supervisor` 运行；supervisor 是 PID 1，负责本地 SIGTERM drain/renew，再停止 child workerd process。
- scheduler、workflows、gateway 和 stateless runtime pools 作为各自独立 service task/pod 运行。

## 接口

- 公开入口通过 ALB/gateway。Terraform-managed ALB ingress 可以在同一个 gateway service 上承载 admin host、platform wildcard、canonical site host 和额外 exact public host。
- Admin-host ingress 通过 gateway 的 `ADMIN_HOST` 分支进入 system-runtime control。
- Local Compose private service hop 使用 `envoy/envoy.yaml` 和编译进 `dist/workerd-configs` 的 `*-local.capnp` workerd config。HTTP route 显式禁用 Envoy 的总响应超时（`timeout: 0s`），与 ECS Service Connect 的 per-request 设置一致。Connection 和 stream-idle timeout 仍启用，operation/session 时限继续由应用 deadline 和 SSE watchdog 持有。User 和 System runtime 的 loader 集群将 DNS 刷新间隔设为 1 秒，以便 Envoy 在 Gateway 重连 WebSocket 期间发现替换后的容器地址。
- ECS Service Connect 覆盖 runtime、D1、DO 和 workflows service target。
- 承载 WebSocket 的 Service Connect target 必须保留会传递 HTTP/1.1 Upgrade 的 HTTP 语义。不要在未重新验证 101 upgrade path 的情况下，把 gateway/runtime/DO traffic 悄悄降级成普通 L4 path。
- `redis-proxy` 是 runtime/DO task 旁边的本地 sidecar。
- AI provider traffic 从 user-runtime、system-runtime 和 do-runtime 的专用 public-only `AI_NETWORK` service 出站，不使用 system-runtime 同时允许 private/public 的默认 outbound service。
- Scheduler 作为 client 加入 Service Connect namespace，用于 runtime internal dispatch 和 workflows tick，Valkey/Redis 访问走自己的连接配置。Workflows 通过 `/internal/do/alarms/dispatch` 把 Durable Object alarm 投递给 do-runtime。
- GitHub release workflow 在 `wdl.*` tag push 时校验 `VERSION` 和 `CHANGELOG.md` 并发布 release image，也可手动运行同一条 build path 做 validation 或重新 publish。
- Terraform-managed infrastructure 通过 Terraform apply 管理。

GitHub Actions 是 pull request 和 `main` 的 JavaScript、Rust 和 hygiene 验证 gate。Docker Compose integration 套件需要 Docker Hub 和 Build Cloud credential，所以只在 trusted push 上运行。`.github/workflows/` 下的 release workflow 从 `wdl.*` tag push 校验 `VERSION` 和 `CHANGELOG.md`，再 build/push Docker Hub/GHCR image；手动 run 可验证或重新发布同一条 build path，它不是 PR validation gate。

Gateway 和 runtime 在不同环境中使用稳定的内部端口合同：

- `gateway :8080` 是唯一公开 HTTP/WebSocket socket。
- `runtime :8081` 是 gateway 使用的 loader socket。
- `runtime :8088` 是私有 socket，供 scheduler 和 workflows dispatch 使用。
- `system-runtime :8082` 在 gateway 的 admin-host 分支后承载 control。
- `d1-runtime :8787`、`do-runtime :8788` 和 `workflows :9120` 是 private mesh endpoint。
- `redis-proxy :7070` 是 co-located runtime/DO task 使用的本地 sidecar socket。

不要把 private mesh endpoint 暴露到 public ingress。K8s 和 ECS 交付都必须通过 Service Connect、ClusterIP Services、NetworkPolicy 或等价控制保持这个假设成立。

Private mesh caller 和 receiver 共享 `WDL_INTERNAL_AUTH_TOKEN` 作为当前 internal token。runtime、d1-runtime、do-runtime、scheduler、workflows 和 redis-proxy sidecar 之间的调用会携带 `x-wdl-internal-auth`。轮换期间 receiver 还会接受可选的 `WDL_INTERNAL_AUTH_PREVIOUS_TOKEN`；caller 始终只发送当前 token。Receiver 要求 auth header 恰好出现一次；两个 token 值都只能包含 visible ASCII byte，不能包含空白或逗号，确保 Fetch header normalization 不改变 token，并避免 header joining 把重复 header 伪装成单个已配置 token。Health 和 metrics endpoint 是唯一不要求该 token 的 service endpoint。这个 token 是平台 plumbing，不是 tenant binding：runtime wrapper code 会从 tenant-visible `env` 中剥离它，host-owned DO proxy 和 host-side backend capability 会在 DO forwarding 时添加它，并在 forwarding 前删除租户伪造的同名 header。

User-runtime、system-runtime 和 do-runtime 使用以下 AI runtime limit。默认值与 runtime hard maximum 由 `shared/ai-runtime-config.js` 统一拥有。Terraform profile 的 user-runtime 与 do-runtime 直接使用代码默认值，只显式固定较小的 system-runtime capacity override；Local Compose 与 Kubernetes template 为便于 operator 覆盖而重复默认值，并由测试与代码 owner 对齐：

| 变量 | 默认值 | 范围 |
| --- | ---: | --- |
| `AI_REQUEST_MAX_IN_FLIGHT` | `64`（system-runtime 为 `32`） | 每个 runtime replica 的 model-list 与 HTTP body-admission 调用；non-streaming call 会一直持有到完成。 |
| `AI_STREAM_MAX_IN_FLIGHT` | `64`（system-runtime 为 `16`） | 每个 runtime replica 在 request-pool body admission 后开放的 SSE stream。 |
| `AI_WS_MAX_SESSIONS` | `32`（system-runtime 为 `8`） | 每个 runtime replica 的开放 provider WebSocket。 |
| `AI_REQUEST_BUDGET_MS` | `120000` | Model-list 与 HTTP setup deadline；non-streaming inference 持续受它约束到完成，SSE 在 response headers 后切换到 stream-duration bound。 |
| `AI_STREAM_IDLE_TIMEOUT_MS` | `30000` | 主动等待 provider byte 时的最大 SSE 间隔；downstream backpressure 会暂停该时钟。 |
| `AI_STREAM_MAX_DURATION_MS` | `300000` | SSE 绝对存活时间。 |
| `AI_WS_HANDSHAKE_BUDGET_MS` | `15000` | Provider WebSocket 握手 deadline。 |
| `AI_WS_IDLE_TIMEOUT_MS` | `120000` | WebSocket 连续没有 provider frame 的最大间隔。 |
| `AI_WS_MAX_DURATION_MS` | `1440000` | Adapter-specific clamp 前的 operator WebSocket lifetime cap。 |

这些是 replica-local admission pool，不是 namespace quota、计费控制，也不会按每个请求的最大 byte allowance 预留内存。User 与 DO workload 使用较高默认值；AI 对 system-runtime 是例外的 operator-controlled workload，因此保持较低默认值。Kubernetes 和 Terraform profile 都是 deployment 起始配置，不是通用 WDL production capacity guarantee。Operator 可按 runtime service 覆盖这些设置而不重新定义 binding 合同。User-runtime 与 do-runtime 是独立服务，因此拥有彼此独立的 pool。Native WebSocket outgoing queue 使用 workerd 的 `bufferedAmount` 执行每个 destination 的 byte cap，但这不是进程级内存预留；operator 仍须按自身 frame 与 receiver-speed 分布同时规划 session pool 和 runtime 内存。Request、response、frame、累计和 queued-byte cap 记录在 [AI 模块](ai.zh.md)。

AI client source 只由三个 base module owner 嵌入：`runtime/config-user.capnp`、`runtime/config-system.capnp` 和 `do-runtime/config.capnp`；local/evictable config 会 import 这些 worker graph。Cap'n Proto service list 不继承，因此每个具体 user-runtime、system-runtime 和 do-runtime config 都声明它绑定的 `ai-public-network` service。Production config 使用 public-only network service；local config 把同一 binding 路由到 deterministic fake provider Worker。

## Redis / Storage 合同

Compose、Kubernetes 和 Terraform 的基线均为 Valkey 9.2。保持单分片、非 Cluster 模式，先升级[队列数据端点](queues-cron.zh.md#部署--rollout-注意事项)，再启动 Scheduler。引擎升级不改变 Redis key 布局。

Logical DB 切分：

- Control endpoint 的 DB 0：control-plane metadata。
- Workflows endpoint 的 DB 0：只保存 Workflows-owned schema-migration state。Control 与 Workflows 共用 endpoint 时，它们指向同一个逻辑数据库；`WORKFLOWS_REDIS_URL` 选择专用 endpoint 时，则位于不同服务器。
- DB 1：data-plane KV、queue、log-tail streams。
- DB 2：workflows instance state。
- DB 15：inactive schema-2 Workflow archive，迁移后仍保留到用户显式删除。

Stateful storage：

- D1 localDisk 在 EFS 上。
- DO localDisk 使用独立 EFS。
- Assets/R2 位于 S3-compatible bucket namespace。
- Workflow payload refs 默认留在 DB 2 byte cap 内；应用如需大对象，应存外部引用。

## Ownership / 失败语义

- Scheduler 默认 1 个副本；dispatch 协议、cron 语义和时区规则兼容时允许副本重叠。Terraform 通常先启动 Fargate replacement，再 drain 旧 task；cron 触发时间的计算规则变化时则应采用 [Scheduler 单独缩到零的流程](queues-cron.zh.md#部署--rollout-注意事项)。
- Workflows 是独立 Rust service。
- Scheduler 和 Workflows 默认最多 drain 25 秒 in-flight work；Compose、Kubernetes 和 Terraform ECS 均固定 30 秒 stop window，避免平台在默认应用 drain 结束前终止进程。部署如覆盖 `SCHEDULER_SHUTDOWN_DRAIN_MS` 或 `WORKFLOWS_SHUTDOWN_DRAIN_MS`，应同步评估对应的 stop window。
- Gateway、user-runtime 和 system-runtime 可以放在环境的 load balancing / service discovery 层后面水平扩展。本地 route cache、已加载 isolate 和 owner hint 都是优化，不是 authority。
- Workerd 的 Unix I/O backend 为每个被监视断连的 socket 额外使用一个文件描述符。规划进程 open-file limit 时应计入这些描述符，尤其是长时间保持的 WebSocket 和 SSE connection；它们不会创建额外的 TCP connection。
- D1/DO 使用 owner lease、monotonic generation fence 和本地 drain/renew。同一服务的副本共享存储，但各自需要独立的 task 身份和 owner 端点。Supervisor 的 drain/renew 只走私有本地入口，不能通过 service alias 打到其他副本。
- 普通 D1/DO task 丢失会退回到 lease expiry，再由其他 replica takeover；graceful rollout 应优先走 supervisor drain，在 child workerd process 退出前释放 ownership。
- Terraform 在 ECS Fargate 上运行这套应用 stack 的服务。修改 capacity policy 时应记录哪些服务可以使用 `FARGATE_SPOT`；stateful runtime 和 singleton control loop 除非重新评估 interruption 语义，否则应保持 on-demand Fargate。
- 七个 Terraform service family 都提供 desired-count 输入，包括默认值为 `1` 的 `system_runtime_desired_count`。全停机维护可将所有 count 设为 `0`；operator 仍须清退旧 task、确认目标 revision 已收敛，再按 release 要求的顺序恢复容量。
- 只将 system-runtime 设为零也会停止 Control/Auth 与 `__system__` Worker execution，因此 admin API、deploy 和发往系统 Worker 的 dispatch 不可用。其他 runtime pool 仍可能继续服务已有 tenant workload；这不等于全平台停机。
- 除了 Fargate task memory limit，D1 和 DO 的 workerd container 还会设置显式 container memory hard limit。DO 还会给本地 redis-proxy sidecar 保留内存。
- do-runtime 的 `DO_PREVENT_EVICTION` 默认是 `true`，会让 host actor resident，避免当前 workerd 的 actor eviction 中断在途 hibernatable WebSocket 操作。显式 `false` 会为已经验证的 workload 启用 eviction；它不能替代 container memory hard limit。
- 所有 Terraform Fargate service 都使用 start-before-stop rolling replacement：`maximum_percent = 200`、`minimum_healthy_percent = 100`。Wire-compatible D1/DO release 可以安全重叠 router task，由 owner lease、generation fence 和 supervisor drain 控制状态交接；wire transition 无法安全重叠时，以 release Changelog 的额外 gate 覆盖该默认策略。Scheduler 的 cron claim 按 slot 隔离，不能对同一 cron 的不同时间投影去重。
- D1/DO 和 scheduler 继续关闭 Availability Zone rebalancing，避免 ECS 在显式 deployment 之外主动迁移 owner 或 control loop；该设置不会串行化显式 rolling deployment。

### 用户 Worker 内存

可选限额作用于 `user-runtime` 中的每个动态 isolate。默认 `0` 表示由 V8 自行管理。试用 256 MiB 时，**只修改用户池**：

- Compose：升级后先运行 `npm run compile:workerd:local`，再执行 `USER_RUNTIME_ISOLATE_MEMORY_MB=256 docker compose up -d user-runtime`。本地 `./dist` 挂载会覆盖镜像中的编译配置，只更新镜像无法保证静态 Worker 不受限额影响。
- Terraform ECS：设置 `user_runtime_isolate_memory_mb = 256`。
- Kubernetes：仅在 `user-runtime` 容器上将 `WORKERD_ISOLATE_MEMORY_MB` 覆盖为 `"256"`，不要写入共享 ConfigMap。

取值为 0 到 3584 之间的整数，单位 MiB。修改后重建或滚动更新用户池，设回 `0` 即可关闭。先升级镜像，再开启限额。`workerd serve` 在启动时校验进程变量，并用它填充缺失的 `limits` 块，包括 `workerLoader.limits`。静态 loader 宿主、tail Worker 和本地 AI 测试 Worker 显式设置了 `memoryMb = 0`，只有租户 loader 继承该值。旧镜像没有这些排除项。其他服务不要设置该原生变量。`workerd test` 不会使用这个设置。

这不是 RSS 上限，也不预留内存。容器需要为所有驻留的 isolate 和宿主开销留出容量。关注进程 RSS、原生内存告警、冷加载和调用失败，详见 [Runtime 行为](runtime.zh.md#isolate-内存限额)。

即使不启用 `--multithreaded`，workerd 也会根据可用 CPU 并行度和可见的 Linux cgroup 内存上限确定 V8 后台线程池大小。因此，即使每个 isolate 的内存限额不变，调整容器资源上限也可能影响后台编译和 GC 能力。

## 安全边界

- user-runtime loaded worker outbound 是 public-only。
- system-runtime 是刻意放宽的特权环境。
- Runtime internal `:8088`、d1-runtime `:8787`、do-runtime `:8788`、workflows `:9120` 和 Redis 都是 private mesh services。Private service call 还必须携带带有共享 `WDL_INTERNAL_AUTH_TOKEN` 的 `x-wdl-internal-auth`。
- Kubernetes NetworkPolicy 使用按组件区分的 caller 集合。ECS 刻意让 user-runtime、system-runtime、D1 和 DO task 共用一组 runtime security group，因此其网络规则粒度更粗，不要求与 Kubernetes caller 矩阵相同。
- Tenant-running runtime task 使用 least-privilege ECS task role、public-only workerd outbound binding 和 private mesh security group 作为 cloud credential 与 network 边界。ECS Exec 只应在需要 operator access 的地方启用。

## 可观测性

- 平台服务输出结构化日志。
- Gateway、user-runtime、system-runtime、d1-runtime、do-runtime、scheduler、workflows 和 redis-proxy 按配置暴露 Prometheus metrics；各服务 endpoint path 不完全一致，详见 `log-tail-observability.zh.md`。
- Terraform 默认启用 ECS Container Insights enhanced observability。这属于 AWS 基础设施遥测，提供 cluster、service、task 和 container 级健康与资源指标；它和 WDL 自身的 Prometheus metrics、bounded-label logging contract 是两层东西。
- Terraform 默认项之外的 CloudWatch/EFK log ingestion 由部署配置决定。
- Valkey 9.2 的 [`HOTKEYS GET`](https://valkey.io/commands/hotkeys-get/) 按单个节点上各 key 的估算 QPS 排名，不反映内存占用。默认关闭跟踪（`hotkeys-top-k = 0`），在 ElastiCache 上启用需要自定义参数组。查看单个 key 的内存占用请使用 `MEMORY USAGE`，不要把原始 key 名放进指标标签。

生产和本地 workerd 配置均显式设置 `tracing = ()`，关闭原生 OTLP 导出及其环境变量 fallback；租户日志仍经过 WDL 的结构化日志与授权 tail 管道。自动 OpenTelemetry instrumentation 应排除 WDL workerd container，不要向它们注入 exporter 配置。

原生导出可能包含完整 request URL 和 console 参数，不受 WDL live-tail activation 与过滤规则约束。

这些 container 应保持 `WORKERD_OTEL`、`OTEL_EXPORTER_OTLP_ENDPOINT`、`OTEL_EXPORTER_OTLP_PROTOCOL`、`OTEL_EXPORTER_OTLP_HEADERS` 和 `OTEL_TRACES_SAMPLER_ARG` 未设置。Workerd 在处理显式 `tracing` 之前校验已提供的 telemetry 配置：有效配置会被忽略并产生警告，但非法组合仍可能阻止启动。特别是提供 OTLP endpoint 时，原生 protocol 只接受 `http/protobuf` 或 `http/json`，不支持 `grpc`。设置 endpoint 不会让 WDL deployment 自动启用原生 telemetry；启用仍需单独审查配置。

## 部署 / Rollout 注意事项

Kubernetes/Compose 上的 Gateway，以及三个平台上的 user-runtime/system-runtime，均设置 `WORKERD_SHUTDOWN_DELAY_MS=10000` 和 40 秒 grace/stop timeout。ECS ALB Gateway 不设置该延迟，使用 `stopTimeout = 20`：[ECS 在 `DEACTIVATING` 阶段注销 ALB target](https://docs.aws.amazon.com/AmazonECS/latest/developerguide/task-lifecycle-explanation.html)，之后 `STOPPING` 才发送 SIGTERM。

AWS 也明确记录了 [Fargate Spot 终止通知先注销 target、再发送 SIGTERM](https://aws.amazon.com/about-aws/whats-new/2023/02/amazon-elastic-container-service-accuracy-service-load-balancing/)。这一顺序不保证已有连接完成，也不保证中断期间完全没有请求错误。

Kubernetes 将 User/System 的 Redis 代理作为可重启 init sidecar 运行；ECS 和 Compose 保留依赖顺序停机。`redis-proxy` 没有 SIGTERM handler，作为 container PID 1 可能一直等待平台 SIGKILL。Kubernetes 的 40 秒是整个 Pod 的预算上界，不保证优雅退出；每个 ECS proxy 在 workerd 停止后另有 20 秒 stop timeout。改变代理退出行为前，必须先为 DO 的普通 Kubernetes sidecar 建立 workerd 先于代理停止的顺序。D1/DO 保持 supervisor 管理停机，不启用 workerd 延迟。

打开的 WebSocket 可能耗尽整个 grace，stream 完成或 Close frame 送达均不保证。详见 [Kubernetes 版本与停机要求](../../deploy/kubernetes/README.zh.md#版本要求与停机)。

跨 tier protocol 变化使用一套依赖驱动流程，而不是维护永久 service 列表：

1. 先滚同时接受当前与下一 shape 的 reader/receiver。
2. 如果新旧 writer 混部可能提交不兼容状态，在 rolling writer tier 前暂停受影响 mutation surface。
3. 再滚会发出新 shape 的 writer/caller，等待旧 writer 完全 drain 后恢复暂停的 surface。

需要版本专属顺序或 gate 时，才在该版本 CHANGELOG 中列出具体 service；合同没有变化的 service 不会因此获得固定 rollout 顺序。

常规 workerd bump 允许滚动期间短暂混部。相关 runtime 全部收敛前，使用新版 API、flag 或 compatibility date 的 bundle 可能在旧实例上失败；版本收敛本身不会重放此前失败的请求。需要避免这一风险时，operator 可以选择 reader-first、暂停受影响写入或维护窗口。Protocol 或 storage format 变化仍遵循上述流程及版本专属 gate。

DO 存储中异常值的序列化格式变化，见 [DO 升级说明](durable-objects.zh.md#部署--rollout-注意事项)。

Internal auth 轮换采用双读单写，但它不是 rolling-safe 协议：caller 始终只发送 `WDL_INTERNAL_AUTH_TOKEN`，receiver 接受当前值和可选 previous 值。应在维护窗口内轮换，或先暂停 scheduler/workflows traffic。把旧值配置为 `WDL_INTERNAL_AUTH_PREVIOUS_TOKEN`、新值配置为 `WDL_INTERNAL_AUTH_TOKEN`，一起重启/滚动所有 private service；确认全量收敛后，再清空 `WDL_INTERNAL_AUTH_PREVIOUS_TOKEN` 并第二次滚动。

WDL 通常不保证 binary、runtime、配置、schema 或 storage 降级。以下内容只列出已知风险和 best-effort 恢复步骤，不是完整或有保证的 rollback 流程。

尝试降级 workerd 时，应确认所有 retained Dynamic Worker version 的 `compatibility_date` 不晚于目标 binary 支持的最大日期。恢复流量前，应重新部署或删除不兼容的 retained version；runtime health check 不会 cold-load 每个 retained bundle。

workerd 2026-07-17 的 stateful-runtime 升级相对 2026-07-01 是 forward-only。任何 2026-07-03 或更高版本首次启动后，都会在各 localDisk `metadata.sqlite` 的 native alarm scheduler `_cf_ALARM` 表中增加 `actor_name` 列；2026-07-01 随后无法用该 schema 启动。前向升级不需要 operator 操作。尝试把 D1 或 DO best-effort 降回 2026-07-01 时：

1. 停止共享相关 localDisk volume 的全部 D1 和 DO runtime。
2. 只删除 `/data/d1/wdl-d1-storage-v1/` 和 `/data/do/wdl-do-host-v1/` 下的 `metadata.sqlite`、`metadata.sqlite-wal`、`metadata.sqlite-shm`。
3. 启动 2026-07-01 runtime，确认健康后再恢复流量。

这些文件只承载 workerd native alarm scheduler metadata，而 WDL 不使用该 scheduler；WDL DO alarm 由 Workflows 承载。不要删除 per-actor `*.sqlite` database。
这项清理只恢复进程启动，不保证 per-actor 数据向后兼容。workerd 2026-07-17 可以通过 `ctx.storage.put()` 持久化 `Blob`，而 2026-07-01 无法反序列化。降级前应把这些值重写成 2026-07-01 兼容的类型或删除；否则旧 runtime 无法读取受影响的 DO storage value。

Terraform test 环境优先用 Terraform-managed change，不要用手动 rolling 替代，除非是在明确 debug。

## 保护该模块的测试

- Operator-driven checks：Terraform plan review 和 Kubernetes manifest review。
- `npm run test:integration`
- `tests/unit/style-contracts.test.js`：local compose Envoy mesh 形态、D1/DO test-hook IaC gate、DO residency 默认值，以及 Fargate-only Terraform launch contract。
- `tests/integration/durable-objects-eviction.test.js`：resident 默认值与显式 eviction 选择、actor 重建、owner 往返后的 task-local session-policy fence、SQLite 连续性，以及静默 hibernating WebSocket 连续性。
- `tests/integration/ai-binding.test.js`：provider/credential 生命周期、runtime 与 DO facade、public-only HTTP/SSE/WebSocket forwarding、SDK compatibility，以及 caller teardown 后的 watchdog cleanup。
- 目标 deployed environment rolling 后的 smoke tests。

## 已知约束和非目标

- 成本/capacity 是运维决策，不应隐藏在应用文档里。
