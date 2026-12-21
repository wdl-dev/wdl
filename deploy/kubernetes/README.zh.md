# Kubernetes 部署

这个目录包含 WDL 的第一版 Kubernetes 交付形态。它面向 greenfield 安装，并要求首次 apply 后就具备多副本准备状态：D1 和 DO 使用 StatefulSet 运行，具备稳定的逐 Pod owner endpoint，并共享 ReadWriteMany localDisk 存储。

这里的 Kubernetes 只负责应用层。托管 Valkey、对象存储、负载均衡器、DNS、证书和持久卷存储类等云资源，应由 Terraform、Pulumi、Crossplane 或云厂商原生工具提供。

## 版本要求与停机

base 要求 Kubernetes 1.29 或更新版本，并启用 `SidecarContainers` feature gate（1.29 起默认启用，1.33 起稳定）。User 和 System 将 `redis-proxy` 作为 `restartPolicy: Always` 的[原生可重启 init sidecar](https://kubernetes.io/docs/concepts/workloads/pods/sidecar-containers/) 运行。其 startup probe 通过后才启动 workerd，Kubernetes 会让代理一直运行到 workerd 停止。Overlay 必须保留这个位置：普通 app container 不保证 SIGTERM 顺序。

Gateway、User 和 System 在 workerd 进程上设置 `WORKERD_SHUTDOWN_DELAY_MS=10000`，并在 Pod 上设置 `terminationGracePeriodSeconds: 40`。收到第一次 SIGTERM 后，workerd 继续服务 10 秒，让 endpoint 移除得以传播，然后开始原生连接 drain；第二次 SIGTERM 会跳过剩余延迟。所用 workerd 镜像必须支持这个环境变量，不需要 shell sleep、`preStop` hook 或 WDL 停机 endpoint。40 秒 Pod grace 是总预算上界，不保证优雅退出。Overlay 调高延迟时也必须调高总 grace。打开的 WebSocket 可能耗尽整个 grace，stream 完成或 Close frame 送达均不保证。WDL 的 health endpoint 也不会反映原生延迟状态。

`redis-proxy` 没有 SIGTERM handler；作为 container PID 1，它可能一直存活到平台发送 SIGKILL。原生 sidecar 顺序不会自动提供代理的优雅清理。改变代理退出行为前，必须先为 DO 的普通 Kubernetes sidecar 建立 workerd 先于代理停止的顺序。

D1 和 DO 不设置此延迟：它们的 supervisor 负责 drain、lease handoff 和子进程终止。

## 镜像升级

先将队列数据端点升级到 Valkey 9.2，再替换 Scheduler。使用内置 `redis` Deployment 时，先更新其镜像，在目标 namespace 等待 `kubectl rollout status deployment/redis` 成功，并保留已有 PVC。一次性 apply 所有工作负载不能保证更新顺序。

在应用 overlay 前，将 `wdl-workerd` 和 `wdl-rust` 都固定到目标版本的不可变 tag 或 digest。使用 `:latest` 时，重新 apply 未变的 Pod 模板不会触发 rollout。[`imagePullPolicy: Always`](https://kubernetes.io/docs/concepts/containers/images/#image-pull-policy) 只在容器启动时检查镜像。

如果保留 `:latest`，对 Pod 模板未变的 WDL 工作负载逐个执行 `kubectl rollout restart`，包括 Gateway、User、System、Scheduler、Workflows 的 Deployment 和 D1、DO 的 StatefulSet。保留 Scheduler 的 `Recreate` 策略，并遵循 [cron 切换指引](../../docs/modules/queues-cron.zh.md#部署--rollout-注意事项)。用 `kubectl rollout status` 等待各工作负载完成更新，再核对 `status.containerStatuses` 和 `status.initContainerStatuses` 中实际运行的镜像 digest。

## 目录结构

- `base/` 定义可复用的 Deployment、StatefulSet、Service 和 PVC。
- `components/metadata-guard/` 统一维护云 metadata egress policy。
- `overlays/local/` 提供本地 smoke secret、namespace 和本地存储默认值。
- `overlays/local-gateway/` 为本地主机名增加 Gateway API 资源。
- `overlays/local-metadata-guard/` 应用本地 overlay，并额外加入共享的 metadata-guard component。
- `overlays/local-gateway-metadata-guard/` 应用本地 gateway overlay，并额外加入同一个 component。
- `storage/local-nfs/` 包含一个本地 ReadWriteMany provisioner 的 Helm values，可在开发集群中模拟云厂商 RWX 存储。

base 和本地 overlay 使用发布镜像契约：workerd 服务拉取 `docker.io/getwdl/wdl-workerd:latest`，Rust sidecar 和 Rust service 拉取 `docker.io/getwdl/wdl-rust:latest`。WDL container 显式设置 `imagePullPolicy: Always`，因此 apply 这套栈不依赖开发机本地构建或手工导入的镜像。

所有 private WDL service 都从共享的 `wdl-secrets` Secret 读取 `WDL_INTERNAL_AUTH_TOKEN`，并在 internal mesh call 上以 `x-wdl-internal-auth` 发送。本地 overlay 会用 `local-internal-auth-token` 生成 `wdl-secrets`；生产 overlay 必须提供自己的值。轮换时使用可选的 `WDL_INTERNAL_AUTH_PREVIOUS_TOKEN`，但协议不是 rolling-safe：caller 始终发送 current，receiver 接受 current 和可选 previous。应在维护窗口内轮换，或先暂停 scheduler/workflows traffic；设置 previous=旧值/current=新值后，一起重启 private fleet，收敛后清空 previous。

workerd 镜像使用 non-local/production-mesh 编译后配置（`gateway.bin`、`user-runtime.bin`、`system-runtime.bin`、`d1-runtime.bin`，DO 默认使用 resident `do-runtime.bin`）。设置 `DO_PREVENT_EVICTION=false` 时改用 `do-runtime-evictable.bin`。这些制品直接使用 Kubernetes Service DNS，因此这套栈不需要本地 Compose 的 Envoy sidecar。D1 没有 local config 变体。

试用每个动态用户 Worker isolate 256 MiB 的限额时，先升级镜像，再在 overlay 的 `user-runtime` 容器 `env` 中把 `WORKERD_ISOLATE_MEMORY_MB` 设为 `"256"`。Base 默认为 `"0"`（关闭）。不要写入其他服务也会读取的 `wdl-config`。这个设置不能替代 Pod 的内存限制，详见[用户池内存合同](../../docs/modules/infra.zh.md#用户-worker-内存)。

base 还会安装只限制 ingress 的 NetworkPolicy。Kubernetes ClusterIP Service 本身不是隔离边界：如果没有 NetworkPolicy，同 namespace 中的任意 Pod 通常都能访问 Valkey 和 runtime internal socket。因此 baseline 默认拒绝 ingress，并只打开预期 WDL 组件之间的端口。它暂时没有默认拒绝 egress，因为生产 overlay 必须自行决定 DNS、对象存储、托管 Valkey 和外部 admin access 如何访问。

如果本地或 staging 集群只需要最小的云 metadata 防护、但暂时不做完整生产 egress allowlist，可以用 `overlays/local-metadata-guard/` 代替 `overlays/local/`，或用 `overlays/local-gateway-metadata-guard/` 代替 `overlays/local-gateway/`。这些 overlay 会为 WDL Pod 加一条 egress NetworkPolicy：允许普通 IPv4 出站，但排除常见 metadata endpoint `169.254.169.254/32` 和 `169.254.170.2/32`。这不是完整生产 egress 策略；生产 overlay 仍需要按具体云厂商决定 DNS、对象存储、托管 Valkey、admin endpoint 和 IPv6 metadata 的访问规则。

## Stateful Runtime 边界

D1 和 DO 有两类 Service surface：

- `d1-runtime` 和 `do-runtime` 是普通 ClusterIP first-hop router Service，由编译后的 workerd 配置使用。workerd 会连接这些稳定名字；它不应把 headless multi-A DNS 当负载均衡器消费。
- `d1-runtime-headless` 和 `do-runtime-headless` 是 owner-endpoint Service。Owner record 和 owner hint 会保存逐 Pod 名字，例如 `d1-runtime-0.d1-runtime-headless:8787`。

D1 和 DO owner record 保存的是拥有某个 SQLite-backed localDisk shard 的精确 runtime Pod endpoint。因此 Kubernetes manifests 使用：

- `d1-runtime` 和 `do-runtime` 使用 StatefulSet；
- first-hop runtime routing 使用普通 ClusterIP Service；
- 稳定逐 Pod owner DNS 使用独立 headless Service；
- `D1_TASK_ID` / `DO_TASK_ID` 来自 Pod 名；
- `D1_TASK_ENDPOINT` / `DO_TASK_ENDPOINT` 设为 `$(POD_NAME).<headless-service>:<port>`；
- `/data/d1` 和 `/data/do` 使用共享 ReadWriteMany PVC。

不要把负载均衡 Service DNS 写进 owner record，也不要用逐 Pod RWO PVC 替换共享 RWX PVC。负载均衡 owner endpoint 会把 takeover、probe 和 direct-owner traffic 路由到错误 Pod；逐 Pod PVC 会在 ownership 改变后打开不同 SQLite 文件。

大多数本地 Kubernetes 发行版默认只提供 RWO storage class，而 WDL 的 D1 和 DO localDisk 数据需要共享 RWX 存储。因此本地 overlay 期望存在一个名为 `wdl-nfs-rwx` 的 RWX class。在 Docker Desktop、kind 或其他没有现成 RWX 存储的本地集群上，先安装本地 NFS provisioner 再 apply WDL 栈：

```bash
helm repo add nfs-ganesha-server-and-external-provisioner \
  https://kubernetes-sigs.github.io/nfs-ganesha-server-and-external-provisioner/
helm repo update nfs-ganesha-server-and-external-provisioner
helm upgrade --install wdl-nfs \
  nfs-ganesha-server-and-external-provisioner/nfs-server-provisioner \
  --namespace wdl-storage \
  --create-namespace \
  -f deploy/kubernetes/storage/local-nfs/values.yaml
kubectl -n wdl-storage rollout status statefulset/wdl-nfs-nfs-server-provisioner
kubectl get storageclass wdl-nfs-rwx
```

这个 provisioner 只是共享文件存储的本地模拟，不是生产存储建议。生产 overlay 应改用目标平台提供的云厂商原生 RWX driver，例如 AWS EFS CSI、Aliyun NAS CSI，或其他 Kubernetes CSI driver。

## 本地 Greenfield 路径

这是推荐的本地 smoke 路径。它已在 Docker Desktop Kubernetes 上验证，该环境会把 Gateway `LoadBalancer` 发布到 `127.0.0.1`。其他 Gateway API 集群可以沿用相同形态，但必须把 smoke hostname 映射到实际的外部 Gateway 地址，或通过 NodePort、本地 tunnel 暴露入口。

1. 启动或连接到一个本地 Kubernetes 集群。
2. 按上一节安装本地 NFS provisioner；如果你的集群已经提供名为 `wdl-nfs-rwx` 的 RWX storage class，可以跳过。
3. 安装 Gateway API standard CRD 和 NGINX Gateway Fabric。本地 overlay 固定使用 NGINX Gateway Fabric 2.6.7：

   ```bash
   kubectl kustomize \
     "https://github.com/nginx/nginx-gateway-fabric/config/crd/gateway-api/standard?ref=v2.6.7" \
     | kubectl apply -f -
   helm upgrade --install ngf \
     oci://ghcr.io/nginx/charts/nginx-gateway-fabric \
     --version 2.6.7 \
     --namespace nginx-gateway \
     --create-namespace \
     --wait
   ```

4. 添加本地 smoke 名字的 hosts：

   ```text
   127.0.0.1 admin.test
   127.0.0.1 demo.workers.local
   127.0.0.1 s3mock.local
   ```

5. 应用 Gateway API overlay。它会包含本地 base，并把 `ASSETS_CDN_BASE` patch 为 `http://s3mock.local/wdl-assets`：

   ```bash
   kubectl apply -k deploy/kubernetes/overlays/local-gateway
   ```

6. 等待 Gateway 和所有 WDL workload ready：

   ```bash
   kubectl -n wdl-local wait --for=condition=Programmed gateway/wdl --timeout=240s
   kubectl -n wdl-local rollout status deployment \
     -l gateway.networking.k8s.io/gateway-name=wdl --timeout=240s
   kubectl -n wdl-local rollout status deploy/gateway
   kubectl -n wdl-local rollout status deploy/user-runtime
   kubectl -n wdl-local rollout status deploy/system-runtime
   kubectl -n wdl-local rollout status deploy/redis
   kubectl -n wdl-local rollout status deploy/s3mock
   kubectl -n wdl-local rollout status deploy/assets-proxy
   kubectl -n wdl-local rollout status deploy/scheduler
   kubectl -n wdl-local rollout status deploy/workflows
   kubectl -n wdl-local rollout status statefulset/d1-runtime
   kubectl -n wdl-local rollout status statefulset/do-runtime
   ```

7. 在接受 tenant ASSETS 部署前，先 bootstrap 永久的 `__system__/s3-cleanup` worker：

   ```bash
   export CONTROL_URL=http://admin.test
   export ADMIN_TOKEN=local-dev-token

   wdl d1 create --ns __system__ s3-cleanup-state
   (
     cd system-workers/s3-cleanup
     wdl d1 migrations apply --ns __system__ s3-cleanup-state
   )

   printf '%s' 'http://s3mock:9090' \
     | wdl secret put --ns __system__ --worker s3-cleanup S3_ENDPOINT
   printf '%s' 'us-east-1' \
     | wdl secret put --ns __system__ --worker s3-cleanup S3_REGION
   printf '%s' 'wdl-assets' \
     | wdl secret put --ns __system__ --worker s3-cleanup S3_BUCKET
   printf '%s' 'test' \
     | wdl secret put --ns __system__ --worker s3-cleanup S3_ACCESS_KEY_ID
   printf '%s' 'test' \
     | wdl secret put --ns __system__ --worker s3-cleanup S3_SECRET_ACCESS_KEY

   wdl deploy system-workers/s3-cleanup --ns __system__
   ```

   这个 worker 是 ASSETS 生命周期的必要组件。缺少它时，version 和 worker delete 仍能 enqueue cleanup intent，但没有 consumer 会删除 S3 object。

8. 检查 gateway 和 CLI 路径：

   ```bash
   curl http://admin.test/healthz
   CONTROL_URL=http://admin.test \
   ADMIN_TOKEN=local-dev-token \
   WDL_NS=demo \
   wdl workers
   ```

本地 admin host 是 `admin.test`，本地 admin token 是 `local-dev-token`。

## 本地 Smoke 检查

greenfield 栈 ready 后，建议通过 Gateway API hostnames 跑几条租户级检查。这些检查比 Pod Ready 更能说明业务链路完整。

部署并检查 ASSETS：

```bash
CONTROL_URL=http://admin.test \
ADMIN_TOKEN=local-dev-token \
WDL_NS=demo \
wdl deploy test-workers/pages-assets
curl http://demo.workers.local/pages-assets/
```

HTML 中应包含 `http://s3mock.local/wdl-assets/...` 下的 URL。再直接访问其中一个 URL，确认对象存储路径也能通过 Gateway 访问。

随后删除这个测试 Worker，并确认 system cleanup worker 会移除其 ASSETS object：

```bash
ASSET_URL=$(
  curl -fsS http://demo.workers.local/pages-assets/ \
    | sed -n 's/.*href="\([^"]*hello\.txt\)".*/\1/p'
)
test -n "$ASSET_URL"
curl -fsS "$ASSET_URL"

wdl delete worker pages-assets --ns demo --yes
for _ in $(seq 1 90); do
  ASSET_STATUS=$(curl -sS -o /dev/null -w '%{http_code}' "$ASSET_URL")
  [ "$ASSET_STATUS" = 404 ] && break
  sleep 1
done
test "$ASSET_STATUS" = 404
```

随后 smoke stateful runtimes 和 workflows：

```bash
CONTROL_URL=http://admin.test \
ADMIN_TOKEN=local-dev-token \
WDL_NS=demo \
wdl d1 create compat-main
CONTROL_URL=http://admin.test ADMIN_TOKEN=local-dev-token WDL_NS=demo \
wdl deploy test-workers/d1-compat
CONTROL_URL=http://admin.test ADMIN_TOKEN=local-dev-token WDL_NS=demo \
wdl deploy examples/do-demo
CONTROL_URL=http://admin.test ADMIN_TOKEN=local-dev-token WDL_NS=demo \
wdl deploy examples/workflows-demo
curl 'http://demo.workers.local/d1-compat/?op=raw'
curl 'http://demo.workers.local/do-demo/hit?room=greenfield'
curl 'http://demo.workers.local/workflows-demo/start?id=k8s-smoke&mode=parallel&steps=1'
sleep 1
curl 'http://demo.workers.local/workflows-demo/status?id=k8s-smoke&steps=1'
```

Tenant HTTP 请求应使用你加到 `/etc/hosts` 的域名，例如 `http://demo.workers.local/...`，而不是显式 `Host` header。这样更接近浏览器行为，也能覆盖 asset URL 使用的同一条 ingress 路径。

## Port-Forward 备选路径

如果不想安装 Gateway API 实现，可以应用 local overlay 并转发面向 host 的端口：

```bash
kubectl apply -k deploy/kubernetes/overlays/local
kubectl -n wdl-local rollout status deploy/gateway
kubectl -n wdl-local rollout status deploy/user-runtime
kubectl -n wdl-local rollout status deploy/system-runtime
kubectl -n wdl-local rollout status deploy/redis
kubectl -n wdl-local rollout status deploy/s3mock
kubectl -n wdl-local rollout status deploy/scheduler
kubectl -n wdl-local rollout status deploy/workflows
kubectl -n wdl-local rollout status statefulset/d1-runtime
kubectl -n wdl-local rollout status statefulset/do-runtime
kubectl -n wdl-local port-forward svc/gateway 30080:8080
kubectl -n wdl-local port-forward svc/s3mock 30900:9090
```

然后使用：

```bash
curl http://localhost:30080/healthz
CONTROL_URL=http://admin.test:30080 \
CONTROL_CONNECT_HOST=127.0.0.1 \
ADMIN_TOKEN=local-dev-token \
WDL_NS=demo \
wdl workers
```

port-forward 路径下的 Tenant HTTP 请求通常需要显式 `Host` header，除非你为 `*.workers.local` 添加了本地 wildcard DNS。

## 本地端口

- Gateway：`localhost:30080`
- s3mock：`localhost:30900`

这些是 port-forward 出来的 host 端口，不是 Kubernetes NodePort。Docker Desktop 的多 node `kindest/node` backend 不一定会把 NodePort 发布回 host。本地 overlay 默认把 `ASSETS_CDN_BASE` 设为 `http://localhost:30900/wdl-assets`，因此只要 s3mock port-forward 正在运行，返回给浏览器的 asset URL 就能从 host 访问。

## 本地 Gateway API

如果已经安装 NGINX Gateway Fabric，可以直接应用 Gateway API overlay：

```bash
kubectl apply -k deploy/kubernetes/overlays/local-gateway
kubectl -n wdl-local wait --for=condition=Programmed gateway/wdl --timeout=240s
kubectl -n wdl-local rollout status deployment \
  -l gateway.networking.k8s.io/gateway-name=wdl --timeout=240s
```

本地 Gateway API overlay 期望存在 `nginx` GatewayClass，并路由：

- `admin.test` 到 `gateway:8080`；
- `*.workers.local` 到 `gateway:8080`；
- `s3mock.local/wdl-assets/assets/...` 到只读 `assets-proxy`；proxy 只把不带 query 的 asset GET/HEAD 请求转发到 `s3mock:9090`。

这个 overlay 会把 `assets-proxy` 的 NetworkPolicy 只开放给 `wdl` Gateway 的 data-plane Pod，并且只把 s3mock 开给 WDL runtime Pod 和这个 proxy。它不会通过 Gateway 暴露完整 s3mock S3 API。如果使用其他 Gateway API 实现，需要在 `overlays/local-gateway/gateway-network-policy.yaml` 中提供等价的 data-plane Pod selector。

如果你没有在 greenfield 路径里添加 hosts，这里也需要为测试名添加 hosts：

```text
127.0.0.1 admin.test
127.0.0.1 demo.workers.local
127.0.0.1 s3mock.local
```

然后使用：

```bash
curl -H 'Host: admin.test' http://127.0.0.1/healthz
CONTROL_URL=http://admin.test \
CONTROL_CONNECT_HOST=127.0.0.1 \
ADMIN_TOKEN=local-dev-token \
WDL_NS=demo \
wdl workers
```

这个 overlay 会把 `ASSETS_CDN_BASE` patch 为 `http://s3mock.local/wdl-assets`。该 host 只是 asset read facade，不会转发 S3 query 操作；需要直接调 s3mock API debug 时，请使用本地 port-forward 路径。

## 当前边界

这是 local-first deployment baseline，不是完整生产 chart。生产化仍需做云厂商相关决策：

- 托管 Valkey 或 StatefulSet 策略；
- 对象存储 provider 和 bucket bootstrap；
- D1/DO localDisk 数据使用的云厂商原生 RWX durable storage class 和备份策略；
- ingress、TLS、DNS 和 CDN 策略；
- secret-envelope provider 选择和 key rotation 流程；
- PodDisruptionBudget、topology spread、资源规格和 autoscaling；
- Pod security context（`runAsNonRoot`、drop capabilities、尽可能 read-only root filesystem）；
- egress NetworkPolicy，以及在云厂商没有提供等价隔离时启用 Redis/Valkey authentication/TLS。

除非项目明确采用 Crossplane 之类的 operator，否则不要把云资源创建放进这棵 Kustomize tree。
