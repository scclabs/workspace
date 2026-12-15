# 开发、校验与发布

## 目录结构

```text
cmd/main.go                    Manager 入口：flag（mode/QPS/Burst/并发/HTTP2/指标基数/enabled-integrations/分片）、投影缓存、控制器与 Webhook 注册
cmd/kubectl-ws/                纯 client-go 分级 Kubeconfig（原子写盘）、容量观测、状态/诊断与生命周期管理 CLI（0 controller-runtime 依赖）
api/v1alpha1/*_types.go        CRD Schema（4 个核心 CRD：Workspace、WorkspaceTemplate、ResourcePool、InstanceType，含 CEL 准入校验）
internal/controller/           控制器实现（Workspace、WorkspaceRegistry、ResourcePool、Cohort/TAS、NodeHardwareProbe、HardwareCatalogSync、WorkloadAccounting、NamespaceSync、ShardRebalancer、ClusterTopologyIndex）及 envtest 测试
internal/webhook/              WorkspaceMutator（模板物化）、PodMutator（含 pods/ephemeralcontainers）与 WorkloadMutator（含 */scale），基于本地内存投影缓存 + SIEVE/singleflight 零 APIServer GET
internal/integration/          按需集成包：kueue（v1beta2）、cilium、multus、gateway、harbor（带限流与熔断）
internal/capacity/             N+1 不变量、根 Cohort、专有池风味隔离与队列配额推导
internal/metrics/              Prometheus 指标（资源池、Cohort、队列 Showback、Harbor 镜像仓、Webhook、平台配置健康度与 compact/summary/full 模式）
internal/resourcepool/         节点归池选择、污点集合计算与硬件健康判定
internal/template/             WorkspaceTemplate 默认值合并与解析逻辑
internal/platformloader/       控制器侧平台 ConfigMap 缓存加载器（带 epoch 失效与 LKG 回退告警指标）
pkg/access/                    纯 client-go 零 CRD 原生 Tier 1/2 ServiceAccount、RoleBinding、TTL 与 UID 轮换吊销 SDK（0 controller-runtime 依赖）
pkg/platform/                  纯解析层平台配置 Schema 与严格校验（integrations、security、storage.csiConfigMasks、sharedResources、gpu、dual-stack CIDR）
pkg/naming/                    Workspace、队列、标签、污点、Topology、Cohort 与 Flavor 命名
pkg/instancetype/              多厂商节点硬件识别、确定性切片推导与规格校验
config/                        生成物参考与示例（CRD bases、controller-gen RBAC `role.yaml`、samples；部署以 Helm Chart 为唯一真相源）
charts/workspace/              Helm Chart（templates/crd/ 为生成物副本；零耦合默认 + presets/scclabs-ecosystem-values.yaml、聚合 RBAC、StatefulSet 分片、独立 Webhook HPA、零信任 VAP 与 PrometheusRule）
test/chart/                    Helm Chart 渲染矩阵、零外部耦合、CEL 净化、安全不变量、分片与 --reuse-values 空值保护单测
test/e2e/                      基于 Helm 部署的集群端到端测试套件
```

## 研发红线

- **禁止手工编辑生成物**：`config/crd/bases/*.yaml`、`config/rbac/role.yaml`、`**/zz_generated.*.go`。
- **同步 CRD / RBAC**：修改 `api/v1alpha1/*_types.go` 或 RBAC 注解后执行 `make manifests generate`，并将 `config/crd/bases/` 同步到 `charts/workspace/templates/crd/`（`make manifests` 扫描 `./api/...;./internal/controller/...;./internal/webhook/...` 并自动运行 `./hack/sync-chart-crds.sh`）。
- **日志规范（`logcheck`）**：首字母大写、结尾不加句号、指明对象类型、键值对成对平衡。
- **禁止导入 `sort`**：`depguard` 禁止 `sort`，统一使用标准库 `slices`。
- **依赖边界**：`./cmd/kubectl-ws` 与 `./pkg/access` 严禁引入 `sigs.k8s.io/controller-runtime`；`./pkg/...` 严禁反向导入 `./internal/...`。

## 本地校验

```bash
make manifests generate
make fmt vet
make lint
make test                # envtest + -race；离线时设置 KUBEBUILDER_ASSETS 或直接 go test -race ./...
make helm-lint
make verify-consistency  # 20 项跨产物一致性、RBAC 对齐、VAP 注解/CEL 编译、Helm 矩阵与供应链 CI 门禁
go test -race -count=1 ./test/chart/...
make build-cli           # 构建 bin/kubectl-ws（支持 version / completion / capacity / status / doctor / simulate / dry-run / audit / suspend / resume / access / platform）
```

`make test` 会通过 `setup-envtest` 下载与 `k8s.io/api` 版本匹配的二进制；无法联网时可用 `go test -race ./...` 跳过 envtest 套件。

`Dockerfile` 使用多阶段构建并在 `go build` 中采用 `-trimpath -ldflags="-s -w"`（去除 `-a` 以复用标准库构建缓存并产出精简可复现的静态二进制）。

## CI 与发布流程

每次 Pull Request 与推送 `main` 均触发 `.github/workflows/ci.yml` 执行 `make lint`、`make test`（`-race` 含 envtest 与 VAP CEL 校验）、`make helm-lint`、`make verify-consistency`（20 项门禁）与 `go test -race ./test/chart/...`，并通过 `git status --porcelain` 强制工作树洁净。

推送 `v*` 标签或手动触发 `.github/workflows/release.yml`（`workflow_dispatch` 仅限 `main` 分支）会先通过前置 `verify` 门禁（含生成物洁净检查与标签/Chart 版本一致性校验），再执行：

1. 使用校验和锁定的 `ko` 构建并推送多架构容器镜像 `ghcr.io/scclabs/workspace:<version>`（`linux/amd64`、`linux/arm64`，附带 SPDX SBOM）。
2. 打包（同步 `--version` 与 `--app-version`）并推送 Helm Chart 至 `oci://ghcr.io/scclabs/charts/workspace:<version>`。
3. 仅在标签推送（`refs/tags/v*`）时触发 `cli` 任务，注入完整 `Version` / `GitCommit` / `BuildDate` `-ldflags`，构建多平台 `kubectl-ws` 二进制（`linux/amd64`、`linux/arm64`、`darwin/amd64`、`darwin/arm64`）与 `checksums.txt` 并上传 GitHub Release。

发布新版本前请同步更新 `charts/workspace/Chart.yaml` 中的 `version`、`appVersion` 以及 `internal/cli/ws/version.go` 中的默认 `Version`。
