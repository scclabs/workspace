# 开发、校验与发布

## 目录结构

```text
cmd/main.go                    Manager 入口：flag（QPS/Burst/并发/HTTP2/指标基数）、缓存、模块化控制器与可选 Webhook 注册
cmd/kubectl-ws/                分级 Kubeconfig（原子写盘）、容量观测、状态/诊断与生命周期管理 CLI（kubectl ws 插件）
api/v1alpha1/*_types.go        CRD Schema（4 个核心 CRD：Workspace、WorkspaceTemplate、ResourcePool、InstanceType，含 CEL 准入校验）
internal/controller/           控制器实现（Workspace、ResourcePool、Cohort/TAS、NodeHardwareProbe、统一保留 NS 防护）及 envtest 测试
internal/webhook/              可选 PodMutator（含 pods/ephemeralcontainers）与 WorkloadMutator（基于 Namespace 标签零 CRD 查询）
pkg/access/                    零 CRD 原生 Tier 1/2 ServiceAccount、RoleBinding、TTL 与 UID 轮换吊销 SDK
pkg/template/                  WorkspaceTemplate 默认值合并与解析逻辑
pkg/platform/                  平台 ConfigMap 解析与缓存（integrations、security、storage.csiConfigMasks、sharedResources、gpu、dual-stack CIDR）
pkg/naming/                    Workspace、队列、标签、污点、Topology、Cohort 与 Flavor 命名
pkg/instancetype/              多厂商节点硬件识别、切片推导与规格校验
pkg/resourcepool/              节点归池选择与污点集合计算
pkg/capacity/                  N+1 不变量、根 Cohort 与队列配额推导
pkg/kf/                        Kueue（v1beta2，含 Topology/Cohort/FairSharing）与 Cilium unstructured 构造
pkg/metrics/                   Prometheus 指标（资源池、Cohort、队列 Showback、Webhook、模块化就绪与低基数模式）
config/                        kustomize 清单（CRD、RBAC、manager、samples）
charts/workspace/              Helm Chart（templates/crd/ 为生成物副本；解耦 integrations.*、聚合 RBAC、零信任 VAP 与 PrometheusRule）
test/chart/                    Helm Chart 渲染矩阵、集成解耦、CEL 净化、安全不变量与 --reuse-values 空值保护单测
```

## 研发红线

- **禁止手工编辑生成物**：`config/crd/bases/*.yaml`、`config/rbac/role.yaml`、`**/zz_generated.*.go`。
- **同步 CRD / RBAC**：修改 `api/v1alpha1/*_types.go` 或 RBAC 注解后执行 `make manifests generate`，并将 `config/crd/bases/` 同步到 `charts/workspace/templates/crd/`。
- **日志规范（`logcheck`）**：首字母大写、结尾不加句号、指明对象类型、键值对成对平衡。
- **禁止导入 `sort`**：`depguard` 禁止 `sort`，统一使用标准库 `slices`。

## 本地校验

```bash
make manifests generate
make fmt vet
make lint
make test          # envtest；离线时设置 KUBEBUILDER_ASSETS 或直接 go test ./...
make helm-lint
go test -v ./test/chart/...
make build-cli     # 构建 bin/kubectl-ws（支持 version / completion / capacity / status / doctor / simulate / dry-run / audit / suspend / resume / access / platform）
```

`make test` 会通过 `setup-envtest` 下载与 `k8s.io/api` 版本匹配的二进制；无法联网时可用 `go test ./...` 跳过 envtest 套件。

`Dockerfile` 使用多阶段构建并在 `go build` 中采用 `-trimpath -ldflags="-s -w"`（去除 `-a` 以复用标准库构建缓存并产出精简可复现的静态二进制）。

## 发布流程

推送 `v*` 标签或手动触发 `.github/workflows/release.yml`（`workflow_dispatch` 仅限 `main` 分支）会执行：

1. 使用 `ko` 构建并推送多架构容器镜像 `ghcr.io/scclabs/workspace:<version>`（`linux/amd64`、`linux/arm64`）。
2. 校验、打包并推送 Helm Chart 至 `oci://ghcr.io/scclabs/charts/workspace:<version>`。
3. 标签推送时构建多平台 `kubectl-ws` 二进制（`linux/amd64`、`linux/arm64`、`darwin/amd64`、`darwin/arm64`）与 `checksums.txt` 并上传 GitHub Release。

发布新版本前请同步更新 `charts/workspace/Chart.yaml` 中的 `version` 与 `appVersion`。
