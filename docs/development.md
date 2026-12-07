# 开发、校验与发布

## 目录结构

```text
cmd/main.go                    Manager 入口：flag、缓存、模块化控制器与可选 Webhook 注册
cmd/kubectl-ws/                分级 Kubeconfig、容量观测、诊断与生命周期管理 CLI（kubectl ws 插件）
api/v1alpha1/*_types.go        CRD Schema（Workspace、ResourcePool、InstanceType、6 个 Namespace*）
internal/controller/           控制器实现（含 Composite Workspace、Cohort/TAS、Namespace*）及 envtest 集成测试
internal/identity/             Tier 1/2 ServiceAccount、RoleBinding 与 UID 轮换吊销逻辑
internal/webhook/              可选 PodMutator 与 WorkloadMutator（基于 Namespace 标签零 CRD 查询，含多厂商 GPU/受控 MIG/max-exec-time）
pkg/platform/                  平台 ConfigMap 解析与缓存（含 sharedResources、gpu、defaultTopologyLevels、dual-stack CIDR）
pkg/naming/                    Workspace、队列、标签、污点、Topology、Cohort 与 Flavor 命名
pkg/instancetype/              多厂商节点硬件识别、切片推导与规格校验
pkg/resourcepool/              节点归池选择与污点集合计算
pkg/capacity/                  N+1 不变量、根 Cohort 与队列配额推导
pkg/kf/                        Kueue（v1beta2，含 Topology/Cohort/FairSharing）与 Cilium unstructured 构造
pkg/harbor/                    Harbor v2 API 客户端
pkg/registry/                  镜像仓库提供商抽象接口
pkg/metrics/                   Prometheus 指标（资源池、Cohort、队列 Showback、Harbor Robot、Webhook、模块化就绪）
config/                        kustomize 清单（CRD、RBAC、manager、samples）
charts/workspace/              Helm Chart（templates/crd/ 为生成物副本；含 VAP 与可选 PrometheusRule）
test/chart/                    Helm Chart 渲染与最小 RBAC 单测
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
make build-cli     # 构建 bin/kubectl-ws（支持 version / completion / capacity / status / doctor / suspend / resume / access / platform）
```

`make test` 会通过 `setup-envtest` 下载与 `k8s.io/api` 版本匹配的二进制；无法联网时可用 `go test ./...` 跳过 envtest 套件。

## 发布流程

推送 `v*` 标签或手动触发 `.github/workflows/release.yml`（`workflow_dispatch` 仅限 `main` 分支）会执行：

1. 使用 `ko` 构建并推送多架构容器镜像 `ghcr.io/scclabs/workspace:<version>`（`linux/amd64`、`linux/arm64`）。
2. 校验、打包并推送 Helm Chart 至 `oci://ghcr.io/scclabs/charts/workspace:<version>`。
3. 标签推送时构建多平台 `kubectl-ws` 二进制（`linux/amd64`、`linux/arm64`、`darwin/amd64`、`darwin/arm64`）与 `checksums.txt` 并上传 GitHub Release。

发布新版本前请同步更新 `charts/workspace/Chart.yaml` 中的 `version` 与 `appVersion`。
