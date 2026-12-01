# workspace — 开发与 Agent 指南

本仓库基于 Kubebuilder 构建，包含四个核心控制器（`Workspace`、`ResourcePool`、`CohortProjection`、`NodeHardwareProbe`；`InstanceType` 由 NodeHardwareProbe 按节点硬件自动生成，没有独立控制器）以及可选的 Pod/PVC 准入 Webhook（`--enable-webhook`）。

## 目录结构

```
cmd/main.go                    Manager 入口（注册控制器与可选 Webhook）
api/v1alpha1/*_types.go        Workspace、ResourcePool、InstanceType CRD Schema
api/v1alpha1/zz_generated.*    自动生成文件（严禁手动编辑）
internal/controller/*          Workspace、ResourcePool、CohortProjection、NodeHardwareProbe 调谐器
internal/controller/testdata/  envtest 加载的依赖 CRD（如 Kueue）
internal/webhook/*             可选 InstanceType PodMutator 与 QuotaGuardValidator
pkg/platform/                  平台 ConfigMap（workspace-platform）加载器
pkg/naming/                    Workspace、命名空间、标签、污点与队列命名规则
pkg/instancetype/              节点硬件识别、InstanceType 切片推导与规格校验
pkg/resourcepool/              Cron 解析、Tidal 潮汐状态机、节点污点权属与槽位统计
pkg/capacity/                  N+1 热备安全不变量、根 Cohort 投影与 Kueue 队列瀑布流推导
pkg/kf/                        Kueue（v1beta2/v1beta1）与 Cilium unstructured 构造及探测
pkg/metrics/                   Prometheus 指标注册与观测
config/crd/bases/*             生成的 CRD 清单（严禁手动编辑）
config/rbac/role.yaml          生成的 RBAC 清单（严禁手动编辑）
charts/workspace/              Helm Chart
```

## 核心开发规则

- 严禁手动编辑自动生成文件（`config/crd/bases/*.yaml`、`config/rbac/role.yaml`、`**/zz_generated.*.go`）。
- 修改 `*_types.go` 或 RBAC 注解标记后，必须执行 `make manifests generate`，并将更新后的 CRD/RBAC 同步至 `charts/workspace/templates/`。
- 严格遵循 `logcheck` 日志规范：首字母大写、结尾不加句号、明确指明对象类型、键值对成对平衡。
- 使用标准库 `slices` 替代 `sort`（`depguard` 规则禁止导入 `sort`）。

## 校验命令

```bash
make manifests generate fmt vet
make lint
make test
make helm-lint
```
