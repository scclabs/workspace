# workspace — 开发与 Agent 指南

本仓库基于 Kubebuilder 构建，包含三个核心控制器（`Workspace`、`ResourcePool`、`InstanceType`）以及可选的 Pod/PVC 准入 Webhook（`--enable-webhook`）。

## 目录结构

```
cmd/main.go                    Manager 入口（注册控制器与可选 Webhook）
api/v1alpha1/*_types.go        Workspace、ResourcePool、InstanceType CRD Schema
api/v1alpha1/zz_generated.*    自动生成文件（严禁手动编辑）
internal/controller/*          Workspace、ResourcePool、InstanceType 调谐器
internal/controller/testdata/  envtest 加载的依赖 CRD（如 Kueue）
internal/webhook/*             可选 InstanceType PodMutator 与 QuotaGuardValidator
pkg/platform/                  平台 ConfigMap（workspace-platform）加载器
pkg/naming/                    Workspace、命名空间与队列命名规则
pkg/instancetype/              InstanceType 容量与 Pod 资源请求辅助函数
pkg/resourcepool/              物理资源池节点分配、可启动数量统计与节点迁移守卫
pkg/kf/, pkg/sandbox/          Kueue、Cilium、Kubeflow Trainer、agent-sandbox GVK 定义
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
