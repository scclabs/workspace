# 观测、运维与排查

## Prometheus 指标

metrics 服务默认 `:8443` HTTPS 并要求鉴权（`--metrics-secure`）：

| 指标 | 说明 |
| --- | --- |
| `workspace_resourcepool_gpu_total` / `_allocated` / `_free` | 池容量统计 |
| `workspace_resourcepool_gpu_reclaimable_spot` | 可回收 Spot 卡数 |
| `workspace_resourcepool_gpu_hot_spare` | N+1 热备卡数 |
| `workspace_compute_guaranteed_gpus` | 租户保底卡数 |
| `workspace_ready` | Workspace 就绪状态 |

## 常用检查命令

```bash
kubectl -n workspace-system get deploy,pod
kubectl get crd | grep workspace.scclabs.dev
kubectl get it,rp,ws
kubectl get nsnet,nsquota,nsqueue,nsacc
kubectl get nsreg,nsobs -A
kubectl get priorityclass | grep kp-
kubectl get resourceflavors.kueue.x-k8s.io,cohorts.kueue.x-k8s.io
kubectl get clusterqueue,localqueue -A
kubectl get ws team-llm -o jsonpath='{.status}' | jq .
kubectl get rp elastic-5090-rdma -o yaml
kubectl get nodes -o custom-columns=\
NAME:.metadata.name,\
GPU:.metadata.labels.workspace\\.scclabs\\.dev/gpu-model,\
RDMA:.metadata.labels.workspace\\.scclabs\\.dev/rdma,\
PROV:.metadata.labels.workspace\\.scclabs\\.dev/provisioning,\
AUTOPOOL:.metadata.labels.workspace\\.scclabs\\.dev/auto-pool
```

## 升级说明（0.22.0 → 0.23.0）

- **移除内置潮汐状态机与 `iaas-spot` 池分层**：`ResourcePool` 移除 `provisioning`、`tidal`、`iaasSpot` 字段，节点上下线/排空交由外部潮汐系统控制；Kueue `ResourceFlavor` 统一收敛为单层 `<family>`（如 `5090-rdma`、`cpu`）。升级前若存在旧 `tidal`/`iaas-spot` `ResourcePool`，请先迁移为标准硬件池。
- **独立 `NamespaceQueue` 与 Composite `Workspace`**：`Workspace` 自动以 `OwnerReference` 下发同名 `NamespaceNetwork`、`NamespaceQuota`、`NamespaceQueue` 子 CR，并将现有 `<ns>-ondemand`/`<ns>-spot` `ClusterQueue` 平滑移交 `NamespaceQueue` 管理，运行中负载与 `LocalQueue` 零中断。
- **潮汐集群纯 `spot` 默认队列**：在 `workspace-platform` 设置 `compute.defaultOndemandEnabled: false` 与 `compute.defaultQueue: spot`（或在单租户 CR 设置 `ondemandEnabled: false, defaultQueue: spot`），即可关闭按需队列并让用户缺省提交自动落入 `spot`。

## 常见问题排查

| 现象 | 检查 |
| --- | --- |
| `Ready=False (NamespaceConflict)` | 目标 Namespace 已存在且 `workspace.scclabs.dev/name` 不是该 Workspace；如需无损纳管存量 NS，创建时需由集群管理员设置 `spec.adoptExistingNamespace: true` |
| `Ready=False (ReservedNamespace)` | 模块化 CRD 指向了 `default`、`kube-*` 或平台/身份保留 Namespace |
| `Ready=False (AccessNotEnabled)` | `NamespaceAccess` 目标存量 NS 缺少 `workspace.scclabs.dev/access-enabled=true` 标签 |
| `Ready=False (ManagedByWorkspace)` | 目标 NS 已由 `Workspace` 全量托管，与独立 `NamespaceNetwork` / `NamespaceQuota` / `NamespaceRegistry` 互斥 |
| `Ready=False` 且提示 `resource pool ... does not exist` | `spec.resourcePools` 引用了不存在的池 |
| `QueuesProjected=False (KueueNotInstalled` / `Disabled)` | 集群缺少 Kueue `v1beta2`，或关闭了 Kueue / ResourcePool（如 `profile=basic` 或 `--enable-kueue=false`） |
| `NetworkIsolationReady` 为 `DegradedNoCilium` | 配置了 `egressAllowDomains` 但集群未安装 Cilium CRD |
| Pod 被 Webhook 拒绝 | `InstanceType` 不存在，或在非 RDMA 规格上声明 `rdma=true`，或违反 `Optional` 护栏 |
| DevBox 创建被拒 | 缺少 `instance-type` 或 `queue-name` 标签，或 `Strict` 模式下手填 `spec.resources`（见 [安全与接入](./security.md)） |
| `RegistryConflict` / `Conflict` | Harbor 同名项目归属其他 Workspace/集群；按 [部署指南](./deployment.md) 接管或改名 |
| Pod 因 `exec format error` 崩溃 | 镜像架构不对，需 `linux/amd64`（或对应节点架构） |
| `Ready=False (ChildConflict)` | `Workspace`（未设 `adoptExistingNamespace=true`）遇到同名独立 `NamespaceNetwork`/`NamespaceQuota`/`NamespaceQueue` 子 CR，拒绝覆盖 |
