# workspace

`workspace` 是面向多租户 GPU/AI 集群的 Kubernetes Operator，将声明式 `Workspace` 自定义资源转化为隔离的多租户运行环境：自动维护 1:1（或带前缀的）命名空间、`ResourceQuota`、`LimitRange`、`CiliumNetworkPolicy` / `NetworkPolicy` 网络隔离、Kueue 队列（`ClusterQueue`、`LocalQueue`、`ResourceFlavor`、`Cohort`）、共享 RWX 存储卷及公共数据集挂载映射。

## 控制器与 Webhook

- **WorkspaceReconciler**：调谐集群作用域的 `Workspace`（`workspace.scclabs.dev/v1alpha1`，简称 `ws`）资源，负责创建与管理租户命名空间、配额控制（含 `spec.suspend` 冻结）、网络策略（`AllowAll`、`Allowlist`、`Blocklist`、`DenyAll`，优先使用 `CiliumNetworkPolicy`，缺失时自动回退标准 `NetworkPolicy`）以及 Kueue 队列（兼容 `v1beta2` 与 `v1beta1`）。
- **ResourcePoolReconciler**：将节点划分至 `Exclusive` / `Shared` 算力池（`shortName=rp`），强制执行空闲节点迁移守卫，并映射生成池作用域的 Kueue `ResourceFlavor` 与 `WorkloadPriorityClass`。
- **InstanceTypeReconciler**：依据集群节点规格与在途 Pod 占用动态推导 `InstanceType`（`shortName=it`）实例目录与实时可用余量。
- **可选准入 Webhook**（`--enable-webhook`）：依据 `workspace.scclabs.dev/instance-type` 自动填充 Pod 资源请求、节点选择器、`/dev/shm` 与队列配置，并校验 `Workspace.spec.suspend`、`spec.resourcePools` 及 `spec.storagePools`。

## 开发与校验

```bash
make manifests generate fmt vet
make lint
make test
make helm-lint
```
