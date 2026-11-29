# workspace

A Kubernetes operator that turns a `Workspace` custom resource into an isolated multi-tenant environment: a 1:1 (or prefixed) namespace with a `ResourceQuota`, `LimitRange`, `CiliumNetworkPolicy` / `NetworkPolicy` isolation, Kueue queues (`ClusterQueue`, `LocalQueue`, `ResourceFlavor`, `Cohort`), shared RWX storage, and public dataset descriptors.

## Controllers & Webhooks

- **WorkspaceReconciler**: Reconciles cluster-scoped `Workspace` (`workspace.scclabs.dev/v1alpha1`, `shortName=ws`) resources into namespaces, quotas (including `spec.suspend` freeze), network isolation (`AllowAll`, `Allowlist`, `Blocklist`, `DenyAll`, preferring `CiliumNetworkPolicy` when available and falling back to standard `NetworkPolicy`), and Kueue queues (`v1beta2` with `v1beta1` fallback).
- **ResourcePoolReconciler**: Assigns nodes to `Exclusive` / `Shared` pools (`shortName=rp`), enforces idle-node transfer guards, and projects pool-scoped Kueue `ResourceFlavor` and `WorkloadPriorityClass` objects.
- **InstanceTypeReconciler**: Derives `InstanceType` (`shortName=it`) catalogue entries and real-time availability from cluster nodes and pods.
- **Optional Admission Webhooks** (`--enable-webhook`): Defaults Pod resources/selectors/`/dev/shm`/queue from `workspace.scclabs.dev/instance-type` and enforces `Workspace.spec.suspend`, `spec.resourcePools`, and `spec.storagePools`.

## Development

```bash
make manifests generate fmt vet
make lint
make test
make helm-lint
```
