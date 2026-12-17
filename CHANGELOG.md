# Changelog

All notable changes to `workspace` are documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

### Breaking Changes
- **Adopted Namespaces are no longer security exemptions**: `adoptExistingNamespace: true` used to flip three defaults off at once — no `workspace.scclabs.dev/security-policy=enforce` label (so the tenant zero-trust admission policies, which bind by that `namespaceSelector`, never applied), usually no `webhook-mutate=true`, and no Pod Security Admission labels. A "lossless" adoption therefore silently removed the namespace from every admission layer and left it on the cluster default PSA level (often `privileged`). An adopted Namespace now follows the same rules as a managed one: the VAP layer follows `spec.enforceSecurityPolicy`, whose default is `true` for adopted and managed Namespaces alike, and `webhook-mutate` follows the managed decision, its other triggers unchanged (a Workspace that declares `spec.compute`, an egress proxy profile, CSI masks or a registry still sets it). Pod Security is projected key by key: every `pod-security.kubernetes.io/*` level the Namespace does not declare itself gets the platform `podSecurity` value (default `baseline`), and a level it does declare is kept verbatim — so an adopted Namespace can never end up without an `enforce` (rejecting) level the way it did before, not even when it declares only an advisory `audit`/`warn` level or an unrelated key under that prefix. **Upgrade impact**: the projected labels are reconciled on the next full reconcile, which a controller restart (an upgrade) triggers on its own, so existing adopted Workspaces are tightened on the first reconcile after upgrade — brownfield workloads that cannot yet meet the tenant admission policies (privileged/hostPath/hostNetwork Pods, native `resources` without the instance-type label, etc.) may fail with `403` on their next rollout or restart. Note that with the namespace stage's digest short-circuit, an out-of-band edit that only removes a projected label is not repaired until a spec/config change or a restart. The escape hatch is unchanged but explicit and cluster-admin only: set `spec.enforceSecurityPolicy: false` on that Workspace (`adopt-scope-policy` VAP rejects it for Tier 1 platform managers), which also stops projecting the PSA levels — a level the namespace declares itself is kept, and one only the operator had projected returns to the cluster default PSA level when the operator releases those fields (server-side apply ownership), i.e. its pre-adoption state. `syncSharedResources` is the one adoption default that is still off, and `instanceTypePolicy` still projects `Optional` for an adopted Namespace that declares nothing. See `docs/security.md` and `docs/operations.md`. `syncSharedResources` is the one adoption default that is still off, and `instanceTypePolicy` still projects `Optional` for an adopted Namespace that declares nothing. See `docs/security.md` and `docs/operations.md`.
- **Interactive Pod access now defaults to off**: `rbac.allowMemberPodExec` defaulted to `true`, so every default install granted `project-member-edit` `pods/exec`, `pods/attach`, and `pods/portforward` (`get`/`create`) on all Pods in the namespace — including platform-injected sidecars, shared-resource sync containers, and other tenants' processes. The same grant reached the Tier 2 default `--role runner` (`workspace-external-runner`) through the documented inheritance of `rbac.allowRunnerPodExec`. The default is now `false`, and an unwritten or `null` value no longer reads as "allow" (`workspace-edit` now tests the value for truthiness instead of `!= false`, and the runner fallback moved from `true` to `false`). Clusters that intend interactive shell/tunnel access must opt in explicitly with `--set rbac.allowMemberPodExec=true` (members) and/or `--set rbac.allowRunnerPodExec=true` (Tier 2 runner kubeconfigs); `kubectl exec`/`attach`/`portforward` otherwise return 403 after upgrade. The grant is namespace-wide and cannot be narrowed to specific Pods, so leave it off in shared multi-tenant namespaces and use SSH instead.
- **InstanceType policy now defaults to `Strict`**: An omitted `instanceTypes.defaultPolicy`, an absent `Workspace.spec.compute.instanceTypePolicy`, and an unlabeled namespace all previously resolved to `Optional`, which silently switched InstanceType enforcement off — Pods kept native `resources` (including raw container-level GPU requests that bypass the catalog and GPU accounting) with `optionalGuardrails` as the only limit. All three now resolve to `Strict`; the permissive path remains but must be written out explicitly in one of three places: platform `platform.config.instanceTypes.defaultPolicy: Optional`, the `workspace.scclabs.dev/instance-type-policy=Optional` namespace label, or `Workspace.spec.compute.instanceTypePolicy: Optional`. Existing `Optional` tenants therefore need one explicit declaration after upgrade. Namespaces adopted via `adoptExistingNamespace: true` without an explicit policy keep projecting `Optional` (brownfield escape hatch, see `docs/security.md`).

### Security
- **Documented residual — member Secret reads stay unscoped**: `project-member-admin` keeps full `secrets` verbs for tenant-owned credentials, and neither RBAC (exact `resourceNames` only) nor the `secret-policy` VAP (no `GET`/`LIST` operations, no response filtering) can narrow *reads*. `secret-policy` therefore only blocks writes/deletes against platform-managed Secrets; deployments with `platform.config.sharedResources.secrets` or `registry.enabled=true` still deliver shared/Harbor credentials into tenant namespaces where any principal holding `secrets` read can read them. Narrowing this requires not delivering long-lived credentials to tenant namespaces; the constraint is recorded in `docs/security.md`.

## [0.27.0] - 2026-12-16

### Breaking Changes
- **Training integration migration (#80)**: Migrated the legacy `trainjob` integration toggle to `integrations.training` (`training.scclabs.dev`), updating Helm presets, RBAC aggregation rules, and consistency gates.

### Added
- **Automated Live & Kind E2E Test Suite (#84)**: Added a full 20-spec Ginkgo/Gomega E2E suite (`make test-e2e-live` + Kind compatibility) covering control-plane health and authenticated metrics (`401`/`403`/`200`), Workspace/WorkspaceTemplate/adoption/expiry lifecycle, three-tier Kueue queues & department cohorts, Cilium egress modes & proxy injection, Webhook/VAP zero-trust enforcement, Harbor registry provisioning/rotation/conflict, Tier 1 & Tier 2 RBAC + `pkg/access` SDK + `kubectl-ws` CLI contracts, concurrency/409 conflicts, dependency timeout/circuit-breaker recovery, live shard/leader/webhook HA restarts, stuck finalizers, and zero-orphan verification.
- **Zero-Downtime Webhook Graceful Shutdown (#84)**: Added `--webhook-shutdown-delay` (default `5s`) in `cmd/main.go`, failing `/readyz` immediately on `SIGTERM`/`SIGINT` while continuing to serve `:9443` during EndpointSlice propagation, and raised dedicated webhook `terminationGracePeriodSeconds` to at least `20s`.
- **Platform Config Reader Role (#83)**: Added release-namespace `Role/workspace-platform-config-reader` and bindings for Tier 1 platform managers (`kubectl-ws`).

### Fixed
- **Stale Managed `ResourceFlavor` GC & `Topology` Unblocking (#84)**: `CohortProjectionReconciler` now prunes stale operator-managed `ResourceFlavor`s before `Topology` objects, preventing deleted `ResourcePool`s from leaking flavors or wedging Kueue `Topology` objects in `Terminating` (`kueue.x-k8s.io/resource-in-use`).
- **Terminating Namespace Handling (#84)**: `WorkspaceReconciler` detects `!Namespace.DeletionTimestamp.IsZero()` across all namespace paths and waits cleanly in `Phase=Pending` (`NamespaceReady/Ready=False`, reason `NamespaceTerminating`) instead of emitting 403 create errors when recreating a Workspace before old Namespace termination finishes.
- **`NamespaceConflict` Condition Consistency (#84)**: `WorkspaceReconciler` now sets both `NamespaceReady=False` and `Ready=False` with reason `NamespaceConflict`.
- **Webhook & VAP Security Hardening (#81, #83)**:
  - Extracted and validated `JobSet`/`TrainingRuntime` `replicatedJobs[].template.metadata` for GPU/RDMA quotas and fixed `crd-workload-policy` CEL null-`spec`, `specUnchanged`, `runtimePatches`, and pre-existing Kueue toleration handling on UPDATE.
  - Rejected `workspace.scclabs.dev/instance-type` spoofing in TrainJob `spec.podTemplateOverrides` and `spec.runtimePatches`.
  - Extended `/scale` SEC-07 protected marker checks to `LeaderWorkerSet`; made generic `ephemeral` volume CSI config masking fail closed; stripped forged `workspace.scclabs.dev/shard` on Workspace CREATE; fixed Pod `NVIDIA_VISIBLE_DEVICES` void stripping and default queue selection.
- **Namespace Patch Safety & Modular Wiring (#79, #81, #83)**:
  - Switched `patchNamespaceLabelsAndAnnotations` and `cleanupRetainedNamespace` to key-level `MergePatch` so unrelated server-side Namespace annotations are preserved under cache transforms.
  - Memoized optional CRD/API discovery (`OptionalAPIDiscoveryForGroupVersions`), skipped informers for unserved optional CRDs, gated Kueue as a single atomic set, and hardened `CoreWorkspaceDisabled`, sharding caches/indexes, and `$runsShardLabeler` RBAC.
- **Capacity Isolation, Accounting & Concurrency (#83)**:
  - Isolated all tainted `ResourcePool`s, propagated `owningPool.Spec.NodeSelector`, exported/serialized `PoolFamilies` in `HardwareCatalogSnapshot`, initialized `WorkloadAccountingReconciler.startedAt` upon leader election, and closed `NodeAccountingStore` / `ClusterTopologyIndex` resync races.
- **Harbor, Identity Sync & Cilium Network Policies (#83)**:
  - Fixed Harbor half-open circuit-breaker wedge and counted non-canceled read errors; verified Namespace ownership and Secret `Type`/payload drift in `WorkspaceRegistryReconciler`.
  - Hardened Tier 2 SA revoke/freeze scope, adopted Workspace CSI mask reconciliation, standalone namespace shard rebalancing, and Cilium/native NetworkPolicy nested port-scoped complement math and `/0` CIDR handling.
- **CLI, Access SDK & Template Merge (#83)**:
  - Blocked silent re-grant on suspended Tier 1/2 accounts, made expiration timestamp parsing fail closed, enforced expired/frozen checks on kubeconfig issuance and `access exec`, preserved CEL cross-field invariants in `internal/template/merge.go`, and added 403 ConfigMap fallback in diagnostics.

### Documentation
- Clarified that omitting `spec.network` disables cross-workspace isolation (#82).
- Documented `--webhook-shutdown-delay` in `docs/deployment.md` (#84) and aligned Gate 8 `training` integration docs (#83).

### Upgrade Notes
- **Helm Chart**: `oci://ghcr.io/scclabs/charts/workspace:0.27.0`
- **Container Image**: `ghcr.io/scclabs/workspace:0.27.0` (`linux/amd64`, `linux/arm64`, with SPDX SBOM)
- **CLI**: `kubectl-ws` v0.27.0 binaries and `checksums.txt` attached to the GitHub Release.
- If migrating from `integrations.trainjob`, switch your Helm values to `integrations.training`.

## [0.26.0] - 2026-12-16
- Previous release baseline. See [GitHub Release v0.26.0](https://github.com/scclabs/workspace/releases/tag/v0.26.0) for full notes.

[0.27.0]: https://github.com/scclabs/workspace/compare/v0.26.0...v0.27.0
[0.26.0]: https://github.com/scclabs/workspace/releases/tag/v0.26.0
