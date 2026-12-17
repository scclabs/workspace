# Changelog

All notable changes to `workspace` are documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

### Breaking Changes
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
