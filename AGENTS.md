# workspace - AI Agent Guide

This repository is a Kubebuilder project with three controllers (`Workspace`, `ResourcePool`, and `InstanceType`) plus optional Pod/PVC admission webhooks (`--enable-webhook`).

## Project Structure

```
cmd/main.go                    Manager entry (registers controllers & optional webhooks)
api/v1alpha1/*_types.go        Workspace, ResourcePool, InstanceType CRD schemas
api/v1alpha1/zz_generated.*    Auto-generated (DO NOT EDIT)
internal/controller/*          Workspace, ResourcePool, and InstanceType reconcilers
internal/controller/testdata/  CRDs loaded by envtest (Kueue)
internal/webhook/*             Optional InstanceType PodMutator & QuotaGuardValidator
pkg/platform/                  Platform ConfigMap loader
pkg/naming/                    Workspace, namespace, and queue naming
pkg/instancetype/              InstanceType capacity & Pod request helpers
pkg/resourcepool/              Physical pool assignment, launchable counts & transfer guards
pkg/kf/, pkg/sandbox/          Kueue, Cilium, Kubeflow Trainer, agent-sandbox GVKs
config/crd/bases/*             Generated CRDs (DO NOT EDIT)
config/rbac/role.yaml          Generated RBAC (DO NOT EDIT)
charts/workspace/                  Helm chart
```

## Critical Rules

- Never edit auto-generated files (`config/crd/bases/*.yaml`, `config/rbac/role.yaml`, `**/zz_generated.*.go`).
- Run `make manifests generate` after editing `*_types.go` or RBAC markers, and sync wrapped CRDs/RBAC into `charts/workspace/templates/`.
- Keep `logcheck` logging conventions: start with a capital letter, no trailing period, name the object type, balanced key-value pairs.
- Use `slices` instead of `sort` (`depguard` forbids `sort`).

## Verification

```bash
make manifests generate fmt vet
make lint
make test
make helm-lint
```
