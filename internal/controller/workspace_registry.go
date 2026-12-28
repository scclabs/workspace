/*
Copyright 2026.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package controller

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"strconv"
	"strings"
	"sync"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/tools/events"
	"k8s.io/client-go/util/retry"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/builder"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	logf "sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/predicate"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	v1 "github.com/scclabs/workspace/api/v1alpha1"
	"github.com/scclabs/workspace/internal/integration/harbor"
	"github.com/scclabs/workspace/internal/metrics"
	"github.com/scclabs/workspace/internal/platformloader"
	"github.com/scclabs/workspace/pkg/naming"
	"github.com/scclabs/workspace/pkg/platform"
)

const (
	minRobotRotateRequeue      = time.Minute
	registryConflictRetry      = 5 * time.Minute
	registryCircuitOpenRetry   = 30 * time.Second
	registryDriftSyncBase      = 24 * time.Hour
	defaultRegistryOpTimeout   = 15 * time.Second
	defaultRegistryConcurrency = 4
	maxRobotBaseNameLen        = 50
	maxRotationJitter          = time.Hour

	robotSlotA       = "a"
	robotSlotB       = "b"
	harborKindProj   = "project"
	harborResRepo    = "repository"
	harborActionPull = "pull"

	registryPhaseReady    = "Ready"
	registryPhasePending  = "Pending"
	registryPhaseConflict = "Conflict"
	registryPhaseError    = "Error"
	registryPhaseDisabled = "Disabled"

	reasonReservedProjectName = "ReservedProjectName"
	reasonProjectConflict     = "ProjectConflict"
	reasonProjectImmutable    = "ProjectImmutable"
	reasonRegistryError       = "RegistryError"
	reasonWaitingForDefaultSA = "WaitingForDefaultSA"
	reasonWaitingForNamespace = "WaitingForNamespace"
)

var reservedHarborProjects = map[string]struct{}{
	"library":             {},
	defaultServiceAccount: {},
	"kube-system":         {},
	"kube-public":         {},
	"kube-node-lease":     {},
}

var legacyRobotAnnotationKeys = []string{
	naming.LegacyAnnotationRobotSlot,
	naming.LegacyAnnotationRobotName,
	naming.LegacyAnnotationRobotID,
	naming.LegacyAnnotationRobotExpiresAt,
	naming.LegacyAnnotationRobotPrevID,
	naming.LegacyAnnotationRobotPrevRetireAt,
}

var errUnmanagedPullSecret = errors.New("registry pull Secret already exists and is not managed by Workspace")

type robotTTLEntry struct {
	robotID int64
	ttl     time.Duration
}

// WorkspaceRegistryReconciler is an independent, asynchronous controller that
// provisions Harbor v2 projects, governance policies, and dual-slot rotating
// pull robot Secrets for Workspaces. Running on its own workqueue with bounded
// concurrency, rate limiting, and circuit breaking ensures Harbor latency or
// outages never block core WorkspaceReconciler stages (PERF-03).
type WorkspaceRegistryReconciler struct {
	client.Client
	APIReader               client.Reader
	Config                  *platformloader.Loader
	Recorder                events.EventRecorder
	Harbor                  harbor.Provider
	PullSecretName          string
	AdoptLegacySecret       bool
	MaxConcurrentReconciles int
	OperationTimeout        time.Duration
	ShardID                 int
	ShardCount              int
	Now                     func() time.Time

	stateMu        sync.Mutex
	lastHarborSync map[string]time.Time
	robotTTL       map[string]robotTTLEntry
}

func (r *WorkspaceRegistryReconciler) getLastHarborSync(wsName string) (time.Time, bool) {
	r.stateMu.Lock()
	defer r.stateMu.Unlock()
	t, ok := r.lastHarborSync[wsName]
	return t, ok
}

func (r *WorkspaceRegistryReconciler) setLastHarborSync(wsName string, t time.Time) {
	r.stateMu.Lock()
	defer r.stateMu.Unlock()
	if r.lastHarborSync == nil {
		r.lastHarborSync = map[string]time.Time{}
	}
	r.lastHarborSync[wsName] = t
}

func (r *WorkspaceRegistryReconciler) getObservedRobotTTL(wsName string, robotID int64) time.Duration {
	if robotID <= 0 {
		return 0
	}
	r.stateMu.Lock()
	defer r.stateMu.Unlock()
	if entry, ok := r.robotTTL[wsName]; ok && entry.robotID == robotID {
		return entry.ttl
	}
	return 0
}

func (r *WorkspaceRegistryReconciler) recordObservedRobotTTL(wsName string, robotID int64, ttl time.Duration) {
	if robotID <= 0 || ttl <= 0 {
		return
	}
	r.stateMu.Lock()
	defer r.stateMu.Unlock()
	if r.robotTTL == nil {
		r.robotTTL = map[string]robotTTLEntry{}
	}
	r.robotTTL[wsName] = robotTTLEntry{robotID: robotID, ttl: ttl}
}

func (r *WorkspaceRegistryReconciler) clearRuntimeState(wsName string) {
	r.stateMu.Lock()
	defer r.stateMu.Unlock()
	delete(r.lastHarborSync, wsName)
	delete(r.robotTTL, wsName)
}

// getPullSecret reads a pull Secret from cache first and falls back to the
// uncached APIReader on NotFound so unmanaged Secrets and legacy imgbuild
// Secrets hidden from the managed-by=workspace cache filter are always visible (BUG-08).
func (r *WorkspaceRegistryReconciler) getPullSecret(ctx context.Context, key types.NamespacedName) (*corev1.Secret, bool, error) {
	sec := &corev1.Secret{}
	err := r.Get(ctx, key, sec)
	if err == nil {
		return sec, true, nil
	}
	if !apierrors.IsNotFound(err) {
		return nil, false, err
	}
	if r.APIReader != nil {
		sec = &corev1.Secret{}
		err = r.APIReader.Get(ctx, key, sec)
		if err == nil {
			return sec, true, nil
		}
		if !apierrors.IsNotFound(err) {
			return nil, false, err
		}
	}
	return nil, false, nil
}

func (r *WorkspaceRegistryReconciler) now() time.Time {
	if r.Now != nil {
		return r.Now().UTC()
	}
	return time.Now().UTC()
}

func (r *WorkspaceRegistryReconciler) pullSecretName() string {
	if s := strings.TrimSpace(r.PullSecretName); s != "" {
		return s
	}
	if !harbor.IsNil(r.Harbor) {
		if s := strings.TrimSpace(r.Harbor.Config().PullSecretName); s != "" {
			return s
		}
	}
	return naming.DefaultRegistryPullSecretName
}

func (r *WorkspaceRegistryReconciler) adoptLegacySecret() bool {
	if r.AdoptLegacySecret {
		return true
	}
	if !harbor.IsNil(r.Harbor) {
		return r.Harbor.Config().AdoptLegacySecret
	}
	return false
}

func (r *WorkspaceRegistryReconciler) operationTimeout() time.Duration {
	if r.OperationTimeout > 0 {
		return r.OperationTimeout
	}
	if !harbor.IsNil(r.Harbor) && r.Harbor.Config().OperationTimeout > 0 {
		return r.Harbor.Config().OperationTimeout
	}
	return defaultRegistryOpTimeout
}

func (r *WorkspaceRegistryReconciler) apiReader() client.Reader {
	if r.APIReader != nil {
		return r.APIReader
	}
	return r.Client
}

func (r *WorkspaceRegistryReconciler) workspaceLabels(ws *v1.Workspace) map[string]string {
	lbls := map[string]string{
		naming.LabelManagedBy:      naming.ManagedBy,
		naming.LabelWorkspace:      ws.Name,
		naming.LabelPlatformSecret: valueTrue,
	}
	if shardVal := ShardLabelValue(ws.Name, r.ShardCount); shardVal != "" {
		lbls[naming.LabelShard] = shardVal
	}
	return lbls
}

func (r *WorkspaceRegistryReconciler) platformConfig(ctx context.Context) (*platform.Config, error) {
	if r.Config != nil {
		return r.Config.Get(ctx)
	}
	return platform.Parse(nil)
}

// Reconcile asynchronously synchronizes Harbor project, policies, pull robot
// credentials, and ServiceAccount attachment for one Workspace.
func (r *WorkspaceRegistryReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	if harbor.IsNil(r.Harbor) {
		return ctrl.Result{}, nil
	}
	ws := &v1.Workspace{}
	if err := r.Get(ctx, req.NamespacedName, ws); err != nil {
		if apierrors.IsNotFound(err) {
			r.clearRuntimeState(req.Name)
			metrics.DeleteRegistry(req.Name)
			return ctrl.Result{}, nil
		}
		return ctrl.Result{}, err
	}
	if r.ShardCount > 1 && !ShardFor(ws.Name, r.ShardID, r.ShardCount) {
		return ctrl.Result{}, nil
	}

	opCtx, cancel := context.WithTimeout(ctx, r.operationTimeout())
	defer cancel()

	cfg, err := r.platformConfig(opCtx)
	if err != nil {
		return ctrl.Result{}, err
	}
	ns := targetNamespace(ws, cfg)

	if !ws.DeletionTimestamp.IsZero() {
		return r.handleDeletion(opCtx, ws, ns)
	}

	orig := ws.DeepCopy()
	if ws.Spec.Registry == nil {
		if err := r.cleanupRegistryResources(opCtx, ws, ns); err != nil {
			return r.handleErrorResult(err)
		}
		r.clearRuntimeState(ws.Name)
		metrics.DeleteRegistry(ws.Name)
		// SEC-04: Preserve ProvisionedProject even when spec.registry is cleared
		// to nil so a two-step nil -> re-enable sequence cannot bypass project
		// immutability and rebind to a different Harbor project.
		var nextRegStatus *v1.WorkspaceRegistryStatus
		if prevProj := preservedProvisionedProject(orig.Status.Registry); prevProj != "" {
			nextRegStatus = &v1.WorkspaceRegistryStatus{
				Phase:              registryPhaseDisabled,
				ProvisionedProject: prevProj,
				Message:            "registry integration disabled via spec.registry removal",
			}
		}
		if err := r.patchRegistryStatus(opCtx, ws.Name, nextRegStatus, nil); err != nil {
			return ctrl.Result{}, err
		}
		if err := r.removeRegistryFinalizer(opCtx, ws); err != nil {
			return ctrl.Result{}, err
		}
		return ctrl.Result{}, nil
	}

	if !ws.Spec.Registry.IsEnabled() {
		if err := r.cleanupRegistryResources(opCtx, ws, ns); err != nil {
			cond := metav1.Condition{
				Type:               v1.ConditionRegistry,
				Status:             metav1.ConditionFalse,
				Reason:             "RevokeFailed",
				Message:            err.Error(),
				ObservedGeneration: ws.Generation,
			}
			_ = r.patchRegistryStatus(opCtx, ws.Name, orig.Status.Registry, &cond)
			metrics.ObserveRegistry(ws.Name, false)
			return r.handleErrorResult(fmt.Errorf("revoke registry pull secret: %w", err))
		}
		msg := "registry integration disabled via spec.registry.enabled"
		st := &v1.WorkspaceRegistryStatus{
			Phase:              registryPhaseDisabled,
			ProvisionedProject: preservedProvisionedProject(orig.Status.Registry),
			Message:            msg,
		}
		cond := metav1.Condition{
			Type:               v1.ConditionRegistry,
			Status:             metav1.ConditionTrue,
			Reason:             reasonDisabled,
			Message:            msg,
			ObservedGeneration: ws.Generation,
		}
		r.clearRuntimeState(ws.Name)
		metrics.DeleteRegistry(ws.Name)
		if err := r.patchRegistryStatus(opCtx, ws.Name, st, &cond); err != nil {
			return ctrl.Result{}, err
		}
		if err := r.removeRegistryFinalizer(opCtx, ws); err != nil {
			return ctrl.Result{}, err
		}
		return ctrl.Result{}, nil
	}

	if err := r.ensureRegistryFinalizer(opCtx, ws); err != nil {
		return ctrl.Result{}, err
	}

	curNS := &corev1.Namespace{}
	if err := r.Get(opCtx, types.NamespacedName{Name: ns}, curNS); err != nil {
		if apierrors.IsNotFound(err) {
			st := preserveRegistryTracking(orig.Status.Registry)
			st.Phase = registryPhasePending
			st.Message = fmt.Sprintf("waiting for Workspace Namespace %s to be created", ns)
			cond := metav1.Condition{
				Type:               v1.ConditionRegistry,
				Status:             metav1.ConditionFalse,
				Reason:             reasonWaitingForNamespace,
				Message:            st.Message,
				ObservedGeneration: ws.Generation,
			}
			metrics.ObserveRegistry(ws.Name, false)
			_ = r.patchRegistryStatus(opCtx, ws.Name, st, &cond)
			return ctrl.Result{RequeueAfter: 2 * time.Second}, nil
		}
		return ctrl.Result{}, err
	}
	if curNS.Labels[naming.LabelWorkspace] != ws.Name {
		st := preserveRegistryTracking(orig.Status.Registry)
		st.Phase = registryPhasePending
		st.Message = fmt.Sprintf("waiting for Namespace %s ownership by Workspace %s", ns, ws.Name)
		cond := metav1.Condition{
			Type:               v1.ConditionRegistry,
			Status:             metav1.ConditionFalse,
			Reason:             reasonWaitingForNamespace,
			Message:            st.Message,
			ObservedGeneration: ws.Generation,
		}
		metrics.ObserveRegistry(ws.Name, false)
		_ = r.patchRegistryStatus(opCtx, ws.Name, st, &cond)
		return ctrl.Result{RequeueAfter: 2 * time.Second}, nil
	}

	if !curNS.DeletionTimestamp.IsZero() {
		st := preserveRegistryTracking(orig.Status.Registry)
		st.Phase = registryPhasePending
		st.Message = fmt.Sprintf("waiting for terminating Namespace %s to finish deletion", ns)
		cond := metav1.Condition{
			Type:               v1.ConditionRegistry,
			Status:             metav1.ConditionFalse,
			Reason:             "NamespaceTerminating",
			Message:            st.Message,
			ObservedGeneration: ws.Generation,
		}
		metrics.ObserveRegistry(ws.Name, false)
		_ = r.patchRegistryStatus(opCtx, ws.Name, st, &cond)
		return ctrl.Result{RequeueAfter: 2 * time.Second}, nil
	}

	ready, requeue, nextStatus, cond, recErr := r.reconcileHarborRegistry(opCtx, ws, orig, curNS, ns)
	if nextStatus != nil || cond != nil {
		if pErr := r.patchRegistryStatus(opCtx, ws.Name, nextStatus, cond); pErr != nil {
			return ctrl.Result{}, pErr
		}
	}
	metrics.ObserveRegistry(ws.Name, ready)
	if recErr != nil {
		return r.handleErrorResult(recErr)
	}
	return ctrl.Result{RequeueAfter: requeue}, nil
}

func (r *WorkspaceRegistryReconciler) handleErrorResult(err error) (ctrl.Result, error) {
	if errors.Is(err, harbor.ErrCircuitOpen) {
		return ctrl.Result{RequeueAfter: registryCircuitOpenRetry}, nil
	}
	return ctrl.Result{}, err
}

func (r *WorkspaceRegistryReconciler) ensureRegistryFinalizer(ctx context.Context, ws *v1.Workspace) error {
	if controllerutil.ContainsFinalizer(ws, naming.FinalizerWorkspaceRegistry) {
		return nil
	}
	return mutateWorkspaceFinalizer(ctx, r.Client, r.apiReader(), ws.Name, naming.FinalizerWorkspaceRegistry, true)
}

func (r *WorkspaceRegistryReconciler) removeRegistryFinalizer(ctx context.Context, ws *v1.Workspace) error {
	if !controllerutil.ContainsFinalizer(ws, naming.FinalizerWorkspaceRegistry) {
		return nil
	}
	return mutateWorkspaceFinalizer(ctx, r.Client, r.apiReader(), ws.Name, naming.FinalizerWorkspaceRegistry, false)
}

func (r *WorkspaceRegistryReconciler) handleDeletion(ctx context.Context, ws *v1.Workspace, ns string) (ctrl.Result, error) {
	if !controllerutil.ContainsFinalizer(ws, naming.FinalizerWorkspaceRegistry) {
		metrics.DeleteRegistry(ws.Name)
		return ctrl.Result{}, nil
	}
	curNS := &corev1.Namespace{}
	nsErr := r.Get(ctx, types.NamespacedName{Name: ns}, curNS)
	if apierrors.IsNotFound(nsErr) && r.APIReader != nil {
		nsErr = r.APIReader.Get(ctx, types.NamespacedName{Name: ns}, curNS)
	}
	if nsErr != nil && !apierrors.IsNotFound(nsErr) {
		return ctrl.Result{}, nsErr
	}
	nsOwned := nsErr == nil && curNS.Labels[naming.LabelWorkspace] == ws.Name
	if err := r.finalizeRegistry(ctx, ws, ns, curNS, nsOwned); err != nil {
		return r.handleErrorResult(err)
	}
	r.clearRuntimeState(ws.Name)
	metrics.DeleteRegistry(ws.Name)
	if err := r.removeRegistryFinalizer(ctx, ws); err != nil {
		return ctrl.Result{}, err
	}
	return ctrl.Result{}, nil
}

// patchRegistryStatus atomically updates ONLY status.registry and ConditionRegistry
// with conflict retries so WorkspaceReconciler and WorkspaceRegistryReconciler
// never overwrite each other's status fields.
func (r *WorkspaceRegistryReconciler) patchRegistryStatus(
	ctx context.Context,
	wsName string,
	regStatus *v1.WorkspaceRegistryStatus,
	cond *metav1.Condition,
) error {
	return r.patchRegistryStatusWithOptions(ctx, wsName, regStatus, cond, false)
}

func (r *WorkspaceRegistryReconciler) patchRegistryStatusWithOptions(
	ctx context.Context,
	wsName string,
	regStatus *v1.WorkspaceRegistryStatus,
	cond *metav1.Condition,
	preserveCondition bool,
) error {
	return retry.RetryOnConflict(retry.DefaultRetry, func() error {
		latest := &v1.Workspace{}
		if err := r.apiReader().Get(ctx, types.NamespacedName{Name: wsName}, latest); err != nil {
			return client.IgnoreNotFound(err)
		}
		orig := latest.DeepCopy()
		latest.Status.Registry = regStatus.DeepCopy()
		if cond != nil {
			c := *cond
			c.ObservedGeneration = latest.Generation
			meta.SetStatusCondition(&latest.Status.Conditions, c)
		} else if !preserveCondition {
			meta.RemoveStatusCondition(&latest.Status.Conditions, v1.ConditionRegistry)
		}
		return patchStatusIfChanged(ctx, r, latest, orig, &latest.Status, &orig.Status)
	})
}

func preservedProvisionedProject(st *v1.WorkspaceRegistryStatus) string {
	if st == nil {
		return ""
	}
	if st.ProvisionedProject != "" {
		return st.ProvisionedProject
	}
	if st.ProjectID > 0 {
		return st.Project
	}
	return ""
}

func preserveRegistryTracking(orig *v1.WorkspaceRegistryStatus) *v1.WorkspaceRegistryStatus {
	out := &v1.WorkspaceRegistryStatus{}
	if orig == nil {
		return out
	}
	out.Project = orig.Project
	out.ProjectID = orig.ProjectID
	out.ProvisionedProject = preservedProvisionedProject(orig)
	out.LastRotatedNonce = orig.LastRotatedNonce
	out.ActiveRobotID = orig.ActiveRobotID
	out.ActiveRobotName = orig.ActiveRobotName
	out.ActiveRobotSlot = orig.ActiveRobotSlot
	out.ActiveRobotExpiresAt = orig.ActiveRobotExpiresAt.DeepCopy()
	out.PrevRobotID = orig.PrevRobotID
	out.PrevRobotName = orig.PrevRobotName
	out.PrevRobotRetireAt = orig.PrevRobotRetireAt.DeepCopy()
	out.PolicySpecHash = orig.PolicySpecHash
	return out
}

func computeRegistryPolicyHash(reg *v1.WorkspaceRegistrySpec) string {
	if reg == nil {
		return ""
	}
	// Bump RetentionSemanticsVersion when excludeTagPattern is active so
	// existing Workspaces immediately re-sync the fixed always-retain rule
	// upon upgrade (BUG-04).
	retVer := 0
	if reg.TagRetention != nil && strings.TrimSpace(reg.TagRetention.ExcludeTagPattern) != "" {
		retVer = 2
	}
	payload := struct {
		AutoScan                  *bool                           `json:"autoScan,omitempty"`
		ImmutableTagPatterns      []string                        `json:"immutableTagPatterns,omitempty"`
		TagRetention              *v1.WorkspaceTagRetentionPolicy `json:"tagRetention,omitempty"`
		RetentionSemanticsVersion int                             `json:"retentionSemanticsVersion,omitempty"`
	}{
		AutoScan:                  reg.AutoScan,
		ImmutableTagPatterns:      reg.ImmutableTagPatterns,
		TagRetention:              reg.TagRetention,
		RetentionSemanticsVersion: retVer,
	}
	raw, _ := json.Marshal(payload)
	sum := sha256.Sum256(raw)
	return hex.EncodeToString(sum[:8])
}

func workspaceJitter(wsName string, maxJitter time.Duration) time.Duration {
	if maxJitter <= 0 || wsName == "" {
		return 0
	}
	return time.Duration(uint64(fnv32a(wsName)) % uint64(maxJitter))
}

func (r *WorkspaceRegistryReconciler) ensureNamespaceForRegistry(
	ctx context.Context,
	curNS *corev1.Namespace,
	ns string,
) (*corev1.Namespace, error) {
	if curNS != nil && curNS.UID != "" {
		return curNS, nil
	}
	freshNS := &corev1.Namespace{}
	if err := r.Get(ctx, types.NamespacedName{Name: ns}, freshNS); err != nil {
		return nil, fmt.Errorf("read Namespace %s for Harbor project ownership: %w", ns, err)
	}
	return freshNS, nil
}

func previousRegistryTracking(prevStatus *v1.WorkspaceRegistryStatus, projectName string) (int64, string) {
	if prevStatus == nil {
		return 0, ""
	}
	var knownID int64
	if prevStatus.Project == projectName || prevStatus.ProvisionedProject == projectName {
		knownID = prevStatus.ProjectID
	}
	return knownID, prevStatus.LastRotatedNonce
}

func registryErrorResult(
	ws *v1.Workspace,
	prevStatus *v1.WorkspaceRegistryStatus,
	proj *harbor.Project,
	policyHash, reason string,
	err error,
) (*v1.WorkspaceRegistryStatus, *metav1.Condition) {
	st := preserveRegistryTracking(prevStatus)
	st.Phase = registryPhaseError
	st.Project = proj.Name
	st.ProjectID = proj.ProjectID
	st.ProvisionedProject = proj.Name
	if policyHash != "" {
		st.PolicySpecHash = policyHash
	}
	st.Message = err.Error()
	cond := &metav1.Condition{
		Type: v1.ConditionRegistry, Status: metav1.ConditionFalse,
		Reason: reason, Message: err.Error(), ObservedGeneration: ws.Generation,
	}
	return st, cond
}

func (r *WorkspaceRegistryReconciler) reconcileHarborRegistry(
	ctx context.Context,
	ws, orig *v1.Workspace,
	curNS *corev1.Namespace,
	ns string,
) (bool, time.Duration, *v1.WorkspaceRegistryStatus, *metav1.Condition, error) {
	reg := ws.Spec.Registry
	prevStatus := orig.Status.Registry
	prevConflict := prevStatus != nil && prevStatus.Phase == registryPhaseConflict
	cfg := r.Harbor.Config()
	secretName := r.pullSecretName()

	projectName := r.Harbor.ProjectName(ns)
	if p := strings.TrimSpace(reg.Project); p != "" {
		projectName = strings.ToLower(p)
	}
	if reason, msg := validateHarborProjectName(projectName, cfg.PublicProject); reason != "" {
		return r.rejectRegistryConflict(ws, prevStatus, prevConflict, projectName, reason, reasonProjectConflict, msg)
	}

	// SEC-06: enforce Harbor project immutability via controller-only ProvisionedProject
	// so two-step nil->newProject edits can never hijack another project.
	if pinned := preservedProvisionedProject(prevStatus); pinned != "" && pinned != projectName {
		msg := fmt.Sprintf("harbor project %q is immutable once provisioned as %q", projectName, pinned)
		return r.rejectRegistryConflict(ws, prevStatus, prevConflict, "", reasonProjectImmutable, reasonProjectImmutable, msg)
	}

	curNS, err := r.ensureNamespaceForRegistry(ctx, curNS, ns)
	if err != nil {
		return false, 0, nil, nil, err
	}

	quotaBytes := cfg.StorageQuotaBytes
	if reg.StorageQuota != nil {
		quotaBytes = reg.StorageQuota.Value()
	}

	knownID, prevNonce := previousRegistryTracking(prevStatus, projectName)

	rotateNonce := strings.TrimSpace(ws.Annotations[naming.AnnotationRotateRegistryAt])
	forceRotate := rotateNonce != "" && rotateNonce != prevNonce
	policyHash := computeRegistryPolicyHash(reg)
	robotPrefix := harborRobotBaseName(projectName, cfg.ClusterName) + "-pull"
	pullLabels := r.workspaceLabels(ws)
	attachDefault := reg.AttachToDefaultSA == nil || *reg.AttachToDefaultSA

	// PERF-03: zero-HTTP steady-state check. When project, quota, policies, pull
	// Secret, and ServiceAccount attachment are already healthy and no rotation or
	// retirement is due, skip all Harbor HTTP calls.
	nextDelay, fastOK, driftDue := r.trySteadyStateFastPath(
		ctx, ws, prevStatus, ns, projectName, secretName, robotPrefix,
		quotaBytes, policyHash, pullLabels, attachDefault, forceRotate,
	)
	if fastOK {
		cond := &metav1.Condition{
			Type: v1.ConditionRegistry, Status: metav1.ConditionTrue,
			Reason: reasonApplied, Message: fmt.Sprintf("harbor project %s is ready", projectName),
			ObservedGeneration: ws.Generation,
		}
		return true, nextDelay, prevStatus, cond, nil
	}

	owner := formatRegistryOwner(cfg.ClusterName, string(curNS.UID))
	proj, err := r.Harbor.EnsureProject(ctx, harbor.EnsureProjectRequest{
		Name:              projectName,
		StorageQuotaBytes: quotaBytes,
		Owner:             owner,
		AllowAdopt:        reg.IsAllowAdopt(),
		KnownProjectID:    knownID,
		ClaimUnlabeled:    false,
	})
	if err != nil {
		return r.handleEnsureProjectError(ws, prevStatus, prevConflict, projectName, proj, err)
	}

	appliedPolicyHash := ""
	if prevStatus != nil {
		appliedPolicyHash = prevStatus.PolicySpecHash
	}
	if owner == "" || proj.Owner == owner {
		if err := r.syncHarborProjectPolicies(ctx, ws, proj, policyHash, appliedPolicyHash, driftDue); err != nil {
			st, cond := registryErrorResult(ws, prevStatus, proj, "", "PolicySyncFailed", err)
			return false, 0, st, cond, err
		}
		appliedPolicyHash = policyHash
	}

	pullRes, err := r.reconcilePullSecretAndRobots(
		ctx, ws, prevStatus, ns, proj.Name, secretName, robotPrefix, pullLabels,
		harborPullPermissions(proj.Name, cfg.PublicProject), forceRotate,
	)
	if err != nil {
		if errors.Is(err, errUnmanagedPullSecret) {
			return r.rejectRegistryConflict(ws, prevStatus, prevConflict, proj.Name, "PullSecretConflict", "PullSecretConflict", err.Error())
		}
		st := preserveRegistryTracking(prevStatus)
		st.Phase = registryPhaseError
		st.Project = proj.Name
		st.ProjectID = proj.ProjectID
		st.ProvisionedProject = proj.Name
		st.PolicySpecHash = appliedPolicyHash
		st.Message = err.Error()
		cond := &metav1.Condition{
			Type: v1.ConditionRegistry, Status: metav1.ConditionFalse,
			Reason: "PullSecretFailed", Message: err.Error(), ObservedGeneration: ws.Generation,
		}
		return false, 0, st, cond, fmt.Errorf("reconcile pull robot Secret %s/%s: %w", ns, secretName, err)
	}
	r.setLastHarborSync(ws.Name, r.now())

	lastRotated := prevNonce
	if forceRotate {
		lastRotated = rotateNonce
	}
	quotaCopy := quotaBytes
	nextStatus := &v1.WorkspaceRegistryStatus{
		Phase:                registryPhaseReady,
		Project:              proj.Name,
		ProvisionedProject:   proj.Name,
		ProjectID:            proj.ProjectID,
		OCIPrefix:            r.Harbor.OCIPrefix(proj.Name),
		PublicOCIPrefix:      r.Harbor.PublicOCIPrefix(),
		ConsoleURL:           r.Harbor.ConsoleURL(proj.ProjectID),
		PullSecret:           secretName,
		StorageQuotaBytes:    &quotaCopy,
		StorageUsedBytes:     proj.StorageUsedBytes,
		Message:              "",
		LastRotatedNonce:     lastRotated,
		ActiveRobotID:        pullRes.activeID,
		ActiveRobotName:      pullRes.activeName,
		ActiveRobotSlot:      pullRes.activeSlot,
		ActiveRobotExpiresAt: timePtrToMeta(pullRes.activeExpiresAt),
		PrevRobotID:          pullRes.prevID,
		PrevRobotName:        pullRes.prevName,
		PrevRobotRetireAt:    timePtrToMeta(pullRes.prevRetireAt),
		PolicySpecHash:       appliedPolicyHash,
	}

	// BUG-08: commit the new ActiveRobot/PrevRobot/LastRotatedNonce state to
	// controller-only Status BEFORE retiring any superseded older robot or
	// patching ServiceAccount/default so retries never double-rotate or drop active credentials.
	// Keep Phase=Pending during this checkpoint so ConditionRegistry=True/Ready is never
	// published before ServiceAccount/default attachment succeeds.
	if pullRes.supersededPrevID > 0 || pullRes.rotated {
		checkpointStatus := nextStatus.DeepCopy()
		preserveReadyCond := prevStatus != nil && prevStatus.Phase == registryPhaseReady
		if !preserveReadyCond {
			checkpointStatus.Phase = registryPhasePending
			checkpointStatus.Message = fmt.Sprintf("finalizing pull secret %s in Namespace %s", secretName, ns)
		}
		if err := r.patchRegistryStatusWithOptions(ctx, ws.Name, checkpointStatus, nil, preserveReadyCond); err != nil {
			return false, 0, nil, nil, err
		}
		if pullRes.supersededPrevID > 0 {
			if err := r.verifiedDeleteRobot(ctx, ws.Name, proj.Name, robotPrefix, pullRes.supersededPrevID, pullRes.supersededPrevName); err != nil {
				logf.FromContext(ctx).Error(err, "Failed to retire superseded previous Harbor robot",
					"workspace", ws.Name, "namespace", ns, "secret", secretName, "robotID", pullRes.supersededPrevID)
			}
		}
	}

	return r.finalizeDefaultSAPullSecret(ctx, ws, ns, proj.Name, secretName, attachDefault, pullRes.requeue, nextStatus)
}

func (r *WorkspaceRegistryReconciler) finalizeDefaultSAPullSecret(
	ctx context.Context,
	ws *v1.Workspace,
	ns, projectName, secretName string,
	attachDefault bool,
	pullRequeue time.Duration,
	nextStatus *v1.WorkspaceRegistryStatus,
) (bool, time.Duration, *v1.WorkspaceRegistryStatus, *metav1.Condition, error) {
	var saRequeue time.Duration
	var err error
	if attachDefault {
		saRequeue, err = ensureDefaultSAPullSecret(ctx, r.Client, r.apiReader(), ns, secretName)
	} else {
		err = removeDefaultSAPullSecret(ctx, r.Client, r.apiReader(), ns, secretName)
	}
	if err != nil {
		nextStatus.Phase = registryPhaseError
		nextStatus.Message = err.Error()
		cond := &metav1.Condition{
			Type: v1.ConditionRegistry, Status: metav1.ConditionFalse,
			Reason: "ServiceAccountPatchFailed", Message: err.Error(), ObservedGeneration: ws.Generation,
		}
		return false, 0, nextStatus, cond, fmt.Errorf("sync default ServiceAccount imagePullSecrets in %s: %w", ns, err)
	}

	// BUG-11: do not claim RegistryReady=True while default ServiceAccount does not exist yet.
	if saRequeue > 0 {
		nextStatus.Phase = registryPhasePending
		nextStatus.Message = fmt.Sprintf("waiting for default ServiceAccount in Namespace %s to attach pull Secret %s", ns, secretName)
		cond := &metav1.Condition{
			Type: v1.ConditionRegistry, Status: metav1.ConditionFalse,
			Reason: reasonWaitingForDefaultSA, Message: nextStatus.Message, ObservedGeneration: ws.Generation,
		}
		return false, minPositiveDuration(pullRequeue, saRequeue), nextStatus, cond, nil
	}

	cond := &metav1.Condition{
		Type: v1.ConditionRegistry, Status: metav1.ConditionTrue,
		Reason: reasonApplied, Message: fmt.Sprintf("harbor project %s is ready", projectName),
		ObservedGeneration: ws.Generation,
	}
	requeue := minPositiveDuration(pullRequeue, registryDriftSyncBase+workspaceJitter(ws.Name, maxRotationJitter))
	return true, requeue, nextStatus, cond, nil
}

func (r *WorkspaceRegistryReconciler) rejectRegistryConflict(
	ws *v1.Workspace,
	prevStatus *v1.WorkspaceRegistryStatus,
	prevConflict bool,
	projectName, reason, eventReason, msg string,
) (bool, time.Duration, *v1.WorkspaceRegistryStatus, *metav1.Condition, error) {
	st := preserveRegistryTracking(prevStatus)
	st.Phase = registryPhaseConflict
	if projectName != "" {
		st.Project = projectName
	}
	st.Message = msg
	if !prevConflict && r.Recorder != nil {
		r.Recorder.Eventf(ws, nil, corev1.EventTypeWarning, eventReason, "Reconcile", "%s", msg)
	}
	cond := &metav1.Condition{
		Type:               v1.ConditionRegistry,
		Status:             metav1.ConditionFalse,
		Reason:             reason,
		Message:            msg,
		ObservedGeneration: ws.Generation,
	}
	return false, registryConflictRetry, st, cond, nil
}

func (r *WorkspaceRegistryReconciler) handleEnsureProjectError(
	ws *v1.Workspace,
	prevStatus *v1.WorkspaceRegistryStatus,
	prevConflict bool,
	projectName string,
	proj *harbor.Project,
	err error,
) (bool, time.Duration, *v1.WorkspaceRegistryStatus, *metav1.Condition, error) {
	st := preserveRegistryTracking(prevStatus)
	// BUG-01: persist ProjectID immediately if EnsureProject created the project
	// before a subsequent labeling/quota step failed transiently.
	if proj != nil && proj.ProjectID > 0 {
		st.Project = proj.Name
		st.ProjectID = proj.ProjectID
		st.ProvisionedProject = proj.Name
	}
	if errors.Is(err, harbor.ErrProjectConflict) {
		st.Phase = registryPhaseConflict
		st.Project = projectName
		st.Message = err.Error()
		if !prevConflict && r.Recorder != nil {
			r.Recorder.Eventf(ws, nil, corev1.EventTypeWarning, reasonProjectConflict, "Reconcile", "%s", err.Error())
		}
		cond := &metav1.Condition{
			Type:               v1.ConditionRegistry,
			Status:             metav1.ConditionFalse,
			Reason:             reasonProjectConflict,
			Message:            err.Error(),
			ObservedGeneration: ws.Generation,
		}
		return false, registryConflictRetry, st, cond, nil
	}
	st.Phase = registryPhaseError
	if st.Project == "" {
		st.Project = projectName
	}
	st.Message = err.Error()
	cond := &metav1.Condition{
		Type:               v1.ConditionRegistry,
		Status:             metav1.ConditionFalse,
		Reason:             reasonRegistryError,
		Message:            err.Error(),
		ObservedGeneration: ws.Generation,
	}
	return false, 0, st, cond, fmt.Errorf("ensure harbor project %s: %w", projectName, err)
}

func steadyStateStatusEligible(
	prev *v1.WorkspaceRegistryStatus,
	projectName, secretName, robotPrefix, policyHash string,
	quotaBytes int64,
	forceRotate bool,
) bool {
	if prev == nil || prev.Phase != registryPhaseReady || forceRotate {
		return false
	}
	if prev.Project != projectName || prev.ProjectID <= 0 ||
		prev.PullSecret != secretName || prev.PolicySpecHash != policyHash {
		return false
	}
	if prev.StorageQuotaBytes == nil || *prev.StorageQuotaBytes != quotaBytes ||
		prev.ActiveRobotID <= 0 || prev.ActiveRobotExpiresAt == nil {
		return false
	}
	return matchesRobotPrefixSlot(prev.ActiveRobotName, robotPrefix, prev.ActiveRobotSlot)
}

func (r *WorkspaceRegistryReconciler) steadyStateSecretAndSAValid(
	ctx context.Context, wsName, ns, secretName, activeRobotName string, wantLabels map[string]string, attachDefault bool,
) bool {
	sec, exists, err := r.getPullSecret(ctx, types.NamespacedName{Namespace: ns, Name: secretName})
	if err != nil || !exists {
		return false
	}
	if !isManagedRegistryPullSecret(sec, wsName, secretName, r.adoptLegacySecret()) ||
		!pullSecretPayloadValid(sec, r.Harbor.RegistryHost(), activeRobotName) ||
		needsLegacyPullSecretMigration(sec, wantLabels) {
		return false
	}
	sa := &corev1.ServiceAccount{}
	if err := r.Get(ctx, types.NamespacedName{Namespace: ns, Name: defaultServiceAccount}, sa); err != nil {
		return false
	}
	attached := false
	for _, ref := range sa.ImagePullSecrets {
		if ref.Name == secretName {
			attached = true
			break
		}
	}
	return attached == attachDefault
}

func (r *WorkspaceRegistryReconciler) trySteadyStateFastPath(
	ctx context.Context,
	ws *v1.Workspace,
	prev *v1.WorkspaceRegistryStatus,
	ns, projectName, secretName, robotPrefix string,
	quotaBytes int64,
	policyHash string,
	wantLabels map[string]string,
	attachDefault, forceRotate bool,
) (time.Duration, bool, bool) {
	if !steadyStateStatusEligible(prev, projectName, secretName, robotPrefix, policyHash, quotaBytes, forceRotate) {
		return 0, false, false
	}
	now := r.now()
	cfg := r.Harbor.Config()
	driftInterval := registryDriftSyncBase + workspaceJitter(ws.Name, maxRotationJitter)
	// BUG-08: Only take the zero-HTTP fast path while the last full Harbor sync is
	// still within the drift interval so periodic drift requeues actually refresh
	// StorageUsedBytes and Harbor project/policy state.
	lastSync, hasSync := r.getLastHarborSync(ws.Name)
	if !hasSync || now.Sub(lastSync) >= driftInterval {
		return 0, false, true
	}
	if prev.PrevRobotID > 0 && (prev.PrevRobotRetireAt == nil || !now.Before(prev.PrevRobotRetireAt.Time)) {
		return 0, false, false
	}
	actualTTL := r.getObservedRobotTTL(ws.Name, prev.ActiveRobotID)
	rotateWindow := effectiveRotateWindowWithTTL(actualTTL, cfg, ws.Name)
	if prev.ActiveRobotExpiresAt.Sub(now) <= rotateWindow {
		return 0, false, false
	}
	if !r.steadyStateSecretAndSAValid(ctx, ws.Name, ns, secretName, prev.ActiveRobotName, wantLabels, attachDefault) {
		return 0, false, false
	}
	var retireDelay time.Duration
	if prev.PrevRobotID > 0 && prev.PrevRobotRetireAt != nil {
		retireDelay = prev.PrevRobotRetireAt.Sub(now)
	}
	rotateDelay := nextRobotRotateDelayWithTTL(now, prev.ActiveRobotExpiresAt.Time, actualTTL, cfg, ws.Name)
	remainingDrift := driftInterval - now.Sub(lastSync)
	return minPositiveDuration(retireDelay, rotateDelay, remainingDrift), true, false
}

func (r *WorkspaceRegistryReconciler) syncHarborProjectPolicies(
	ctx context.Context,
	ws *v1.Workspace,
	proj *harbor.Project,
	policyHash, prevPolicyHash string,
	forceSync bool,
) error {
	reg := ws.Spec.Registry
	if reg == nil {
		return nil
	}
	hasPolicies := reg.AutoScan != nil || reg.ImmutableTagPatterns != nil || reg.TagRetention != nil
	policyChanged := prevPolicyHash != "" && prevPolicyHash != policyHash
	clearAutoScan := reg.AutoScan == nil && policyChanged
	clearRetention := reg.TagRetention == nil && policyChanged
	clearImmutable := reg.ImmutableTagPatterns == nil && policyChanged
	if !hasPolicies && !policyChanged {
		return nil
	}
	if !forceSync && prevPolicyHash != "" && prevPolicyHash == policyHash {
		return nil
	}
	var ret *harbor.TagRetentionPolicy
	if reg.TagRetention != nil {
		ret = &harbor.TagRetentionPolicy{
			KeepLastCount:     reg.TagRetention.KeepLastCount,
			KeepDays:          reg.TagRetention.KeepDays,
			ExcludeTagPattern: reg.TagRetention.ExcludeTagPattern,
			Schedule:          reg.TagRetention.Schedule,
		}
	}
	policies := harbor.ProjectPolicies{
		AutoScan:             reg.AutoScan,
		ClearAutoScan:        clearAutoScan,
		ImmutableTagPatterns: reg.ImmutableTagPatterns,
		ClearImmutableTags:   clearImmutable,
		TagRetention:         ret,
		ClearTagRetention:    clearRetention,
	}
	if proj != nil && proj.HasMetadata {
		policies.CurrentAutoScan = proj.AutoScan
		retID := proj.RetentionID
		policies.CurrentRetentionID = &retID
	}
	if err := r.Harbor.SyncProjectPolicies(ctx, proj.ProjectID, proj.Name, policies); err != nil {
		return fmt.Errorf("sync harbor project policies for %s: %w", proj.Name, err)
	}
	return nil
}

type pullSecretSyncResult struct {
	activeID           int64
	activeName         string
	activeSlot         string
	activeExpiresAt    time.Time
	prevID             int64
	prevName           string
	prevRetireAt       time.Time
	supersededPrevID   int64
	supersededPrevName string
	rotated            bool
	requeue            time.Duration
}

func (r *WorkspaceRegistryReconciler) reconcilePullSecretAndRobots(
	ctx context.Context,
	ws *v1.Workspace,
	prev *v1.WorkspaceRegistryStatus,
	ns, projectName, secretName, robotPrefix string,
	labels map[string]string,
	perms []harbor.RobotPermission,
	forceRotate bool,
) (pullSecretSyncResult, error) {
	log := logf.FromContext(ctx)
	cfg := r.Harbor.Config()
	now := r.now()

	var res pullSecretSyncResult
	if prev != nil {
		res.activeID = prev.ActiveRobotID
		res.activeName = prev.ActiveRobotName
		res.activeSlot = prev.ActiveRobotSlot
		if prev.ActiveRobotExpiresAt != nil {
			res.activeExpiresAt = prev.ActiveRobotExpiresAt.Time
		}
		res.prevID = prev.PrevRobotID
		res.prevName = prev.PrevRobotName
		if prev.PrevRobotRetireAt != nil {
			res.prevRetireAt = prev.PrevRobotRetireAt.Time
		}
	}

	key := types.NamespacedName{Namespace: ns, Name: secretName}
	cur, exists, err := r.getPullSecret(ctx, key)
	if err != nil {
		return res, err
	}
	if exists && !isManagedRegistryPullSecret(cur, ws.Name, secretName, r.adoptLegacySecret()) {
		return res, fmt.Errorf("%w: %s/%s for Workspace %s", errUnmanagedPullSecret, ns, secretName, ws.Name)
	}

	// SEC-02: Retire previous robot ONLY using controller-only Status.Registry IDs,
	// verified via GetRobot ownership/permission check before deletion.
	if err := r.retireDuePreviousRobot(ctx, ws.Name, projectName, secretName, robotPrefix, now, exists, cur, &res); err != nil {
		return res, err
	}

	// Opt-in legacy migration: if Status.Registry has no tracked robot yet and
	// AdoptLegacySecret is enabled on an existing valid Secret, verify its robot
	// in Harbor via GetRobot before adopting its ID into Status.Registry (SEC-02).
	if res.activeID == 0 && exists && r.adoptLegacySecret() && len(cur.Data[corev1.DockerConfigJsonKey]) > 0 {
		r.tryAdoptVerifiedLegacyRobot(ctx, cur, projectName, robotPrefix, &res)
	}

	actualTTL := r.getObservedRobotTTL(ws.Name, res.activeID)
	if actualTTL <= 0 && !forceRotate && exists && cur != nil && res.activeID > 0 && !res.activeExpiresAt.IsZero() &&
		res.activeExpiresAt.Sub(now) > 0 &&
		res.activeExpiresAt.Sub(now) <= effectiveRotateWindowWithTTL(0, cfg, ws.Name) {
		// Recover Harbor's actual server-enforced TTL across controller restarts
		// before triggering proactive rotation so a shorter Harbor cap does not
		// cause immediate rotation storms.
		if robot, found, getErr := r.Harbor.GetRobot(ctx, res.activeID); getErr == nil && found && robot != nil {
			if observed := observedRobotTTLFromHarbor(robot); observed > 0 {
				r.recordObservedRobotTTL(ws.Name, res.activeID, observed)
				actualTTL = observed
			}
		}
	}
	if !needsPullSecretProvision(exists, cur, forceRotate, res, r.Harbor.RegistryHost(), robotPrefix, now, actualTTL, cfg, ws.Name) {
		if needsLegacyPullSecretMigration(cur, labels) {
			adoptedAnns := robotDisplayAnnotations(res.activeSlot, res.activeName, res.activeExpiresAt)
			if err := syncManagedPullSecret(ctx, r.Client, r.apiReader(), ws.Name, ns, secretName, r.adoptLegacySecret(), labels, adoptedAnns, cur.Data[corev1.DockerConfigJsonKey]); err != nil {
				return res, err
			}
			log.Info("Adopted existing Harbor pull Secret for Workspace",
				"workspace", ws.Name, "namespace", ns, "secret", secretName, "robot", res.activeName)
		}
		res.requeue = minPositiveDuration(res.requeue, nextRobotRotateDelayWithTTL(now, res.activeExpiresAt, actualTTL, cfg, ws.Name))
		return res, nil
	}

	return r.provisionNextRobotSlot(ctx, ws, ns, projectName, secretName, robotPrefix, labels, perms, now, cfg, res)
}

func (r *WorkspaceRegistryReconciler) retireDuePreviousRobot(
	ctx context.Context,
	wsName, projectName, secretName, robotPrefix string,
	now time.Time,
	exists bool,
	cur *corev1.Secret,
	res *pullSecretSyncResult,
) error {
	if res.prevID <= 0 {
		return nil
	}
	if !res.prevRetireAt.IsZero() && now.Before(res.prevRetireAt) {
		res.requeue = minPositiveDuration(res.requeue, res.prevRetireAt.Sub(now))
		return nil
	}
	if err := r.verifiedDeleteRobot(ctx, wsName, projectName, robotPrefix, res.prevID, res.prevName); err != nil {
		return fmt.Errorf("retire previous harbor robot %d for %s: %w", res.prevID, secretName, err)
	}
	logf.FromContext(ctx).Info("Retired previous Harbor pull robot",
		"workspace", wsName, "secret", secretName, "robotID", res.prevID)
	res.prevID = 0
	res.prevName = ""
	res.prevRetireAt = time.Time{}
	if exists && cur != nil {
		_ = clearSecretRetirementAnnotations(ctx, r.Client, cur)
	}
	return nil
}

func needsPullSecretProvision(
	exists bool,
	cur *corev1.Secret,
	forceRotate bool,
	res pullSecretSyncResult,
	registryHost string,
	robotPrefix string,
	now time.Time,
	actualTTL time.Duration,
	cfg harbor.Config,
	wsName string,
) bool {
	if !exists || cur == nil || !pullSecretPayloadValid(cur, registryHost, res.activeName) {
		return true
	}
	if forceRotate || res.activeID <= 0 || res.activeExpiresAt.IsZero() {
		return true
	}
	if !matchesRobotPrefixSlot(res.activeName, robotPrefix, res.activeSlot) {
		return true
	}
	return res.activeExpiresAt.Sub(now) <= effectiveRotateWindowWithTTL(actualTTL, cfg, wsName)
}

func pullSecretPayloadValid(sec *corev1.Secret, registryHost, expectedRobotName string) bool {
	if sec == nil || sec.Type != corev1.SecretTypeDockerConfigJson {
		return false
	}
	raw := sec.Data[corev1.DockerConfigJsonKey]
	if len(raw) == 0 {
		return false
	}
	var parsed struct {
		Auths map[string]struct {
			Username string `json:"username"`
			Password string `json:"password"`
			Auth     string `json:"auth"`
		} `json:"auths"`
	}
	if err := json.Unmarshal(raw, &parsed); err != nil || len(parsed.Auths) == 0 {
		return false
	}
	entry, ok := parsed.Auths[registryHost]
	if !ok {
		return false
	}
	user := entry.Username
	pass := entry.Password
	if entry.Auth != "" {
		decoded, err := base64.StdEncoding.DecodeString(entry.Auth)
		if err != nil {
			return false
		}
		authUser, authPass, hasColon := strings.Cut(string(decoded), ":")
		if !hasColon || authUser == "" || authPass == "" {
			return false
		}
		if user == "" {
			user = authUser
		} else if user != authUser {
			return false
		}
		if pass == "" {
			pass = authPass
		} else if pass != authPass {
			return false
		}
	}
	if user == "" || pass == "" {
		return false
	}
	if expectedRobotName != "" && user != expectedRobotName {
		return false
	}
	return true
}

func (r *WorkspaceRegistryReconciler) provisionNextRobotSlot(
	ctx context.Context,
	ws *v1.Workspace,
	ns, projectName, secretName, robotPrefix string,
	labels map[string]string,
	perms []harbor.RobotPermission,
	now time.Time,
	cfg harbor.Config,
	res pullSecretSyncResult,
) (pullSecretSyncResult, error) {
	nextSlot := robotSlotA
	if res.activeSlot == robotSlotA {
		nextSlot = robotSlotB
	}
	durationDays := int64(cfg.RobotTTL / (24 * time.Hour))
	if durationDays <= 0 {
		durationDays = 30
	}
	created, err := r.Harbor.CreateRobot(ctx, harbor.CreateRobotRequest{
		Name:        robotPrefix + "-" + nextSlot,
		Description: fmt.Sprintf("workspace %s pull robot (%s)", ws.Name, nextSlot),
		Level:       "system",
		Duration:    durationDays,
		Permissions: perms,
	})
	if err != nil {
		return res, fmt.Errorf("create harbor pull robot %s-%s: %w", robotPrefix, nextSlot, err)
	}
	dockerCfg, err := harbor.DockerConfigJSON(r.Harbor.RegistryHost(), created.Name, created.Secret)
	if err != nil {
		_ = r.Harbor.DeleteRobot(ctx, created.ID)
		return res, fmt.Errorf("encode dockerconfigjson for robot %s: %w", created.Name, err)
	}
	expiresAt := created.ExpiresAt
	if expiresAt.IsZero() {
		expiresAt = now.Add(cfg.RobotTTL)
	}
	anns := robotDisplayAnnotations(nextSlot, created.Name, expiresAt)
	if err := syncManagedPullSecret(ctx, r.Client, r.apiReader(), ws.Name, ns, secretName, r.adoptLegacySecret(), labels, anns, dockerCfg); err != nil {
		_ = r.Harbor.DeleteRobot(ctx, created.ID)
		return res, err
	}
	actualTTL := expiresAt.Sub(now)
	r.recordObservedRobotTTL(ws.Name, created.ID, actualTTL)

	if res.activeID > 0 && res.activeID != created.ID {
		if res.prevID > 0 && res.prevID != res.activeID && res.prevID != created.ID {
			res.supersededPrevID = res.prevID
			res.supersededPrevName = res.prevName
		}
		res.prevID = res.activeID
		res.prevName = res.activeName
		grace := cfg.RotationGracePeriod
		if grace <= 0 {
			grace = 10 * time.Minute
		}
		res.prevRetireAt = now.Add(grace)
		res.requeue = minPositiveDuration(res.requeue, grace)
	}
	res.activeID = created.ID
	res.activeName = created.Name
	res.activeSlot = nextSlot
	res.activeExpiresAt = expiresAt
	res.rotated = true
	res.requeue = minPositiveDuration(res.requeue, nextRobotRotateDelayWithTTL(now, expiresAt, actualTTL, cfg, ws.Name))

	logf.FromContext(ctx).Info("Provisioned Harbor pull robot for Workspace",
		"workspace", ws.Name, "namespace", ns, "secret", secretName, "project", projectName,
		"slot", nextSlot, "robot", created.Name, "robotID", created.ID)
	return res, nil
}

func (r *WorkspaceRegistryReconciler) tryAdoptVerifiedLegacyRobot(
	ctx context.Context,
	cur *corev1.Secret,
	projectName, robotPrefix string,
	res *pullSecretSyncResult,
) {
	rawID := robotAnnotation(cur.Annotations, naming.AnnotationRobotID, naming.LegacyAnnotationRobotID)
	id, err := strconv.ParseInt(rawID, 10, 64)
	if err != nil || id <= 0 {
		return
	}
	slot := robotAnnotation(cur.Annotations, naming.AnnotationRobotSlot, naming.LegacyAnnotationRobotSlot)
	rawExp := robotAnnotation(cur.Annotations, naming.AnnotationRobotExpiresAt, naming.LegacyAnnotationRobotExpiresAt)
	exp, err := time.Parse(time.RFC3339, rawExp)
	if err != nil {
		return
	}
	robot, found, err := r.Harbor.GetRobot(ctx, id)
	if err != nil || !found || robot == nil {
		return
	}
	if !matchesRobotPrefixSlot(robot.Name, robotPrefix, slot) ||
		!robotPermissionsScopedTo(robot.Permissions, projectName, r.Harbor.Config().PublicProject) {
		return
	}
	res.activeID = robot.ID
	res.activeName = robot.Name
	res.activeSlot = slot
	if !robot.ExpiresAt.IsZero() {
		res.activeExpiresAt = robot.ExpiresAt
	} else {
		res.activeExpiresAt = exp
	}
}

// verifiedDeleteRobot fetches robotID from Harbor and verifies both its exact
// Workspace-scoped name and its project-scoped pull permissions before invoking
// DeleteRobot, preventing any forged or stale ID from deleting foreign robots (SEC-02).
func (r *WorkspaceRegistryReconciler) verifiedDeleteRobot(
	ctx context.Context,
	wsName, projectName, robotPrefix string,
	robotID int64,
	expectedName string,
) error {
	if robotID <= 0 || harbor.IsNil(r.Harbor) {
		return nil
	}
	robot, found, err := r.Harbor.GetRobot(ctx, robotID)
	if err != nil {
		return err
	}
	if !found || robot == nil {
		return nil
	}
	nameOK := harbor.MatchesExactRobotName(robot.Name, robotPrefix+"-"+robotSlotA) ||
		harbor.MatchesExactRobotName(robot.Name, robotPrefix+"-"+robotSlotB) ||
		(expectedName != "" && robot.Name == expectedName && strings.Contains(expectedName, robotPrefix))
	permsOK := projectName == "" || robotPermissionsScopedTo(robot.Permissions, projectName, r.Harbor.Config().PublicProject)
	if !nameOK || !permsOK {
		logf.FromContext(ctx).Info("Refused to delete Harbor robot failing ownership verification",
			"workspace", wsName, "robotID", robotID, "robotName", robot.Name, "expectedPrefix", robotPrefix)
		return nil
	}
	return r.Harbor.DeleteRobot(ctx, robotID)
}

func robotPermissionsScopedTo(perms []harbor.RobotPermission, projectName, publicProject string) bool {
	if len(perms) == 0 || len(perms) > 2 {
		return false
	}
	hasPrimary := false
	extraPullProjects := 0
	for _, p := range perms {
		if p.Kind != harborKindProj || p.Namespace == "" || p.Namespace == "*" {
			return false
		}
		if len(p.Access) > 0 {
			for _, a := range p.Access {
				if a.Action != "pull" {
					return false
				}
			}
		}
		if p.Namespace == projectName {
			hasPrimary = true
			continue
		}
		if publicProject != "" && p.Namespace == publicProject {
			continue
		}
		// Allow a single read-only extra project entry (from a previous --harbor-public-project
		// setting) so reconfiguring publicProject never orphans or deadlocks pull robots.
		extraPullProjects++
		if extraPullProjects > 1 {
			return false
		}
	}
	return hasPrimary
}

func (r *WorkspaceRegistryReconciler) namespaceOwnedByWorkspace(ctx context.Context, ns, wsName string) (bool, error) {
	if ns == "" || wsName == "" {
		return false, nil
	}
	curNS := &corev1.Namespace{}
	err := r.Get(ctx, types.NamespacedName{Name: ns}, curNS)
	if apierrors.IsNotFound(err) && r.APIReader != nil {
		err = r.APIReader.Get(ctx, types.NamespacedName{Name: ns}, curNS)
	}
	if apierrors.IsNotFound(err) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	return curNS.Labels[naming.LabelWorkspace] == wsName, nil
}

func (r *WorkspaceRegistryReconciler) cleanupRegistryResources(ctx context.Context, ws *v1.Workspace, ns string) error {
	secretName := r.pullSecretName()
	// SEC-13: revoke robots tracked in Status.Registry even if the Namespace or Secret is already gone.
	if err := r.revokeTrackedRobots(ctx, ws, ns); err != nil {
		return err
	}
	if ns != "" {
		// Verify Namespace ownership before mutating Secrets or ServiceAccount/default
		// so a conflicting Workspace pointing at another tenant's Namespace can never
		// strip or delete another tenant's pull Secret.
		owned, ownErr := r.namespaceOwnedByWorkspace(ctx, ns, ws.Name)
		if ownErr != nil {
			return ownErr
		}
		if !owned {
			return nil
		}
		sec, exists, err := r.getPullSecret(ctx, types.NamespacedName{Namespace: ns, Name: secretName})
		if err != nil {
			return err
		}
		if exists && isManagedRegistryPullSecret(sec, ws.Name, secretName, r.adoptLegacySecret()) {
			if delErr := client.IgnoreNotFound(r.Delete(ctx, sec)); delErr != nil {
				return delErr
			}
		}
		if err := removeDefaultSAPullSecret(ctx, r.Client, r.apiReader(), ns, secretName); err != nil {
			return err
		}
	}
	return nil
}

func (r *WorkspaceRegistryReconciler) revokeTrackedRobots(ctx context.Context, ws *v1.Workspace, ns string) error {
	if ws == nil || ws.Status.Registry == nil || harbor.IsNil(r.Harbor) {
		return nil
	}
	st := ws.Status.Registry
	projectName := preservedProvisionedProject(st)
	if projectName == "" {
		projectName = st.Project
	}
	if projectName == "" && ns != "" {
		projectName = r.Harbor.ProjectName(ns)
	}
	robotPrefix := harborRobotBaseName(projectName, r.Harbor.Config().ClusterName) + "-pull"
	seen := map[int64]struct{}{}
	for _, pair := range []struct {
		id   int64
		name string
	}{
		{st.ActiveRobotID, st.ActiveRobotName},
		{st.PrevRobotID, st.PrevRobotName},
	} {
		if pair.id <= 0 {
			continue
		}
		if _, dup := seen[pair.id]; dup {
			continue
		}
		seen[pair.id] = struct{}{}
		if err := r.verifiedDeleteRobot(ctx, ws.Name, projectName, robotPrefix, pair.id, pair.name); err != nil {
			return fmt.Errorf("revoke harbor robot %d for Workspace %s: %w", pair.id, ws.Name, err)
		}
		logf.FromContext(ctx).Info("Revoked Harbor pull robot", "workspace", ws.Name, "robotID", pair.id)
	}
	return nil
}

func (r *WorkspaceRegistryReconciler) finalizeRegistry(
	ctx context.Context,
	ws *v1.Workspace,
	ns string,
	curNS *corev1.Namespace,
	nsOwned bool,
) error {
	if harbor.IsNil(r.Harbor) {
		return nil
	}
	log := logf.FromContext(ctx)
	// SEC-13: always revoke tracked robots from Status.Registry even if Namespace was already deleted.
	if err := r.revokeTrackedRobots(ctx, ws, ns); err != nil {
		return err
	}
	if nsOwned {
		secretName := r.pullSecretName()
		sec, exists, err := r.getPullSecret(ctx, types.NamespacedName{Namespace: ns, Name: secretName})
		if err != nil {
			return err
		}
		if exists && isManagedRegistryPullSecret(sec, ws.Name, secretName, r.adoptLegacySecret()) {
			if delErr := client.IgnoreNotFound(r.Delete(ctx, sec)); delErr != nil {
				return delErr
			}
		}
		if err := removeDefaultSAPullSecret(ctx, r.Client, r.apiReader(), ns, secretName); err != nil {
			return err
		}
	}
	if !nsOwned || ws.Spec.Registry == nil ||
		ws.Spec.Registry.DeletionPolicy != string(v1.DeletionDelete) ||
		ws.Status.Registry == nil {
		return nil
	}
	project := preservedProvisionedProject(ws.Status.Registry)
	if project == "" {
		project = ws.Status.Registry.Project
	}
	if project == "" {
		return nil
	}
	owner, found, err := r.Harbor.ProjectOwner(ctx, project)
	if err != nil {
		return fmt.Errorf("check harbor project %s owner: %w", project, err)
	}
	if !found {
		return nil
	}
	want := formatRegistryOwner(r.Harbor.Config().ClusterName, string(curNS.UID))
	if want == "" || owner != want {
		log.Info("Retaining Harbor project not owned by Workspace",
			"workspace", ws.Name, "namespace", ns, "project", project, "owner", owner)
		return nil
	}
	if err := r.Harbor.DeleteProject(ctx, project); err != nil {
		if errors.Is(err, harbor.ErrProjectNotEmpty) {
			log.Info("Retaining non-empty Harbor project for Workspace",
				"workspace", ws.Name, "namespace", ns, "project", project)
			return nil
		}
		return fmt.Errorf("delete harbor project %s: %w", project, err)
	}
	log.Info("Deleted Harbor project for Workspace",
		"workspace", ws.Name, "namespace", ns, "project", project)
	return nil
}

func validateHarborProjectName(projectName, publicProject string) (reason, msg string) {
	if len(projectName) < 2 {
		return "InvalidProjectName", fmt.Sprintf("harbor project name %q must be at least 2 characters", projectName)
	}
	if _, reserved := reservedHarborProjects[projectName]; reserved {
		return reasonReservedProjectName, fmt.Sprintf("harbor project name %q is reserved by the platform", projectName)
	}
	if publicProject != "" && strings.EqualFold(projectName, publicProject) {
		return reasonReservedProjectName, fmt.Sprintf("harbor project name %q conflicts with platform public project", projectName)
	}
	return "", ""
}

// harborRobotBaseName builds a deterministic, collision-proof, length-bounded
// robot base name (<trunc-proj>-<trunc-cluster>-<hash8>) so ("app","prod-1") vs
// ("app-prod","1") and ("team.a","") vs ("team_a","") vs ("team-a","") never
// collide and long names stay <= 63 chars (SEC-05/SEC-13).
func harborRobotBaseName(projectName, clusterName string) string {
	rawProj := strings.ToLower(strings.TrimSpace(projectName))
	rawCluster := strings.ToLower(strings.TrimSpace(clusterName))
	projSlug := naming.SanitizeName(rawProj)
	clusterSlug := naming.SanitizeName(rawCluster)
	h := sha256.Sum256([]byte(rawProj + "\x00" + rawCluster))
	hash8 := hex.EncodeToString(h[:4])

	var prefix string
	if clusterSlug == "" {
		prefix = projSlug
	} else {
		pPart := projSlug
		cPart := clusterSlug
		if len(pPart) > 24 {
			pPart = strings.TrimRight(pPart[:24], "-")
		}
		if len(cPart) > 16 {
			cPart = strings.TrimRight(cPart[:16], "-")
		}
		prefix = pPart + "-" + cPart
	}
	maxPrefix := maxRobotBaseNameLen - len(hash8) - 1
	if len(prefix) > maxPrefix {
		prefix = strings.TrimRight(prefix[:maxPrefix], "-")
	}
	if prefix == "" {
		return "ws-" + hash8
	}
	return prefix + "-" + hash8
}

func formatRegistryOwner(clusterName, id string) string {
	id = strings.TrimSpace(id)
	if id == "" {
		return ""
	}
	cluster := strings.TrimSpace(clusterName)
	if cluster == "" {
		return id
	}
	return cluster + "/" + id
}

func harborPullPermissions(projectName, publicProject string) []harbor.RobotPermission {
	perms := []harbor.RobotPermission{
		{
			Kind:      harborKindProj,
			Namespace: projectName,
			Access:    []harbor.RobotAccess{{Resource: harborResRepo, Action: harborActionPull}},
		},
	}
	if publicProject != "" && publicProject != projectName {
		perms = append(perms, harbor.RobotPermission{
			Kind:      harborKindProj,
			Namespace: publicProject,
			Access:    []harbor.RobotAccess{{Resource: harborResRepo, Action: harborActionPull}},
		})
	}
	return perms
}

func isManagedRegistryPullSecret(sec *corev1.Secret, wsName, pullSecretName string, adoptLegacy bool) bool {
	if sec == nil {
		return false
	}
	if sec.Labels[naming.LabelSharedResource] == valueTrue {
		return false
	}
	switch sec.Labels[naming.LabelManagedBy] {
	case naming.ManagedBy:
		owner := sec.Labels[naming.LabelWorkspace]
		return owner == "" || wsName == "" || owner == wsName
	case naming.LegacyManagedByImgbuild:
		return adoptLegacy && (sec.Name == pullSecretName || sec.Name == naming.LegacyImgbuildPullSecretName)
	default:
		return false
	}
}

func robotAnnotation(ann map[string]string, primaryKey, legacyKey string) string {
	if len(ann) == 0 {
		return ""
	}
	if v := ann[primaryKey]; v != "" {
		return v
	}
	return ann[legacyKey]
}

func hasLegacyRobotAnnotations(ann map[string]string) bool {
	for _, k := range legacyRobotAnnotationKeys {
		if _, ok := ann[k]; ok {
			return true
		}
	}
	return false
}

func observedRobotTTLFromHarbor(robot *harbor.RobotAccount) time.Duration {
	if robot == nil {
		return 0
	}
	if !robot.ExpiresAt.IsZero() && !robot.CreationTime.IsZero() {
		if d := robot.ExpiresAt.Sub(robot.CreationTime); d > 0 {
			return d
		}
	}
	if robot.Duration > 0 {
		return time.Duration(robot.Duration) * 24 * time.Hour
	}
	return 0
}

// effectiveRotateWindowWithTTL computes the proactive rotation window bounded
// against both the configured RobotTTL and Harbor's actual server-enforced TTL
// cap (BUG-08), plus deterministic per-Workspace jitter (PERF-03).
func effectiveRotateWindowWithTTL(actualTTL time.Duration, cfg harbor.Config, wsName string) time.Duration {
	ttl := cfg.RobotTTL
	if actualTTL > 0 && (ttl <= 0 || actualTTL < ttl) {
		ttl = actualTTL
	}
	baseWindow := time.Duration(float64(ttl) * cfg.RotationThreshold)
	if maxW := time.Duration(float64(ttl) * 0.5); maxW > 0 && baseWindow > maxW {
		baseWindow = maxW
	}
	jitterCap := min(maxRotationJitter, baseWindow/4)
	return baseWindow + workspaceJitter(wsName, jitterCap)
}

func nextRobotRotateDelayWithTTL(now, exp time.Time, actualTTL time.Duration, cfg harbor.Config, wsName string) time.Duration {
	if exp.IsZero() {
		return 0
	}
	rotateWindow := effectiveRotateWindowWithTTL(actualTTL, cfg, wsName)
	delay := exp.Sub(now) - rotateWindow
	if delay < minRobotRotateRequeue {
		return minRobotRotateRequeue
	}
	return delay
}

func matchesRobotPrefixSlot(robotName, robotPrefix, slot string) bool {
	if slot == "" || robotName == "" {
		return false
	}
	return harbor.MatchesExactRobotName(robotName, robotPrefix+"-"+slot)
}

func needsLegacyPullSecretMigration(sec *corev1.Secret, wantLabels map[string]string) bool {
	if sec == nil {
		return false
	}
	for k, v := range wantLabels {
		if sec.Labels[k] != v {
			return true
		}
	}
	return hasLegacyRobotAnnotations(sec.Annotations)
}

// robotDisplayAnnotations returns informational non-authoritative metadata stamped
// on the pull Secret (authoritative IDs live strictly in Workspace.Status.Registry).
func robotDisplayAnnotations(slot, name string, exp time.Time) map[string]string {
	ann := map[string]string{
		naming.AnnotationRobotSlot: slot,
		naming.AnnotationRobotName: name,
	}
	if !exp.IsZero() {
		ann[naming.AnnotationRobotExpiresAt] = exp.UTC().Format(time.RFC3339)
	}
	return ann
}

func syncManagedPullSecret(
	ctx context.Context,
	c client.Client,
	reader client.Reader,
	wsName, ns, name string,
	adoptLegacy bool,
	labels, annotations map[string]string,
	dockerCfg []byte,
) error {
	existing := &corev1.Secret{}
	key := types.NamespacedName{Namespace: ns, Name: name}
	err := c.Get(ctx, key, existing)
	if apierrors.IsNotFound(err) && reader != nil && reader != c {
		existing = &corev1.Secret{}
		err = reader.Get(ctx, key, existing)
	}
	switch {
	case apierrors.IsNotFound(err):
		sec := &corev1.Secret{
			ObjectMeta: metav1.ObjectMeta{
				Name:        name,
				Namespace:   ns,
				Labels:      maps.Clone(labels),
				Annotations: maps.Clone(annotations),
			},
			Type: corev1.SecretTypeDockerConfigJson,
			Data: map[string][]byte{corev1.DockerConfigJsonKey: dockerCfg},
		}
		return c.Create(ctx, sec)
	case err != nil:
		return err
	}
	if !isManagedRegistryPullSecret(existing, wsName, name, adoptLegacy) {
		return fmt.Errorf("%w: %s/%s for Workspace %s", errUnmanagedPullSecret, ns, name, wsName)
	}
	labelsMatch := true
	for k, v := range labels {
		if existing.Labels[k] != v {
			labelsMatch = false
			break
		}
	}
	annMatch := !hasLegacyRobotAnnotations(existing.Annotations)
	if annMatch {
		for k, v := range annotations {
			if existing.Annotations[k] != v {
				annMatch = false
				break
			}
		}
		for _, k := range []string{naming.AnnotationRobotID, naming.AnnotationRobotPrevID, naming.AnnotationRobotPrevRetireAt} {
			if _, exists := existing.Annotations[k]; exists {
				annMatch = false
				break
			}
		}
	}
	if labelsMatch && annMatch && existing.Type == corev1.SecretTypeDockerConfigJson &&
		bytes.Equal(existing.Data[corev1.DockerConfigJsonKey], dockerCfg) {
		return nil
	}
	// Secret.type is immutable in Kubernetes; delete and recreate when type drifted
	// (e.g. Opaque -> kubernetes.io/dockerconfigjson) instead of looping on 422.
	if existing.Type != corev1.SecretTypeDockerConfigJson {
		if delErr := client.IgnoreNotFound(c.Delete(ctx, existing)); delErr != nil {
			return delErr
		}
		sec := &corev1.Secret{
			ObjectMeta: metav1.ObjectMeta{
				Name:        name,
				Namespace:   ns,
				Labels:      maps.Clone(labels),
				Annotations: maps.Clone(annotations),
			},
			Type: corev1.SecretTypeDockerConfigJson,
			Data: map[string][]byte{corev1.DockerConfigJsonKey: dockerCfg},
		}
		return c.Create(ctx, sec)
	}
	updated := existing.DeepCopy()
	if updated.Labels == nil {
		updated.Labels = map[string]string{}
	}
	maps.Copy(updated.Labels, labels)
	if updated.Annotations == nil && len(annotations) > 0 {
		updated.Annotations = map[string]string{}
	}
	if updated.Annotations != nil {
		for _, k := range legacyRobotAnnotationKeys {
			delete(updated.Annotations, k)
		}
		delete(updated.Annotations, naming.AnnotationRobotID)
		delete(updated.Annotations, naming.AnnotationRobotPrevID)
		delete(updated.Annotations, naming.AnnotationRobotPrevRetireAt)
		maps.Copy(updated.Annotations, annotations)
	}
	updated.Type = corev1.SecretTypeDockerConfigJson
	if updated.Data == nil {
		updated.Data = map[string][]byte{}
	}
	updated.Data[corev1.DockerConfigJsonKey] = dockerCfg
	return c.Update(ctx, updated)
}

func clearSecretRetirementAnnotations(ctx context.Context, c client.Client, cur *corev1.Secret) error {
	if cur == nil || len(cur.Annotations) == 0 {
		return nil
	}
	hasAny := false
	for _, k := range []string{
		naming.AnnotationRobotPrevID,
		naming.AnnotationRobotPrevRetireAt,
		naming.LegacyAnnotationRobotPrevID,
		naming.LegacyAnnotationRobotPrevRetireAt,
	} {
		if _, ok := cur.Annotations[k]; ok {
			hasAny = true
			break
		}
	}
	if !hasAny {
		return nil
	}
	orig := cur.DeepCopy()
	mod := cur.DeepCopy()
	delete(mod.Annotations, naming.AnnotationRobotPrevID)
	delete(mod.Annotations, naming.AnnotationRobotPrevRetireAt)
	delete(mod.Annotations, naming.LegacyAnnotationRobotPrevID)
	delete(mod.Annotations, naming.LegacyAnnotationRobotPrevRetireAt)
	return client.IgnoreNotFound(c.Patch(ctx, mod, client.MergeFrom(orig)))
}

func timePtrToMeta(t time.Time) *metav1.Time {
	if t.IsZero() {
		return nil
	}
	mt := metav1.NewTime(t.UTC())
	return &mt
}

func rotateRegistryAnnotationChangedPredicate() predicate.Predicate {
	return predicate.Funcs{
		CreateFunc:  func(event.CreateEvent) bool { return false },
		DeleteFunc:  func(event.DeleteEvent) bool { return false },
		GenericFunc: func(event.GenericEvent) bool { return false },
		UpdateFunc: func(e event.UpdateEvent) bool {
			return e.ObjectOld != nil && e.ObjectNew != nil &&
				e.ObjectOld.GetAnnotations()[naming.AnnotationRotateRegistryAt] != e.ObjectNew.GetAnnotations()[naming.AnnotationRotateRegistryAt]
		},
	}
}

// registryPullSecretWatchPredicate detects deletion, label/type/annotation/data
// tampering on the managed registry pull Secret (BUG-13).
func registryPullSecretWatchPredicate(pullSecretName string) predicate.Predicate {
	if pullSecretName == "" {
		pullSecretName = naming.DefaultRegistryPullSecretName
	}
	matches := func(o client.Object) bool {
		return o != nil && o.GetName() == pullSecretName && isManagedByWorkspace(o)
	}
	return predicate.Funcs{
		CreateFunc:  func(event.CreateEvent) bool { return false },
		DeleteFunc:  func(e event.DeleteEvent) bool { return matches(e.Object) },
		GenericFunc: func(event.GenericEvent) bool { return false },
		UpdateFunc: func(e event.UpdateEvent) bool {
			oldSec, ok1 := e.ObjectOld.(*corev1.Secret)
			newSec, ok2 := e.ObjectNew.(*corev1.Secret)
			if !ok1 || !ok2 {
				return false
			}
			if !matches(oldSec) && !matches(newSec) {
				return false
			}
			return oldSec.DeletionTimestamp.IsZero() != newSec.DeletionTimestamp.IsZero() ||
				oldSec.Type != newSec.Type ||
				!maps.Equal(oldSec.Labels, newSec.Labels) ||
				!maps.Equal(oldSec.Annotations, newSec.Annotations) ||
				!byteMapEqual(oldSec.Data, newSec.Data)
		},
	}
}

// defaultSAPullSecretWatchPredicate watches ServiceAccount/default in tenant
// namespaces so manual removal of the pull Secret self-heals immediately (BUG-13).
func defaultSAPullSecretWatchPredicate(pullSecretName string) predicate.Predicate {
	if pullSecretName == "" {
		pullSecretName = naming.DefaultRegistryPullSecretName
	}
	hasRef := func(sa *corev1.ServiceAccount) bool {
		for _, ref := range sa.ImagePullSecrets {
			if ref.Name == pullSecretName {
				return true
			}
		}
		return false
	}
	return predicate.Funcs{
		CreateFunc:  func(e event.CreateEvent) bool { return e.Object != nil && e.Object.GetName() == defaultServiceAccount },
		DeleteFunc:  func(event.DeleteEvent) bool { return false },
		GenericFunc: func(event.GenericEvent) bool { return false },
		UpdateFunc: func(e event.UpdateEvent) bool {
			oldSA, ok1 := e.ObjectOld.(*corev1.ServiceAccount)
			newSA, ok2 := e.ObjectNew.(*corev1.ServiceAccount)
			if !ok1 || !ok2 || newSA.Name != defaultServiceAccount {
				return false
			}
			return hasRef(oldSA) != hasRef(newSA)
		},
	}
}

// SetupWithManager registers WorkspaceRegistryReconciler on its own isolated
// controller workqueue (PERF-03).
func (r *WorkspaceRegistryReconciler) SetupWithManager(mgr ctrl.Manager) error {
	secretName := r.pullSecretName()
	byChild := handler.EnqueueRequestsFromMapFunc(func(ctx context.Context, o client.Object) []reconcile.Request {
		w := workspaceNameForObject(ctx, mgr.GetClient(), o)
		if w != "" && ShardFor(w, r.ShardID, r.ShardCount) {
			return []reconcile.Request{{NamespacedName: types.NamespacedName{Name: w}}}
		}
		return nil
	})
	nsReadyPred := predicate.Funcs{
		CreateFunc: func(e event.CreateEvent) bool {
			return e.Object != nil && e.Object.GetLabels()[naming.LabelWorkspace] != ""
		},
		UpdateFunc: func(e event.UpdateEvent) bool {
			return e.ObjectOld != nil && e.ObjectNew != nil &&
				e.ObjectOld.GetLabels()[naming.LabelWorkspace] != e.ObjectNew.GetLabels()[naming.LabelWorkspace]
		},
		DeleteFunc:  func(event.DeleteEvent) bool { return false },
		GenericFunc: func(event.GenericEvent) bool { return false },
	}
	concurrency := r.MaxConcurrentReconciles
	if concurrency <= 0 {
		concurrency = defaultRegistryConcurrency
	}
	return ctrl.NewControllerManagedBy(mgr).
		For(&v1.Workspace{}, builder.WithPredicates(
			workspaceShardPredicate(r.ShardID, r.ShardCount),
			predicate.Or(specOrDeletionPredicate, rotateRegistryAnnotationChangedPredicate()),
		)).
		Watches(&corev1.Namespace{}, byChild, builder.WithPredicates(nsReadyPred)).
		Watches(&corev1.Secret{}, byChild, builder.WithPredicates(registryPullSecretWatchPredicate(secretName))).
		Watches(&corev1.ServiceAccount{}, byChild, builder.WithPredicates(defaultSAPullSecretWatchPredicate(secretName))).
		WithOptions(controllerOptions(concurrency)).
		Named("workspace-registry").
		Complete(r)
}
