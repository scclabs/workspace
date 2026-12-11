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
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/tools/events"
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
	"github.com/scclabs/workspace/pkg/metrics"
	"github.com/scclabs/workspace/pkg/naming"
	"github.com/scclabs/workspace/pkg/platform"
	"github.com/scclabs/workspace/pkg/registry"
)

// NamespaceRegistryReconciler enables self-service Harbor project provisioning
// and pull/push robot Secret rotation inside a tenant Namespace.
type NamespaceRegistryReconciler struct {
	client.Client
	APIReader               client.Reader
	Config                  *platform.Loader
	Harbor                  registry.Provider
	Recorder                events.EventRecorder
	WorkspaceEnabled        bool
	PlatformNamespace       string
	AccountsNamespace       string
	ManagersNamespace       string
	MaxConcurrentReconciles int
	Now                     func() time.Time

	oidcMu    sync.Mutex
	oidcGroup map[string]string
}

func (r *NamespaceRegistryReconciler) getOIDCGroup(ns string) (string, bool) {
	r.oidcMu.Lock()
	defer r.oidcMu.Unlock()
	if r.oidcGroup == nil {
		return "", false
	}
	v, ok := r.oidcGroup[ns]
	return v, ok
}

func (r *NamespaceRegistryReconciler) setOIDCGroup(ns, group string) {
	r.oidcMu.Lock()
	if r.oidcGroup == nil {
		r.oidcGroup = map[string]string{}
	}
	r.oidcGroup[ns] = group
	r.oidcMu.Unlock()
}

func (r *NamespaceRegistryReconciler) clearOIDCGroup(ns string) {
	r.oidcMu.Lock()
	delete(r.oidcGroup, ns)
	r.oidcMu.Unlock()
}

func registryControllerWorkspace(nr *v1.NamespaceRegistry) (name string, uid types.UID, owned bool) {
	ref := metav1.GetControllerOf(nr)
	if ref != nil && ref.Kind == naming.OwnerKindWorkspace && ref.Name != "" {
		return ref.Name, ref.UID, true
	}
	return "", "", false
}

func isCompanionBuildMode(nr *v1.NamespaceRegistry) bool {
	return nr != nil && nr.Spec.PushSecret == v1.PushSecretCompanionBuildNamespace
}

func registrySecretNames(nr *v1.NamespaceRegistry) (pullName, pushName string) {
	if isCompanionBuildMode(nr) {
		return naming.RegistryPullSecretName, naming.RegistryPushSecretName
	}
	return naming.NamespaceRegistryPullSecretName, naming.NamespaceRegistryPushSecretName
}

func registrySecretLabels(nr *v1.NamespaceRegistry) (writeLabels, matchLabels map[string]string) {
	if wsName, _, owned := registryControllerWorkspace(nr); owned {
		write := map[string]string{
			naming.LabelManagedBy: naming.ManagedBy,
			naming.LabelWorkspace: wsName,
			naming.LabelOwnerKind: naming.OwnerKindNamespaceRegistry,
		}
		// Match labels omit LabelOwnerKind so pre-split Workspace-managed Secrets
		// are seamlessly adopted without credential disruption.
		match := map[string]string{
			naming.LabelManagedBy: naming.ManagedBy,
			naming.LabelWorkspace: wsName,
		}
		return write, match
	}
	lbls := ownerLabels(naming.OwnerKindNamespaceRegistry)
	return lbls, lbls
}

func registryOwnerString(clusterName string, nr *v1.NamespaceRegistry, curNS *corev1.Namespace) string {
	if wsName, wsUID, owned := registryControllerWorkspace(nr); owned {
		id := string(wsUID)
		if id == "" {
			id = wsName
		}
		return formatRegistryOwner(clusterName, id)
	}
	return formatRegistryOwner(clusterName, string(curNS.UID))
}

func registryBuildOwnerName(nr *v1.NamespaceRegistry, ns string) string {
	if wsName, _, owned := registryControllerWorkspace(nr); owned {
		return wsName
	}
	return ns
}

// +kubebuilder:rbac:groups=workspace.scclabs.dev,resources=namespaceregistries,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups=workspace.scclabs.dev,resources=namespaceregistries/status,verbs=get;update;patch
// +kubebuilder:rbac:groups=workspace.scclabs.dev,resources=namespaceregistries/finalizers,verbs=update
// +kubebuilder:rbac:groups="",resources=namespaces;secrets,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups="",resources=serviceaccounts,verbs=get;list;watch;create;update;patch
// +kubebuilder:rbac:groups=networking.k8s.io,resources=networkpolicies,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups=events.k8s.io,resources=events,verbs=create;patch
// +kubebuilder:rbac:groups="",resources=events,verbs=create;patch

func (r *NamespaceRegistryReconciler) base() namespaceReconcilerBase {
	return namespaceReconcilerBase{
		Client:            r.Client,
		APIReader:         r.APIReader,
		Config:            r.Config,
		PlatformNamespace: r.PlatformNamespace,
		AccountsNamespace: r.AccountsNamespace,
		ManagersNamespace: r.ManagersNamespace,
		Now:               r.Now,
	}
}

func (r *NamespaceRegistryReconciler) loadPlatformConfigBestEffort(ctx context.Context, b *namespaceReconcilerBase) (*platform.Config, error) {
	cfg, err := b.platformConfig(ctx)
	if err != nil {
		if apierrors.IsForbidden(err) {
			return platform.Parse(nil)
		}
		return nil, err
	}
	return cfg, nil
}

func (r *NamespaceRegistryReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	log := logf.FromContext(ctx)
	b := r.base()
	nr := &v1.NamespaceRegistry{}
	if err := r.Get(ctx, req.NamespacedName, nr); err != nil {
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}
	ns := nr.Namespace

	if !nr.DeletionTimestamp.IsZero() {
		if !controllerutil.ContainsFinalizer(nr, naming.FinalizerNamespaceRegistry) {
			metrics.DeleteModularReady(naming.OwnerKindNamespaceRegistry, ns)
			return ctrl.Result{}, nil
		}
		if err := r.finalize(ctx, &b, nr, ns); err != nil {
			return ctrl.Result{}, err
		}
		metrics.DeleteModularReady(naming.OwnerKindNamespaceRegistry, ns)
		controllerutil.RemoveFinalizer(nr, naming.FinalizerNamespaceRegistry)
		return ctrl.Result{}, r.Update(ctx, nr)
	}
	if controllerutil.AddFinalizer(nr, naming.FinalizerNamespaceRegistry) {
		if err := r.Update(ctx, nr); err != nil {
			return ctrl.Result{}, err
		}
	}

	orig := nr.DeepCopy()
	nr.Status.ObservedGeneration = nr.Generation

	if isNilRegistryProvider(r.Harbor) {
		nr.Status.WorkspaceRegistryStatus = v1.WorkspaceRegistryStatus{
			Phase:   registryPhaseDisabled,
			Message: "harbor integration is not enabled on this operator",
		}
		setReadyCondition(&nr.Status.Conditions, nr.Generation, metav1.ConditionTrue,
			reasonDisabled, nr.Status.Message)
		metrics.ObserveModularReady(naming.OwnerKindNamespaceRegistry, ns, true)
		return ctrl.Result{}, patchStatusIfChanged(ctx, r, nr, orig, &nr.Status, &orig.Status)
	}

	platformCfg, err := r.loadPlatformConfigBestEffort(ctx, &b)
	if err != nil {
		return ctrl.Result{}, err
	}

	if b.isReservedOrSystemNamespace(ns, platformCfg) {
		nr.Status.WorkspaceRegistryStatus = v1.WorkspaceRegistryStatus{
			Phase:   registryPhaseConflict,
			Message: fmt.Sprintf("namespace %s is reserved by the platform", ns),
		}
		setReadyCondition(&nr.Status.Conditions, nr.Generation, metav1.ConditionFalse,
			reasonReservedNamespace, nr.Status.Message)
		if conditionReason(orig.Status.Conditions, v1.ConditionReady) != reasonReservedNamespace {
			recordEventf(r.Recorder, nr, corev1.EventTypeWarning, reasonReservedNamespace, "Validate",
				"Namespace %s is reserved by the platform", ns)
		}
		metrics.ObserveModularReady(naming.OwnerKindNamespaceRegistry, ns, false)
		return ctrl.Result{}, patchStatusIfChanged(ctx, r, nr, orig, &nr.Status, &orig.Status)
	}

	curNS, active, err := b.getActiveNamespace(ctx, ns)
	if err != nil {
		return ctrl.Result{}, err
	}
	if !active {
		metrics.ObserveModularReady(naming.OwnerKindNamespaceRegistry, ns, false)
		return ctrl.Result{}, nil
	}

	// Mutual exclusion (§3.4): defer to Workspace only for standalone NamespaceRegistries
	// when the enclosing Workspace manages Harbor registry directly without owning this CR.
	_, _, ownedByWS := registryControllerWorkspace(nr)
	if !ownedByWS {
		if managedByWS, wsName, err := r.isWorkspaceManagingRegistry(ctx, curNS); err != nil {
			return ctrl.Result{}, err
		} else if managedByWS {
			if err := r.cleanupSecrets(ctx, &b, nr, ns, true); err != nil {
				return ctrl.Result{}, err
			}
			nr.Status.WorkspaceRegistryStatus = v1.WorkspaceRegistryStatus{
				Phase:   registryPhaseDisabled,
				Message: fmt.Sprintf("registry for namespace %s is managed by Workspace %s", ns, wsName),
			}
			setReadyCondition(&nr.Status.Conditions, nr.Generation, metav1.ConditionFalse,
				reasonManagedByWorkspace, nr.Status.Message)
			metrics.ObserveModularReady(naming.OwnerKindNamespaceRegistry, ns, false)
			return ctrl.Result{}, patchStatusIfChanged(ctx, r, nr, orig, &nr.Status, &orig.Status)
		}
	}

	if nr.Spec.Enabled != nil && !*nr.Spec.Enabled {
		if err := r.cleanupSecrets(ctx, &b, nr, ns, true); err != nil {
			setReadyCondition(&nr.Status.Conditions, nr.Generation, metav1.ConditionFalse, "RevokeFailed", err.Error())
			metrics.ObserveModularReady(naming.OwnerKindNamespaceRegistry, ns, false)
			return ctrl.Result{}, fmt.Errorf("revoke registry credentials: %w", err)
		}
		nr.Status.WorkspaceRegistryStatus = v1.WorkspaceRegistryStatus{
			Phase:   registryPhaseDisabled,
			Message: "registry integration disabled via spec.enabled",
		}
		setReadyCondition(&nr.Status.Conditions, nr.Generation, metav1.ConditionTrue, reasonDisabled, nr.Status.Message)
		metrics.ObserveModularReady(naming.OwnerKindNamespaceRegistry, ns, true)
		return ctrl.Result{}, patchStatusIfChanged(ctx, r, nr, orig, &nr.Status, &orig.Status)
	}

	requeueAfter, err := r.reconcileHarbor(ctx, &b, nr, orig, curNS, platformCfg)
	ready := meta.IsStatusConditionTrue(nr.Status.Conditions, v1.ConditionReady)
	metrics.ObserveModularReady(naming.OwnerKindNamespaceRegistry, ns, ready)
	if err != nil {
		_ = patchStatusIfChanged(ctx, r, nr, orig, &nr.Status, &orig.Status)
		return ctrl.Result{}, err
	}
	if !meta.IsStatusConditionTrue(orig.Status.Conditions, v1.ConditionReady) && ready {
		log.Info("Reconciled NamespaceRegistry", "namespace", ns, "project", nr.Status.Project)
	}
	return ctrl.Result{RequeueAfter: requeueAfter}, patchStatusIfChanged(ctx, r, nr, orig, &nr.Status, &orig.Status)
}

func (r *NamespaceRegistryReconciler) isWorkspaceManagingRegistry(ctx context.Context, curNS *corev1.Namespace) (bool, string, error) {
	wsName := curNS.Labels[naming.LabelWorkspace]
	if wsName == "" {
		return false, "", nil
	}
	if !r.WorkspaceEnabled {
		return true, wsName, nil
	}
	ws := &v1.Workspace{}
	if err := r.Get(ctx, types.NamespacedName{Name: wsName}, ws); err != nil {
		if apierrors.IsNotFound(err) {
			return false, "", nil
		}
		if apierrors.IsForbidden(err) {
			return true, wsName, nil
		}
		return false, "", err
	}
	if !workspaceRegistryEnabled(ws) {
		return false, wsName, nil
	}
	return true, wsName, nil
}

func (r *NamespaceRegistryReconciler) reconcileHarbor(
	ctx context.Context, b *namespaceReconcilerBase, nr, orig *v1.NamespaceRegistry, curNS *corev1.Namespace, platformCfg *platform.Config,
) (time.Duration, error) {
	ns := curNS.Name
	prevConflict := nr.Status.Phase == registryPhaseConflict
	cfg := r.Harbor.Config()
	projectName := r.Harbor.ProjectName(ns)
	if strings.TrimSpace(nr.Spec.Project) != "" {
		projectName = strings.ToLower(strings.TrimSpace(nr.Spec.Project))
	}
	var extraReserved []string
	if platformCfg != nil {
		extraReserved = platformCfg.Registry.ReservedProjects
	}
	if reason, msg := validateHarborProjectName(projectName, cfg.PublicProject, extraReserved...); reason != "" {
		nr.Status.WorkspaceRegistryStatus = v1.WorkspaceRegistryStatus{
			Phase:   registryPhaseConflict,
			Project: projectName,
			Message: msg,
		}
		setReadyCondition(&nr.Status.Conditions, nr.Generation, metav1.ConditionFalse, reason, msg)
		if !prevConflict {
			recordEventf(r.Recorder, nr, corev1.EventTypeWarning, reasonRegistryConflict, "ProvisionRegistry",
				"Registry project %q rejected: %s", projectName, msg)
		}
		return registryConflictRetry, nil
	}

	quotaBytes := cfg.StorageQuotaBytes
	if nr.Spec.StorageQuota != nil {
		quotaBytes = nr.Spec.StorageQuota.Value()
	}
	robotBase := harborRobotBaseName(projectName, cfg.ClusterName)
	oidcGroup := strings.TrimSpace(nr.Spec.OIDCAdminGroup)

	projectSynced := orig != nil &&
		orig.Status.ObservedGeneration == nr.Generation &&
		orig.Status.Phase == registryPhaseReady &&
		orig.Status.Project == projectName &&
		orig.Status.ProjectID > 0 &&
		orig.Status.StorageQuotaBytes != nil && *orig.Status.StorageQuotaBytes == quotaBytes &&
		orig.Status.OCIPrefix == r.Harbor.OCIPrefix(projectName) &&
		orig.Status.PublicOCIPrefix == r.Harbor.PublicOCIPrefix() &&
		orig.Status.ConsoleURL == r.Harbor.ConsoleURL(orig.Status.ProjectID) &&
		orig.Status.APIURL == r.Harbor.ProjectAPIURL(projectName)

	pullSecretName, pushSecretNameConst := registrySecretNames(nr)
	writeLabels, matchLabels := registrySecretLabels(nr)

	proj, retryAfter, err := r.ensureRegistryProject(
		ctx, nr, orig, curNS, projectName, robotBase, pullSecretName, matchLabels, quotaBytes, projectSynced, prevConflict,
	)
	if err != nil || retryAfter > 0 {
		return retryAfter, err
	}

	if oidcGroup != "" {
		if prevGroup, ok := r.getOIDCGroup(ns); !ok || prevGroup != oidcGroup || !projectSynced {
			if err := r.Harbor.EnsureOIDCGroupMember(ctx, proj.Name, oidcGroup); err != nil {
				setReadyCondition(&nr.Status.Conditions, nr.Generation, metav1.ConditionFalse, "OIDCGroupBindFailed", err.Error())
				return 0, fmt.Errorf("bind harbor OIDC group %s: %w", oidcGroup, err)
			}
			r.setOIDCGroup(ns, oidcGroup)
		}
	} else {
		r.clearOIDCGroup(ns)
	}

	ownerDesc := "ns/" + ns
	if wsName, _, owned := registryControllerWorkspace(nr); owned {
		ownerDesc = wsName
	}
	now := b.now()
	reader := b.apiReader()

	pullRequeue, err := reconcileHarborRobotSecret(
		ctx, r.Client, reader, r.Harbor, now, ownerDesc,
		ns, pullSecretName, robotBase+"-pull", writeLabels,
		harborPullPermissions(proj.Name, cfg.PublicProject),
	)
	if err != nil {
		setReadyCondition(&nr.Status.Conditions, nr.Generation, metav1.ConditionFalse,
			"PullSecretFailed", err.Error())
		return 0, fmt.Errorf("reconcile pull robot secret: %w", err)
	}

	var saRequeue time.Duration
	attachDefault := nr.Spec.AttachToDefaultSA == nil || *nr.Spec.AttachToDefaultSA
	if attachDefault {
		saRequeue, err = ensureDefaultSAPullSecret(ctx, r.Client, reader, ns, pullSecretName)
	} else {
		err = removeDefaultSAPullSecret(ctx, r.Client, reader, ns, pullSecretName)
	}
	if err != nil {
		setReadyCondition(&nr.Status.Conditions, nr.Generation, metav1.ConditionFalse,
			"ServiceAccountPatchFailed", err.Error())
		return 0, fmt.Errorf("sync default serviceaccount imagePullSecrets: %w", err)
	}

	pushRequeue, pushSecretName, err := r.reconcilePushSecret(
		ctx, reader, nr, platformCfg, ns, ownerDesc, proj.Name, robotBase, pushSecretNameConst, writeLabels, matchLabels, now,
	)
	if err != nil {
		return 0, err
	}

	qCopy := quotaBytes
	nr.Status.WorkspaceRegistryStatus = v1.WorkspaceRegistryStatus{
		Phase:             registryPhaseReady,
		Project:           proj.Name,
		ProjectID:         proj.ProjectID,
		OCIPrefix:         r.Harbor.OCIPrefix(proj.Name),
		PublicOCIPrefix:   r.Harbor.PublicOCIPrefix(),
		ConsoleURL:        r.Harbor.ConsoleURL(proj.ProjectID),
		APIURL:            r.Harbor.ProjectAPIURL(proj.Name),
		PullSecret:        pullSecretName,
		PushSecret:        pushSecretName,
		StorageQuotaBytes: &qCopy,
	}
	setReadyCondition(&nr.Status.Conditions, nr.Generation, metav1.ConditionTrue,
		"Provisioned", fmt.Sprintf("harbor project %s is ready", proj.Name))
	return minPositiveDuration(pullRequeue, saRequeue, pushRequeue), nil
}

func (r *NamespaceRegistryReconciler) ensureRegistryProject(
	ctx context.Context,
	nr, orig *v1.NamespaceRegistry,
	curNS *corev1.Namespace,
	projectName, robotBase, pullSecretName string,
	matchLabels map[string]string,
	quotaBytes int64,
	projectSynced, prevConflict bool,
) (*registry.ProjectInfo, time.Duration, error) {
	if projectSynced {
		return &registry.ProjectInfo{
			Name:      orig.Status.Project,
			ProjectID: orig.Status.ProjectID,
		}, 0, nil
	}
	cfg := r.Harbor.Config()
	owner := registryOwnerString(cfg.ClusterName, nr, curNS)
	var knownID int64
	if nr.Status.Project == projectName {
		knownID = nr.Status.ProjectID
	}
	claimUnlabeled, err := r.holdsRobotFor(ctx, curNS.Name, pullSecretName, matchLabels, projectName, robotBase)
	if err != nil {
		return nil, 0, fmt.Errorf("inspect existing registry secret: %w", err)
	}
	proj, err := r.Harbor.EnsureProject(ctx, registry.EnsureProjectRequest{
		Name:              projectName,
		StorageQuotaBytes: quotaBytes,
		Owner:             owner,
		AllowAdopt:        nr.Spec.AllowAdopt,
		KnownProjectID:    knownID,
		ClaimUnlabeled:    claimUnlabeled,
	})
	if err != nil {
		if errors.Is(err, registry.ErrProjectConflict) {
			nr.Status.WorkspaceRegistryStatus = v1.WorkspaceRegistryStatus{
				Phase:   registryPhaseConflict,
				Project: projectName,
				Message: err.Error(),
			}
			setReadyCondition(&nr.Status.Conditions, nr.Generation, metav1.ConditionFalse,
				reasonRegistryConflict, err.Error())
			if !prevConflict {
				recordEventf(r.Recorder, nr, corev1.EventTypeWarning, reasonRegistryConflict, "ProvisionRegistry",
					"Registry project %q conflict: %s", projectName, err.Error())
			}
			return nil, registryConflictRetry, nil
		}
		nr.Status.WorkspaceRegistryStatus = v1.WorkspaceRegistryStatus{
			Phase:   registryPhaseError,
			Project: projectName,
			Message: err.Error(),
		}
		setReadyCondition(&nr.Status.Conditions, nr.Generation, metav1.ConditionFalse,
			"RegistryError", err.Error())
		return nil, 0, fmt.Errorf("ensure harbor project %s: %w", projectName, err)
	}
	return proj, 0, nil
}

func (r *NamespaceRegistryReconciler) reconcilePushSecret(
	ctx context.Context,
	reader client.Reader,
	nr *v1.NamespaceRegistry,
	platformCfg *platform.Config,
	ns, ownerDesc, projectName, robotBase, pushSecretNameConst string,
	writeLabels, matchLabels map[string]string,
	now time.Time,
) (time.Duration, string, error) {
	switch nr.Spec.PushSecret {
	case v1.PushSecretCompanionBuildNamespace:
		bns := naming.BuildNamespace(ns)
		buildOwner := registryBuildOwnerName(nr, ns)
		if err := ensureBuildNamespaceForRegistry(ctx, r.Client, reader, platformCfg, bns, buildOwner); err != nil {
			setReadyCondition(&nr.Status.Conditions, nr.Generation, metav1.ConditionFalse,
				"BuildNamespaceFailed", err.Error())
			return 0, "", fmt.Errorf("ensure build namespace %s: %w", bns, err)
		}
		pushRequeue, err := reconcileHarborRobotSecret(
			ctx, r.Client, reader, r.Harbor, now, ownerDesc,
			bns, pushSecretNameConst, robotBase+"-push", writeLabels,
			harborPushPermissions(projectName),
		)
		if err != nil {
			setReadyCondition(&nr.Status.Conditions, nr.Generation, metav1.ConditionFalse,
				"PushSecretFailed", err.Error())
			return 0, "", fmt.Errorf("reconcile push robot secret: %w", err)
		}
		return pushRequeue, pushSecretNameConst, nil
	case v1.PushSecretSameNamespace:
		pushRequeue, err := reconcileHarborRobotSecret(
			ctx, r.Client, reader, r.Harbor, now, ownerDesc,
			ns, pushSecretNameConst, robotBase+"-push", writeLabels,
			harborPushPermissions(projectName),
		)
		if err != nil {
			setReadyCondition(&nr.Status.Conditions, nr.Generation, metav1.ConditionFalse,
				"PushSecretFailed", err.Error())
			return 0, "", fmt.Errorf("reconcile push robot secret: %w", err)
		}
		return pushRequeue, pushSecretNameConst, nil
	default:
		if err := revokeHarborRobotSecret(
			ctx, r.Client, reader, r.Harbor, ownerDesc,
			types.NamespacedName{Namespace: ns, Name: naming.NamespaceRegistryPushSecretName}, matchLabels, true,
		); err != nil {
			return 0, "", err
		}
		return 0, "", nil
	}
}

func (r *NamespaceRegistryReconciler) holdsRobotFor(
	ctx context.Context, ns, pullSecretName string, matchLabels map[string]string, project, robotBase string,
) (bool, error) {
	sec := &corev1.Secret{}
	err := r.Get(ctx, types.NamespacedName{Namespace: ns, Name: pullSecretName}, sec)
	if apierrors.IsNotFound(err) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	if !registrySecretOwned(sec, matchLabels) {
		return false, nil
	}
	name := sec.Annotations[naming.AnnotationRobotName]
	slot := sec.Annotations[naming.AnnotationRobotSlot]
	if name == "" || slot == "" {
		return false, nil
	}
	for _, base := range []string{robotBase, project} {
		if strings.HasSuffix(name, "$"+base+"-pull-"+slot) {
			return true, nil
		}
	}
	return false, nil
}

func (r *NamespaceRegistryReconciler) cleanupSecrets(
	ctx context.Context, b *namespaceReconcilerBase, nr *v1.NamespaceRegistry, ns string, deleteSecrets bool,
) error {
	r.clearOIDCGroup(ns)
	ownerDesc := "ns/" + ns
	if wsName, _, owned := registryControllerWorkspace(nr); owned {
		ownerDesc = wsName
	}
	_, matchLabels := registrySecretLabels(nr)
	pullName, pushName := registrySecretNames(nr)
	reader := b.apiReader()
	targets := []types.NamespacedName{
		{Namespace: ns, Name: pullName},
	}
	if isCompanionBuildMode(nr) {
		targets = append(targets, types.NamespacedName{Namespace: naming.BuildNamespace(ns), Name: pushName})
	} else {
		targets = append(targets, types.NamespacedName{Namespace: ns, Name: pushName})
	}
	for _, target := range targets {
		if err := revokeHarborRobotSecret(
			ctx, r.Client, reader, r.Harbor, ownerDesc, target, matchLabels, deleteSecrets,
		); err != nil {
			return err
		}
	}
	if deleteSecrets {
		return removeDefaultSAPullSecret(ctx, r.Client, reader, ns, pullName)
	}
	return nil
}

func (r *NamespaceRegistryReconciler) finalize(ctx context.Context, b *namespaceReconcilerBase, nr *v1.NamespaceRegistry, ns string) error {
	log := logf.FromContext(ctx)
	if err := r.cleanupSecrets(ctx, b, nr, ns, true); err != nil {
		return err
	}
	if isCompanionBuildMode(nr) && nr.Spec.DeletionPolicy == v1.DeletionDelete {
		buildOwner := registryBuildOwnerName(nr, ns)
		if err := deleteOwnedBuildNamespaceByName(ctx, r.Client, ns, buildOwner); err != nil {
			return err
		}
	}
	if isNilRegistryProvider(r.Harbor) || nr.Spec.DeletionPolicy != v1.DeletionDelete || nr.Status.Project == "" {
		return nil
	}
	curNS := &corev1.Namespace{}
	if err := r.Get(ctx, types.NamespacedName{Name: ns}, curNS); err != nil {
		if apierrors.IsNotFound(err) {
			return nil
		}
		return err
	}
	project := nr.Status.Project
	owner, found, err := r.Harbor.ProjectOwner(ctx, project)
	if err != nil {
		return fmt.Errorf("check harbor project %s owner: %w", project, err)
	}
	if !found {
		return nil
	}
	if want := registryOwnerString(r.Harbor.Config().ClusterName, nr, curNS); owner != want {
		log.Info("Retaining Harbor project not owned by NamespaceRegistry",
			"namespace", ns, "project", project, "owner", owner)
		return nil
	}
	if err := r.Harbor.DeleteProject(ctx, project); err != nil {
		if errors.Is(err, registry.ErrProjectNotEmpty) {
			log.Info("Retaining non-empty Harbor project for NamespaceRegistry", "namespace", ns, "project", project)
			return nil
		}
		return fmt.Errorf("delete harbor project %s: %w", project, err)
	}
	log.Info("Deleted Harbor project for NamespaceRegistry", "namespace", ns, "project", project)
	return nil
}

func ensureBuildNamespaceForRegistry(
	ctx context.Context, c client.Client, reader client.Reader, platformCfg *platform.Config, bns, ownerName string,
) error {
	cur := &corev1.Namespace{}
	err := c.Get(ctx, types.NamespacedName{Name: bns}, cur)
	if err == nil {
		if owner := cur.Labels[naming.LabelBuildFor]; owner != "" && owner != ownerName {
			return &namespaceConflictError{ns: bns}
		}
		if wsOwner := cur.Labels[naming.LabelWorkspace]; wsOwner != "" {
			if wsOwner != ownerName {
				return &namespaceConflictError{ns: bns}
			}
			if patchErr := patchNamespaceLabel(ctx, c, cur, naming.LabelWorkspace, ""); patchErr != nil {
				return patchErr
			}
		}
	} else if !apierrors.IsNotFound(err) {
		return err
	}

	labels := map[string]string{
		naming.LabelManagedBy:                naming.ManagedBy,
		naming.LabelBuildFor:                 ownerName,
		"pod-security.kubernetes.io/enforce": platform.PodSecurityBaseline,
		"pod-security.kubernetes.io/audit":   platform.PodSecurityBaseline,
		"pod-security.kubernetes.io/warn":    platform.PodSecurityBaseline,
	}
	if _, err := applyIfChanged(ctx, c, &corev1.Namespace{
		TypeMeta:   metav1.TypeMeta{APIVersion: "v1", Kind: kindNamespace},
		ObjectMeta: metav1.ObjectMeta{Name: bns, Labels: labels},
	}); err != nil {
		return fmt.Errorf("apply build Namespace: %w", err)
	}
	sa := &corev1.ServiceAccount{}
	if err := reader.Get(ctx, types.NamespacedName{Namespace: bns, Name: defaultServiceAccount}, sa); apierrors.IsNotFound(err) {
		f := false
		if err := c.Create(ctx, &corev1.ServiceAccount{
			ObjectMeta:                   metav1.ObjectMeta{Name: defaultServiceAccount, Namespace: bns},
			AutomountServiceAccountToken: &f,
		}); err != nil && !apierrors.IsAlreadyExists(err) {
			return fmt.Errorf("ensure build default ServiceAccount: %w", err)
		}
	} else if err != nil {
		return fmt.Errorf("ensure build default ServiceAccount: %w", err)
	}
	if _, err := applyIfChanged(ctx, c, buildBuildNamespaceNetworkPolicy(platformCfg, bns, ownerName)); err != nil {
		return fmt.Errorf("apply build NetworkPolicy: %w", err)
	}
	return nil
}

func deleteOwnedBuildNamespaceByName(ctx context.Context, c client.Client, ns, ownerName string) error {
	bns := naming.BuildNamespace(ns)
	cur := &corev1.Namespace{}
	if err := c.Get(ctx, types.NamespacedName{Name: bns}, cur); err != nil {
		if apierrors.IsNotFound(err) {
			return nil
		}
		return err
	}
	if cur.Labels[naming.LabelBuildFor] != ownerName && cur.Labels[naming.LabelWorkspace] != ownerName {
		return nil
	}
	if !cur.DeletionTimestamp.IsZero() {
		return nil
	}
	return client.IgnoreNotFound(c.Delete(ctx, cur))
}

func workspaceRegistryEnabled(ws *v1.Workspace) bool {
	return ws == nil || ws.Spec.Registry == nil || ws.Spec.Registry.Enabled == nil || *ws.Spec.Registry.Enabled
}

func workspaceRegistryWatchPredicate() predicate.Predicate {
	hasNamespace := func(o client.Object) bool {
		ws, ok := o.(*v1.Workspace)
		return ok && ws.Status.Namespace != ""
	}
	return predicate.Funcs{
		CreateFunc:  func(e event.CreateEvent) bool { return hasNamespace(e.Object) },
		DeleteFunc:  func(e event.DeleteEvent) bool { return hasNamespace(e.Object) },
		GenericFunc: func(event.GenericEvent) bool { return false },
		UpdateFunc: func(e event.UpdateEvent) bool {
			oldWS, okOld := e.ObjectOld.(*v1.Workspace)
			newWS, okNew := e.ObjectNew.(*v1.Workspace)
			if !okOld || !okNew {
				return false
			}
			if oldWS.Status.Namespace == "" && newWS.Status.Namespace == "" {
				return false
			}
			return oldWS.Status.Namespace != newWS.Status.Namespace ||
				workspaceRegistryEnabled(oldWS) != workspaceRegistryEnabled(newWS) ||
				oldWS.DeletionTimestamp.IsZero() != newWS.DeletionTimestamp.IsZero()
		},
	}
}

func (r *NamespaceRegistryReconciler) SetupWithManager(mgr ctrl.Manager) error {
	byNamespace := handler.EnqueueRequestsFromMapFunc(func(_ context.Context, o client.Object) []reconcile.Request {
		return []reconcile.Request{{NamespacedName: types.NamespacedName{Namespace: o.GetName(), Name: singletonCRName}}}
	})
	bySecret := handler.EnqueueRequestsFromMapFunc(func(_ context.Context, o client.Object) []reconcile.Request {
		if o.GetLabels()[naming.LabelOwnerKind] == naming.OwnerKindNamespaceRegistry && o.GetNamespace() != "" {
			targetNS := strings.TrimSuffix(o.GetNamespace(), naming.BuildNamespaceSuffix)
			return []reconcile.Request{{NamespacedName: types.NamespacedName{Namespace: targetNS, Name: singletonCRName}}}
		}
		return nil
	})
	b := ctrl.NewControllerManagedBy(mgr).
		For(&v1.NamespaceRegistry{}, builder.WithPredicates(specOrDeletionPredicate)).
		Watches(&corev1.Namespace{}, byNamespace, builder.WithPredicates(namespaceRelevantPredicate)).
		Watches(&corev1.Secret{}, bySecret, builder.WithPredicates(ownerKindPredicate(naming.OwnerKindNamespaceRegistry))).
		WithOptions(controllerOptions(r.MaxConcurrentReconciles))
	if r.WorkspaceEnabled {
		byWorkspace := handler.EnqueueRequestsFromMapFunc(func(_ context.Context, o client.Object) []reconcile.Request {
			ws, ok := o.(*v1.Workspace)
			if !ok || ws.Status.Namespace == "" {
				return nil
			}
			return []reconcile.Request{{NamespacedName: types.NamespacedName{Namespace: ws.Status.Namespace, Name: singletonCRName}}}
		})
		b = b.Watches(&v1.Workspace{}, byWorkspace, builder.WithPredicates(workspaceRegistryWatchPredicate()))
	}
	return b.Named("namespaceregistry").Complete(r)
}
