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
	"net/url"
	"slices"
	"strings"
	"time"

	corev1 "k8s.io/api/core/v1"
	networkingv1 "k8s.io/api/networking/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	storagev1 "k8s.io/api/storage/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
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
	"github.com/scclabs/workspace/pkg/harbor"
	"github.com/scclabs/workspace/pkg/instancetype"
	"github.com/scclabs/workspace/pkg/kf"
	"github.com/scclabs/workspace/pkg/metrics"
	"github.com/scclabs/workspace/pkg/naming"
	"github.com/scclabs/workspace/pkg/platform"
)

const (
	fieldOwner           = client.FieldOwner("workspace")
	keyMatchLabels       = "matchLabels"
	keyToEndpoints       = "toEndpoints"
	keyToEntities        = "toEntities"
	keyToPorts           = "toPorts"
	keyToCIDR            = "toCIDR"
	keyToCIDRSet         = "toCIDRSet"
	keyPorts             = "ports"
	keyPort              = "port"
	keyEndPort           = "endPort"
	keyProtocol          = "protocol"
	protoTCP             = "TCP"
	entityHost           = "host"
	entityCluster        = "cluster"
	entityKubeAPIServer  = "kube-apiserver"
	valueTrue            = "true"
	phaseRunning         = "Running"
	phaseSuspended       = "Suspended"
	gatewayDedicatedMode = "Dedicated"
)

// WorkspaceReconciler turns a Workspace into an isolated Namespace with on-demand
// storage/freeze ResourceQuota, network isolation, and Kueue queues.
type WorkspaceReconciler struct {
	client.Client
	// APIReader reads objects outside the label-filtered cache.
	APIReader  client.Reader
	Scheme     *runtime.Scheme
	RESTMapper meta.RESTMapper
	Config     *platform.Loader
	// Kueue is false when the cluster serves no Kueue v1beta2 API or --enable-kueue=false.
	Kueue bool
	// ResourcePoolEnabled mirrors --enable-resourcepool-controller. When false together with
	// Kueue=false, Node/Pod/ResourcePool watches and queue lists are skipped completely.
	ResourcePoolEnabled bool
	// Harbor optionally provisions workspace Harbor projects and dual-slot pull/push robot Secrets.
	Harbor *harbor.Client
	// PlatformClientSA optionally names the legacy static platform ServiceAccount
	// merged into workspace-platform-managers inside each managed Workspace namespace.
	PlatformClientSA        string
	PlatformClientNamespace string
	// AccountsNamespace holds Tier 2 per-Workspace tenant ServiceAccounts.
	AccountsNamespace string
	// ManagersNamespace holds Tier 1 global platform/workspace manager ServiceAccounts.
	ManagersNamespace string
	// Now overrides time.Now in tests.
	Now func() time.Time
}

// +kubebuilder:rbac:groups=workspace.scclabs.dev,resources=workspaces,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups=workspace.scclabs.dev,resources=workspaces/status,verbs=get;update;patch
// +kubebuilder:rbac:groups=workspace.scclabs.dev,resources=workspaces/finalizers,verbs=update
// +kubebuilder:rbac:groups="",resources=namespaces;resourcequotas;secrets;configmaps,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups="",resources=serviceaccounts,verbs=get;list;watch;create;update;patch
// +kubebuilder:rbac:groups=rbac.authorization.k8s.io,resources=rolebindings,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups=rbac.authorization.k8s.io,resources=clusterroles,resourceNames=workspace-admin,verbs=bind
// +kubebuilder:rbac:groups="",resources=pods;nodes;persistentvolumeclaims,verbs=get;list;watch
// +kubebuilder:rbac:groups=apps,resources=deployments;replicasets;statefulsets,verbs=get
// +kubebuilder:rbac:groups=batch,resources=jobs,verbs=get
// +kubebuilder:rbac:groups=jobset.x-k8s.io,resources=jobsets,verbs=get
// +kubebuilder:rbac:groups=leaderworkerset.x-k8s.io,resources=leaderworkersets,verbs=get
// +kubebuilder:rbac:groups=kubeflow.org,resources=mpijobs;pytorchjobs;tfjobs;paddlejobs;xgboostjobs;jaxjobs,verbs=get
// +kubebuilder:rbac:groups=trainer.kubeflow.org,resources=trainjobs,verbs=get
// +kubebuilder:rbac:groups=ray.io,resources=rayclusters;rayjobs,verbs=get
// +kubebuilder:rbac:groups=networking.k8s.io,resources=networkpolicies,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups=cilium.io,resources=ciliumnetworkpolicies,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups=kueue.x-k8s.io,resources=clusterqueues;localqueues,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups=workspace.scclabs.dev,resources=resourcepools,verbs=get;list;watch
// +kubebuilder:rbac:groups=storage.k8s.io,resources=storageclasses,verbs=get;list;watch

func (r *WorkspaceReconciler) restMapper() meta.RESTMapper {
	if r.RESTMapper != nil {
		return r.RESTMapper
	}
	if r.Client != nil {
		return r.Client.RESTMapper()
	}
	return nil
}

func (r *WorkspaceReconciler) apiReader() client.Reader {
	if r.APIReader != nil {
		return r.APIReader
	}
	return r.Client
}

func (r *WorkspaceReconciler) accountsNamespace() string {
	if ns := strings.TrimSpace(r.AccountsNamespace); ns != "" {
		return ns
	}
	return naming.AccountsNamespace
}

func (r *WorkspaceReconciler) managersNamespace() string {
	if ns := strings.TrimSpace(r.ManagersNamespace); ns != "" {
		return ns
	}
	return naming.ManagersNamespace
}

func (r *WorkspaceReconciler) platformNamespace() string {
	if r.Config != nil && strings.TrimSpace(r.Config.Namespace) != "" {
		return strings.TrimSpace(r.Config.Namespace)
	}
	return platform.Namespace()
}

func targetNamespace(ws *v1.Workspace, cfg *platform.Config) string {
	if ws.Spec.Namespace != "" {
		return ws.Spec.Namespace
	}
	return naming.Namespace(cfg.NamespacePrefix, ws.Name)
}

func (r *WorkspaceReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	log := logf.FromContext(ctx)
	ws := &v1.Workspace{}
	if err := r.Get(ctx, req.NamespacedName, ws); err != nil {
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}
	cfg, err := r.Config.Get(ctx)
	if err != nil {
		return ctrl.Result{}, err
	}
	ns := targetNamespace(ws, cfg)

	if !ws.DeletionTimestamp.IsZero() {
		if !controllerutil.ContainsFinalizer(ws, naming.FinalizerWorkspace) {
			return ctrl.Result{}, nil
		}
		done, err := r.finalize(ctx, ws, ns)
		if err != nil || !done {
			return ctrl.Result{RequeueAfter: 5 * time.Second}, err
		}
		metrics.DeleteWorkspace(ws.Name)
		controllerutil.RemoveFinalizer(ws, naming.FinalizerWorkspace)
		return ctrl.Result{}, r.Update(ctx, ws)
	}
	if controllerutil.AddFinalizer(ws, naming.FinalizerWorkspace) {
		if err := r.Update(ctx, ws); err != nil {
			return ctrl.Result{}, err
		}
	}

	orig := ws.DeepCopy()
	ws.Status.Namespace = ns
	ws.Status.ObservedGeneration = ws.Generation
	requeueAfter, err := r.reconcileWorkspace(ctx, ws, cfg, ns)
	if err != nil {
		metrics.ObserveWorkspace(ws.Name, false, nil)
		return r.handleReconcileError(ctx, ws, orig, err)
	}
	setCondition(ws, v1.ConditionReady, metav1.ConditionTrue, phaseReady, "")
	if ws.Spec.Suspend {
		ws.Status.Phase = phaseSuspended
	} else {
		ws.Status.Phase = phaseRunning
	}
	if !meta.IsStatusConditionTrue(orig.Status.Conditions, v1.ConditionReady) {
		log.Info("Reconciled Workspace", "namespace", ns)
	}
	return ctrl.Result{RequeueAfter: requeueAfter}, r.Status().Patch(ctx, ws, statusPatch(orig))
}

func (r *WorkspaceReconciler) handleReconcileError(
	ctx context.Context, ws, orig *v1.Workspace, err error,
) (ctrl.Result, error) {
	ws.Status.Phase = "Failed"
	if _, ok := errors.AsType[*namespaceConflictError](err); ok {
		setCondition(ws, v1.ConditionReady, metav1.ConditionFalse, "NamespaceConflict", err.Error())
		return ctrl.Result{}, r.Status().Patch(ctx, ws, statusPatch(orig))
	}
	if pae, ok := errors.AsType[*poolAccessError](err); ok {
		setCondition(ws, v1.ConditionReady, metav1.ConditionFalse, pae.reason, pae.Error())
		return ctrl.Result{}, r.Status().Patch(ctx, ws, statusPatch(orig))
	}
	setCondition(ws, v1.ConditionReady, metav1.ConditionFalse, "ReconcileError", err.Error())
	_ = r.Status().Patch(ctx, ws, statusPatch(orig))
	return ctrl.Result{}, err
}

func setCondition(ws *v1.Workspace, condType string, s metav1.ConditionStatus, reason, msg string) {
	meta.SetStatusCondition(&ws.Status.Conditions, metav1.Condition{
		Type: condType, Status: s, Reason: reason, Message: msg, ObservedGeneration: ws.Generation,
	})
}

type namespaceConflictError struct{ ns string }

func (e *namespaceConflictError) Error() string {
	return fmt.Sprintf("namespace %s exists and does not belong to this workspace", e.ns)
}

func workspaceLabels(ws *v1.Workspace) map[string]string {
	return map[string]string{naming.LabelManagedBy: naming.ManagedBy, naming.LabelWorkspace: ws.Name}
}

// apply server-side applies obj (typed or unstructured) as the workspace field owner.
func apply(ctx context.Context, c client.Client, obj client.Object) error {
	u := &unstructured.Unstructured{}
	if uo, ok := obj.(*unstructured.Unstructured); ok {
		u = uo
	} else {
		m, err := runtime.DefaultUnstructuredConverter.ToUnstructured(obj)
		if err != nil {
			return err
		}
		u.Object = m
		gvk, err := c.GroupVersionKindFor(obj)
		if err != nil {
			return err
		}
		u.SetGroupVersionKind(gvk)
	}
	unstructured.RemoveNestedField(u.Object, naming.KeyMetadata, "creationTimestamp")
	unstructured.RemoveNestedField(u.Object, naming.KeyStatus)
	return c.Apply(ctx, client.ApplyConfigurationFromUnstructured(u), fieldOwner, client.ForceOwnership)
}

func (r *WorkspaceReconciler) reconcileWorkspace(
	ctx context.Context, ws *v1.Workspace, cfg *platform.Config, ns string,
) (time.Duration, error) {
	adopted, err := r.ensureNamespaceWithAdopted(ctx, ws, cfg, ns)
	if err != nil {
		setCondition(ws, v1.ConditionNamespace, metav1.ConditionFalse, "CreateFailed", err.Error())
		return 0, err
	}
	if !adopted {
		if err := r.ensureDefaultServiceAccount(ctx, ns); err != nil {
			setCondition(ws, v1.ConditionNamespace, metav1.ConditionFalse, "ServiceAccountFailed", err.Error())
			return 0, err
		}
	}
	if err := r.ensureJuiceFSMaskConfigMap(ctx, ws, ns); err != nil {
		setCondition(ws, v1.ConditionNamespace, metav1.ConditionFalse, "MaskConfigMapFailed", err.Error())
		return 0, err
	}
	if err := r.ensurePlatformClientRoleBinding(ctx, ws, ns); err != nil {
		setCondition(ws, v1.ConditionNamespace, metav1.ConditionFalse, "RoleBindingFailed", err.Error())
		return 0, err
	}
	setCondition(ws, v1.ConditionNamespace, metav1.ConditionTrue, "Provisioned", "namespace "+ns+" is ready")

	if err := r.reconcileQuota(ctx, ws, cfg, ns); err != nil {
		setCondition(ws, v1.ConditionQuota, metav1.ConditionFalse, "ApplyFailed", err.Error())
		return 0, err
	}

	if err := r.reconcileNetwork(ctx, ws, cfg, ns); err != nil {
		setCondition(ws, v1.ConditionNetwork, metav1.ConditionFalse, "ApplyFailed", err.Error())
		return 0, err
	}

	qRes, err := r.reconcileQueues(ctx, ws, cfg, ns)
	if err != nil {
		setCondition(ws, v1.ConditionQueues, metav1.ConditionFalse, "QueueFailed", err.Error())
		return 0, err
	}
	if qRes.kueueApplied {
		setCondition(ws, v1.ConditionQueues, metav1.ConditionTrue, "Applied", qRes.kueueMsg)
	} else {
		reason := qRes.kueueReason
		if reason == "" {
			reason = "KueueNotInstalled"
		}
		setCondition(ws, v1.ConditionQueues, metav1.ConditionFalse, reason, qRes.kueueMsg)
	}

	ws.Status.ClusterQueue = qRes.defaultCQ
	ws.Status.LocalQueue = qRes.defaultLQ
	ws.Status.Queues = qRes.queues
	if len(qRes.allocatedGPUs) > 0 {
		ws.Status.AllocatedGPUs = qRes.allocatedGPUs
	} else {
		ws.Status.AllocatedGPUs = nil
	}

	obsSt, obsPending, err := projectObservabilityStatus(ctx, r.apiReader(), cfg, ns)
	if err != nil {
		return 0, err
	}
	ws.Status.Observability = obsSt

	// Registry runs last so a Harbor outage never blocks queue projection.
	requeueAfter, err := r.reconcileRegistry(ctx, ws, ns)
	if err != nil {
		return 0, err
	}
	if obsPending && (requeueAfter == 0 || requeueAfter > 2*time.Second) {
		requeueAfter = 2 * time.Second
	}

	metrics.ObserveWorkspace(ws.Name, true, qRes.guaranteedByFamily)
	return requeueAfter, nil
}

// observabilityStatus derives the workspace monitoring endpoints from the
// platform config; nil when the platform publishes none.
func observabilityStatus(cfg *platform.Config, ns string) *v1.WorkspaceObservabilityStatus {
	o := cfg.Observability
	if o.MetricsGatewayURL == "" && o.GrafanaURL == "" {
		return nil
	}
	st := &v1.WorkspaceObservabilityStatus{GrafanaURL: o.GrafanaURL}
	if o.MetricsGatewayURL != "" {
		st.MetricsURL = o.MetricsGatewayURL + "/ns/" + url.PathEscape(ns) + "/prometheus"
	}
	return st
}

func trashRetentionValue(ws *v1.Workspace, cfg *platform.Config) string {
	if ws.Spec.TrashRetention != nil && ws.Spec.TrashRetention.Duration > 0 {
		return ws.Spec.TrashRetention.Duration.String()
	}
	return cfg.Storage.DefaultTrashRetention
}

func effectiveInstanceTypePolicy(ws *v1.Workspace, cfg *platform.Config) v1.InstanceTypePolicy {
	if ws != nil && ws.Spec.Compute != nil && ws.Spec.Compute.InstanceTypePolicy != "" {
		return ws.Spec.Compute.InstanceTypePolicy
	}
	if cfg != nil && cfg.InstanceTypes.DefaultPolicy == string(v1.InstanceTypePolicyOptional) {
		return v1.InstanceTypePolicyOptional
	}
	return v1.InstanceTypePolicyStrict
}

func (r *WorkspaceReconciler) ensureNamespace(
	ctx context.Context, ws *v1.Workspace, cfg *platform.Config, ns string,
) error {
	_, err := r.ensureNamespaceWithAdopted(ctx, ws, cfg, ns)
	return err
}

func (r *WorkspaceReconciler) ensureNamespaceWithAdopted(
	ctx context.Context, ws *v1.Workspace, cfg *platform.Config, ns string,
) (bool, error) {
	if naming.IsReservedNamespace(ns, r.platformNamespace(), r.accountsNamespace(), r.managersNamespace()) {
		return false, &namespaceConflictError{ns: ns}
	}
	cur := &corev1.Namespace{}
	err := r.apiReader().Get(ctx, types.NamespacedName{Name: ns}, cur)
	var adopted bool
	switch {
	case err == nil:
		owner := cur.Labels[naming.LabelWorkspace]
		switch {
		case owner == ws.Name:
			adopted = cur.Annotations[naming.AnnotationAdopted] == valueTrue
		case owner == "" && ws.Spec.AdoptExistingNamespace:
			adopted = true
		default:
			return false, &namespaceConflictError{ns: ns}
		}
	case apierrors.IsNotFound(err):
		adopted = false
	default:
		return false, err
	}

	labels := workspaceLabels(ws)
	instanceTypePolicy := effectiveInstanceTypePolicy(ws, cfg)
	if adopted && (ws.Spec.Compute == nil || ws.Spec.Compute.InstanceTypePolicy == "") {
		// An adopted Namespace already runs third-party workloads. security-policy=enforce
		// treats a missing instance-type-policy as Strict, which would reject every Pod that
		// does not declare an InstanceType, so adoption defaults to Optional unless the
		// Workspace explicitly asks for Strict.
		instanceTypePolicy = v1.InstanceTypePolicyOptional
	}
	labels[naming.LabelInstanceTypePolicy] = string(instanceTypePolicy)
	labels[naming.LabelNetworkIsolated] = valueTrue
	labels[naming.LabelWebhookMutate] = valueTrue
	labels[naming.LabelSecurityPolicy] = naming.SecurityPolicyEnforce
	labels[naming.LabelKueueManaged] = valueTrue
	if (cfg.Observability.MetricsGatewayURL != "" || cfg.Observability.GrafanaURL != "") && !ws.Spec.Suspend {
		labels[naming.LabelObservabilityEnabled] = valueTrue
	}
	if !adopted {
		if cfg.PodSecurity.Enforce != "" {
			labels["pod-security.kubernetes.io/enforce"] = cfg.PodSecurity.Enforce
		}
		if cfg.PodSecurity.Audit != "" {
			labels["pod-security.kubernetes.io/audit"] = cfg.PodSecurity.Audit
		}
		if cfg.PodSecurity.Warn != "" {
			labels["pod-security.kubernetes.io/warn"] = cfg.PodSecurity.Warn
		}
	}
	annotations := map[string]string{naming.AnnotationTrashRetention: trashRetentionValue(ws, cfg)}
	if adopted {
		annotations[naming.AnnotationAdopted] = valueTrue
	}
	return adopted, apply(ctx, r.Client, &corev1.Namespace{
		TypeMeta: metav1.TypeMeta{APIVersion: "v1", Kind: "Namespace"},
		ObjectMeta: metav1.ObjectMeta{
			Name:        ns,
			Labels:      labels,
			Annotations: annotations,
		},
	})
}

// ensureDefaultServiceAccount disables automountServiceAccountToken on the
// workspace namespace's default ServiceAccount so tenant workloads do not
// receive an unnecessary Kubernetes API token by default.
func (r *WorkspaceReconciler) ensureDefaultServiceAccount(ctx context.Context, ns string) error {
	automount := false
	return apply(ctx, r.Client, &corev1.ServiceAccount{
		TypeMeta:                     metav1.TypeMeta{APIVersion: "v1", Kind: "ServiceAccount"},
		ObjectMeta:                   metav1.ObjectMeta{Name: "default", Namespace: ns},
		AutomountServiceAccountToken: &automount,
	})
}

// ensureJuiceFSMaskConfigMap provisions an immutable empty-file ConfigMap used
// by PodMutator to mask JuiceFS virtual .config files inside tenant containers.
func (r *WorkspaceReconciler) ensureJuiceFSMaskConfigMap(ctx context.Context, ws *v1.Workspace, ns string) error {
	immutable := true
	return apply(ctx, r.Client, &corev1.ConfigMap{
		TypeMeta: metav1.TypeMeta{APIVersion: "v1", Kind: "ConfigMap"},
		ObjectMeta: metav1.ObjectMeta{
			Name:      naming.JuiceFSMaskConfigMapName,
			Namespace: ns,
			Labels:    workspaceLabels(ws),
		},
		Immutable: &immutable,
		Data:      map[string]string{"empty": ""},
	})
}

func (r *WorkspaceReconciler) ensurePlatformClientRoleBinding(ctx context.Context, ws *v1.Workspace, ns string) error {
	// Pre-0.18 releases bound the static platform client via "<sa>-admin"; that
	// binding is now merged into workspace-platform-managers, so drop the legacy
	// copy on upgrade or it would keep granting workspace-admin after suspend.
	if legacy := strings.TrimSpace(r.PlatformClientSA); legacy != "" {
		legacyRB := &rbacv1.RoleBinding{ObjectMeta: metav1.ObjectMeta{Name: legacy + "-admin", Namespace: ns}}
		if err := r.Delete(ctx, legacyRB); client.IgnoreNotFound(err) != nil {
			return err
		}
	}
	subjects, err := r.activePlatformSubjects(ctx)
	if err != nil {
		return err
	}
	if len(subjects) == 0 {
		rb := &rbacv1.RoleBinding{ObjectMeta: metav1.ObjectMeta{
			Name:      naming.PlatformManagersRoleBindingName,
			Namespace: ns,
		}}
		return client.IgnoreNotFound(r.Delete(ctx, rb))
	}
	return apply(ctx, r.Client, &rbacv1.RoleBinding{
		TypeMeta: metav1.TypeMeta{APIVersion: rbacAPIVersion, Kind: "RoleBinding"},
		ObjectMeta: metav1.ObjectMeta{
			Name:      naming.PlatformManagersRoleBindingName,
			Namespace: ns,
			Labels:    workspaceLabels(ws),
		},
		RoleRef: rbacv1.RoleRef{
			APIGroup: "rbac.authorization.k8s.io",
			Kind:     "ClusterRole",
			Name:     naming.ClusterRoleWorkspaceAdmin,
		},
		Subjects: subjects,
	})
}

func (r *WorkspaceReconciler) activePlatformSubjects(ctx context.Context) ([]rbacv1.Subject, error) {
	reader := r.apiReader()
	managersNS := r.managersNamespace()
	saList := &corev1.ServiceAccountList{}
	if err := reader.List(ctx, saList,
		client.InNamespace(managersNS),
		client.MatchingLabels{
			naming.LabelManagedBy:    naming.ManagedBy,
			naming.LabelIdentityTier: naming.IdentityTierPlatform,
		},
	); err != nil && !apierrors.IsNotFound(err) {
		return nil, err
	}

	subjects := make([]rbacv1.Subject, 0, len(saList.Items)+1)
	for i := range saList.Items {
		sa := &saList.Items[i]
		if !sa.DeletionTimestamp.IsZero() || sa.Annotations[naming.AnnotationSuspended] == valueTrue {
			continue
		}
		subjects = append(subjects, rbacv1.Subject{
			Kind:      rbacv1.ServiceAccountKind,
			Name:      sa.Name,
			Namespace: managersNS,
		})
	}

	if legacyName := strings.TrimSpace(r.PlatformClientSA); legacyName != "" {
		legacyNS := strings.TrimSpace(r.PlatformClientNamespace)
		if legacyNS == "" {
			legacyNS = r.platformNamespace()
		}
		legacySA := &corev1.ServiceAccount{}
		err := reader.Get(ctx, types.NamespacedName{Namespace: legacyNS, Name: legacyName}, legacySA)
		if err == nil && legacySA.DeletionTimestamp.IsZero() &&
			legacySA.Annotations[naming.AnnotationSuspended] != valueTrue {
			subjects = append(subjects, rbacv1.Subject{
				Kind:      rbacv1.ServiceAccountKind,
				Name:      legacyName,
				Namespace: legacyNS,
			})
		} else if err != nil && !apierrors.IsNotFound(err) {
			return nil, err
		}
	}

	slices.SortFunc(subjects, func(a, b rbacv1.Subject) int {
		if c := strings.Compare(a.Namespace, b.Namespace); c != 0 {
			return c
		}
		return strings.Compare(a.Name, b.Name)
	})
	subjects = slices.CompactFunc(subjects, func(a, b rbacv1.Subject) bool {
		return a.Kind == b.Kind && a.Namespace == b.Namespace && a.Name == b.Name
	})
	return subjects, nil
}

func (r *WorkspaceReconciler) reconcileQuota(ctx context.Context, ws *v1.Workspace, cfg *platform.Config, ns string) error {
	var storageClasses []string
	if len(ws.Spec.StoragePools) > 0 {
		var err error
		storageClasses, err = listStorageClassNames(ctx, r.Client)
		if err != nil {
			return err
		}
	}
	rq := resourceQuota(ws, cfg, ns, storageClasses)
	if rq == nil {
		if err := client.IgnoreNotFound(r.Delete(ctx, &corev1.ResourceQuota{
			ObjectMeta: metav1.ObjectMeta{Name: naming.ResourceQuotaName, Namespace: ns},
		})); err != nil {
			return fmt.Errorf("delete empty ResourceQuota: %w", err)
		}
		setCondition(ws, v1.ConditionQuota, metav1.ConditionTrue, "NoCapsConfigured", "no pod or storage caps configured")
		return nil
	}
	if err := apply(ctx, r.Client, rq); err != nil {
		return fmt.Errorf("apply ResourceQuota: %w", err)
	}
	setCondition(ws, v1.ConditionQuota, metav1.ConditionTrue, "Applied", "resource quota is current")
	return nil
}

func (r *WorkspaceReconciler) reconcileNetwork(
	ctx context.Context, ws *v1.Workspace, cfg *platform.Config, ns string,
) error {
	ciliumAvailable := kf.CiliumInstalled(r.restMapper())
	isolateEastWest := ws.Spec.Network.IsolateCrossWorkspace == nil || *ws.Spec.Network.IsolateCrossWorkspace
	mode := effectiveEgressMode(ws.Spec.Network)
	if !isolateEastWest && mode == v1.EgressModeAllowAll && !hasPlatformEgressRestrictions(ws.Spec.Network, cfg) {
		if err := client.IgnoreNotFound(r.Delete(ctx, &networkingv1.NetworkPolicy{
			ObjectMeta: metav1.ObjectMeta{Name: naming.NetworkPolicyName, Namespace: ns},
		})); err != nil {
			return err
		}
		if ciliumAvailable {
			if err := deleteCiliumPolicyNamed(ctx, r.Client, ns, naming.CiliumNetworkPolicyName); err != nil {
				return err
			}
		}
		setCondition(ws, v1.ConditionNetwork, metav1.ConditionTrue, "Disabled", "network isolation disabled")
		return nil
	}

	np := networkPolicy(ws, cfg, ns)
	if err := apply(ctx, r.Client, np); err != nil {
		return fmt.Errorf("apply NetworkPolicy: %w", err)
	}
	if ciliumAvailable {
		cnp := ciliumNetworkPolicy(ws, cfg, ns)
		if err := apply(ctx, r.Client, cnp); err != nil {
			return fmt.Errorf("apply CiliumNetworkPolicy: %w", err)
		}
		setCondition(ws, v1.ConditionNetwork, metav1.ConditionTrue, "CiliumEnforced", "network isolation enforced via CiliumNetworkPolicy")
		return nil
	}
	if len(ws.Spec.Network.EgressAllowDomains) > 0 {
		setCondition(ws, v1.ConditionNetwork, metav1.ConditionTrue, "DegradedNoCilium",
			"egressAllowDomains requires CiliumNetworkPolicy; L3/L4 NetworkPolicy applied")
		return nil
	}
	setCondition(ws, v1.ConditionNetwork, metav1.ConditionTrue, "Applied", "network isolation active")
	return nil
}

func ownerRef(ws *v1.Workspace) map[string]any {
	return map[string]any{
		naming.KeyAPIVersion: v1.GroupVersion.String(),
		naming.KeyKind:       "Workspace",
		naming.KeyName:       ws.Name,
		"uid":                string(ws.UID),
		"controller":         true,
		"blockOwnerDeletion": true,
	}
}

func (r *WorkspaceReconciler) finalize(ctx context.Context, ws *v1.Workspace, ns string) (bool, error) {
	log := logf.FromContext(ctx)
	if err := r.deleteAllWorkspaceClusterQueues(ctx, ws); err != nil {
		return false, err
	}
	cur := &corev1.Namespace{}
	nsErr := r.apiReader().Get(ctx, types.NamespacedName{Name: ns}, cur)
	if nsErr != nil && !apierrors.IsNotFound(nsErr) {
		return false, nsErr
	}
	nsOwned := nsErr == nil && cur.Labels[naming.LabelWorkspace] == ws.Name
	adopted := nsOwned && cur.Annotations[naming.AnnotationAdopted] == valueTrue

	if err := r.finalizeRegistryWithOptions(ctx, ws, ns, adopted); err != nil {
		return false, err
	}
	if err := r.finalizeIdentity(ctx, ws, ns); err != nil {
		return false, err
	}
	if adopted {
		if err := r.cleanupAdoptedNamespace(ctx, cur); err != nil {
			return false, err
		}
		log.Info("Cleaned up adopted Workspace Namespace without deleting it", "namespace", ns)
		return true, nil
	}
	if ws.Spec.DeletionPolicy != v1.DeletionDelete {
		return true, nil
	}
	if apierrors.IsNotFound(nsErr) || !nsOwned {
		return true, nil
	}
	if cur.DeletionTimestamp.IsZero() {
		log.Info("Deleting Workspace Namespace", "namespace", ns)
		if err := r.Delete(ctx, cur); err != nil && !apierrors.IsNotFound(err) {
			return false, err
		}
	}
	return true, nil
}

func (r *WorkspaceReconciler) cleanupAdoptedNamespace(ctx context.Context, cur *corev1.Namespace) error {
	ns := cur.Name
	wsName := cur.Labels[naming.LabelWorkspace]
	if err := client.IgnoreNotFound(r.Delete(ctx, &corev1.ResourceQuota{
		ObjectMeta: metav1.ObjectMeta{Name: naming.ResourceQuotaName, Namespace: ns},
	})); err != nil {
		return err
	}
	if err := client.IgnoreNotFound(r.Delete(ctx, &networkingv1.NetworkPolicy{
		ObjectMeta: metav1.ObjectMeta{Name: naming.NetworkPolicyName, Namespace: ns},
	})); err != nil {
		return err
	}
	if kf.CiliumInstalled(r.restMapper()) {
		if err := deleteCiliumPolicyNamed(ctx, r.Client, ns, naming.CiliumNetworkPolicyName); err != nil {
			return err
		}
	}
	// The Namespace survives an adopted Workspace, so Kueue LocalQueues written into it
	// are not garbage-collected with the Namespace and must be removed here.
	if r.Kueue && wsName != "" {
		lqs := &unstructured.UnstructuredList{}
		lqs.SetGroupVersionKind(kf.KueueGroupVersion.WithKind("LocalQueueList"))
		if err := r.List(ctx, lqs, client.InNamespace(ns), client.MatchingLabels{naming.LabelWorkspace: wsName}); err != nil {
			if !meta.IsNoMatchError(err) {
				return err
			}
		}
		for i := range lqs.Items {
			if err := r.Delete(ctx, &lqs.Items[i]); err != nil && !apierrors.IsNotFound(err) && !meta.IsNoMatchError(err) {
				return err
			}
		}
	}
	// Strip only Workspace-managed labels and annotations while preserving the Namespace itself.
	orig := cur.DeepCopy()
	for _, k := range []string{
		naming.LabelManagedBy,
		naming.LabelWorkspace,
		naming.LabelInstanceTypePolicy,
		naming.LabelNetworkIsolated,
		naming.LabelWebhookMutate,
		naming.LabelSecurityPolicy,
		naming.LabelKueueManaged,
	} {
		delete(cur.Labels, k)
	}
	for _, k := range []string{
		naming.AnnotationTrashRetention,
		naming.AnnotationAdopted,
	} {
		delete(cur.Annotations, k)
	}
	return client.IgnoreNotFound(r.Patch(ctx, cur, client.MergeFrom(orig)))
}

// finalizeIdentity deletes all tenant ServiceAccounts scoped to ws in accountsNamespace
// and removes Workspace-owned RoleBindings from ns (when ns is genuinely owned by ws)
// so both Delete and Retain deletion policies immediately revoke external access.
func (r *WorkspaceReconciler) finalizeIdentity(ctx context.Context, ws *v1.Workspace, ns string) error {
	reader := r.apiReader()
	accountsNS := r.accountsNamespace()

	saList := &corev1.ServiceAccountList{}
	if err := reader.List(ctx, saList,
		client.InNamespace(accountsNS),
		client.MatchingLabels{naming.LabelWorkspace: ws.Name},
	); err != nil && !apierrors.IsNotFound(err) {
		return err
	}
	// The accounts-cleaner Role ships only with the Helm chart; when it is absent the
	// RoleBinding cleanup below still cuts access, so a Forbidden SA delete must
	// not wedge Workspace deletion behind the finalizer.
	deleteSA := func(sa *corev1.ServiceAccount) error {
		err := r.Delete(ctx, sa)
		switch {
		case err == nil, apierrors.IsNotFound(err):
			return nil
		case apierrors.IsForbidden(err):
			logf.FromContext(ctx).Info("Skipping tenant ServiceAccount cleanup without delete permission",
				"serviceAccount", client.ObjectKeyFromObject(sa).String(), "workspace", ws.Name)
			return nil
		default:
			return err
		}
	}
	for i := range saList.Items {
		if err := deleteSA(&saList.Items[i]); err != nil {
			return err
		}
	}
	// Clean up legacy unlabelled tenant-<ws> ServiceAccount if it belongs to this workspace.
	legacySAName := naming.LegacyTenantServiceAccountName(ws.Name)
	legacySA := &corev1.ServiceAccount{}
	if err := reader.Get(ctx, types.NamespacedName{Namespace: accountsNS, Name: legacySAName}, legacySA); err == nil {
		if owner := legacySA.Labels[naming.LabelWorkspace]; owner == "" || owner == ws.Name {
			if delErr := deleteSA(legacySA); delErr != nil {
				return delErr
			}
		}
	} else if !apierrors.IsNotFound(err) {
		return err
	}

	// Never touch RoleBindings inside reserved namespaces or namespaces not owned by ws.
	if naming.IsReservedNamespace(ns, r.platformNamespace(), accountsNS, r.managersNamespace()) {
		return nil
	}
	curNS := &corev1.Namespace{}
	if err := reader.Get(ctx, types.NamespacedName{Name: ns}, curNS); err != nil {
		if apierrors.IsNotFound(err) {
			return nil
		}
		return err
	}
	if curNS.Labels[naming.LabelWorkspace] != ws.Name {
		return nil
	}

	knownRBs := []string{
		naming.PlatformManagersRoleBindingName,
		naming.LegacyTenantRoleBindingName(ws.Name),
	}
	if legacySA := strings.TrimSpace(r.PlatformClientSA); legacySA != "" {
		knownRBs = append(knownRBs, legacySA+"-admin")
	}
	for _, rbName := range knownRBs {
		rb := &rbacv1.RoleBinding{ObjectMeta: metav1.ObjectMeta{Name: rbName, Namespace: ns}}
		if err := r.Delete(ctx, rb); err != nil && !apierrors.IsNotFound(err) {
			return err
		}
	}

	rbList := &rbacv1.RoleBindingList{}
	if err := reader.List(ctx, rbList,
		client.InNamespace(ns),
		client.MatchingLabels{naming.LabelWorkspace: ws.Name},
	); err != nil && !apierrors.IsNotFound(err) {
		return err
	}
	for i := range rbList.Items {
		if err := r.Delete(ctx, &rbList.Items[i]); err != nil && !apierrors.IsNotFound(err) {
			return err
		}
	}
	return nil
}

func (r *WorkspaceReconciler) SetupWithManager(mgr ctrl.Manager) error {
	if r.RESTMapper == nil {
		r.RESTMapper = mgr.GetRESTMapper()
	}
	byWorkspaceLabel := handler.EnqueueRequestsFromMapFunc(func(_ context.Context, o client.Object) []reconcile.Request {
		if w := o.GetLabels()[naming.LabelWorkspace]; w != "" {
			return []reconcile.Request{{NamespacedName: types.NamespacedName{Name: w}}}
		}
		return nil
	})
	managed := builder.WithPredicates(predicate.NewPredicateFuncs(func(o client.Object) bool {
		return o.GetLabels()[naming.LabelWorkspace] != ""
	}))
	workspaceRequests := func(ctx context.Context) []reconcile.Request {
		list := &v1.WorkspaceList{}
		if err := mgr.GetClient().List(ctx, list); err != nil {
			return nil
		}
		out := make([]reconcile.Request, 0, len(list.Items))
		for _, ws := range list.Items {
			out = append(out, reconcile.Request{NamespacedName: types.NamespacedName{Name: ws.Name}})
		}
		return out
	}
	allWorkspaces := handler.EnqueueRequestsFromMapFunc(func(ctx context.Context, _ client.Object) []reconcile.Request {
		return workspaceRequests(ctx)
	})
	platformConfigChanged := handler.EnqueueRequestsFromMapFunc(func(ctx context.Context, _ client.Object) []reconcile.Request {
		r.Config.Invalidate()
		return workspaceRequests(ctx)
	})
	gpuPodForWorkspace := handler.EnqueueRequestsFromMapFunc(func(ctx context.Context, o client.Object) []reconcile.Request {
		pod, ok := o.(*corev1.Pod)
		if !ok {
			return nil
		}
		if gpu, _, _ := instancetype.PodEffectiveRequests(pod); gpu <= 0 {
			return nil
		}
		if w := pod.Labels[naming.LabelWorkspace]; w != "" {
			return []reconcile.Request{{NamespacedName: types.NamespacedName{Name: w}}}
		}
		if pod.Namespace == "" {
			return nil
		}
		ns := &corev1.Namespace{}
		if err := mgr.GetClient().Get(ctx, types.NamespacedName{Name: pod.Namespace}, ns); err == nil {
			if w := ns.Labels[naming.LabelWorkspace]; w != "" {
				return []reconcile.Request{{NamespacedName: types.NamespacedName{Name: w}}}
			}
		}
		return nil
	})

	b := ctrl.NewControllerManagedBy(mgr).
		For(&v1.Workspace{}).
		Watches(&corev1.Namespace{}, byWorkspaceLabel, managed).
		Watches(&corev1.ResourceQuota{}, byWorkspaceLabel, managed).
		Watches(&networkingv1.NetworkPolicy{}, byWorkspaceLabel, managed)
	if r.Kueue {
		lq := &unstructured.Unstructured{}
		lq.SetGroupVersionKind(kf.LocalQueueGVK)
		cq := &unstructured.Unstructured{}
		cq.SetGroupVersionKind(kf.ClusterQueueGVK)
		b = b.Watches(lq, byWorkspaceLabel, managed).
			Watches(cq, byWorkspaceLabel, managed).
			Watches(&corev1.Pod{}, gpuPodForWorkspace, builder.WithPredicates(podPhaseChanged))
	}
	if r.ResourcePoolEnabled {
		b = b.Watches(&v1.ResourcePool{}, allWorkspaces, builder.WithPredicates(predicate.GenerationChangedPredicate{}))
	}
	if r.ResourcePoolEnabled || r.Kueue {
		b = b.Watches(&corev1.Node{}, allWorkspaces, builder.WithPredicates(predicate.GenerationChangedPredicate{}))
	}
	if kf.CiliumInstalled(r.restMapper()) {
		cnp := &unstructured.Unstructured{}
		cnp.SetGroupVersionKind(kf.CiliumNetworkPolicyGVK)
		b = b.Watches(cnp, byWorkspaceLabel, managed)
	}
	return b.
		Watches(&corev1.ServiceAccount{}, allWorkspaces, builder.WithPredicates(platformSAPredicate(r.managersNamespace()))).
		Watches(&storagev1.StorageClass{}, allWorkspaces, builder.WithPredicates(storageClassAddedOrRemoved)).
		Watches(&corev1.ConfigMap{}, platformConfigChanged, builder.WithPredicates(predicate.NewPredicateFuncs(func(o client.Object) bool {
			return o.GetNamespace() == r.Config.Namespace && o.GetName() == platform.ConfigMapName
		}))).
		Named("workspace").
		Complete(r)
}

func isPlatformManagerSA(obj client.Object, managersNS string) bool {
	if obj == nil || obj.GetNamespace() != managersNS {
		return false
	}
	lbls := obj.GetLabels()
	return lbls[naming.LabelManagedBy] == naming.ManagedBy &&
		lbls[naming.LabelIdentityTier] == naming.IdentityTierPlatform
}

func platformSAPredicate(managersNS string) predicate.Predicate {
	return predicate.Funcs{
		CreateFunc: func(e event.CreateEvent) bool {
			return isPlatformManagerSA(e.Object, managersNS)
		},
		DeleteFunc: func(e event.DeleteEvent) bool {
			return isPlatformManagerSA(e.Object, managersNS)
		},
		UpdateFunc: func(e event.UpdateEvent) bool {
			oldMatch := isPlatformManagerSA(e.ObjectOld, managersNS)
			newMatch := isPlatformManagerSA(e.ObjectNew, managersNS)
			if !oldMatch && !newMatch {
				return false
			}
			if oldMatch != newMatch {
				return true
			}
			oldSuspended := e.ObjectOld.GetAnnotations()[naming.AnnotationSuspended] == valueTrue
			newSuspended := e.ObjectNew.GetAnnotations()[naming.AnnotationSuspended] == valueTrue
			oldDeleting := !e.ObjectOld.GetDeletionTimestamp().IsZero()
			newDeleting := !e.ObjectNew.GetDeletionTimestamp().IsZero()
			return oldSuspended != newSuspended || oldDeleting != newDeleting
		},
		GenericFunc: func(event.GenericEvent) bool { return false },
	}
}

// podPhaseChanged passes Pod create/delete and phase transitions only.
// status.allocatedGPUs counts non-terminal GPU pods, so other Pod updates
// (conditions, container statuses) cannot change it.
var podPhaseChanged = predicate.Funcs{
	UpdateFunc: func(e event.UpdateEvent) bool {
		o, okOld := e.ObjectOld.(*corev1.Pod)
		n, okNew := e.ObjectNew.(*corev1.Pod)
		return okOld && okNew && o.Status.Phase != n.Status.Phase
	},
}

// storageClassAddedOrRemoved passes StorageClass create/delete events only; the
// storagePools allowlist depends on which classes exist, not on their contents.
var storageClassAddedOrRemoved = predicate.Funcs{
	UpdateFunc: func(event.UpdateEvent) bool { return false },
}

func statusPatch(orig client.Object) client.Patch {
	return client.MergeFromWithOptions(orig, client.MergeFromWithOptimisticLock{})
}
