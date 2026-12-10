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
	"fmt"
	"strings"

	corev1 "k8s.io/api/core/v1"
	networkingv1 "k8s.io/api/networking/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/tools/events"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/builder"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	logf "sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/predicate"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	v1 "github.com/scclabs/workspace/api/v1alpha1"
	"github.com/scclabs/workspace/pkg/kf"
	"github.com/scclabs/workspace/pkg/metrics"
	"github.com/scclabs/workspace/pkg/naming"
	"github.com/scclabs/workspace/pkg/platform"
)

// NamespaceNetworkReconciler attaches standalone network isolation and egress
// policies to an existing Kubernetes Namespace matching metadata.name.
type NamespaceNetworkReconciler struct {
	client.Client
	APIReader               client.Reader
	RESTMapper              meta.RESTMapper
	Config                  *platform.Loader
	Recorder                events.EventRecorder
	PlatformNamespace       string
	AccountsNamespace       string
	ManagersNamespace       string
	MaxConcurrentReconciles int
}

// +kubebuilder:rbac:groups=workspace.scclabs.dev,resources=namespacenetworks,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups=workspace.scclabs.dev,resources=namespacenetworks/status,verbs=get;update;patch
// +kubebuilder:rbac:groups=workspace.scclabs.dev,resources=namespacenetworks/finalizers,verbs=update
// +kubebuilder:rbac:groups=networking.k8s.io,resources=networkpolicies,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups=cilium.io,resources=ciliumnetworkpolicies,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups=k8s.cni.cncf.io,resources=multi-networkpolicies,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups=events.k8s.io,resources=events,verbs=create;patch
// +kubebuilder:rbac:groups="",resources=events,verbs=create;patch

func (r *NamespaceNetworkReconciler) base() namespaceReconcilerBase {
	return namespaceReconcilerBase{
		Client:            r.Client,
		APIReader:         r.APIReader,
		Config:            r.Config,
		PlatformNamespace: r.PlatformNamespace,
		AccountsNamespace: r.AccountsNamespace,
		ManagersNamespace: r.ManagersNamespace,
	}
}

func (r *NamespaceNetworkReconciler) restMapper() meta.RESTMapper {
	if r.RESTMapper != nil {
		return r.RESTMapper
	}
	if r.Client != nil {
		return r.Client.RESTMapper()
	}
	return nil
}

func (r *NamespaceNetworkReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	log := logf.FromContext(ctx)
	nn := &v1.NamespaceNetwork{}
	if err := r.Get(ctx, req.NamespacedName, nn); err != nil {
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}
	ns := nn.Name
	b := r.base()

	if !nn.DeletionTimestamp.IsZero() {
		if !controllerutil.ContainsFinalizer(nn, naming.FinalizerNamespaceNetwork) {
			metrics.DeleteModularReady(naming.OwnerKindNamespaceNetwork, ns)
			return ctrl.Result{}, nil
		}
		if err := r.cleanup(ctx, nn, ns, true); err != nil {
			return ctrl.Result{}, err
		}
		metrics.DeleteModularReady(naming.OwnerKindNamespaceNetwork, ns)
		controllerutil.RemoveFinalizer(nn, naming.FinalizerNamespaceNetwork)
		return ctrl.Result{}, r.Update(ctx, nn)
	}
	if controllerutil.AddFinalizer(nn, naming.FinalizerNamespaceNetwork) {
		if err := r.Update(ctx, nn); err != nil {
			return ctrl.Result{}, err
		}
	}

	orig := nn.DeepCopy()
	nn.Status.ObservedGeneration = nn.Generation

	cfg, err := b.platformConfig(ctx)
	if err != nil {
		return ctrl.Result{}, err
	}

	if b.isReservedOrSystemNamespace(ns, cfg) {
		setReadyCondition(&nn.Status.Conditions, nn.Generation, metav1.ConditionFalse,
			reasonReservedNamespace, fmt.Sprintf("namespace %s is reserved by the platform", ns))
		if conditionReason(orig.Status.Conditions, v1.ConditionReady) != reasonReservedNamespace {
			recordEventf(r.Recorder, nn, corev1.EventTypeWarning, reasonReservedNamespace, "Validate",
				"Namespace %s is reserved by the platform", ns)
		}
		metrics.ObserveModularReady(naming.OwnerKindNamespaceNetwork, ns, false)
		return ctrl.Result{}, patchStatusIfChanged(ctx, r, nn, orig, &nn.Status, &orig.Status)
	}

	curNS, active, err := b.getActiveNamespace(ctx, ns)
	if err != nil {
		return ctrl.Result{}, err
	}
	if !active {
		setReadyCondition(&nn.Status.Conditions, nn.Generation, metav1.ConditionFalse,
			reasonNamespaceNotFound, fmt.Sprintf("namespace %s does not exist or is terminating", ns))
		metrics.ObserveModularReady(naming.OwnerKindNamespaceNetwork, ns, false)
		return ctrl.Result{}, patchStatusIfChanged(ctx, r, nn, orig, &nn.Status, &orig.Status)
	}

	wsName := curNS.Labels[naming.LabelWorkspace]
	if wsName != "" && !ownedByWorkspace(nn, wsName) {
		if err := r.cleanup(ctx, nn, ns, false); err != nil {
			return ctrl.Result{}, err
		}
		setReadyCondition(&nn.Status.Conditions, nn.Generation, metav1.ConditionFalse,
			reasonManagedByWorkspace, fmt.Sprintf("namespace %s is managed by Workspace %s", ns, wsName))
		metrics.ObserveModularReady(naming.OwnerKindNamespaceNetwork, ns, false)
		return ctrl.Result{}, patchStatusIfChanged(ctx, r, nn, orig, &nn.Status, &orig.Status)
	}

	if err := r.reconcilePolicies(ctx, nn, orig, curNS, cfg, wsName); err != nil {
		setReadyCondition(&nn.Status.Conditions, nn.Generation, metav1.ConditionFalse,
			"ApplyFailed", err.Error())
		metrics.ObserveModularReady(naming.OwnerKindNamespaceNetwork, ns, false)
		_ = patchStatusIfChanged(ctx, r, nn, orig, &nn.Status, &orig.Status)
		return ctrl.Result{}, err
	}
	metrics.ObserveModularReady(naming.OwnerKindNamespaceNetwork, ns, meta.IsStatusConditionTrue(nn.Status.Conditions, v1.ConditionReady))
	if !meta.IsStatusConditionTrue(orig.Status.Conditions, v1.ConditionReady) {
		log.Info("Reconciled NamespaceNetwork", "namespace", ns)
	}
	return ctrl.Result{}, patchStatusIfChanged(ctx, r, nn, orig, &nn.Status, &orig.Status)
}

func (r *NamespaceNetworkReconciler) reconcilePolicies(
	ctx context.Context, nn, orig *v1.NamespaceNetwork, curNS *corev1.Namespace, cfg *platform.Config, wsName string,
) error {
	ns := curNS.Name
	ciliumAvailable := kf.CiliumInstalled(r.restMapper())
	mnpAvailable := kf.MultiNetworkPolicyInstalled(r.restMapper())
	isolateEastWest := nn.Spec.IsolateCrossWorkspace == nil || *nn.Spec.IsolateCrossWorkspace
	mode := effectiveEgressMode(nn.Spec.WorkspaceNetworkSpec)
	rocePolicyFor := cfg.EffectiveRoCEPolicyFor()

	profiles, applyPolicies, err := r.applyEgressProfileState(ctx, nn, orig, curNS, cfg)
	if err != nil {
		return err
	}
	if !applyPolicies {
		return nil
	}
	netSpec := profiles.Network

	labelVal := ""
	if isolateEastWest {
		labelVal = valueTrue
	}
	if err := patchNamespaceLabel(ctx, r.Client, curNS, naming.LabelNetworkIsolated, labelVal); err != nil {
		return fmt.Errorf("patch namespace %s isolation label: %w", ns, err)
	}

	if !isolateEastWest && mode == v1.EgressModeAllowAll && !hasPlatformEgressRestrictions(netSpec, cfg) {
		if err := r.deletePolicies(ctx, ns, ciliumAvailable, mnpAvailable); err != nil {
			return err
		}
		setReadyCondition(&nn.Status.Conditions, nn.Generation, metav1.ConditionTrue,
			reasonDisabled, "network isolation disabled")
		return nil
	}

	labels := ownerLabels(naming.OwnerKindNamespaceNetwork)
	tightenOnly := wsName == ""
	np := buildNetworkPolicy(
		netSpec, cfg, ns, naming.NamespaceNetworkPolicyName, labels, wsName, tightenOnly,
	)
	if np == nil {
		if _, err := deleteIfPresentInCache(ctx, r.Client, &networkingv1.NetworkPolicy{
			ObjectMeta: metav1.ObjectMeta{Name: naming.NamespaceNetworkPolicyName, Namespace: ns},
		}); err != nil {
			return fmt.Errorf("delete empty NetworkPolicy: %w", err)
		}
	} else {
		if mode == v1.EgressModeAllowlist {
			applyProfilePortRulesToNetworkPolicy(np, profiles.PortScoped, effectiveDenyPrefixes(netSpec, cfg))
		}
		if _, err := applyIfChanged(ctx, r.Client, np); err != nil {
			return fmt.Errorf("apply NetworkPolicy: %w", err)
		}
	}

	if ciliumAvailable {
		cnp := buildCiliumNetworkPolicy(netSpec, cfg, ns, naming.NamespaceCiliumNetworkPolicyName, labels)
		if mode == v1.EgressModeAllowlist {
			applyProfilePortRulesToCilium(cnp, profiles.PortScoped)
		}
		if _, err := applyIfChanged(ctx, r.Client, cnp); err != nil {
			return fmt.Errorf("apply CiliumNetworkPolicy: %w", err)
		}
	}

	roceApplied := false
	if mnpAvailable {
		if isolateEastWest && rocePolicyFor != "" {
			var mnpEgressNS []string
			if mode != v1.EgressModeDenyAll {
				mnpEgressNS = nn.Spec.EgressAllowNamespaces
			}
			mnp := buildMultiNetworkPolicy(
				ns, rocePolicyFor, labels,
				nn.Spec.IngressAllowNamespaces, mnpEgressNS...,
			)
			if _, err := applyIfChanged(ctx, r.Client, mnp); err != nil {
				return fmt.Errorf("apply MultiNetworkPolicy: %w", err)
			}
			roceApplied = true
		} else if err := deleteMultiNetworkPolicyNamed(ctx, r.Client, ns, naming.NamespaceRoCENetworkPolicyName); err != nil {
			return fmt.Errorf("delete MultiNetworkPolicy: %w", err)
		}
	}

	prevReason := conditionReason(orig.Status.Conditions, v1.ConditionReady)
	if roceApplied && curNS.Labels[naming.LabelSecurityPolicy] != naming.SecurityPolicyEnforce {
		setReadyCondition(&nn.Status.Conditions, nn.Generation, metav1.ConditionTrue,
			reasonDegradedUnprotectedPodNetns,
			"RoCE MultiNetworkPolicy applied, but namespace lacks workspace.scclabs.dev/security-policy=enforce; add security-policy=enforce and PSA baseline to prevent CAP_NET_ADMIN bypass")
		if prevReason != reasonDegradedUnprotectedPodNetns {
			recordEventf(r.Recorder, nn, corev1.EventTypeWarning, reasonDegradedUnprotectedPodNetns, "Reconcile",
				"RoCE MultiNetworkPolicy applied without %s=%s on namespace %s",
				naming.LabelSecurityPolicy, naming.SecurityPolicyEnforce, ns)
		}
		return nil
	}
	if ciliumAvailable {
		setReadyCondition(&nn.Status.Conditions, nn.Generation, metav1.ConditionTrue,
			"CiliumEnforced", "network isolation enforced via CiliumNetworkPolicy")
		return nil
	}
	if len(netSpec.EgressAllowDomains) > 0 {
		setReadyCondition(&nn.Status.Conditions, nn.Generation, metav1.ConditionTrue,
			reasonDegradedNoCilium, "egressAllowDomains requires CiliumNetworkPolicy; L3/L4 NetworkPolicy applied")
		if prevReason != reasonDegradedNoCilium {
			recordEventf(r.Recorder, nn, corev1.EventTypeWarning, reasonDegradedNoCilium, "Reconcile",
				"EgressAllowDomains requires CiliumNetworkPolicy; only L3/L4 NetworkPolicy applied")
		}
		return nil
	}
	setReadyCondition(&nn.Status.Conditions, nn.Generation, metav1.ConditionTrue,
		reasonApplied, "network isolation active")
	return nil
}

func (r *NamespaceNetworkReconciler) deletePolicies(ctx context.Context, ns string, ciliumAvailable, mnpAvailable bool) error {
	if _, err := deleteIfPresentInCache(ctx, r.Client, &networkingv1.NetworkPolicy{
		ObjectMeta: metav1.ObjectMeta{Name: naming.NamespaceNetworkPolicyName, Namespace: ns},
	}); err != nil {
		return err
	}
	if ciliumAvailable {
		if err := deleteCiliumPolicyNamed(ctx, r.Client, ns, naming.NamespaceCiliumNetworkPolicyName); err != nil {
			return err
		}
	}
	if mnpAvailable {
		if err := deleteMultiNetworkPolicyNamed(ctx, r.Client, ns, naming.NamespaceRoCENetworkPolicyName); err != nil {
			return err
		}
	}
	return nil
}

func (r *NamespaceNetworkReconciler) cleanup(ctx context.Context, nn *v1.NamespaceNetwork, ns string, stripLabel bool) error {
	if err := r.deletePolicies(ctx, ns, kf.CiliumInstalled(r.restMapper()), kf.MultiNetworkPolicyInstalled(r.restMapper())); err != nil {
		return err
	}
	if !stripLabel {
		return nil
	}
	b := r.base()
	curNS, active, err := b.getActiveNamespace(ctx, ns)
	if err != nil || !active {
		return err
	}
	if wsName := curNS.Labels[naming.LabelWorkspace]; wsName != "" && !ownedByWorkspace(nn, wsName) {
		return nil
	}
	if r.gatewayAPIWatchEnabled() && kf.GatewayAPIInstalled(r.restMapper()) {
		if err := deleteReferenceGrant(ctx, r.Client, ns); err != nil {
			return fmt.Errorf("delete ReferenceGrant: %w", err)
		}
	}
	if err := patchNamespaceLabel(ctx, r.Client, curNS, naming.LabelEgressProxyProfile, ""); err != nil {
		return err
	}
	return patchNamespaceLabel(ctx, r.Client, curNS, naming.LabelNetworkIsolated, "")
}

// applyEgressProfileState resolves the referenced platform egress profiles,
// projects the Namespace egress proxy label and the Gateway API ReferenceGrant,
// and reports whether the NetworkPolicy/CiliumNetworkPolicy projection should
// proceed. Unknown profile references fail closed without touching any policy.
func (r *NamespaceNetworkReconciler) applyEgressProfileState(
	ctx context.Context, nn, orig *v1.NamespaceNetwork, curNS *corev1.Namespace, cfg *platform.Config,
) (egressProfileResolution, bool, error) {
	ns := curNS.Name
	profiles := resolveEgressProfiles(nn.Spec, cfg.Network.EgressProfiles)
	if len(profiles.Unknown) > 0 {
		setReadyCondition(&nn.Status.Conditions, nn.Generation, metav1.ConditionFalse,
			reasonUnknownEgressProfile,
			fmt.Sprintf("unknown egress profile(s): %s; define them in workspace-platform network.egressProfiles",
				strings.Join(profiles.Unknown, ", ")))
		if conditionReason(orig.Status.Conditions, v1.ConditionReady) != reasonUnknownEgressProfile {
			recordEventf(r.Recorder, nn, corev1.EventTypeWarning, reasonUnknownEgressProfile, "Validate",
				"NamespaceNetwork %s references unknown egress profile(s): %s",
				ns, strings.Join(profiles.Unknown, ", "))
		}
		return profiles, false, nil
	}

	proxyProfile := ""
	if nn.Spec.InjectProxy != nil && *nn.Spec.InjectProxy && profiles.ProxyProfile != "" {
		proxyProfile = profiles.ProxyProfile
	}
	if err := patchNamespaceLabel(ctx, r.Client, curNS, naming.LabelEgressProxyProfile, proxyProfile); err != nil {
		return profiles, false, fmt.Errorf("patch namespace %s egress proxy label: %w", ns, err)
	}

	if err := r.reconcileReferenceGrant(ctx, curNS, cfg); err != nil {
		return profiles, false, fmt.Errorf("reconcile ReferenceGrant: %w", err)
	}
	return profiles, true, nil
}

// reconcileReferenceGrant projects a tenant-namespace ReferenceGrant allowing
// HTTPRoutes in the platform Gateway namespace to reference tenant Services when
// integrations.gatewayAPI and a platform Gateway are configured. It is a soft
// dependency: the CRD is skipped when it is not served.
func (r *NamespaceNetworkReconciler) reconcileReferenceGrant(
	ctx context.Context, curNS *corev1.Namespace, cfg *platform.Config,
) error {
	if cfg == nil || !cfg.Integrations.GatewayAPI || !kf.GatewayAPIInstalled(r.restMapper()) {
		return nil
	}
	ns := curNS.Name
	if !gatewayReferenceGrantEnabled(cfg) {
		return deleteReferenceGrant(ctx, r.Client, ns)
	}
	grant := desiredReferenceGrant(ns, cfg, ownerLabels(naming.OwnerKindNamespaceNetwork))
	_, err := applyIfChanged(ctx, r.Client, grant)
	return err
}

func (r *NamespaceNetworkReconciler) SetupWithManager(mgr ctrl.Manager) error {
	if r.RESTMapper == nil {
		r.RESTMapper = mgr.GetRESTMapper()
	}
	b := r.base()
	platformNS := b.platformNamespace()
	allNetworks := handler.EnqueueRequestsFromMapFunc(func(ctx context.Context, _ client.Object) []reconcile.Request {
		if r.Config != nil {
			r.Config.Invalidate()
		}
		list := &v1.NamespaceNetworkList{}
		if err := mgr.GetClient().List(ctx, list); err != nil {
			return nil
		}
		out := make([]reconcile.Request, 0, len(list.Items))
		for i := range list.Items {
			out = append(out, reconcile.Request{NamespacedName: types.NamespacedName{Name: list.Items[i].Name}})
		}
		return out
	})
	ctrlBuilder := ctrl.NewControllerManagedBy(mgr).
		For(&v1.NamespaceNetwork{}, builder.WithPredicates(childSpecOrOwnershipPredicate)).
		Watches(&corev1.Namespace{}, byNamespaceName(), builder.WithPredicates(namespaceRelevantPredicate)).
		Watches(&networkingv1.NetworkPolicy{},
			byOwnerKindNamespace(naming.OwnerKindNamespaceNetwork),
			builder.WithPredicates(ownerKindPredicate(naming.OwnerKindNamespaceNetwork))).
		Watches(&corev1.ConfigMap{}, allNetworks, builder.WithPredicates(predicate.NewPredicateFuncs(func(o client.Object) bool {
			return o.GetNamespace() == platformNS && o.GetName() == platform.ConfigMapName
		}))).
		WithOptions(controllerOptions(r.MaxConcurrentReconciles))
	if kf.CiliumInstalled(r.restMapper()) {
		cnp := &unstructured.Unstructured{}
		cnp.SetGroupVersionKind(kf.CiliumNetworkPolicyGVK)
		ctrlBuilder = ctrlBuilder.Watches(cnp,
			byOwnerKindNamespace(naming.OwnerKindNamespaceNetwork),
			builder.WithPredicates(ownerKindPredicate(naming.OwnerKindNamespaceNetwork)))
	}
	if kf.MultiNetworkPolicyInstalled(r.restMapper()) {
		mnp := &unstructured.Unstructured{}
		mnp.SetGroupVersionKind(kf.MultiNetworkPolicyGVK)
		ctrlBuilder = ctrlBuilder.Watches(mnp,
			byOwnerKindNamespace(naming.OwnerKindNamespaceNetwork),
			builder.WithPredicates(ownerKindPredicate(naming.OwnerKindNamespaceNetwork)))
	}
	if r.gatewayAPIWatchEnabled() && kf.GatewayAPIInstalled(r.restMapper()) {
		grant := &unstructured.Unstructured{}
		grant.SetGroupVersionKind(kf.ReferenceGrantGVK)
		ctrlBuilder = ctrlBuilder.Watches(grant,
			byOwnerKindNamespace(naming.OwnerKindNamespaceNetwork),
			builder.WithPredicates(ownerKindPredicate(naming.OwnerKindNamespaceNetwork)))
	}
	return ctrlBuilder.Named("namespacenetwork").Complete(r)
}

func (r *NamespaceNetworkReconciler) gatewayAPIWatchEnabled() bool {
	if r.Config == nil {
		return false
	}
	cfg, err := r.Config.Get(context.Background())
	return err == nil && cfg != nil && cfg.Integrations.GatewayAPI
}
