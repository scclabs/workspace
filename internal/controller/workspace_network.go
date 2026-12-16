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

	corev1 "k8s.io/api/core/v1"
	networkingv1 "k8s.io/api/networking/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	v1 "github.com/scclabs/workspace/api/v1alpha1"
	"github.com/scclabs/workspace/internal/integration/cilium"
	"github.com/scclabs/workspace/internal/integration/gateway"
	"github.com/scclabs/workspace/internal/integration/multus"
	"github.com/scclabs/workspace/pkg/naming"
	"github.com/scclabs/workspace/pkg/platform"
)

const (
	reasonNetworkControllerDisabled = "NetworkControllerDisabled"
	reasonCiliumNotInstalled        = "CiliumNotInstalled"
)

func resolveNetworkEngine(cfg *platform.Config, ciliumAvailable bool) (applyNative, applyCilium, missingCilium bool) {
	engine := platform.NetworkEngineAuto
	if cfg != nil {
		engine = cfg.Network.EffectiveEngine()
	}
	switch engine {
	case platform.NetworkEngineCilium:
		if !ciliumAvailable {
			return false, false, true
		}
		return false, true, false
	case platform.NetworkEngineKubernetes:
		return true, false, false
	case platform.NetworkEngineDual:
		return true, ciliumAvailable, false
	default: // NetworkEngineAuto
		if ciliumAvailable {
			return false, true, false
		}
		return true, false, false
	}
}

// reconcileNetworkStage projects (or cleans up when spec.network is nil) NetworkPolicy,
// CiliumNetworkPolicy, MultiNetworkPolicy, and Gateway API ReferenceGrant for a Workspace.
// Returns (ready, egressProxyProfile, err).
func (r *WorkspaceReconciler) reconcileNetworkStage(
	ctx context.Context, ws, orig *v1.Workspace, curNS *corev1.Namespace, cfg *platform.Config, ns string,
) (bool, string, error) {
	if ws.Spec.Network == nil {
		if !r.NetworkDisabled {
			if err := r.cleanupNetworkStage(ctx, cfg, ns); err != nil {
				return false, "", err
			}
		}
		meta.RemoveStatusCondition(&ws.Status.Conditions, v1.ConditionNetwork)
		return true, "", nil
	}
	if r.NetworkDisabled {
		setCondition(ws, v1.ConditionNetwork, metav1.ConditionFalse, reasonNetworkControllerDisabled,
			"network module is disabled on this operator")
		return false, "", nil
	}

	ciliumAvailable := r.optionalKindAvailable("cilium", cilium.NetworkPolicyGVK, cilium.Installed)
	mnpAvailable := r.optionalKindAvailable("multus", multus.MultiNetworkPolicyGVK, multus.Installed)
	applyNative, applyCilium, missingCilium := resolveNetworkEngine(cfg, ciliumAvailable)
	netIn := *ws.Spec.Network
	isolateEastWest := netIn.IsolateCrossWorkspace == nil || *netIn.IsolateCrossWorkspace
	mode := effectiveEgressMode(netIn)
	rocePolicyFor := cfg.EffectiveRoCEPolicyFor()

	var profilesCatalog map[string]platform.EgressProfile
	if cfg != nil {
		profilesCatalog = cfg.Network.EgressProfiles
	}
	profiles := resolveEgressProfiles(netIn, profilesCatalog)
	if len(profiles.Unknown) > 0 {
		msg := fmt.Sprintf("unknown egress profile(s): %v", profiles.Unknown)
		setCondition(ws, v1.ConditionNetwork, metav1.ConditionFalse, reasonUnknownEgressProfile, msg)
		if conditionReason(orig.Status.Conditions, v1.ConditionNetwork) != reasonUnknownEgressProfile {
			recordEventf(r.Recorder, ws, corev1.EventTypeWarning, reasonUnknownEgressProfile, "Reconcile", "%s", msg)
		}
		return false, "", nil
	}
	netSpec := profiles.Network
	// S13: strip reserved/system namespaces from tenant-supplied allowlists.
	netSpec.IngressAllowNamespaces = filterReservedPeerNamespaces(
		netSpec.IngressAllowNamespaces, r.platformNamespace(), r.accountsNamespace(), r.managersNamespace(), cfg)
	netSpec.EgressAllowNamespaces = filterReservedPeerNamespaces(
		netSpec.EgressAllowNamespaces, r.platformNamespace(), r.accountsNamespace(), r.managersNamespace(), cfg)
	proxyProfile := ""
	if netIn.InjectProxy != nil && *netIn.InjectProxy {
		proxyProfile = profiles.ProxyProfile
	}

	if err := r.reconcileReferenceGrant(ctx, ns, cfg, r.workspaceLabels(ws)); err != nil {
		return false, proxyProfile, err
	}

	if missingCilium {
		setCondition(ws, v1.ConditionNetwork, metav1.ConditionFalse, reasonCiliumNotInstalled,
			"network.engine=cilium requires CiliumNetworkPolicy CRD to be installed")
		return false, proxyProfile, nil
	}

	hasPlatformRestrictions := (applyNative && hasNativePlatformEgressRestrictions(netSpec, cfg)) ||
		(applyCilium && hasCiliumPlatformEgressRestrictions(netSpec, cfg))
	if !isolateEastWest && mode == v1.EgressModeAllowAll && !hasPlatformRestrictions {
		if err := r.deleteNetworkPolicies(ctx, ns, ciliumAvailable, mnpAvailable); err != nil {
			return false, proxyProfile, err
		}
		setCondition(ws, v1.ConditionNetwork, metav1.ConditionTrue, reasonDisabled, "network isolation disabled")
		return true, proxyProfile, nil
	}

	roceApplied, err := r.applyNetworkPolicies(
		ctx, ws, cfg, ns, netSpec, mode, profiles.PortScoped, profiles.PortlessProfileCIDRs,
		isolateEastWest, rocePolicyFor, applyNative, applyCilium, ciliumAvailable, mnpAvailable,
	)
	if err != nil {
		return false, proxyProfile, err
	}

	r.setNetworkStageCondition(ws, orig, curNS, ns, netSpec, applyCilium, roceApplied)
	return true, proxyProfile, nil
}

func (r *WorkspaceReconciler) applyNetworkPolicies(
	ctx context.Context,
	ws *v1.Workspace,
	cfg *platform.Config,
	ns string,
	netSpec v1.WorkspaceNetworkSpec,
	mode v1.EgressMode,
	portScoped []profilePortCIDR,
	profileCIDRs []string,
	isolateEastWest bool,
	rocePolicyFor string,
	applyNative, applyCilium, ciliumAvailable, mnpAvailable bool,
) (bool, error) {
	labels := r.workspaceLabels(ws)
	tightenOnly := ws.Spec.AdoptExistingNamespace

	if applyNative {
		np := buildNetworkPolicy(netSpec, cfg, ns, labels, ws.Name, tightenOnly, profileCIDRs...)
		if np == nil {
			if _, err := deleteIfPresentInCache(ctx, r.Client, &networkingv1.NetworkPolicy{
				ObjectMeta: metav1.ObjectMeta{Name: naming.NamespaceNetworkPolicyName, Namespace: ns},
			}); err != nil {
				return false, fmt.Errorf("delete empty NetworkPolicy: %w", err)
			}
		} else {
			if mode != v1.EgressModeDenyAll {
				applyProfilePortRulesToNetworkPolicy(np, portScoped, effectiveProfileDenyPrefixes(netSpec, cfg))
			}
			if _, err := applyIfChanged(ctx, r.Client, np); err != nil {
				return false, fmt.Errorf("apply NetworkPolicy: %w", err)
			}
		}
	} else {
		// S8: remove legacy native NetworkPolicy when Cilium is the sole engine so
		// native 0.0.0.0/0 allow rules never union with Cilium entity isolation.
		if _, err := deleteIfPresentInCache(ctx, r.Client, &networkingv1.NetworkPolicy{
			ObjectMeta: metav1.ObjectMeta{Name: naming.NamespaceNetworkPolicyName, Namespace: ns},
		}); err != nil {
			return false, fmt.Errorf("delete native NetworkPolicy under Cilium engine: %w", err)
		}
	}

	if applyCilium {
		cnp := buildCiliumNetworkPolicyWithProfiles(netSpec, cfg, ns, labels, ws.Name, profileCIDRs, portScoped)
		if mode == v1.EgressModeAllowlist {
			applyProfilePortRulesToCilium(cnp, portScoped, effectiveProfileDenyPrefixes(netSpec, cfg)...)
		}
		if _, err := applyIfChanged(ctx, r.Client, cnp); err != nil {
			return false, fmt.Errorf("apply CiliumNetworkPolicy: %w", err)
		}
	} else if ciliumAvailable {
		if err := deleteCiliumPolicyNamed(ctx, r.Client, ns, naming.NamespaceCiliumNetworkPolicyName); err != nil {
			return false, fmt.Errorf("delete CiliumNetworkPolicy under Kubernetes engine: %w", err)
		}
	}

	if !mnpAvailable {
		return false, nil
	}
	if isolateEastWest && rocePolicyFor != "" {
		var mnpEgressNS []string
		if mode != v1.EgressModeDenyAll {
			mnpEgressNS = netSpec.EgressAllowNamespaces
		}
		mnp := buildMultiNetworkPolicy(ns, rocePolicyFor, labels, netSpec.IngressAllowNamespaces, mnpEgressNS...)
		if _, err := applyIfChanged(ctx, r.Client, mnp); err != nil {
			return false, fmt.Errorf("apply MultiNetworkPolicy: %w", err)
		}
		return true, nil
	}
	if err := deleteMultiNetworkPolicyNamed(ctx, r.Client, ns, naming.NamespaceRoCENetworkPolicyName); err != nil {
		return false, fmt.Errorf("delete MultiNetworkPolicy: %w", err)
	}
	return false, nil
}

func (r *WorkspaceReconciler) setNetworkStageCondition(
	ws, orig *v1.Workspace,
	curNS *corev1.Namespace,
	ns string,
	netSpec v1.WorkspaceNetworkSpec,
	ciliumAvailable, roceApplied bool,
) {
	prevReason := conditionReason(orig.Status.Conditions, v1.ConditionNetwork)
	if roceApplied && curNS != nil && curNS.Labels[naming.LabelSecurityPolicy] != naming.SecurityPolicyEnforce {
		setCondition(ws, v1.ConditionNetwork, metav1.ConditionTrue, reasonDegradedUnprotectedPodNetns,
			"RoCE MultiNetworkPolicy applied without workspace.scclabs.dev/security-policy=enforce")
		if prevReason != reasonDegradedUnprotectedPodNetns {
			recordEventf(r.Recorder, ws, corev1.EventTypeWarning, reasonDegradedUnprotectedPodNetns, "Reconcile",
				"RoCE MultiNetworkPolicy applied without %s=%s on namespace %s",
				naming.LabelSecurityPolicy, naming.SecurityPolicyEnforce, ns)
		}
		return
	}
	if ciliumAvailable {
		setCondition(ws, v1.ConditionNetwork, metav1.ConditionTrue, "CiliumEnforced", "network isolation enforced via CiliumNetworkPolicy")
		return
	}
	if len(netSpec.EgressAllowDomains) > 0 {
		setCondition(ws, v1.ConditionNetwork, metav1.ConditionTrue, reasonDegradedNoCilium,
			"egressAllowDomains requires CiliumNetworkPolicy; L3/L4 NetworkPolicy applied")
		if prevReason != reasonDegradedNoCilium {
			recordEventf(r.Recorder, ws, corev1.EventTypeWarning, reasonDegradedNoCilium, "Reconcile",
				"EgressAllowDomains requires CiliumNetworkPolicy; only L3/L4 NetworkPolicy applied")
		}
		return
	}
	setCondition(ws, v1.ConditionNetwork, metav1.ConditionTrue, reasonApplied, "network isolation active")
}

func (r *WorkspaceReconciler) reconcileReferenceGrant(ctx context.Context, ns string, cfg *platform.Config, labels map[string]string) error {
	if !r.optionalKindAvailable("gatewayapi", gateway.ReferenceGrantGVK, gateway.Installed) {
		return nil
	}
	if !gatewayReferenceGrantEnabled(cfg) {
		if cfg == nil || !cfg.Integrations.GatewayAPI {
			// BUG-20: Use uncached apiReader when GatewayAPI integration is disabled so
			// no ReferenceGrant informer is lazily started against forbidden RBAC.
			return deleteReferenceGrant(ctx, r.Client, r.apiReader(), ns, true)
		}
		return deleteReferenceGrant(ctx, r.Client, r.Client, ns, false)
	}
	rg := desiredReferenceGrant(ns, cfg, labels)
	if rg == nil {
		return deleteReferenceGrant(ctx, r.Client, r.Client, ns, false)
	}
	_, err := applyIfChanged(ctx, r.Client, rg)
	return err
}

func (r *WorkspaceReconciler) deleteNetworkPolicies(ctx context.Context, ns string, ciliumAvailable, mnpAvailable bool) error {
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

func (r *WorkspaceReconciler) cleanupNetworkStage(ctx context.Context, cfg *platform.Config, ns string) error {
	ciliumAvailable := r.optionalKindAvailable("cilium", cilium.NetworkPolicyGVK, cilium.Installed)
	mnpAvailable := r.optionalKindAvailable("multus", multus.MultiNetworkPolicyGVK, multus.Installed)
	if err := r.deleteNetworkPolicies(ctx, ns, ciliumAvailable, mnpAvailable); err != nil {
		return err
	}
	if r.optionalKindAvailable("gatewayapi", gateway.ReferenceGrantGVK, gateway.Installed) {
		if cfg == nil || !cfg.Integrations.GatewayAPI {
			if err := deleteReferenceGrant(ctx, r.Client, r.apiReader(), ns, true); err != nil {
				return err
			}
		} else if err := deleteReferenceGrant(ctx, r.Client, r.Client, ns, false); err != nil {
			return err
		}
	}
	return nil
}
