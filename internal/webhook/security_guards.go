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

package webhook

import (
	"context"
	"encoding/json"
	"fmt"
	"path"
	"slices"
	"strings"

	authenticationv1 "k8s.io/api/authentication/v1"
	corev1 "k8s.io/api/core/v1"
	storagev1 "k8s.io/api/storage/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	v1 "github.com/scclabs/workspace/api/v1alpha1"
	"github.com/scclabs/workspace/pkg/instancetype"
	"github.com/scclabs/workspace/pkg/naming"
	"github.com/scclabs/workspace/pkg/platform"
)

const (
	devBoxSystemSAPrefix     = "system:serviceaccount:devbox-system:"
	serviceAccountPrefix     = "system:serviceaccount:"
	annBetaStorageProv       = "volume.beta.kubernetes.io/storage-provisioner"
	annStorageProvisioner    = "volume.kubernetes.io/storage-provisioner"
	annDefaultSC             = "storageclass.kubernetes.io/is-default-class"
	annBetaDefaultSC         = "storageclass.beta.kubernetes.io/is-default-class"
	csiMaskDefaultMode       = int32(0444)
	integrationKeyDevBox     = "devbox"
	integrationKeyInference  = "inference"
	integrationKeyLWS        = "lws"
	integrationKeyKubeflow   = "kubeflow"
	inferenceMetadataPrefix  = "inference.scclabs.dev/"
	kindInferenceDeployment  = "InferenceDeployment"
	labelInferenceRole       = "inference.scclabs.dev/role"
	inferenceRoleEPP         = "epp"
	lwsSuspendingParentValue = "leaderworkerset.x-k8s.io/leaderworkerset"
)

var defaultTrustedSAPrefixes = []string{
	serviceAccountPrefix + platform.DefaultNamespace + ":",
}

// resolveCatalogReader returns catalogReader when configured, falling back to apiReader.
func resolveCatalogReader(catalogReader, apiReader client.Reader) client.Reader {
	if catalogReader != nil {
		return catalogReader
	}
	return apiReader
}

// resolveSecretReader returns the cached Secret reader when SecretCacheEnabled is true
// (or when apiReader is absent in unit tests).
func resolveSecretReader(secretCacheEnabled bool, catalogReader, apiReader client.Reader) client.Reader {
	if secretCacheEnabled && catalogReader != nil {
		return catalogReader
	}
	if apiReader == nil {
		return catalogReader
	}
	return nil
}

// fetchAndValidateInstanceType resolves an InstanceType from reader and validates
// MIG and RDMA policy constraints shared by PodMutator and WorkloadMutator.
func fetchAndValidateInstanceType(
	ctx context.Context,
	reader client.Reader,
	itName string,
	rdmaRequested bool,
	cfg *platform.Config,
) (*v1.InstanceType, error) {
	it := &v1.InstanceType{}
	if err := reader.Get(ctx, types.NamespacedName{Name: itName}, it); err != nil {
		return nil, denyErr(reasonInstanceTypeNotFound, "instance type %q not found: %v", itName, err)
	}
	if err := validateInstanceTypeMIGPolicy(it, cfg); err != nil {
		return nil, err
	}
	if !rdmaRequested {
		return it, nil
	}
	if it.Spec.RDMA == nil {
		return nil, denyErr(
			reasonRDMAPolicy,
			"instance type %q does not support RDMA; only full-node RDMA instance types may set %s=true",
			itName, naming.LabelNetworkRDMA,
		)
	}
	if it.Spec.RDMA.Mode != "" && it.Spec.RDMA.Mode != v1.RDMAModeMultus && it.Spec.RDMA.Mode != v1.RDMAModeIB {
		return nil, denyErr(
			reasonRDMAPolicy,
			"instance type %q uses forbidden RDMA mode %q; only Multus or IB is allowed",
			itName, it.Spec.RDMA.Mode,
		)
	}
	if len(it.Spec.RDMA.Annotations) > 0 {
		if err := cfg.ValidateRDMAAnnotations(it.Spec.RDMA.Annotations); err != nil {
			return nil, denyErr(reasonRDMAPolicy, "%v", err)
		}
	}
	return it, nil
}

func isAllowedRuntimeClass(rc string, cfg *platform.Config) bool {
	if slices.Contains(allowedRuntimeClasses, rc) {
		return true
	}
	for _, r := range effectiveVendorRules(cfg) {
		if r.RuntimeClassName != "" && r.RuntimeClassName == rc {
			return true
		}
	}
	return false
}

// BuildTrustedSAPrefixes constructs the deduplicated list of trusted controller
// ServiceAccount usernames/prefixes from the operator namespace, manager SA name,
// and optional explicit prefixes. Exact system:serviceaccount:<platformNS>:<managerSA>
// is always trusted when managerSA is non-empty (or prefix <platformNS>: when empty),
// unless both platformNS and explicit are empty with a non-nil explicit slice.
func BuildTrustedSAPrefixes(platformNS, managerSA string, explicit []string) []string {
	var out []string
	add := func(p string) {
		p = strings.TrimSpace(p)
		if p != "" && !slices.Contains(out, p) {
			out = append(out, p)
		}
	}
	if ns := strings.TrimSpace(platformNS); ns != "" {
		if sa := strings.TrimSpace(managerSA); sa != "" {
			add(serviceAccountPrefix + ns + ":" + sa)
		} else {
			add(serviceAccountPrefix + ns + ":")
		}
	}
	for _, p := range explicit {
		add(p)
	}
	if len(out) == 0 {
		if explicit != nil {
			return []string{}
		}
		for _, p := range defaultTrustedSAPrefixes {
			add(p)
		}
	}
	return out
}

func isDevBoxEnabled(cfg *platform.Config, enabledIntegrations map[string]bool) bool {
	if cfg == nil || !cfg.Integrations.DevBox {
		return false
	}
	if enabledIntegrations != nil && !enabledIntegrations[integrationKeyDevBox] {
		return false
	}
	return true
}

func isInferenceIntegrationEnabled(cfg *platform.Config, enabledIntegrations map[string]bool) bool {
	if cfg == nil || !cfg.Integrations.Inference {
		return false
	}
	if enabledIntegrations != nil && !enabledIntegrations[integrationKeyInference] {
		return false
	}
	return true
}

func isLWSEnabled(cfg *platform.Config, enabledIntegrations map[string]bool) bool {
	if enabledIntegrations != nil {
		return enabledIntegrations[integrationKeyLWS]
	}
	if cfg != nil && cfg.Security.TrustedControllerNamespaces != nil {
		return slices.Contains(cfg.Security.TrustedControllerNamespaces, "lws-system")
	}
	return true
}

func isKubeflowEnabled(cfg *platform.Config, enabledIntegrations map[string]bool) bool {
	if enabledIntegrations != nil {
		return enabledIntegrations[integrationKeyKubeflow]
	}
	if cfg != nil && cfg.Security.TrustedControllerNamespaces != nil {
		return slices.Contains(cfg.Security.TrustedControllerNamespaces, "kubeflow") ||
			slices.Contains(cfg.Security.TrustedControllerNamespaces, "kubeflow-system")
	}
	return true
}

func hasPrefixKey(m map[string]string, prefix string) bool {
	for k := range m {
		if strings.HasPrefix(k, prefix) {
			return true
		}
	}
	return false
}

func isInferenceDeploymentOwnedByController(refs []metav1.OwnerReference, allowedController bool) bool {
	if !allowedController {
		return false
	}
	ref := controllerOwnerRef(refs)
	return ref != nil && ref.Kind == kindInferenceDeployment && strings.HasPrefix(ref.APIVersion, inferenceMetadataPrefix)
}

func isDeploymentControllerOwnedReplicaSet(kind, username string, refs []metav1.OwnerReference, allowedController bool) bool {
	if !allowedController || kind != kindReplicaSet || username != saDeploymentController {
		return false
	}
	ref := controllerOwnerRef(refs)
	return ref != nil && ref.Kind == kindDeployment
}

func isInferenceEPPWorkload(
	env *workloadEnvelope,
	templates []extractedTemplate,
	username string,
	allowedController bool,
	cfg *platform.Config,
	enabledIntegrations map[string]bool,
) bool {
	if !isInferenceIntegrationEnabled(cfg, enabledIntegrations) || env == nil || len(templates) != 1 {
		return false
	}
	if env.Metadata.Labels[labelInferenceRole] != inferenceRoleEPP ||
		templates[0].labels[labelInferenceRole] != inferenceRoleEPP {
		return false
	}
	switch env.Kind {
	case kindDeployment:
		return isInferenceDeploymentOwnedByController(env.Metadata.OwnerReferences, allowedController)
	case kindReplicaSet:
		return isDeploymentControllerOwnedReplicaSet(env.Kind, username, env.Metadata.OwnerReferences, allowedController)
	default:
		return false
	}
}

func isInferenceEPPPod(
	pod *corev1.Pod,
	username string,
	cfg *platform.Config,
	enabledIntegrations map[string]bool,
) bool {
	if !isInferenceIntegrationEnabled(cfg, enabledIntegrations) || pod == nil || username != saRSController {
		return false
	}
	if pod.Labels[labelInferenceRole] != inferenceRoleEPP {
		return false
	}
	ref := controllerOwnerRef(pod.OwnerReferences)
	return ref != nil && ref.Kind == kindReplicaSet
}

func isCallerInAgentViewHelperNamespaces(username, podNS string, cfg *platform.Config) bool {
	if cfg == nil || len(cfg.Security.AgentViewHelperNamespaces) == 0 {
		return false
	}
	const prefix = "system:serviceaccount:"
	if podNS != "" && strings.HasPrefix(username, prefix+podNS+":") {
		return false
	}
	for _, ns := range cfg.Security.AgentViewHelperNamespaces {
		if ns != "" && strings.HasPrefix(username, prefix+ns+":") {
			return true
		}
	}
	return false
}

func templateUsesAgentViewSAOnly(tmpl extractedTemplate) bool {
	spec := tmpl.podSpec
	if spec == nil {
		if len(tmpl.specRaw) == 0 {
			return false
		}
		var parsed corev1.PodSpec
		if err := json.Unmarshal(tmpl.specRaw, &parsed); err != nil {
			return false
		}
		spec = &parsed
	}
	sa := strings.TrimSpace(spec.ServiceAccountName)
	legacy := strings.TrimSpace(spec.DeprecatedServiceAccount)
	if legacy != "" && legacy != naming.ServiceAccountAgentView {
		return false
	}
	return sa == naming.ServiceAccountAgentView
}

// isAgentViewHelperWorkload reports whether env is a Deployment created by a
// controller in security.agentViewHelperNamespaces (or its deployment-controller
// ReplicaSet) requesting the read-only ws-agent-view ServiceAccount.
func isAgentViewHelperWorkload(
	env *workloadEnvelope,
	templates []extractedTemplate,
	username, nsName string,
	allowedController bool,
	cfg *platform.Config,
) bool {
	if cfg == nil || len(cfg.Security.AgentViewHelperNamespaces) == 0 || env == nil || len(templates) != 1 {
		return false
	}
	if !templateUsesAgentViewSAOnly(templates[0]) {
		return false
	}
	switch env.Kind {
	case kindDeployment:
		return isCallerInAgentViewHelperNamespaces(username, nsName, cfg)
	case kindReplicaSet:
		return isDeploymentControllerOwnedReplicaSet(env.Kind, username, env.Metadata.OwnerReferences, allowedController)
	default:
		return false
	}
}

// isAgentViewHelperPod reports whether pod is a ReplicaSet-owned Pod created by
// replicaset-controller referencing the read-only ws-agent-view ServiceAccount
// when security.agentViewHelperNamespaces is configured.
func isAgentViewHelperPod(pod *corev1.Pod, username string, cfg *platform.Config) bool {
	if cfg == nil || len(cfg.Security.AgentViewHelperNamespaces) == 0 || pod == nil || username != saRSController {
		return false
	}
	if strings.TrimSpace(pod.Spec.ServiceAccountName) != naming.ServiceAccountAgentView {
		return false
	}
	if legacy := strings.TrimSpace(pod.Spec.DeprecatedServiceAccount); legacy != "" && legacy != naming.ServiceAccountAgentView {
		return false
	}
	ref := controllerOwnerRef(pod.OwnerReferences)
	return ref != nil && ref.Kind == kindReplicaSet
}

func validateInferenceEPPPodSpec(spec *corev1.PodSpec, rdmaRequested bool, cfg *platform.Config) error {
	if rdmaRequested {
		return denyErr(reasonRDMAPolicy, "Inference EPP workload cannot request %s=true", naming.LabelNetworkRDMA)
	}
	if spec == nil {
		return nil
	}
	var rdmaRes corev1.ResourceList
	if cfg != nil {
		rdmaRes = cfg.InstanceTypes.RDMA.Resources
	}
	if err := rejectOptionalUnauthorizedDevices(spec, rdmaRes); err != nil {
		return err
	}
	bounds, err := podUpperBoundResourcesWithExtra(spec, gpuExtraResources(cfg))
	if err != nil {
		return err
	}
	if bounds.gpu > 0 || bounds.migGPU > 0 {
		return denyErr(reasonSecurityGuard, "Inference EPP workload must be CPU-only and cannot request GPU/accelerator resources")
	}
	for _, r := range effectiveVendorRules(cfg) {
		if podSpecRequestsVendorResource(spec, r) {
			return denyErr(reasonSecurityGuard, "Inference EPP workload must be CPU-only and cannot request %s accelerator resources", r.ResourcePrefix)
		}
	}
	return nil
}

func effectiveControllerOwnedMetadataPrefixes(cfg *platform.Config, enabledIntegrations map[string]bool) []string {
	inferEnabled := isInferenceIntegrationEnabled(cfg, enabledIntegrations)
	if cfg == nil {
		if inferEnabled {
			return []string{inferenceMetadataPrefix}
		}
		return nil
	}
	return cfg.Security.EffectiveControllerOwnedMetadataPrefixes(inferEnabled)
}

func matchesAnyPrefix(s string, prefixes []string) string {
	for _, p := range prefixes {
		if p != "" && strings.HasPrefix(s, p) {
			return p
		}
	}
	return ""
}

func hasAnyPrefixKey(m map[string]string, prefixes []string) string {
	for k := range m {
		if p := matchesAnyPrefix(k, prefixes); p != "" {
			return p
		}
	}
	return ""
}

func rejectControllerOwnedMetadataDiff(metaKind string, cur, old map[string]string, isUpdate bool, prefixes []string) error {
	if len(prefixes) == 0 {
		return nil
	}
	for k, v := range cur {
		if matchesAnyPrefix(k, prefixes) == "" {
			continue
		}
		if !isUpdate || old == nil {
			return fmt.Errorf("%s %q is reserved for external system controllers", metaKind, k)
		}
		if ov, ok := old[k]; !ok || ov != v {
			return fmt.Errorf("%s %q is reserved for external system controllers", metaKind, k)
		}
	}
	if isUpdate {
		for k := range old {
			if matchesAnyPrefix(k, prefixes) != "" {
				if _, ok := cur[k]; !ok {
					return fmt.Errorf("%s %q is reserved for external system controllers", metaKind, k)
				}
			}
		}
	}
	return nil
}

func validateControllerOwnedWorkloadMetadata(
	isUpdate bool,
	env, oldEnv *workloadEnvelope,
	templates, oldTemplates []extractedTemplate,
	cronMeta, oldCronMeta *cronJobMetaState,
	allowedController bool,
	prefixes []string,
) error {
	if env == nil || allowedController || len(prefixes) == 0 {
		return nil
	}
	var oldTopLabels, oldTopAnns map[string]string
	if oldEnv != nil {
		oldTopLabels = oldEnv.Metadata.Labels
		oldTopAnns = oldEnv.Metadata.Annotations
	}
	if err := rejectControllerOwnedMetadataDiff("label", env.Metadata.Labels, oldTopLabels, isUpdate, prefixes); err != nil {
		return err
	}
	if err := rejectControllerOwnedMetadataDiff("annotation", env.Metadata.Annotations, oldTopAnns, isUpdate, prefixes); err != nil {
		return err
	}
	if cronMeta != nil {
		var oldCronLabels, oldCronAnns map[string]string
		if oldCronMeta != nil {
			oldCronLabels = oldCronMeta.labels
			oldCronAnns = oldCronMeta.annotations
		}
		if err := rejectControllerOwnedMetadataDiff("label", cronMeta.labels, oldCronLabels, isUpdate, prefixes); err != nil {
			return err
		}
		if err := rejectControllerOwnedMetadataDiff("annotation", cronMeta.annotations, oldCronAnns, isUpdate, prefixes); err != nil {
			return err
		}
	}
	oldByPath := make(map[string]extractedTemplate, len(oldTemplates))
	for i := range oldTemplates {
		oldByPath[oldTemplates[i].path] = oldTemplates[i]
	}
	for i := range templates {
		ot, hasOld := oldByPath[templates[i].path]
		if templates[i].parentMetaPath != "" {
			if err := rejectControllerOwnedMetadataDiff("label", templates[i].parentLabels, ot.parentLabels, isUpdate && hasOld, prefixes); err != nil {
				return err
			}
			if err := rejectControllerOwnedMetadataDiff("annotation", templates[i].parentAnnotations, ot.parentAnnotations, isUpdate && hasOld, prefixes); err != nil {
				return err
			}
		}
		if err := rejectControllerOwnedMetadataDiff("label", templates[i].labels, ot.labels, isUpdate && hasOld, prefixes); err != nil {
			return err
		}
		if err := rejectControllerOwnedMetadataDiff("annotation", templates[i].annotations, ot.annotations, isUpdate && hasOld, prefixes); err != nil {
			return err
		}
	}
	return nil
}

func isTrustedCallerWithPrefixes(username string, customPrefixes []string) bool {
	prefixes := customPrefixes
	if prefixes == nil {
		prefixes = defaultTrustedSAPrefixes
	}
	for _, p := range prefixes {
		if p == "" {
			continue
		}
		if strings.HasSuffix(p, ":") {
			if strings.HasPrefix(username, p) {
				return true
			}
		} else if username == p {
			return true
		}
	}
	return false
}

func isDevBoxCaller(username string) bool {
	return strings.HasPrefix(username, devBoxSystemSAPrefix)
}

func isAllowedDevBoxPOSIXCapability(capName corev1.Capability) bool {
	switch capName {
	case "CHOWN", "DAC_OVERRIDE", "FOWNER", "FSETID", "KILL", "NET_BIND_SERVICE", "SETGID", "SETUID", "SYS_CHROOT":
		return true
	}
	return false
}

func isTrustedCallerForConfig(
	username string,
	customPrefixes []string,
	_ *platform.Config,
	_ map[string]bool,
) bool {
	return isTrustedCallerWithPrefixes(username, customPrefixes)
}

func effectiveIdentityNamespaces(configured []string) []string {
	if len(configured) > 0 {
		return configured
	}
	return []string{naming.AccountsNamespace, naming.ManagersNamespace}
}

func serviceAccountNamespace(username string) (string, bool) {
	rest, ok := strings.CutPrefix(username, serviceAccountPrefix)
	if !ok {
		return "", false
	}
	ns, saName, ok := strings.Cut(rest, ":")
	if !ok || ns == "" || saName == "" || strings.Contains(saName, ":") {
		return "", false
	}
	return ns, true
}

// isAllowedControllerCaller checks whether username is a ServiceAccount in the
// explicitly allowlisted security.trustedControllerNamespaces (defaulting to
// ["kube-system", "kueue-system"]), never allowing the workload namespace or
// dedicated identity namespaces.
func isAllowedControllerCaller(
	username, workloadNamespace string,
	identityNamespaces []string,
	cfg *platform.Config,
) bool {
	ns, ok := serviceAccountNamespace(username)
	if !ok {
		return false
	}
	if ns == workloadNamespace {
		return false
	}
	if slices.Contains(effectiveIdentityNamespaces(identityNamespaces), ns) {
		return false
	}
	var allowed []string
	if cfg != nil && cfg.Security.TrustedControllerNamespaces != nil {
		allowed = cfg.Security.TrustedControllerNamespaces
	} else {
		allowed = platform.DefaultTrustedControllerNamespaces()
		if cfg != nil && cfg.Integrations.DevBox {
			allowed = append(allowed, "devbox-system")
		}
	}
	if slices.Contains(allowed, ns) {
		return true
	}
	if cfg != nil && slices.Contains(cfg.Security.EffectiveControllerOwnedNamespaces(), ns) {
		return true
	}
	return false
}

// isReservedPlatformSecretName rejects built-in platform Secret names/patterns
// and configured cfg.Security.ReservedSecretNames even when the Secret does not
// exist yet (closing S13 creation-order TOCTOU).
func isReservedPlatformSecretName(name string, cfg *platform.Config) bool {
	switch name {
	case platform.ConfigMapName,
		naming.DefaultRegistryPullSecretName,
		"webhook-server-cert",
		"metrics-server-cert":
		return true
	}
	if strings.HasSuffix(name, "-webhook-server-cert") ||
		strings.HasSuffix(name, "-metrics-server-cert") ||
		strings.HasSuffix(name, "-hostkey") ||
		strings.HasSuffix(name, "-credentials") ||
		strings.HasSuffix(name, "-registry") {
		return true
	}
	if cfg != nil {
		for _, raw := range cfg.Security.ReservedSecretNames {
			if r := strings.TrimSpace(raw); r != "" && name == r {
				return true
			}
		}
	}
	return isReservedSecretPrefix(name, cfg)
}

func isReservedSecretPrefix(name string, cfg *platform.Config) bool {
	if cfg == nil {
		return false
	}
	for _, raw := range cfg.Security.ReservedSecretPrefixes {
		if p := strings.TrimSpace(raw); p != "" && strings.HasPrefix(name, p) {
			return true
		}
	}
	return false
}

func isPlatformManagedSecretLabels(labels map[string]string, cfg *platform.Config) bool {
	if len(labels) == 0 {
		return false
	}
	if labels[naming.LabelPlatformSecret] == valueTrue {
		return true
	}
	managedBy := labels[naming.LabelManagedBy]
	if managedBy == "" {
		return false
	}
	if managedBy == naming.ManagedBy {
		return labels[naming.LabelSharedResource] != valueTrue
	}
	if cfg != nil {
		return slices.Contains(cfg.Security.EffectiveProtectedManagedBy(), managedBy)
	}
	return false
}

func isPlatformManagedSecret(sec *corev1.Secret, cfg *platform.Config) bool {
	if sec == nil {
		return false
	}
	return isPlatformManagedSecretLabels(sec.Labels, cfg)
}

// ---- S1: Unified Accelerator Device Isolation & Forbidden Env Validation ----

func effectiveVendorRules(cfg *platform.Config) []platform.AcceleratorVendorRule {
	if cfg != nil {
		return cfg.GPU.EffectiveVendorRules()
	}
	return platform.DefaultAcceleratorVendorRules()
}

func matchesVendorResource(resName corev1.ResourceName, rule platform.AcceleratorVendorRule) bool {
	s := string(resName)
	if p := rule.ResourcePrefix; p != "" {
		if s == p {
			return true
		}
		if strings.HasPrefix(s, p) &&
			(strings.HasSuffix(p, "-") || strings.HasSuffix(p, "/") || p == "huawei.com/Ascend") {
			return true
		}
	}
	if m := rule.MIGResourcePrefix; m != "" && strings.HasPrefix(s, m) {
		return true
	}
	return false
}

func resourceListRequestsVendor(list corev1.ResourceList, rule platform.AcceleratorVendorRule) bool {
	for name, qty := range list {
		if qty.Sign() > 0 && matchesVendorResource(name, rule) {
			return true
		}
	}
	return false
}

func containerRequestsVendorResource(res *corev1.ResourceRequirements, rule platform.AcceleratorVendorRule) bool {
	if res == nil {
		return false
	}
	return resourceListRequestsVendor(res.Requests, rule) || resourceListRequestsVendor(res.Limits, rule)
}

func podSpecRequestsVendorResource(spec *corev1.PodSpec, rule platform.AcceleratorVendorRule) bool {
	if spec == nil {
		return false
	}
	for i := range spec.Containers {
		if containerRequestsVendorResource(&spec.Containers[i].Resources, rule) {
			return true
		}
	}
	for i := range spec.InitContainers {
		if containerRequestsVendorResource(&spec.InitContainers[i].Resources, rule) {
			return true
		}
	}
	for i := range spec.EphemeralContainers {
		if containerRequestsVendorResource(&spec.EphemeralContainers[i].Resources, rule) {
			return true
		}
	}
	if spec.Resources != nil && containerRequestsVendorResource(spec.Resources, rule) {
		return true
	}
	return false
}

func isRuleConfiguredExplicitly(rule platform.AcceleratorVendorRule, cfg *platform.Config) bool {
	if cfg == nil {
		return false
	}
	for i := range cfg.GPU.VendorRules {
		if cfg.GPU.VendorRules[i].ResourcePrefix == rule.ResourcePrefix {
			return true
		}
	}
	for _, rn := range cfg.GPU.ResourceNames {
		if matchesVendorResource(corev1.ResourceName(strings.TrimSpace(rn)), rule) {
			return true
		}
	}
	return false
}

func activeIsolationVendorRules(spec *corev1.PodSpec, cfg *platform.Config) []platform.AcceleratorVendorRule {
	rules := effectiveVendorRules(cfg)
	var active []platform.AcceleratorVendorRule
	for i := range rules {
		r := rules[i]
		if len(r.VoidIsolationEnvs) == 0 {
			continue
		}
		if r.ResourcePrefix == string(instancetype.ResourceGPU) ||
			isRuleConfiguredExplicitly(r, cfg) ||
			podSpecRequestsVendorResource(spec, r) {
			active = append(active, r)
		}
	}
	return active
}

func ensureVoidEnvVars(env *[]corev1.EnvVar, voidEnvs map[string]string) bool {
	if len(voidEnvs) == 0 {
		return false
	}
	keys := make([]string, 0, len(voidEnvs))
	for k := range voidEnvs {
		keys = append(keys, k)
	}
	if len(keys) > 1 {
		slices.Sort(keys)
	}
	changed := false
	for _, k := range keys {
		want := voidEnvs[k]
		found := false
		for i := range *env {
			if (*env)[i].Name == k {
				found = true
				if (*env)[i].Value != want || (*env)[i].ValueFrom != nil {
					(*env)[i].Value = want
					(*env)[i].ValueFrom = nil
					changed = true
				}
			}
		}
		if !found {
			*env = append(*env, corev1.EnvVar{Name: k, Value: want})
			changed = true
		}
	}
	return changed
}

// enforceAcceleratorDeviceIsolation injects each active vendor's VoidIsolationEnvs
// (e.g. NVIDIA_VISIBLE_DEVICES=void, ROCR_VISIBLE_DEVICES="", ASCEND_RT_VISIBLE_DEVICES="")
// onto every container across Containers, InitContainers, and EphemeralContainers
// that does NOT request that vendor's GPU/MIG resource. This closes S1 host GPU
// escape via sidecars, initContainers, ephemeralContainers, and 0-GPU Optional Pods.
func enforceAcceleratorDeviceIsolation(spec *corev1.PodSpec, cfg *platform.Config) bool {
	if spec == nil {
		return false
	}
	active := activeIsolationVendorRules(spec, cfg)
	if len(active) == 0 {
		return false
	}
	changed := false
	for _, rule := range active {
		for i := range spec.Containers {
			if !containerRequestsVendorResource(&spec.Containers[i].Resources, rule) {
				if ensureVoidEnvVars(&spec.Containers[i].Env, rule.VoidIsolationEnvs) {
					changed = true
				}
			}
		}
		for i := range spec.InitContainers {
			if !containerRequestsVendorResource(&spec.InitContainers[i].Resources, rule) {
				if ensureVoidEnvVars(&spec.InitContainers[i].Env, rule.VoidIsolationEnvs) {
					changed = true
				}
			}
		}
		for i := range spec.EphemeralContainers {
			if !containerRequestsVendorResource(&spec.EphemeralContainers[i].Resources, rule) {
				if ensureVoidEnvVars(&spec.EphemeralContainers[i].Env, rule.VoidIsolationEnvs) {
					changed = true
				}
			}
		}
	}
	return changed
}

// enforceEphemeralContainerDeviceIsolation applies VoidIsolationEnvs only to the
// newly added ephemeralContainers at indices during pods/ephemeralcontainers UPDATE.
func enforceEphemeralContainerDeviceIsolation(spec *corev1.PodSpec, indices []int, cfg *platform.Config) bool {
	if spec == nil || len(indices) == 0 {
		return false
	}
	active := activeIsolationVendorRules(spec, cfg)
	if len(active) == 0 {
		return false
	}
	changed := false
	for _, rule := range active {
		for _, idx := range indices {
			if idx < 0 || idx >= len(spec.EphemeralContainers) {
				continue
			}
			ec := &spec.EphemeralContainers[idx]
			if !containerRequestsVendorResource(&ec.Resources, rule) {
				if ensureVoidEnvVars(&ec.Env, rule.VoidIsolationEnvs) {
					changed = true
				}
			}
		}
	}
	return changed
}

func ruleForbidsAcceleratorEnvKey(rule platform.AcceleratorVendorRule, key string) bool {
	if slices.Contains(rule.ForbiddenEnvKeys, key) {
		return true
	}
	_, isVoidKey := rule.VoidIsolationEnvs[key]
	return isVoidKey
}

func isForbiddenAcceleratorEnvName(name string, cfg *platform.Config) bool {
	if name == "" {
		return false
	}
	for _, rule := range effectiveVendorRules(cfg) {
		if ruleForbidsAcceleratorEnvKey(rule, name) {
			return true
		}
	}
	return false
}

// isForbiddenAcceleratorEnvVar reports whether a container EnvVar attempts to set
// a vendor device-visibility variable to anything other than the exact literal
// platform VoidIsolationEnvs value (permitting webhook-injected isolation values
// to round-trip cleanly across Workload UPDATE and controller Pod creation).
func isForbiddenAcceleratorEnvVar(e corev1.EnvVar, cfg *platform.Config) bool {
	if e.Name == "" {
		return false
	}
	rules := effectiveVendorRules(cfg)
	forbidden := false
	for i := range rules {
		if ruleForbidsAcceleratorEnvKey(rules[i], e.Name) {
			forbidden = true
			if e.ValueFrom == nil {
				if voidVal, ok := rules[i].VoidIsolationEnvs[e.Name]; ok && e.Value == voidVal {
					return false
				}
			}
		}
	}
	return forbidden
}

func isForbiddenAcceleratorEnvPrefix(prefix string, cfg *platform.Config) bool {
	if prefix == "" {
		return false
	}
	if strings.HasPrefix(prefix, "NVIDIA") {
		return true
	}
	for _, rule := range effectiveVendorRules(cfg) {
		for _, key := range rule.ForbiddenEnvKeys {
			if strings.HasPrefix(key, prefix) {
				return true
			}
		}
		for key := range rule.VoidIsolationEnvs {
			if strings.HasPrefix(key, prefix) {
				return true
			}
		}
	}
	return false
}

// ---- Secret & ConfigMap Env/Volume Reference Validation ----

type cachedSecretCheck struct {
	notFound  bool
	forbidden bool
	hasData   bool
	sec       *corev1.Secret
}

type cachedCMCheck struct {
	notFound bool
	cm       *corev1.ConfigMap
}

type secretEnvValidator struct {
	metaReader                    client.Reader
	catReader                     client.Reader
	apiReader                     client.Reader
	namespace                     string
	cfg                           *platform.Config
	allowedDevBoxHostkeySecret    string
	allowDevBoxCommitSecretPrefix bool
	secrets                       map[string]cachedSecretCheck
	cms                           map[string]cachedCMCheck
}

func newSecretEnvValidator(metaReader, catReader, apiReader client.Reader, namespace string, cfg *platform.Config) *secretEnvValidator {
	return &secretEnvValidator{
		metaReader: metaReader,
		catReader:  catReader,
		apiReader:  apiReader,
		namespace:  namespace,
		cfg:        cfg,
	}
}

func (v *secretEnvValidator) getSecret(ctx context.Context, scopeKind, scopeName, secretName string, needData bool) (cachedSecretCheck, error) {
	name := strings.TrimSpace(secretName)
	if name == "" {
		return cachedSecretCheck{notFound: true}, nil
	}
	// S13: Immediately reject reserved platform Secret names even if currently NotFound.
	if (!v.allowDevBoxCommitSecretPrefix || !strings.HasPrefix(name, "devbox-commit-")) &&
		isReservedPlatformSecretName(name, v.cfg) {
		return cachedSecretCheck{forbidden: true}, fmt.Errorf(
			"%s %q: referencing reserved platform Secret %q is forbidden in Workspace namespaces",
			scopeKind, scopeName, name,
		)
	}
	if v.secrets != nil {
		if entry, ok := v.secrets[name]; ok {
			if entry.forbidden {
				return entry, fmt.Errorf(
					"%s %q: referencing platform-managed Secret %q is forbidden in Workspace namespaces",
					scopeKind, scopeName, name,
				)
			}
			if !needData || entry.hasData || entry.notFound {
				return entry, nil
			}
		}
	}
	if v.metaReader == nil && v.catReader == nil && v.apiReader == nil {
		return cachedSecretCheck{notFound: true}, nil
	}

	// Zero-RTT PartialObjectMetadata fast path when MetadataReader is configured and
	// actually serves Secret informers; safely fall through if ReaderFailOnMissingInformer
	// rejects an uncached GVK (PERF-05).
	if v.metaReader != nil {
		meta := &metav1.PartialObjectMetadata{}
		meta.SetGroupVersionKind(corev1.SchemeGroupVersion.WithKind("Secret"))
		err := v.metaReader.Get(ctx, types.NamespacedName{Namespace: v.namespace, Name: name}, meta)
		if err == nil {
			forbidden := isPlatformManagedSecretLabels(meta.Labels, v.cfg)
			if forbidden || !needData {
				if v.secrets == nil {
					v.secrets = make(map[string]cachedSecretCheck, 4)
				}
				entry := cachedSecretCheck{forbidden: forbidden}
				v.secrets[name] = entry
				if forbidden {
					return entry, fmt.Errorf(
						"%s %q: referencing platform-managed Secret %q is forbidden in Workspace namespaces",
						scopeKind, scopeName, name,
					)
				}
				return entry, nil
			}
		} else if !apierrors.IsNotFound(err) {
			// When MetadataReader has ReaderFailOnMissingInformer enabled (dedicated webhook),
			// fall through to catReader/apiReader instead of failing admission.
			if v.catReader == nil && v.apiReader == nil {
				return cachedSecretCheck{}, fmt.Errorf("%s %q: read Secret metadata %q: %w", scopeKind, scopeName, name, err)
			}
		} else if v.catReader == nil && v.apiReader == nil {
			if v.secrets == nil {
				v.secrets = make(map[string]cachedSecretCheck, 4)
			}
			entry := cachedSecretCheck{notFound: true}
			v.secrets[name] = entry
			return entry, nil
		}
	}

	sec, found, err := fetchSecretCachedThenAPI(ctx, v.catReader, v.apiReader, v.namespace, name)
	if err != nil {
		return cachedSecretCheck{}, fmt.Errorf("%s %q: read Secret %q: %w", scopeKind, scopeName, name, err)
	}
	if v.secrets == nil {
		v.secrets = make(map[string]cachedSecretCheck, 4)
	}
	if !found {
		entry := cachedSecretCheck{notFound: true}
		v.secrets[name] = entry
		return entry, nil
	}
	entry := cachedSecretCheck{
		forbidden: isPlatformManagedSecret(sec, v.cfg),
		hasData:   true,
		sec:       sec,
	}
	v.secrets[name] = entry
	if entry.forbidden {
		return entry, fmt.Errorf(
			"%s %q: referencing platform-managed Secret %q is forbidden in Workspace namespaces",
			scopeKind, scopeName, name,
		)
	}
	return entry, nil
}

func (v *secretEnvValidator) getConfigMap(ctx context.Context, scopeKind, scopeName, cmName string) (cachedCMCheck, error) {
	name := strings.TrimSpace(cmName)
	if name == "" {
		return cachedCMCheck{notFound: true}, nil
	}
	if v.cms != nil {
		if entry, ok := v.cms[name]; ok {
			return entry, nil
		}
	}
	if v.catReader == nil && v.apiReader == nil {
		return cachedCMCheck{notFound: true}, nil
	}

	cm, found, err := fetchConfigMapCachedThenAPI(ctx, v.catReader, v.apiReader, v.namespace, name)
	if err != nil {
		return cachedCMCheck{}, fmt.Errorf("%s %q: read envFrom ConfigMap %q: %w", scopeKind, scopeName, name, err)
	}
	if v.cms == nil {
		v.cms = make(map[string]cachedCMCheck, 4)
	}
	entry := cachedCMCheck{notFound: !found, cm: cm}
	v.cms[name] = entry
	return entry, nil
}

func fetchSecretCachedThenAPI(
	ctx context.Context,
	catReader, apiReader client.Reader,
	namespace, name string,
) (*corev1.Secret, bool, error) {
	key := types.NamespacedName{Namespace: namespace, Name: name}
	sec := &corev1.Secret{}
	if catReader != nil {
		err := catReader.Get(ctx, key, sec)
		if err == nil {
			return sec, true, nil
		}
		if !apierrors.IsNotFound(err) {
			return nil, false, err
		}
		if apiReader == nil || apiReader == catReader {
			return nil, false, nil
		}
	}
	if apiReader == nil {
		return nil, false, nil
	}
	if err := apiReader.Get(ctx, key, sec); err != nil {
		if apierrors.IsNotFound(err) {
			return nil, false, nil
		}
		return nil, false, err
	}
	return sec, true, nil
}

func fetchConfigMapCachedThenAPI(
	ctx context.Context,
	catReader, apiReader client.Reader,
	namespace, name string,
) (*corev1.ConfigMap, bool, error) {
	// The manager's ConfigMap cache is scoped exclusively to platformNamespace, so
	// tenant ConfigMaps must be fetched via apiReader to avoid multi-namespace cache errors.
	reader := apiReader
	if reader == nil {
		reader = catReader
	}
	if reader == nil {
		return nil, false, nil
	}
	key := types.NamespacedName{Namespace: namespace, Name: name}
	cm := &corev1.ConfigMap{}
	if err := reader.Get(ctx, key, cm); err != nil {
		if apierrors.IsNotFound(err) {
			return nil, false, nil
		}
		return nil, false, err
	}
	return cm, true, nil
}

func (v *secretEnvValidator) checkEnvAndEnvFrom(
	ctx context.Context,
	scopeKind, scopeName string,
	env []corev1.EnvVar,
	envFrom []corev1.EnvFromSource,
) error {
	for i := range env {
		if vf := env[i].ValueFrom; vf != nil && vf.SecretKeyRef != nil {
			if _, err := v.getSecret(ctx, scopeKind, scopeName, vf.SecretKeyRef.Name, false); err != nil {
				return err
			}
		}
	}
	for i := range envFrom {
		src := &envFrom[i]
		if isForbiddenAcceleratorEnvPrefix(src.Prefix, v.cfg) {
			return fmt.Errorf("%s %q: envFrom prefix %q is forbidden in Workspace namespaces", scopeKind, scopeName, src.Prefix)
		}
		if src.ConfigMapRef != nil && src.ConfigMapRef.Name != "" {
			entry, err := v.getConfigMap(ctx, scopeKind, scopeName, src.ConfigMapRef.Name)
			if err != nil {
				return err
			}
			if !entry.notFound && entry.cm != nil {
				for k := range entry.cm.Data {
					if isForbiddenAcceleratorEnvName(src.Prefix+k, v.cfg) {
						return fmt.Errorf("%s %q: envFrom ConfigMap %q defines forbidden env %q",
							scopeKind, scopeName, src.ConfigMapRef.Name, src.Prefix+k)
					}
				}
				for k := range entry.cm.BinaryData {
					if isForbiddenAcceleratorEnvName(src.Prefix+k, v.cfg) {
						return fmt.Errorf("%s %q: envFrom ConfigMap %q defines forbidden env %q",
							scopeKind, scopeName, src.ConfigMapRef.Name, src.Prefix+k)
					}
				}
			}
		}
		if src.SecretRef != nil && src.SecretRef.Name != "" {
			entry, err := v.getSecret(ctx, scopeKind, scopeName, src.SecretRef.Name, true)
			if err != nil {
				return err
			}
			if !entry.notFound && entry.sec != nil {
				for k := range entry.sec.Data {
					if isForbiddenAcceleratorEnvName(src.Prefix+k, v.cfg) {
						return fmt.Errorf("%s %q: envFrom Secret %q defines forbidden env %q",
							scopeKind, scopeName, src.SecretRef.Name, src.Prefix+k)
					}
				}
				for k := range entry.sec.StringData {
					if isForbiddenAcceleratorEnvName(src.Prefix+k, v.cfg) {
						return fmt.Errorf("%s %q: envFrom Secret %q defines forbidden env %q",
							scopeKind, scopeName, src.SecretRef.Name, src.Prefix+k)
					}
				}
			}
		}
	}
	return nil
}

func (v *secretEnvValidator) checkVolume(ctx context.Context, scopeKind, scopeName string, vol *corev1.Volume) error {
	if vol == nil {
		return nil
	}
	if vol.Secret != nil {
		secName := strings.TrimSpace(vol.Secret.SecretName)
		allowedHelperCommit := v.allowDevBoxCommitSecretPrefix && strings.HasPrefix(secName, "devbox-commit-")
		if !allowedHelperCommit && (v.allowedDevBoxHostkeySecret == "" || secName != v.allowedDevBoxHostkeySecret) {
			if _, err := v.getSecret(ctx, scopeKind, scopeName, secName, false); err != nil {
				return err
			}
		}
	}
	if vol.Projected != nil {
		for j := range vol.Projected.Sources {
			if src := vol.Projected.Sources[j].Secret; src != nil {
				if _, err := v.getSecret(ctx, scopeKind, scopeName, src.Name, false); err != nil {
					return err
				}
			}
		}
	}
	return nil
}

func (v *secretEnvValidator) checkVolumes(ctx context.Context, volumes []corev1.Volume) error {
	for i := range volumes {
		if err := v.checkVolume(ctx, "volume", volumes[i].Name, &volumes[i]); err != nil {
			return err
		}
	}
	return nil
}

func isReservedImagePullSecretName(name string, cfg *platform.Config) bool {
	switch name {
	case "webhook-server-cert", "metrics-server-cert":
		return true
	}
	if strings.HasSuffix(name, "-webhook-server-cert") ||
		strings.HasSuffix(name, "-metrics-server-cert") ||
		strings.HasSuffix(name, "-hostkey") ||
		strings.HasSuffix(name, "-credentials") ||
		strings.HasSuffix(name, "-registry") {
		return true
	}
	return isReservedSecretPrefix(name, cfg)
}

func isAgentRunnerCaller(username, namespace string) bool {
	ns, sa, ok := naming.AgentSAFromUsername(username)
	return ok && sa == naming.ServiceAccountAgentRunner && (namespace == "" || ns == namespace)
}

func callerPodNameFromUserExtra(extra map[string]authenticationv1.ExtraValue) string {
	vals := extra["authentication.kubernetes.io/pod-name"]
	if len(vals) == 0 {
		return ""
	}
	return strings.TrimSpace(vals[0])
}

func agentSAAllowedForMode(saName string, mode v1.AgentAccessMode) bool {
	switch saName {
	case naming.ServiceAccountAgentView:
		return mode == v1.AgentAccessModeReadOnly || mode == v1.AgentAccessModeRunner
	case naming.ServiceAccountAgentRunner:
		return mode == v1.AgentAccessModeRunner
	default:
		return false
	}
}

func isReservedTenantPVCName(name string, cfg *platform.Config) bool {
	var suffixes []string
	if cfg != nil {
		suffixes = cfg.Security.EffectiveProtectedPVCSuffixes(cfg.Integrations.DevBox)
	} else {
		suffixes = platform.DefaultProtectedPVCSuffixes()
	}
	for _, suf := range suffixes {
		if suf != "" && strings.HasSuffix(name, suf) {
			return true
		}
	}
	return false
}

func (v *secretEnvValidator) checkImagePullSecrets(pullSecrets []corev1.LocalObjectReference) error {
	for i := range pullSecrets {
		if name := strings.TrimSpace(pullSecrets[i].Name); name != "" && isReservedImagePullSecretName(name, v.cfg) {
			return fmt.Errorf("imagePullSecrets: referencing reserved platform Secret %q is forbidden in Workspace namespaces", name)
		}
	}
	return nil
}

// validatePodSecretAndEnvRefs performs a single deduplicated pass over volumes,
// containers, initContainers, and ephemeralContainers to reject reserved or
// platform-managed Secrets and forbidden accelerator env vars injected via envFrom.
func validatePodSecretAndEnvRefs(
	ctx context.Context,
	metaReader, catReader, apiReader client.Reader,
	namespace string,
	ps *corev1.PodSpec,
	cfg *platform.Config,
) error {
	return validatePodSecretAndEnvRefsWithDevBox(ctx, metaReader, catReader, apiReader, namespace, ps, cfg, "")
}

func validatePodSecretAndEnvRefsForDevBoxHelper(
	ctx context.Context,
	metaReader, catReader, apiReader client.Reader,
	namespace string,
	ps *corev1.PodSpec,
	cfg *platform.Config,
) error {
	return validatePodSecretAndEnvRefsInternal(ctx, metaReader, catReader, apiReader, namespace, ps, cfg, "", true)
}

func validatePodSecretAndEnvRefsWithDevBox(
	ctx context.Context,
	metaReader, catReader, apiReader client.Reader,
	namespace string,
	ps *corev1.PodSpec,
	cfg *platform.Config,
	devBoxOwnerName string,
) error {
	return validatePodSecretAndEnvRefsInternal(ctx, metaReader, catReader, apiReader, namespace, ps, cfg, devBoxOwnerName, false)
}

func validatePodSecretAndEnvRefsInternal(
	ctx context.Context,
	metaReader, catReader, apiReader client.Reader,
	namespace string,
	ps *corev1.PodSpec,
	cfg *platform.Config,
	devBoxOwnerName string,
	allowDevBoxCommitSecret bool,
) error {
	if namespace == "" || ps == nil {
		return nil
	}
	v := newSecretEnvValidator(metaReader, catReader, apiReader, namespace, cfg)
	if devBoxOwnerName != "" {
		v.allowedDevBoxHostkeySecret = devBoxOwnerName + "-hostkey"
	}
	v.allowDevBoxCommitSecretPrefix = allowDevBoxCommitSecret
	if err := v.checkVolumes(ctx, ps.Volumes); err != nil {
		return err
	}
	if err := v.checkImagePullSecrets(ps.ImagePullSecrets); err != nil {
		return err
	}
	for i := range ps.Containers {
		c := &ps.Containers[i]
		if err := v.checkEnvAndEnvFrom(ctx, "container", c.Name, c.Env, c.EnvFrom); err != nil {
			return err
		}
	}
	for i := range ps.InitContainers {
		c := &ps.InitContainers[i]
		if err := v.checkEnvAndEnvFrom(ctx, "initContainer", c.Name, c.Env, c.EnvFrom); err != nil {
			return err
		}
	}
	for i := range ps.EphemeralContainers {
		c := &ps.EphemeralContainers[i]
		if err := v.checkEnvAndEnvFrom(ctx, "ephemeralContainer", c.Name, c.Env, c.EnvFrom); err != nil {
			return err
		}
	}
	return nil
}

// validateAgentRunnerNoSecretRefs blocks ws-agent-runner Pods and workloads from
// reading or mounting any Secret via volumes, projected sources, env, or envFrom
// (preserving workspace-agent-runner's zero-Secret RBAC boundary against pods/log exfiltration).
func validateAgentRunnerNoSecretRefs(ps *corev1.PodSpec) error {
	if ps == nil {
		return nil
	}
	for i := range ps.Volumes {
		if err := validateAgentRunnerNoSecretVolume(&ps.Volumes[i]); err != nil {
			return err
		}
	}
	for i := range ps.Containers {
		c := &ps.Containers[i]
		if err := validateAgentRunnerNoSecretEnv("container", c.Name, c.Env, c.EnvFrom); err != nil {
			return err
		}
	}
	for i := range ps.InitContainers {
		c := &ps.InitContainers[i]
		if err := validateAgentRunnerNoSecretEnv("initContainer", c.Name, c.Env, c.EnvFrom); err != nil {
			return err
		}
	}
	for i := range ps.EphemeralContainers {
		c := &ps.EphemeralContainers[i]
		if err := validateAgentRunnerNoSecretEnv("ephemeralContainer", c.Name, c.Env, c.EnvFrom); err != nil {
			return err
		}
	}
	return nil
}

func validateAgentRunnerNoSecretVolume(v *corev1.Volume) error {
	if v == nil {
		return nil
	}
	if v.Secret != nil {
		return fmt.Errorf("volume %q: ws-agent-runner workloads cannot mount Secret volumes", v.Name)
	}
	if v.Projected != nil {
		for j := range v.Projected.Sources {
			if v.Projected.Sources[j].Secret != nil {
				return fmt.Errorf("volume %q: ws-agent-runner workloads cannot mount projected Secret volumes", v.Name)
			}
		}
	}
	return nil
}

func validateAgentRunnerNoSecretEnv(scopeKind, scopeName string, env []corev1.EnvVar, envFrom []corev1.EnvFromSource) error {
	for i := range env {
		if env[i].ValueFrom != nil && env[i].ValueFrom.SecretKeyRef != nil {
			return fmt.Errorf("%s %q: ws-agent-runner workloads cannot reference Secrets via env.valueFrom.secretKeyRef", scopeKind, scopeName)
		}
	}
	for i := range envFrom {
		if envFrom[i].SecretRef != nil {
			return fmt.Errorf("%s %q: ws-agent-runner workloads cannot reference Secrets via envFrom.secretRef", scopeKind, scopeName)
		}
	}
	return nil
}

func validateEphemeralContainersSecretAndEnvRefsWithOpts(
	ctx context.Context,
	metaReader, catReader, apiReader client.Reader,
	namespace string,
	volumes []corev1.Volume,
	ecs []corev1.EphemeralContainer,
	isAgentRunner bool,
	cfg *platform.Config,
) error {
	if namespace == "" || len(ecs) == 0 {
		return nil
	}
	v := newSecretEnvValidator(metaReader, catReader, apiReader, namespace, cfg)
	var volByName map[string]*corev1.Volume
	if len(volumes) > 0 {
		volByName = make(map[string]*corev1.Volume, len(volumes))
		for i := range volumes {
			volByName[volumes[i].Name] = &volumes[i]
		}
	}
	for i := range ecs {
		c := &ecs[i]
		if err := v.checkEnvAndEnvFrom(ctx, "ephemeralContainer", c.Name, c.Env, c.EnvFrom); err != nil {
			return err
		}
		if isAgentRunner {
			if err := validateAgentRunnerNoSecretEnv("ephemeralContainer", c.Name, c.Env, c.EnvFrom); err != nil {
				return err
			}
		}
		for j := range c.VolumeMounts {
			if vol := volByName[c.VolumeMounts[j].Name]; vol != nil {
				if err := validateTenantVolumesWithOpts([]corev1.Volume{*vol}, isAgentRunner, cfg); err != nil {
					return err
				}
				if isAgentRunner {
					if err := validateAgentRunnerNoSecretVolume(vol); err != nil {
						return err
					}
				}
				if err := v.checkVolume(ctx, "ephemeralContainer", c.Name, vol); err != nil {
					return err
				}
			}
		}
	}
	return nil
}

// ---- CSI Config Masking (S4 + WaitForFirstConsumer Pending PVC UID Caching) ----

type csiVolumeResolver struct {
	pvcReader  client.Reader
	scReader   client.Reader
	namespace  string
	rules      []platform.CSIConfigMaskRule
	rulesKey   string
	cache      *pvcMaskCache
	scProv     map[string]string
	defaultSC  *storagev1.StorageClass
	defaultGot bool
}

func (r *csiVolumeResolver) matchByProvisioner(prov string) (platform.CSIConfigMaskRule, bool) {
	if prov == "" {
		return platform.CSIConfigMaskRule{}, false
	}
	for i := range r.rules {
		if r.rules[i].Provisioner != "" && r.rules[i].Provisioner == prov {
			return r.rules[i], true
		}
	}
	return platform.CSIConfigMaskRule{}, false
}

func (r *csiVolumeResolver) matchByStorageClassPrefix(scName string) (platform.CSIConfigMaskRule, bool) {
	if scName == "" {
		return platform.CSIConfigMaskRule{}, false
	}
	for i := range r.rules {
		if r.rules[i].StorageClassPrefix != "" && strings.HasPrefix(scName, r.rules[i].StorageClassPrefix) {
			return r.rules[i], true
		}
	}
	return platform.CSIConfigMaskRule{}, false
}

func (r *csiVolumeResolver) resolveDefaultStorageClass(ctx context.Context) (*storagev1.StorageClass, error) {
	if r.defaultGot {
		return r.defaultSC, nil
	}
	r.defaultGot = true
	var list storagev1.StorageClassList
	if err := r.scReader.List(ctx, &list); err != nil {
		return nil, fmt.Errorf("list StorageClasses for default class resolution: %w", err)
	}
	var best *storagev1.StorageClass
	for i := range list.Items {
		sc := &list.Items[i]
		if sc.Annotations[annDefaultSC] == valueTrue || sc.Annotations[annBetaDefaultSC] == valueTrue {
			if best == nil || sc.Name < best.Name {
				best = sc
			}
		}
	}
	r.defaultSC = best
	return best, nil
}

func (r *csiVolumeResolver) matchStorageClass(ctx context.Context, scNamePtr *string) (platform.CSIConfigMaskRule, bool, error) {
	if scNamePtr == nil {
		defSC, err := r.resolveDefaultStorageClass(ctx)
		if err != nil {
			return platform.CSIConfigMaskRule{}, false, err
		}
		if defSC == nil {
			return platform.CSIConfigMaskRule{}, false, nil
		}
		if rule, ok := r.matchByStorageClassPrefix(defSC.Name); ok {
			return rule, true, nil
		}
		if rule, ok := r.matchByProvisioner(defSC.Provisioner); ok {
			return rule, true, nil
		}
		return platform.CSIConfigMaskRule{}, false, nil
	}

	scName := strings.TrimSpace(*scNamePtr)
	if scName == "" {
		return platform.CSIConfigMaskRule{}, false, nil
	}
	if rule, ok := r.matchByStorageClassPrefix(scName); ok {
		return rule, true, nil
	}
	if r.scProv != nil {
		if prov, ok := r.scProv[scName]; ok {
			rule, matched := r.matchByProvisioner(prov)
			return rule, matched, nil
		}
	}
	sc := &storagev1.StorageClass{}
	if err := r.scReader.Get(ctx, types.NamespacedName{Name: scName}, sc); err != nil {
		if apierrors.IsNotFound(err) {
			if r.scProv == nil {
				r.scProv = make(map[string]string, 4)
			}
			r.scProv[scName] = ""
			return platform.CSIConfigMaskRule{}, false, nil
		}
		return platform.CSIConfigMaskRule{}, false, fmt.Errorf("read StorageClass %q: %w", scName, err)
	}
	if r.scProv == nil {
		r.scProv = make(map[string]string, 4)
	}
	r.scProv[scName] = sc.Provisioner
	rule, matched := r.matchByProvisioner(sc.Provisioner)
	return rule, matched, nil
}

func (r *csiVolumeResolver) matchBoundStaticPV(ctx context.Context, volName, claimName, pvName string) (platform.CSIConfigMaskRule, bool, error) {
	if pvName == "" {
		return platform.CSIConfigMaskRule{}, false, nil
	}
	reader := r.pvcReader
	if reader == nil {
		reader = r.scReader
	}
	if reader == nil {
		return platform.CSIConfigMaskRule{}, false, fmt.Errorf(
			"volume %q: PVC %q is bound to static PV %q with no StorageClass; cannot verify CSI config masking policy",
			volName, claimName, pvName,
		)
	}
	pv := &corev1.PersistentVolume{}
	if err := reader.Get(ctx, types.NamespacedName{Name: pvName}, pv); err != nil {
		return platform.CSIConfigMaskRule{}, false, fmt.Errorf(
			"volume %q: inspect static PV %q for PVC %q CSI config masking: %w",
			volName, pvName, claimName, err,
		)
	}
	if pv.Spec.CSI != nil {
		if rule, ok := r.matchByProvisioner(pv.Spec.CSI.Driver); ok {
			return rule, true, nil
		}
	}
	return platform.CSIConfigMaskRule{}, false, nil
}

func (r *csiVolumeResolver) matchPVC(ctx context.Context, volName, claimName string) (platform.CSIConfigMaskRule, bool, error) {
	var boundKey pvcMaskCacheKey
	// SEC-05: Only when a single CSI mask rule is configured is a UID-less positive
	// bound-PVC hit fail-safe; with multiple rules, caching without pvc.UID could
	// apply rule A to a recreated PVC bound to driver B and leave B's credentials unmasked.
	useBoundKey := r.cache != nil && len(r.rules) == 1
	if r.cache != nil && r.rulesKey == "" {
		r.rulesKey = platform.CSIRulesFingerprint(r.rules)
	}
	if useBoundKey {
		boundKey = pvcMaskCacheKey{
			namespace: r.namespace,
			claimName: claimName,
			rulesKey:  r.rulesKey,
		}
		if entry, ok := r.cache.get(boundKey); ok && entry.matched {
			return entry.rule, true, nil
		}
	}

	pvc := &corev1.PersistentVolumeClaim{}
	if err := r.pvcReader.Get(ctx, types.NamespacedName{Namespace: r.namespace, Name: claimName}, pvc); err != nil {
		if apierrors.IsNotFound(err) {
			return platform.CSIConfigMaskRule{}, false, fmt.Errorf(
				"volume %q: referenced PVC %q not found; cannot verify CSI config masking policy",
				volName, claimName,
			)
		}
		return platform.CSIConfigMaskRule{}, false, fmt.Errorf("read PVC %q: %w", claimName, err)
	}

	isBound := pvc.Status.Phase == corev1.ClaimBound || pvc.Spec.VolumeName != ""
	var uidKey pvcMaskCacheKey
	if r.cache != nil && pvc.UID != "" {
		uidKey = pvcMaskCacheKey{
			namespace: r.namespace,
			claimName: claimName,
			uid:       pvc.UID,
			rulesKey:  r.rulesKey,
		}
		if entry, ok := r.cache.get(uidKey); ok {
			return entry.rule, entry.matched, nil
		}
	}

	matchedRule, matched, err := r.resolvePVCMaskRule(ctx, volName, claimName, pvc)
	if err != nil {
		return platform.CSIConfigMaskRule{}, false, err
	}

	if r.cache != nil {
		entry := pvcMaskCacheEntry{
			matched: matched,
			rule:    matchedRule,
		}
		if useBoundKey && isBound && matched {
			r.cache.set(boundKey, entry)
		}
		if pvc.UID != "" && (matched || isBound) {
			r.cache.set(uidKey, entry)
		}
	}
	return matchedRule, matched, nil
}

func (r *csiVolumeResolver) resolvePVCMaskRule(
	ctx context.Context, volName, claimName string, pvc *corev1.PersistentVolumeClaim,
) (platform.CSIConfigMaskRule, bool, error) {
	if rule, ok := r.matchByProvisioner(pvc.Annotations[annStorageProvisioner]); ok {
		return rule, true, nil
	}
	if rule, ok := r.matchByProvisioner(pvc.Annotations[annBetaStorageProv]); ok {
		return rule, true, nil
	}
	matchedRule, matched, err := r.matchStorageClass(ctx, pvc.Spec.StorageClassName)
	if err != nil || matched {
		return matchedRule, matched, err
	}
	// Always verify bound PV's CSI driver even when StorageClass has a non-empty
	// static provisioner (e.g. kubernetes.io/no-provisioner) or a non-matching default SC.
	if pvc.Spec.VolumeName != "" {
		return r.matchBoundStaticPV(ctx, volName, claimName, pvc.Spec.VolumeName)
	}
	if !r.pvcNeedsStaticPVFallback(pvc.Spec.StorageClassName) {
		return platform.CSIConfigMaskRule{}, false, nil
	}
	// SEC-08: Static/StorageClass-less PVCs cannot be verified until bound to a PV.
	// Fail closed on Pending static PVCs (and never negative-cache them).
	return platform.CSIConfigMaskRule{}, false, fmt.Errorf(
		"volume %q: Pending PVC %q has no verifiable StorageClass; wait until bound to a PV so CSI config masking can be verified",
		volName, claimName,
	)
}

const noProvisionerName = "kubernetes.io/no-provisioner"

func (r *csiVolumeResolver) pvcNeedsStaticPVFallback(scName *string) bool {
	if scName == nil {
		if !r.defaultGot {
			return false
		}
		return r.defaultSC == nil || strings.TrimSpace(r.defaultSC.Provisioner) == noProvisionerName
	}
	trimmed := strings.TrimSpace(*scName)
	if trimmed == "" {
		return true
	}
	if r.scProv == nil {
		return false
	}
	prov := strings.TrimSpace(r.scProv[trimmed])
	return prov == "" || prov == noProvisionerName
}

func (r *csiVolumeResolver) matchVolume(ctx context.Context, v *corev1.Volume) (platform.CSIConfigMaskRule, bool, error) {
	if v.PersistentVolumeClaim != nil {
		if claimName := strings.TrimSpace(v.PersistentVolumeClaim.ClaimName); claimName != "" {
			return r.matchPVC(ctx, v.Name, claimName)
		}
	}
	if v.Ephemeral != nil && v.Ephemeral.VolumeClaimTemplate != nil {
		tmpl := v.Ephemeral.VolumeClaimTemplate
		if rule, ok := r.matchByProvisioner(tmpl.Annotations[annStorageProvisioner]); ok {
			return rule, true, nil
		}
		if rule, ok := r.matchByProvisioner(tmpl.Annotations[annBetaStorageProv]); ok {
			return rule, true, nil
		}
		rule, matched, err := r.matchStorageClass(ctx, tmpl.Spec.StorageClassName)
		if err != nil || matched {
			return rule, matched, err
		}
		if tmpl.Spec.VolumeName != "" {
			return r.matchBoundStaticPV(ctx, v.Name, v.Name, tmpl.Spec.VolumeName)
		}
		if r.pvcNeedsStaticPVFallback(tmpl.Spec.StorageClassName) {
			return platform.CSIConfigMaskRule{}, false, fmt.Errorf(
				"volume %q: generic ephemeral volume has no verifiable StorageClass for CSI config masking",
				v.Name,
			)
		}
		return platform.CSIConfigMaskRule{}, false, nil
	}
	return platform.CSIConfigMaskRule{}, false, nil
}

func findCSIMaskedVolumes(
	ctx context.Context,
	pvcReader, scReader client.Reader,
	namespace string,
	volumes []corev1.Volume,
	rules []platform.CSIConfigMaskRule,
	rulesKey string,
	cache *pvcMaskCache,
) (map[string]platform.CSIConfigMaskRule, error) {
	resolver := csiVolumeResolver{
		pvcReader: pvcReader,
		scReader:  scReader,
		namespace: namespace,
		rules:     rules,
		rulesKey:  rulesKey,
		cache:     cache,
	}
	var matched map[string]platform.CSIConfigMaskRule
	for i := range volumes {
		v := &volumes[i]
		rule, ok, err := resolver.matchVolume(ctx, v)
		if err != nil {
			return nil, err
		}
		if ok {
			if matched == nil {
				matched = make(map[string]platform.CSIConfigMaskRule, 2)
			}
			matched[v.Name] = rule
		}
	}
	return matched, nil
}

func isValidCSIMaskVolume(v *corev1.Volume, rule platform.CSIConfigMaskRule) bool {
	if v.Projected == nil || len(v.Projected.Sources) != 1 {
		return false
	}
	cm := v.Projected.Sources[0].ConfigMap
	if cm == nil || cm.Name != rule.ConfigMapName || len(cm.Items) != 1 {
		return false
	}
	// SEC-08: Reject optional:true on pre-existing mask volumes so kubelet cannot silently skip the mask.
	if cm.Optional != nil && *cm.Optional {
		return false
	}
	return cm.Items[0].Key == rule.MaskFileName && cm.Items[0].Path == rule.MaskFileName
}

func isValidCSIMaskMount(m corev1.VolumeMount, rule platform.CSIConfigMaskRule) bool {
	return m.Name == rule.ConfigMapName &&
		m.ReadOnly &&
		m.SubPath == rule.MaskFileName &&
		m.SubPathExpr == ""
}

// maskContainerCSIMounts enforces CSI credential masking on every container mount
// of a matched CSI volume. To close S4 (overmount bypass), any non-platform mount
// targeting maskPath or any mount at maskPath that precedes the CSI PVC mount is
// rejected, and new platform read-only mask mounts are always appended AFTER all
// CSI PVC mounts in slice order.
func maskContainerCSIMounts(
	scopeKind, scopeName string,
	maskedVols map[string]platform.CSIConfigMaskRule,
	mounts *[]corev1.VolumeMount,
	usedRules map[string]platform.CSIConfigMaskRule,
) (bool, error) {
	if len(*mounts) == 0 {
		return false, nil
	}
	var addedPaths map[string]bool
	var additions []corev1.VolumeMount
	for i := range *mounts {
		vm := (*mounts)[i]
		rule, ok := maskedVols[vm.Name]
		if !ok {
			continue
		}
		targetSub := strings.Trim(path.Clean("/"+rule.MountSubPath), "/")
		cleanSub := strings.Trim(path.Clean("/"+vm.SubPath), "/")
		if cleanSub == targetSub || strings.HasPrefix(cleanSub, targetSub+"/") {
			return false, fmt.Errorf("%s %q: mounting CSI internal path %s via subPath is forbidden", scopeKind, scopeName, targetSub)
		}
		// subPathExpr is expanded by the kubelet from env vars at container
		// start, so a value like "$(SUBDIR)" cannot be checked statically and
		// would let a tenant reach the sensitive config path despite masking.
		if vm.SubPathExpr != "" {
			return false, fmt.Errorf("%s %q: subPathExpr is not allowed on CSI-masked volumes, use subPath instead", scopeKind, scopeName)
		}

		var relMask string
		switch {
		case cleanSub == "":
			relMask = targetSub
		case strings.HasPrefix(targetSub, cleanSub+"/"):
			relMask = strings.TrimPrefix(targetSub, cleanSub+"/")
		default:
			continue
		}

		maskPath := path.Join(path.Clean(vm.MountPath), relMask)
		hasValidMaskAfter := false
		for j := range *mounts {
			other := (*mounts)[j]
			if path.Clean(other.MountPath) != maskPath {
				continue
			}
			if !isValidCSIMaskMount(other, rule) {
				return false, fmt.Errorf(
					"%s %q: mounting non-platform volume %q at CSI-masked path %q is forbidden",
					scopeKind, scopeName, other.Name, maskPath,
				)
			}
			if j < i {
				return false, fmt.Errorf(
					"%s %q: CSI mask mount at %q must not precede CSI volume mount %q",
					scopeKind, scopeName, maskPath, vm.Name,
				)
			}
			hasValidMaskAfter = true
		}

		usedRules[rule.ConfigMapName] = rule
		if hasValidMaskAfter || addedPaths[maskPath] {
			continue
		}
		if addedPaths == nil {
			addedPaths = make(map[string]bool, 2)
		}
		addedPaths[maskPath] = true
		additions = append(additions, corev1.VolumeMount{
			Name:      rule.ConfigMapName,
			MountPath: maskPath,
			SubPath:   rule.MaskFileName,
			ReadOnly:  true,
		})
	}
	if len(additions) == 0 {
		return false, nil
	}
	*mounts = append(*mounts, additions...)
	return true, nil
}

func ensureCSIMaskVolumes(pod *corev1.Pod, usedRules map[string]platform.CSIConfigMaskRule) (bool, error) {
	if len(usedRules) == 0 {
		return false, nil
	}
	names := make([]string, 0, len(usedRules))
	for name := range usedRules {
		names = append(names, name)
	}
	if len(names) > 1 {
		slices.Sort(names)
	}
	changed := false
	for _, cmName := range names {
		rule := usedRules[cmName]
		found := false
		for i := range pod.Spec.Volumes {
			if pod.Spec.Volumes[i].Name == rule.ConfigMapName {
				if !isValidCSIMaskVolume(&pod.Spec.Volumes[i], rule) {
					return false, fmt.Errorf("volume name %q is reserved for platform CSI config masking", rule.ConfigMapName)
				}
				found = true
				break
			}
		}
		if found {
			continue
		}
		mode := csiMaskDefaultMode
		pod.Spec.Volumes = append(pod.Spec.Volumes, corev1.Volume{
			Name: rule.ConfigMapName,
			VolumeSource: corev1.VolumeSource{
				Projected: &corev1.ProjectedVolumeSource{
					DefaultMode: &mode,
					Sources: []corev1.VolumeProjection{{
						ConfigMap: &corev1.ConfigMapProjection{
							LocalObjectReference: corev1.LocalObjectReference{Name: rule.ConfigMapName},
							Items: []corev1.KeyToPath{{
								Key:  rule.MaskFileName,
								Path: rule.MaskFileName,
							}},
						},
					}},
				},
			},
		})
		changed = true
	}
	return changed, nil
}

// maskCSIConfigMountsWithKey masks sensitive CSI driver config paths inside every
// container, initContainer, and ephemeralContainer that mounts a PVC or
// ephemeral volume matching cfg.Storage.CSIConfigMasks. When rules is empty,
// this is an O(1) no-op making zero API calls.
func maskCSIConfigMountsWithKey(
	ctx context.Context,
	pvcReader, scReader client.Reader,
	namespace string,
	pod *corev1.Pod,
	rules []platform.CSIConfigMaskRule,
	rulesKey string,
	cache *pvcMaskCache,
) (bool, error) {
	if len(rules) == 0 || pvcReader == nil || namespace == "" || pod == nil || len(pod.Spec.Volumes) == 0 {
		return false, nil
	}
	if scReader == nil {
		scReader = pvcReader
	}
	maskedVols, err := findCSIMaskedVolumes(ctx, pvcReader, scReader, namespace, pod.Spec.Volumes, rules, rulesKey, cache)
	if err != nil || len(maskedVols) == 0 {
		return false, err
	}

	usedRules := make(map[string]platform.CSIConfigMaskRule, len(rules))
	changed := false
	for i := range pod.Spec.Containers {
		cChanged, mErr := maskContainerCSIMounts("container", pod.Spec.Containers[i].Name, maskedVols, &pod.Spec.Containers[i].VolumeMounts, usedRules)
		if mErr != nil {
			return false, mErr
		}
		changed = changed || cChanged
	}
	for i := range pod.Spec.InitContainers {
		cChanged, mErr := maskContainerCSIMounts("initContainer", pod.Spec.InitContainers[i].Name, maskedVols, &pod.Spec.InitContainers[i].VolumeMounts, usedRules)
		if mErr != nil {
			return false, mErr
		}
		changed = changed || cChanged
	}
	for i := range pod.Spec.EphemeralContainers {
		cChanged, mErr := maskContainerCSIMounts("ephemeralContainer", pod.Spec.EphemeralContainers[i].Name, maskedVols, &pod.Spec.EphemeralContainers[i].VolumeMounts, usedRules)
		if mErr != nil {
			return false, mErr
		}
		changed = changed || cChanged
	}
	if len(usedRules) == 0 {
		return false, nil
	}
	volChanged, err := ensureCSIMaskVolumes(pod, usedRules)
	if err != nil {
		return false, err
	}
	return changed || volChanged, nil
}

// maskEphemeralContainersCSIMountsWithKey validates and masks CSI volume mounts on
// newly added ephemeralContainers during pods/ephemeralcontainers UPDATE.
// Because Kubernetes forbids mutating spec.volumes on this subresource, if a
// required mask volume is not already present on the Pod, it fails closed.
func maskEphemeralContainersCSIMountsWithKey(
	ctx context.Context,
	pvcReader, scReader client.Reader,
	namespace string,
	pod *corev1.Pod,
	indices []int,
	rules []platform.CSIConfigMaskRule,
	rulesKey string,
	cache *pvcMaskCache,
) (bool, error) {
	if len(rules) == 0 || len(indices) == 0 || pvcReader == nil || namespace == "" || pod == nil || len(pod.Spec.Volumes) == 0 {
		return false, nil
	}
	if scReader == nil {
		scReader = pvcReader
	}
	maskedVols, err := findCSIMaskedVolumes(ctx, pvcReader, scReader, namespace, pod.Spec.Volumes, rules, rulesKey, cache)
	if err != nil || len(maskedVols) == 0 {
		return false, err
	}
	usedRules := make(map[string]platform.CSIConfigMaskRule, len(rules))
	changed := false
	for _, idx := range indices {
		ec := &pod.Spec.EphemeralContainers[idx]
		cChanged, mErr := maskContainerCSIMounts("ephemeralContainer", ec.Name, maskedVols, &ec.VolumeMounts, usedRules)
		if mErr != nil {
			return false, mErr
		}
		changed = changed || cChanged
	}
	if len(usedRules) == 0 {
		return false, nil
	}
	for cmName, rule := range usedRules {
		present := false
		for i := range pod.Spec.Volumes {
			if pod.Spec.Volumes[i].Name == cmName {
				if !isValidCSIMaskVolume(&pod.Spec.Volumes[i], rule) {
					return false, fmt.Errorf("volume name %q is reserved for platform CSI config masking", cmName)
				}
				present = true
				break
			}
		}
		if !present {
			return false, fmt.Errorf(
				"ephemeralContainer cannot mount CSI-masked volume because mask volume %q is not present on the Pod",
				cmName,
			)
		}
	}
	return changed, nil
}
