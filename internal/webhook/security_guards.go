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
	"fmt"
	"path"
	"slices"
	"strings"

	corev1 "k8s.io/api/core/v1"
	storagev1 "k8s.io/api/storage/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/scclabs/workspace/pkg/naming"
	"github.com/scclabs/workspace/pkg/platform"
)

const (
	managedByDevBox        = "devbox"
	managedByImgBuild      = "imgbuild"
	managedByObservability = "observability"
	devBoxSystemSAPrefix   = "system:serviceaccount:devbox-system:"
	serviceAccountPrefix   = "system:serviceaccount:"
	annBetaStorageProv     = "volume.beta.kubernetes.io/storage-provisioner"
	annStorageProvisioner  = "volume.kubernetes.io/storage-provisioner"
	annDefaultSC           = "storageclass.kubernetes.io/is-default-class"
	annBetaDefaultSC       = "storageclass.beta.kubernetes.io/is-default-class"
	csiMaskDefaultMode     = int32(0444)
)

var defaultTrustedSAPrefixes = []string{
	serviceAccountPrefix + platform.DefaultNamespace + ":",
}

// BuildTrustedSAPrefixes constructs the deduplicated list of trusted controller
// ServiceAccount prefixes from the operator's own namespace and optional CSV flags.
// No external sibling-project namespaces are hardcoded by default.
func BuildTrustedSAPrefixes(operatorNamespace, csv string, explicit bool) []string {
	var out []string
	add := func(p string) {
		p = strings.TrimSpace(p)
		if p != "" && !slices.Contains(out, p) {
			out = append(out, p)
		}
	}
	if ns := strings.TrimSpace(operatorNamespace); ns != "" {
		add(serviceAccountPrefix + ns + ":")
	}
	if explicit || strings.TrimSpace(csv) != "" {
		for p := range strings.SplitSeq(csv, ",") {
			add(p)
		}
		return out
	}
	if len(out) == 0 {
		for _, p := range defaultTrustedSAPrefixes {
			add(p)
		}
	}
	return out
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

func isTrustedCallerForConfig(username string, customPrefixes []string, cfg *platform.Config) bool {
	if isTrustedCallerWithPrefixes(username, customPrefixes) {
		return true
	}
	// Gate devbox-system default trust behind cfg.Integrations.DevBox while
	// honoring an explicit empty TrustedSAPrefixes slice (fail-closed).
	if cfg != nil && cfg.Integrations.DevBox && (customPrefixes == nil || len(customPrefixes) > 0) {
		if strings.HasPrefix(username, devBoxSystemSAPrefix) {
			return true
		}
	}
	return false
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
	}
	return slices.Contains(allowed, ns)
}

func isReservedPlatformSecretName(name string) bool {
	switch name {
	case "imgbuild-registry-pull",
		"observability-credentials",
		"observability-grafana-login":
		return true
	}
	return strings.HasSuffix(name, "-hostkey") || strings.HasSuffix(name, "-credentials")
}

func isPlatformManagedSecret(sec *corev1.Secret) bool {
	if sec == nil || len(sec.Labels) == 0 {
		return false
	}
	if sec.Labels[naming.LabelPlatformSecret] == valueTrue {
		return true
	}
	switch sec.Labels[naming.LabelManagedBy] {
	case naming.ManagedBy:
		if sec.Labels[naming.LabelSharedResource] == valueTrue {
			return false
		}
		return true
	case managedByDevBox, managedByImgBuild, managedByObservability:
		return true
	}
	return false
}

type cachedSecretCheck struct {
	notFound  bool
	forbidden bool
	sec       *corev1.Secret
}

type cachedCMCheck struct {
	notFound bool
	cm       *corev1.ConfigMap
}

type secretEnvValidator struct {
	catReader client.Reader
	apiReader client.Reader
	namespace string
	secrets   map[string]cachedSecretCheck
	cms       map[string]cachedCMCheck
}

func newSecretEnvValidator(catReader, apiReader client.Reader, namespace string) *secretEnvValidator {
	return &secretEnvValidator{
		catReader: catReader,
		apiReader: apiReader,
		namespace: namespace,
	}
}

func (v *secretEnvValidator) getSecret(ctx context.Context, scopeKind, scopeName, secretName string) (cachedSecretCheck, error) {
	name := strings.TrimSpace(secretName)
	if name == "" {
		return cachedSecretCheck{notFound: true}, nil
	}
	if isReservedPlatformSecretName(name) {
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
			return entry, nil
		}
	}
	if v.catReader == nil && v.apiReader == nil {
		return cachedSecretCheck{notFound: true}, nil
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
		forbidden: isPlatformManagedSecret(sec),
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
			if _, err := v.getSecret(ctx, scopeKind, scopeName, vf.SecretKeyRef.Name); err != nil {
				return err
			}
		}
	}
	for i := range envFrom {
		src := &envFrom[i]
		if isForbiddenNVIDIAEnvPrefix(src.Prefix) {
			return fmt.Errorf("%s %q: envFrom prefix %q is forbidden in Workspace namespaces", scopeKind, scopeName, src.Prefix)
		}
		if src.ConfigMapRef != nil && src.ConfigMapRef.Name != "" {
			entry, err := v.getConfigMap(ctx, scopeKind, scopeName, src.ConfigMapRef.Name)
			if err != nil {
				return err
			}
			if !entry.notFound && entry.cm != nil {
				for k := range entry.cm.Data {
					if isForbiddenNVIDIAEnvName(src.Prefix + k) {
						return fmt.Errorf("%s %q: envFrom ConfigMap %q defines forbidden env %q",
							scopeKind, scopeName, src.ConfigMapRef.Name, src.Prefix+k)
					}
				}
				for k := range entry.cm.BinaryData {
					if isForbiddenNVIDIAEnvName(src.Prefix + k) {
						return fmt.Errorf("%s %q: envFrom ConfigMap %q defines forbidden env %q",
							scopeKind, scopeName, src.ConfigMapRef.Name, src.Prefix+k)
					}
				}
			}
		}
		if src.SecretRef != nil && src.SecretRef.Name != "" {
			entry, err := v.getSecret(ctx, scopeKind, scopeName, src.SecretRef.Name)
			if err != nil {
				return err
			}
			if !entry.notFound && entry.sec != nil {
				for k := range entry.sec.Data {
					if isForbiddenNVIDIAEnvName(src.Prefix + k) {
						return fmt.Errorf("%s %q: envFrom Secret %q defines forbidden env %q",
							scopeKind, scopeName, src.SecretRef.Name, src.Prefix+k)
					}
				}
				for k := range entry.sec.StringData {
					if isForbiddenNVIDIAEnvName(src.Prefix + k) {
						return fmt.Errorf("%s %q: envFrom Secret %q defines forbidden env %q",
							scopeKind, scopeName, src.SecretRef.Name, src.Prefix+k)
					}
				}
			}
		}
	}
	return nil
}

func (v *secretEnvValidator) checkVolumes(ctx context.Context, volumes []corev1.Volume) error {
	for i := range volumes {
		vol := &volumes[i]
		if vol.Secret != nil {
			if _, err := v.getSecret(ctx, "volume", vol.Name, vol.Secret.SecretName); err != nil {
				return err
			}
		}
		if vol.Projected != nil {
			for j := range vol.Projected.Sources {
				if src := vol.Projected.Sources[j].Secret; src != nil {
					if _, err := v.getSecret(ctx, "volume", vol.Name, src.Name); err != nil {
						return err
					}
				}
			}
		}
	}
	return nil
}

// validatePodSecretAndEnvRefs performs a single deduplicated pass over volumes,
// containers, initContainers, and ephemeralContainers to reject reserved or
// platform-managed Secrets and forbidden NVIDIA env vars injected via envFrom.
func validatePodSecretAndEnvRefs(
	ctx context.Context,
	catReader, apiReader client.Reader,
	namespace string,
	ps *corev1.PodSpec,
) error {
	if namespace == "" || ps == nil {
		return nil
	}
	v := newSecretEnvValidator(catReader, apiReader, namespace)
	if err := v.checkVolumes(ctx, ps.Volumes); err != nil {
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

func validateEphemeralContainersSecretAndEnvRefs(
	ctx context.Context,
	catReader, apiReader client.Reader,
	namespace string,
	ecs []corev1.EphemeralContainer,
) error {
	if namespace == "" || len(ecs) == 0 {
		return nil
	}
	v := newSecretEnvValidator(catReader, apiReader, namespace)
	for i := range ecs {
		c := &ecs[i]
		if err := v.checkEnvAndEnvFrom(ctx, "ephemeralContainer", c.Name, c.Env, c.EnvFrom); err != nil {
			return err
		}
	}
	return nil
}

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

func (r *csiVolumeResolver) matchPVC(ctx context.Context, volName, claimName string) (platform.CSIConfigMaskRule, bool, error) {
	var cacheKey pvcMaskCacheKey
	if r.cache != nil {
		if r.rulesKey == "" {
			r.rulesKey = csiRulesFingerprint(r.rules)
		}
		cacheKey = pvcMaskCacheKey{
			namespace: r.namespace,
			claimName: claimName,
			rulesKey:  r.rulesKey,
		}
		if entry, ok := r.cache.get(cacheKey); ok {
			return entry.rule, entry.matched, nil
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

	var matchedRule platform.CSIConfigMaskRule
	var matched bool
	if rule, ok := r.matchByProvisioner(pvc.Annotations[annStorageProvisioner]); ok {
		matchedRule, matched = rule, true
	} else if rule, ok := r.matchByProvisioner(pvc.Annotations[annBetaStorageProv]); ok {
		matchedRule, matched = rule, true
	} else {
		var err error
		matchedRule, matched, err = r.matchStorageClass(ctx, pvc.Spec.StorageClassName)
		if err != nil {
			return platform.CSIConfigMaskRule{}, false, err
		}
	}

	if r.cache != nil && (pvc.Status.Phase == corev1.ClaimBound || pvc.Spec.VolumeName != "") {
		r.cache.set(cacheKey, pvcMaskCacheEntry{
			matched: matched,
			rule:    matchedRule,
		})
	}
	return matchedRule, matched, nil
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
		return r.matchStorageClass(ctx, tmpl.Spec.StorageClassName)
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
	return cm.Items[0].Key == rule.MaskFileName && cm.Items[0].Path == rule.MaskFileName
}

func maskContainerCSIMounts(
	scopeKind, scopeName string,
	maskedVols map[string]platform.CSIConfigMaskRule,
	mounts *[]corev1.VolumeMount,
	usedRules map[string]platform.CSIConfigMaskRule,
) (bool, error) {
	if len(*mounts) == 0 {
		return false, nil
	}
	var existing map[string]bool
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

		if existing == nil {
			existing = make(map[string]bool, len(*mounts))
			for j := range *mounts {
				existing[path.Clean((*mounts)[j].MountPath)] = true
			}
		}
		maskPath := path.Join(path.Clean(vm.MountPath), relMask)
		if existing[maskPath] {
			continue
		}
		existing[maskPath] = true
		usedRules[rule.ConfigMapName] = rule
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

func ensureCSIMaskVolumes(pod *corev1.Pod, usedRules map[string]platform.CSIConfigMaskRule) error {
	if len(usedRules) == 0 {
		return nil
	}
	names := make([]string, 0, len(usedRules))
	for name := range usedRules {
		names = append(names, name)
	}
	if len(names) > 1 {
		slices.Sort(names)
	}
	for _, cmName := range names {
		rule := usedRules[cmName]
		found := false
		for i := range pod.Spec.Volumes {
			if pod.Spec.Volumes[i].Name == rule.ConfigMapName {
				if !isValidCSIMaskVolume(&pod.Spec.Volumes[i], rule) {
					return fmt.Errorf("volume name %q is reserved for platform CSI config masking", rule.ConfigMapName)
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
	}
	return nil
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
	if !changed {
		return false, nil
	}
	if err := ensureCSIMaskVolumes(pod, usedRules); err != nil {
		return false, err
	}
	return true, nil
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
	if !changed {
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
	return true, nil
}
