package webhook

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"maps"
	"slices"
	"strconv"
	"strings"

	admissionv1 "k8s.io/api/admission/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/webhook/admission"

	v1 "github.com/scclabs/workspace/api/v1alpha1"
	"github.com/scclabs/workspace/pkg/naming"
	"github.com/scclabs/workspace/pkg/platform"
)

func rejectDevBoxDisallowedKueueMetadataEnv(req admission.Request, env, oldEnv *workloadEnvelope, caller string) error {
	if strings.HasPrefix(caller, "system:serviceaccount:kueue-system:") {
		return nil
	}
	newVals := collectDevBoxDisallowedKueueMetaFromMaps(env.Metadata.Labels, env.Metadata.Annotations)
	if req.Operation != admissionv1.Update || oldEnv == nil {
		if len(newVals) == 0 {
			return nil
		}
		keys := make([]string, 0, len(newVals))
		for k := range newVals {
			keys = append(keys, k)
		}
		slices.Sort(keys)
		return fmt.Errorf("DevBox %s is reserved for Kueue controllers; only %s are permitted",
			describeScopedKey(keys[0]), strings.Join(allowedDevBoxKueueKeys, ", "))
	}
	oldVals := collectDevBoxDisallowedKueueMetaFromMaps(oldEnv.Metadata.Labels, oldEnv.Metadata.Annotations)
	if maps.Equal(oldVals, newVals) {
		return nil
	}
	var changed []string
	for k, v := range newVals {
		if ov, ok := oldVals[k]; !ok || ov != v {
			changed = append(changed, k)
		}
	}
	for k := range oldVals {
		if _, ok := newVals[k]; !ok {
			changed = append(changed, k)
		}
	}
	slices.Sort(changed)
	return fmt.Errorf("DevBox %s may only be modified by Kueue controllers", describeScopedKey(changed[0]))
}

func collectDevBoxDisallowedKueueMetaFromMaps(labels, annotations map[string]string) map[string]string {
	var out map[string]string
	for k, v := range labels {
		if strings.HasPrefix(k, labelKueuePrefix) && !slices.Contains(allowedDevBoxKueueKeys, k) {
			if out == nil {
				out = make(map[string]string, 2)
			}
			out["label:"+k] = v
		}
	}
	for k, v := range annotations {
		if strings.HasPrefix(k, labelKueuePrefix) {
			if out == nil {
				out = make(map[string]string, 2)
			}
			out["annotation:"+k] = v
		}
	}
	return out
}

func devBoxResourcesUnchangedRaw(oldSpecRaw, newSpecRaw json.RawMessage) bool {
	if !isNonNullJSON(oldSpecRaw) {
		return false
	}
	var oldWrap, newWrap struct {
		Resources json.RawMessage `json:"resources"`
	}
	_ = json.Unmarshal(oldSpecRaw, &oldWrap)
	_ = json.Unmarshal(newSpecRaw, &newWrap)
	if bytes.Equal(bytes.TrimSpace(oldWrap.Resources), bytes.TrimSpace(newWrap.Resources)) {
		return true
	}
	var oldRes, newRes any
	_ = json.Unmarshal(oldWrap.Resources, &oldRes)
	_ = json.Unmarshal(newWrap.Resources, &newRes)
	return equality.Semantic.DeepEqual(oldRes, newRes)
}

func applyDevBoxAdapter(ctx context.Context, m *WorkloadMutator, wctx *workloadMutationContext) (bool, bool, error) {
	if wctx.protectedExistingMarker {
		return false, wctx.topRDMA, nil
	}
	topLabels := wctx.env.Metadata.Labels
	itName := instanceTypeFromLabels(topLabels)
	if itName == "" {
		itName = wctx.defaultIT
	}
	if itName == "" && !wctx.optionalIT && !wctx.trusted {
		return false, false, denyErr(reasonInstanceTypeMissing, "DevBox must specify %s in labels", naming.LabelInstanceType)
	}
	if itName != "" {
		it := &v1.InstanceType{}
		if getErr := m.catalogReader().Get(ctx, types.NamespacedName{Name: itName}, it); getErr != nil {
			if apierrors.IsNotFound(getErr) {
				return false, false, denyErr(reasonInstanceTypeNotFound, "instance type %q not found", itName)
			}
			return false, false, fmt.Errorf("read instance type %q: %w", itName, getErr)
		}
		if migErr := validateInstanceTypeMIGPolicy(it, wctx.cfg); migErr != nil {
			return false, false, migErr
		}
	}
	if !wctx.trusted {
		if dErr := validateDevBoxWorkload(ctx, m.MetadataReader, m.secretReader(), m.Client, wctx.namespace, wctx.env.Spec, topLabels, wctx.defaultIT, wctx.optionalIT, wctx.valOpts, wctx.nsInfo, wctx.cfg); dErr != nil {
			return false, false, dErr
		}
	}
	if wctx.defaultIT != "" && instanceTypeFromLabels(topLabels) == "" {
		if wctx.env.Metadata.Labels == nil {
			wctx.env.Metadata.Labels = map[string]string{}
		}
		wctx.env.Metadata.Labels[naming.LabelInstanceType] = wctx.defaultIT
		return true, wctx.topRDMA, nil
	}
	return false, wctx.topRDMA, nil
}

type devBoxAccessPayload struct {
	Ports []devBoxPortPayload `json:"ports,omitempty"`
}

type devBoxPortPayload struct {
	Name string                 `json:"name,omitempty"`
	Auth *devBoxPortAuthPayload `json:"auth,omitempty"`
}

type devBoxPortAuthPayload struct {
	SecretRef *corev1.LocalObjectReference `json:"secretRef,omitempty"`
}

type devBoxKubernetesAccessPayload struct {
	ServiceAccountName string `json:"serviceAccountName,omitempty"`
}

// devBoxSpecPayload decodes only the real DevBox v1alpha1 fields checked for
// fail-fast UX feedback at CR admission. All runtime Pod, Secret, image, and
// HTTPRoute security boundaries are enforced authoritatively at the Pod,
// Secret, and HTTPRoute admission layers (because devbox-system is not in
// trustedServiceAccountPrefixes).
type devBoxSpecPayload struct {
	Tolerations      []corev1.Toleration            `json:"tolerations,omitempty"`
	Resources        *corev1.ResourceRequirements   `json:"resources,omitempty"`
	Env              []corev1.EnvVar                `json:"env,omitempty"`
	EnvFrom          []corev1.EnvFromSource         `json:"envFrom,omitempty"`
	Volumes          []corev1.Volume                `json:"volumes,omitempty"`
	ImagePullSecrets []corev1.LocalObjectReference  `json:"imagePullSecrets,omitempty"`
	Access           *devBoxAccessPayload           `json:"access,omitempty"`
	KubernetesAccess *devBoxKubernetesAccessPayload `json:"kubernetesAccess,omitempty"`
}

func validateDevBoxWorkload(
	ctx context.Context,
	metaReader, catReader, apiReader client.Reader,
	namespace string,
	specRaw json.RawMessage,
	topLabels map[string]string,
	defaultIT string,
	optionalIT bool,
	valOpts tenantPodValidateOpts,
	nsInfo *admissionNamespaceInfo,
	cfg *platform.Config,
) error {
	if !isNonNullJSON(specRaw) {
		return nil
	}
	var spec devBoxSpecPayload
	if err := json.Unmarshal(specRaw, &spec); err != nil {
		return fmt.Errorf("decode DevBox spec: %w", err)
	}
	if len(spec.Tolerations) > 0 {
		if err := validateTenantTolerations(spec.Tolerations, valOpts); err != nil {
			return err
		}
	}
	if len(spec.Volumes) > 0 {
		if err := validateTenantVolumes(spec.Volumes, cfg); err != nil {
			return err
		}
	}
	if err := validateDevBoxKubernetesAccess(spec.KubernetesAccess, nsInfo); err != nil {
		return err
	}
	for i := range spec.Env {
		if isForbiddenAcceleratorEnvVar(spec.Env[i], cfg) {
			return fmt.Errorf("DevBox spec.env %q is forbidden in Workspace namespaces", spec.Env[i].Name)
		}
	}
	for i := range spec.EnvFrom {
		if isForbiddenAcceleratorEnvPrefix(spec.EnvFrom[i].Prefix, cfg) {
			return fmt.Errorf("DevBox spec.envFrom prefix %q is forbidden in Workspace namespaces", spec.EnvFrom[i].Prefix)
		}
	}
	if len(spec.Volumes) > 0 || len(spec.Env) > 0 || len(spec.EnvFrom) > 0 || len(spec.ImagePullSecrets) > 0 {
		ps := &corev1.PodSpec{
			Volumes:          spec.Volumes,
			ImagePullSecrets: spec.ImagePullSecrets,
			Containers:       []corev1.Container{{Name: "devbox", Env: spec.Env, EnvFrom: spec.EnvFrom}},
		}
		if err := validatePodSecretAndEnvRefs(ctx, metaReader, catReader, apiReader, namespace, ps, cfg); err != nil {
			return err
		}
	}

	if err := validateDevBoxPortAuthSecrets(ctx, metaReader, catReader, apiReader, namespace, spec.Access, cfg); err != nil {
		return err
	}

	if spec.Resources == nil || (len(spec.Resources.Requests) == 0 && len(spec.Resources.Limits) == 0) || valOpts.devBoxResourcesUnchanged {
		return nil
	}
	ps := &corev1.PodSpec{Containers: []corev1.Container{{Name: "devbox", Resources: *spec.Resources}}}
	var configuredRDMA corev1.ResourceList
	if cfg != nil {
		configuredRDMA = cfg.InstanceTypes.RDMA.Resources
	}
	if err := rejectOptionalUnauthorizedDevices(ps, configuredRDMA); err != nil {
		return err
	}
	itName := instanceTypeFromLabels(topLabels)
	if itName == "" {
		itName = defaultIT
	}
	if optionalIT && itName == "" {
		bounds, err := podUpperBoundResourcesWithExtra(ps, gpuExtraResources(cfg))
		if err != nil {
			return err
		}
		if cfg != nil {
			if err := validateOptionalResourceGuardrails(bounds.gpu, bounds.milliCPU, bounds.memBytes, cfg.InstanceTypes.OptionalGuardrails); err != nil {
				return err
			}
		}
	}
	return nil
}

func validateDevBoxKubernetesAccess(ka *devBoxKubernetesAccessPayload, nsInfo *admissionNamespaceInfo) error {
	if ka == nil {
		return nil
	}
	saName := strings.TrimSpace(ka.ServiceAccountName)
	if saName == "" {
		return nil
	}
	if !naming.IsManagedAgentSAName(saName) {
		return fmt.Errorf("DevBox spec.kubernetesAccess.serviceAccountName %q is not an allowed Workspace agent ServiceAccount (%s or %s)",
			saName, naming.ServiceAccountAgentView, naming.ServiceAccountAgentRunner)
	}
	if nsInfo != nil && nsInfo.hasWorkspaceCR && !agentSAAllowedForMode(saName, nsInfo.agentAccessMode) {
		return fmt.Errorf("DevBox spec.kubernetesAccess.serviceAccountName %q is not enabled by Workspace agentAccess.mode=%q",
			saName, nsInfo.effectiveAgentAccessMode())
	}
	return nil
}

func validateDevBoxPortAuthSecrets(
	ctx context.Context,
	metaReader, catReader, apiReader client.Reader,
	namespace string,
	access *devBoxAccessPayload,
	cfg *platform.Config,
) error {
	if access == nil || len(access.Ports) == 0 || namespace == "" {
		return nil
	}
	secVal := newSecretEnvValidator(metaReader, catReader, apiReader, namespace, cfg)
	for i := range access.Ports {
		port := &access.Ports[i]
		if port.Auth == nil || port.Auth.SecretRef == nil {
			continue
		}
		portLabel := port.Name
		if portLabel == "" {
			portLabel = strconv.Itoa(i)
		}
		if _, err := secVal.getSecret(ctx, "DevBox port auth", portLabel, port.Auth.SecretRef.Name, false); err != nil {
			return err
		}
	}
	return nil
}
