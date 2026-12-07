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
	"maps"
	"net/http"
	"slices"
	"strings"

	admissionv1 "k8s.io/api/admission/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/webhook/admission"

	v1 "github.com/scclabs/workspace/api/v1alpha1"
	"github.com/scclabs/workspace/pkg/instancetype"
	"github.com/scclabs/workspace/pkg/naming"
	"github.com/scclabs/workspace/pkg/platform"
)

var defaultTrustedSAPrefixes = []string{
	"system:serviceaccount:workspace-system:",
	"system:serviceaccount:devbox-system:",
	"system:serviceaccount:kubeport-system:",
}

var (
	allowedRuntimeClasses = []string{
		"",
		runtimeClassNVIDIA,
		"gvisor",
		"kata",
	}
	allowedPriorityClasses = []string{
		"",
		naming.PriorityInferHigh,
		naming.PriorityDevBox,
		naming.PriorityTrain,
		naming.PriorityTidalBatch,
		naming.PrioritySpotOpportunistic,
	}
	forbiddenTolerationKeys = []string{
		"node-role.kubernetes.io/control-plane",
		"node-role.kubernetes.io/master",
		"CriticalAddonsOnly",
		naming.TaintTidalDraining,
		naming.TaintNodeWarming,
	}
	labelKueuePrefix       = "kueue.x-k8s.io/"
	allowedDevBoxKueueKeys = []string{
		labelKueueQueueName,
		"kueue.x-k8s.io/priority-class",
		naming.LabelKueueMaxExecTimeSeconds,
	}
)

type tenantPodValidateOpts struct {
	kueueEnabled         bool
	allowPoolTolerations bool
	existingPoolTols     []corev1.Toleration
	// devBoxResourcesUnchanged is true on DevBox UPDATE when spec.resources is
	// identical to oldObject so pre-existing objects remain editable.
	devBoxResourcesUnchanged bool
	// preservedProtected holds protected metadata key/value pairs already present
	// anywhere in oldObject on UPDATE, so non-trusted controllers such as Kueue can
	// update workloads created by platform controllers without re-adding them.
	preservedProtected map[string]string
}

// WorkloadMutator injects the Workspace default Kueue queue onto root workloads
// (Job, JobSet, MPIJob, PyTorchJob, TrainJob, DevBox), pre-populates
// InstanceType resources on embedded PodTemplates (or TrainJob
// spec.trainer.resourcesPerNode), and validates multi-node RDMA and PodSpec
// safety constraints on tenant-submitted workloads.
type WorkloadMutator struct {
	Client client.Reader
	// CatalogReader optionally provides a cached client.Reader for low-cardinality
	// catalog lookups (Namespace, InstanceType). Falls back to Client.
	CatalogReader client.Reader
	// Config optionally provides platform-wide Optional-mode resource guardrails.
	Config *platform.Loader
	// KueueEnabled controls whether default kueue.x-k8s.io/queue-name labels are
	// injected onto root workloads.
	KueueEnabled bool
	// TrustedSAPrefixes optionally overrides the controller ServiceAccount
	// prefixes exempted from tenant PodSpec privilege checks.
	TrustedSAPrefixes []string
	// IdentityNamespaces lists dedicated identity namespaces (e.g. workspace-accounts,
	// workspace-managers) whose ServiceAccounts must never be treated as system controllers.
	IdentityNamespaces []string
}

func (m *WorkloadMutator) catalogReader() client.Reader {
	if m.CatalogReader != nil {
		return m.CatalogReader
	}
	return m.Client
}

// Handle processes top-level workload CREATE and UPDATE admission requests.
func (m *WorkloadMutator) Handle(ctx context.Context, req admission.Request) admission.Response {
	resp, reason := m.handle(ctx, req)
	observeAdmission(webhookNameWorkload, resp, reason)
	return resp
}

func (m *WorkloadMutator) handle(ctx context.Context, req admission.Request) (admission.Response, string) {
	obj := &unstructured.Unstructured{}
	if err := json.Unmarshal(req.Object.Raw, &obj.Object); err != nil {
		return admission.Errored(http.StatusBadRequest, err), reasonInvalidRequest
	}
	if obj.GetDeletionTimestamp() != nil {
		return admission.Allowed("deleting workload is exempt"), reasonExempt
	}

	nsName := req.Namespace
	if nsName == "" {
		nsName = obj.GetNamespace()
	}
	cfg, cfgErr := loadPlatformConfig(ctx, m.Config)
	if cfgErr != nil {
		return admission.Errored(http.StatusInternalServerError, cfgErr), reasonInternalError
	}
	nsInfo, skip, err := lookupNamespaceAdmission(ctx, m.catalogReader(), nsName, cfg)
	if err != nil {
		return admission.Errored(http.StatusInternalServerError, err), reasonInternalError
	}
	if skip {
		return admission.Allowed("namespace is not a managed workspace workload namespace"), reasonNotManaged
	}

	var oldObj *unstructured.Unstructured
	if req.Operation == admissionv1.Update && len(req.OldObject.Raw) > 0 {
		oldObj = &unstructured.Unstructured{}
		if err := json.Unmarshal(req.OldObject.Raw, &oldObj.Object); err != nil {
			return admission.Errored(http.StatusBadRequest, fmt.Errorf("decode oldObject: %w", err)), reasonInvalidRequest
		}
	}

	trusted := m.isTrustedCaller(req.UserInfo.Username) ||
		m.isVerifiedTrustedReplicaSet(ctx, nsName, req.UserInfo.Username, obj)
	if denyMsg, reason := m.validateIncomingWorkload(req, nsName, obj, oldObj, trusted); denyMsg != "" {
		return admission.Denied(denyMsg), reason
	}

	hasParent := hasParentWorkloadOwner(obj.GetOwnerReferences())
	isKueueCaller := strings.HasPrefix(req.UserInfo.Username, "system:serviceaccount:kueue-system:")
	effectiveQueue, injectQueueDefaults, changed, qErr := m.prepareTopLevelQueue(
		req, obj, oldObj, nsInfo, hasParent, trusted, isKueueCaller,
	)
	if qErr != nil {
		return admission.Denied(qErr.Error()), denyReason(qErr, reasonMaxExecTime)
	}

	defaultIT := nsInfo.defaultInstanceType
	optionalIT := isOptionalInstanceType(nsInfo.ns, cfg)
	valOpts := m.buildWorkloadValidateOpts(obj, oldObj, isKueueCaller)

	mutated, anyRDMA, err := m.applyWorkloadInstanceType(
		ctx, nsName, obj, nsInfo, trusted, isKueueCaller, defaultIT, optionalIT,
		effectiveQueue, injectQueueDefaults, valOpts, cfg,
	)
	if err != nil {
		return admission.Denied(err.Error()), denyReason(err, reasonSecurityGuard)
	}
	if mutated {
		changed = true
	}

	if (!hasParent || obj.GetKind() == kindJobSet) && anyRDMA && !isTemplateOnlyKind(obj.GetKind()) {
		if err := validateMultinodeRDMAWorkload(obj); err != nil {
			return admission.Denied(err.Error()), reasonRDMAPolicy
		}
	}

	if !changed {
		return admission.Allowed("no workload mutation needed"), reasonOK
	}
	return marshalPatch(req, obj.Object), reasonOK
}

func (m *WorkloadMutator) validateIncomingWorkload(
	req admission.Request,
	nsName string,
	obj, oldObj *unstructured.Unstructured,
	trusted bool,
) (string, string) {
	if trusted {
		return "", ""
	}
	if req.Operation == admissionv1.Create {
		if ref := controllerOwnerRef(obj.GetOwnerReferences()); ref != nil &&
			!isSystemControllerCaller(req.UserInfo.Username, nsName, m.IdentityNamespaces) {
			return fmt.Sprintf("controller ownerReference %s/%s cannot be set on workloads by tenant callers", ref.Kind, ref.Name), reasonSecurityGuard
		}
	}
	if kErr := rejectKueueManagedTamper(req, obj, oldObj, req.UserInfo.Username); kErr != nil {
		return kErr.Error(), reasonKueueTamper
	}
	if obj.GetKind() == kindDevBox {
		if dErr := rejectDevBoxDisallowedKueueMetadata(req, obj, oldObj, req.UserInfo.Username); dErr != nil {
			return dErr.Error(), reasonKueueTamper
		}
	}
	return "", ""
}

func (m *WorkloadMutator) buildWorkloadValidateOpts(
	obj, oldObj *unstructured.Unstructured,
	isKueueCaller bool,
) tenantPodValidateOpts {
	valOpts := tenantPodValidateOpts{
		kueueEnabled:         m.KueueEnabled,
		allowPoolTolerations: m.KueueEnabled && isKueueCaller,
	}
	if oldObj != nil {
		valOpts.existingPoolTols = collectExistingPoolTolerations(oldObj)
		valOpts.preservedProtected = collectPreservedProtectedMetadata(oldObj)
		if obj.GetKind() == kindDevBox {
			valOpts.devBoxResourcesUnchanged = devBoxResourcesUnchanged(oldObj, obj)
		}
	}
	return valOpts
}

func (m *WorkloadMutator) isTrustedCaller(username string) bool {
	return isTrustedCallerWithPrefixes(username, m.TrustedSAPrefixes)
}

func (m *WorkloadMutator) prepareTopLevelQueue(
	req admission.Request,
	obj, oldObj *unstructured.Unstructured,
	nsInfo *admissionNamespaceInfo,
	hasParent bool,
	trusted bool,
	isKueueCaller bool,
) (string, bool, bool, error) {
	changed := m.maybeInjectTopLevelQueue(obj, nsInfo.defaultQueue, hasParent, trusted)
	if !m.KueueEnabled || hasParent || isTemplateOnlyKind(obj.GetKind()) {
		return "", false, changed, nil
	}
	effectiveQueue := workloadEffectiveQueue(obj)
	injectQueueDefaults := effectiveQueue != "" && req.Operation != admissionv1.Update
	if injectQueueDefaults && effectiveQueue == naming.SpotQueueName {
		topLabels := obj.GetLabels()
		if topLabels[naming.LabelQueueClass] != queueClassSpot {
			if topLabels == nil {
				topLabels = map[string]string{}
			}
			topLabels[naming.LabelQueueClass] = queueClassSpot
			obj.SetLabels(topLabels)
			changed = true
		}
	}
	maxExecChanged, err := m.applyWorkloadMaxExecTime(
		req, obj, oldObj, nsInfo, effectiveQueue, hasParent, trusted, isKueueCaller,
	)
	if err != nil {
		return "", false, false, err
	}
	if maxExecChanged {
		changed = true
	}
	return effectiveQueue, injectQueueDefaults, changed, nil
}

func (m *WorkloadMutator) applyWorkloadMaxExecTime(
	req admission.Request,
	obj, oldObj *unstructured.Unstructured,
	nsInfo *admissionNamespaceInfo,
	effectiveQueue string,
	hasParent, trusted, isKueueCaller bool,
) (bool, error) {
	if !m.KueueEnabled || hasParent || isTemplateOnlyKind(obj.GetKind()) {
		return false, nil
	}
	if trusted && (obj.GetLabels()[labelWorkloadRole] == workloadRoleHelper || isServingWorkloadKind(obj.GetKind())) {
		return false, nil
	}
	ceilingSecs, ceilingStr := nsInfo.maxExecTimeForQueue(effectiveQueue)
	enforceTenant := !trusted && !isKueueCaller
	if req.Operation == admissionv1.Update {
		if !enforceTenant {
			return false, nil
		}
		return applyUpdateWorkloadMaxExecTime(obj, oldObj, effectiveQueue, ceilingSecs, ceilingStr)
	}
	return applyCreateWorkloadMaxExecTime(obj, ceilingSecs, ceilingStr, enforceTenant)
}

func applyCreateWorkloadMaxExecTime(
	obj *unstructured.Unstructured,
	ceilingSecs int64,
	ceilingStr string,
	enforceTenant bool,
) (bool, error) {
	topLabels := obj.GetLabels()
	topRaw, hasTop := topLabels[naming.LabelKueueMaxExecTimeSeconds]
	if obj.GetKind() == kindCronJob {
		return applyCreateCronJobMaxExecTime(obj, topLabels, topRaw, hasTop, ceilingSecs, ceilingStr, enforceTenant)
	}
	if hasTop {
		if enforceTenant {
			if err := validateMaxExecTimeValue(topRaw, ceilingSecs); err != nil {
				return false, err
			}
		}
		return false, nil
	}
	if ceilingStr == "" {
		return false, nil
	}
	if topLabels == nil {
		topLabels = map[string]string{}
	}
	topLabels[naming.LabelKueueMaxExecTimeSeconds] = ceilingStr
	obj.SetLabels(topLabels)
	return true, nil
}

func applyCreateCronJobMaxExecTime(
	obj *unstructured.Unstructured,
	topLabels map[string]string,
	topRaw string,
	hasTop bool,
	ceilingSecs int64,
	ceilingStr string,
	enforceTenant bool,
) (bool, error) {
	jobLabels := stringMapAt(obj.Object, "spec", "jobTemplate", "metadata", "labels")
	jobRaw, hasJob := jobLabels[naming.LabelKueueMaxExecTimeSeconds]
	if enforceTenant {
		if hasTop {
			if err := validateMaxExecTimeValue(topRaw, ceilingSecs); err != nil {
				return false, err
			}
		}
		if hasJob {
			if err := validateMaxExecTimeValue(jobRaw, ceilingSecs); err != nil {
				return false, err
			}
		}
	}
	if hasTop && hasJob {
		return false, nil
	}
	chosen := ceilingStr
	if hasJob {
		chosen = jobRaw
	} else if hasTop {
		chosen = topRaw
	}
	if chosen == "" {
		return false, nil
	}
	changed := false
	if !hasTop {
		if topLabels == nil {
			topLabels = map[string]string{}
		}
		topLabels[naming.LabelKueueMaxExecTimeSeconds] = chosen
		obj.SetLabels(topLabels)
		changed = true
	}
	if !hasJob {
		if jobLabels == nil {
			jobLabels = map[string]string{}
		}
		jobLabels[naming.LabelKueueMaxExecTimeSeconds] = chosen
		setStringMapAt(obj.Object, jobLabels, "spec", "jobTemplate", "metadata", "labels")
		changed = true
	}
	return changed, nil
}

func applyUpdateWorkloadMaxExecTime(
	obj, oldObj *unstructured.Unstructured,
	effectiveQueue string,
	ceilingSecs int64,
	ceilingStr string,
) (bool, error) {
	queueChanged := oldObj == nil || workloadEffectiveQueue(oldObj) != effectiveQueue
	var oldTopLabels map[string]string
	if oldObj != nil {
		oldTopLabels = oldObj.GetLabels()
	}
	topLabels := obj.GetLabels()
	topVal, hasTop := topLabels[naming.LabelKueueMaxExecTimeSeconds]
	oldTopVal, hasOldTop := oldTopLabels[naming.LabelKueueMaxExecTimeSeconds]

	if obj.GetKind() == kindCronJob {
		return applyUpdateCronJobMaxExecTime(
			obj, oldObj, topLabels, topVal, hasTop, oldTopVal, hasOldTop,
			queueChanged, ceilingSecs, ceilingStr,
		)
	}
	if hasTop {
		if queueChanged || !hasOldTop || topVal != oldTopVal {
			if err := validateMaxExecTimeValue(topVal, ceilingSecs); err != nil {
				return false, err
			}
		}
		return false, nil
	}
	if hasOldTop && ceilingSecs > 0 {
		return false, denyErr(
			reasonMaxExecTime,
			"%s cannot be removed when namespace queue limit (%ds) is configured",
			naming.LabelKueueMaxExecTimeSeconds, ceilingSecs,
		)
	}
	if queueChanged && ceilingSecs > 0 && ceilingStr != "" {
		if topLabels == nil {
			topLabels = map[string]string{}
		}
		topLabels[naming.LabelKueueMaxExecTimeSeconds] = ceilingStr
		obj.SetLabels(topLabels)
		return true, nil
	}
	return false, nil
}

func applyUpdateCronJobMaxExecTime(
	obj, oldObj *unstructured.Unstructured,
	topLabels map[string]string,
	topVal string, hasTop bool,
	oldTopVal string, hasOldTop bool,
	queueChanged bool,
	ceilingSecs int64,
	ceilingStr string,
) (bool, error) {
	jobLabels := stringMapAt(obj.Object, "spec", "jobTemplate", "metadata", "labels")
	jobVal, hasJob := jobLabels[naming.LabelKueueMaxExecTimeSeconds]
	var oldJobLabels map[string]string
	if oldObj != nil {
		oldJobLabels = stringMapAt(oldObj.Object, "spec", "jobTemplate", "metadata", "labels")
	}
	oldJobVal, hasOldJob := oldJobLabels[naming.LabelKueueMaxExecTimeSeconds]

	if hasTop && (queueChanged || !hasOldTop || topVal != oldTopVal) {
		if err := validateMaxExecTimeValue(topVal, ceilingSecs); err != nil {
			return false, err
		}
	}
	if hasJob && (queueChanged || !hasOldJob || jobVal != oldJobVal) {
		if err := validateMaxExecTimeValue(jobVal, ceilingSecs); err != nil {
			return false, err
		}
	}
	if (!hasTop && hasOldTop && ceilingSecs > 0) || (!hasJob && hasOldJob && ceilingSecs > 0) {
		return false, denyErr(
			reasonMaxExecTime,
			"%s cannot be removed when namespace queue limit (%ds) is configured",
			naming.LabelKueueMaxExecTimeSeconds, ceilingSecs,
		)
	}
	if hasTop && hasJob {
		return false, nil
	}
	if !queueChanged && !hasTop && !hasJob {
		return false, nil
	}
	chosen := ceilingStr
	if hasJob {
		chosen = jobVal
	} else if hasTop {
		chosen = topVal
	}
	if chosen == "" {
		return false, nil
	}
	changed := false
	if !hasTop {
		if topLabels == nil {
			topLabels = map[string]string{}
		}
		topLabels[naming.LabelKueueMaxExecTimeSeconds] = chosen
		obj.SetLabels(topLabels)
		changed = true
	}
	if !hasJob {
		if jobLabels == nil {
			jobLabels = map[string]string{}
		}
		jobLabels[naming.LabelKueueMaxExecTimeSeconds] = chosen
		setStringMapAt(obj.Object, jobLabels, "spec", "jobTemplate", "metadata", "labels")
		changed = true
	}
	return changed, nil
}

func (m *WorkloadMutator) maybeInjectTopLevelQueue(
	obj *unstructured.Unstructured,
	defaultQueue string,
	hasParent bool,
	trusted bool,
) bool {
	if !m.KueueEnabled || hasParent || isTemplateOnlyKind(obj.GetKind()) {
		return false
	}
	if trusted && (obj.GetLabels()[labelWorkloadRole] == workloadRoleHelper || isServingWorkloadKind(obj.GetKind())) {
		return false
	}
	return ensureTopLevelQueueLabel(obj, defaultQueue)
}

func workloadEffectiveQueue(obj *unstructured.Unstructured) string {
	if obj == nil {
		return ""
	}
	if obj.GetKind() == kindCronJob {
		jobLabels := stringMapAt(obj.Object, "spec", "jobTemplate", "metadata", "labels")
		if q := jobLabels[labelKueueQueueName]; q != "" {
			return q
		}
	}
	return obj.GetLabels()[labelKueueQueueName]
}

func (m *WorkloadMutator) isVerifiedTrustedReplicaSet(
	ctx context.Context,
	namespace string,
	username string,
	obj *unstructured.Unstructured,
) bool {
	if username != saDeploymentController || obj.GetKind() != kindReplicaSet {
		return false
	}
	ref := controllerOwnerRef(obj.GetOwnerReferences())
	if ref == nil || ref.Kind != kindDeployment {
		return false
	}
	dep, err := fetchOwnerObject(ctx, m.Client, namespace, ref)
	if err != nil || (ref.UID != "" && dep.GetUID() != ref.UID) {
		return false
	}
	anns := stringMapAt(dep.Object, "spec", "template", "metadata", "annotations")
	return anns[naming.AnnotationTrustedWorkload] == valueTrue
}

func rejectDevBoxDisallowedKueueMetadata(req admission.Request, obj, oldObj *unstructured.Unstructured, caller string) error {
	if strings.HasPrefix(caller, "system:serviceaccount:kueue-system:") {
		return nil
	}
	newVals := collectDevBoxDisallowedKueueMeta(obj)
	if req.Operation != admissionv1.Update || oldObj == nil {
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
	oldVals := collectDevBoxDisallowedKueueMeta(oldObj)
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

// describeScopedKey renders a "label:key" / "annotation:key" entry as `label "key"`.
func describeScopedKey(scoped string) string {
	scope, key, _ := strings.Cut(scoped, ":")
	return fmt.Sprintf("%s %q", scope, key)
}

// devBoxResourcesUnchanged reports whether DevBox spec.resources is identical
// between oldObj and the incoming object.
func devBoxResourcesUnchanged(oldObj, obj *unstructured.Unstructured) bool {
	if oldObj == nil {
		return false
	}
	oldRes, _, _ := unstructured.NestedFieldNoCopy(oldObj.Object, "spec", "resources")
	newRes, _, _ := unstructured.NestedFieldNoCopy(obj.Object, "spec", "resources")
	return equality.Semantic.DeepEqual(oldRes, newRes)
}

func collectDevBoxDisallowedKueueMeta(obj *unstructured.Unstructured) map[string]string {
	out := map[string]string{}
	record := func(scope string, m map[string]string) {
		for k, v := range m {
			if strings.HasPrefix(k, labelKueuePrefix) && !slices.Contains(allowedDevBoxKueueKeys, k) {
				out[scope+":"+k] = v
			}
		}
	}
	record("label", obj.GetLabels())
	record("annotation", obj.GetAnnotations())
	return out
}

func rejectKueueManagedTamper(req admission.Request, obj, oldObj *unstructured.Unstructured, caller string) error {
	if strings.HasPrefix(caller, "system:serviceaccount:kueue-system:") {
		return nil
	}
	newVals := collectKueueProtectedLabels(obj)
	if req.Operation != admissionv1.Update || oldObj == nil {
		for k := range newVals {
			return fmt.Errorf("label %q is reserved for Kueue controllers", k)
		}
		return nil
	}
	oldVals := collectKueueProtectedLabels(oldObj)
	for k, v := range newVals {
		if ov, ok := oldVals[k]; !ok || ov != v {
			return fmt.Errorf("label %q is reserved for Kueue controllers", k)
		}
	}
	for k := range oldVals {
		if _, ok := newVals[k]; !ok {
			return fmt.Errorf("label %q is reserved for Kueue controllers", k)
		}
	}
	return nil
}

func collectKueueProtectedLabels(obj *unstructured.Unstructured) map[string]string {
	out := map[string]string{}
	record := func(scope string, m map[string]string) {
		for _, k := range []string{labelKueueManaged, labelKueueWorkload} {
			if v, ok := m[k]; ok {
				out[scope+":"+k] = v
			}
		}
	}
	record("top", obj.GetLabels())
	if obj.GetKind() == kindCronJob {
		record("spec.jobTemplate", stringMapAt(obj.Object, "spec", "jobTemplate", "metadata", "labels"))
	}
	for _, entry := range collectPodTemplatesWithPaths(obj.Object) {
		record(entry.path, stringMapAt(entry.tmpl, "metadata", "labels"))
	}
	if overrides, found, _ := unstructured.NestedSlice(obj.Object, "spec", "podTemplateOverrides"); found {
		for i, item := range overrides {
			if ov, ok := item.(map[string]any); ok {
				record(fmt.Sprintf("override[%d]", i), stringMapAt(ov, "metadata", "labels"))
			}
		}
	}
	return out
}

func isTemplateOnlyKind(kind string) bool {
	return kind == "TrainingRuntime" || kind == "SandboxTemplate"
}

func isServingWorkloadKind(kind string) bool {
	switch kind {
	case kindDeployment, kindReplicaSet, kindStatefulSet, kindDaemonSet:
		return true
	}
	return false
}

func scopedProtectedKey(scope, metaKind, key string) string {
	return scope + "|" + metaKind + "|" + key
}

func rejectProtectedMetadata(kind, scope string, labels, annotations, preserved map[string]string) error {
	for k, v := range labels {
		if isProtectedKey(kind, k) && !isPreservedProtected(preserved, scope, "labels", k, v) {
			return fmt.Errorf("label %q is reserved for platform controllers", k)
		}
	}
	for k, v := range annotations {
		if isProtectedKey(kind, k) && !isPreservedProtected(preserved, scope, "annotations", k, v) {
			return fmt.Errorf("annotation %q is reserved for platform controllers", k)
		}
		if strings.HasPrefix(k, "container.apparmor.security.beta.kubernetes.io/") &&
			strings.EqualFold(strings.TrimSpace(v), "unconfined") {
			return fmt.Errorf("annotation %q=unconfined is forbidden in Workspace namespaces", k)
		}
	}
	return nil
}

func isPreservedProtected(preserved map[string]string, scope, metaKind, key, value string) bool {
	if len(preserved) == 0 {
		return false
	}
	old, ok := preserved[scopedProtectedKey(scope, metaKind, key)]
	return ok && old == value
}

// collectPreservedProtectedMetadata walks every labels/annotations map in the
// UPDATE oldObj and records protected keys scoped by their metadata path.
func collectPreservedProtectedMetadata(oldObj *unstructured.Unstructured) map[string]string {
	if oldObj == nil || len(oldObj.Object) == 0 {
		return nil
	}
	out := map[string]string{}
	var walk func(v any, curPath string)
	walk = func(v any, curPath string) {
		switch t := v.(type) {
		case map[string]any:
			for k, child := range t {
				if k == "labels" || k == "annotations" {
					if m, ok := child.(map[string]any); ok {
						scope := strings.TrimSuffix(curPath, "metadata")
						scope = strings.TrimSuffix(scope, ".")
						for mk, mv := range m {
							sv, isStr := mv.(string)
							if !isStr {
								continue
							}
							for _, p := range protectedMetadataPrefixes {
								if strings.HasPrefix(mk, p) {
									out[scopedProtectedKey(scope, k, mk)] = sv
									break
								}
							}
						}
						continue
					}
				}
				nextPath := k
				if curPath != "" {
					nextPath = curPath + "." + k
				}
				walk(child, nextPath)
			}
		case []any:
			for i, child := range t {
				walk(child, fmt.Sprintf("%s[%d]", curPath, i))
			}
		}
	}
	walk(oldObj.Object, "")
	return out
}

func isProtectedKey(kind string, key string) bool {
	for _, p := range protectedMetadataPrefixes {
		if strings.HasPrefix(key, p) {
			if p == "devbox.scclabs.dev/" && kind == "DevBox" && key != labelWorkloadRole {
				return false
			}
			return true
		}
	}
	return false
}

func (m *WorkloadMutator) applyWorkloadInstanceType(
	ctx context.Context,
	namespace string,
	obj *unstructured.Unstructured,
	nsInfo *admissionNamespaceInfo,
	trusted bool,
	isKueueCaller bool,
	defaultIT string,
	optionalIT bool,
	effectiveQueue string,
	injectQueueDefaults bool,
	valOpts tenantPodValidateOpts,
	cfg *platform.Config,
) (bool, bool, error) {
	topLabels := obj.GetLabels()
	topAnns := obj.GetAnnotations()
	if topLabels[labelWorkloadRole] == workloadRoleHelper {
		if !trusted && !isPreservedProtected(valOpts.preservedProtected, "", "labels", labelWorkloadRole, workloadRoleHelper) {
			return false, false, fmt.Errorf("label %s=%s is reserved for platform controllers", labelWorkloadRole, workloadRoleHelper)
		}
		return false, false, nil
	}
	if !trusted {
		if err := rejectProtectedMetadata(obj.GetKind(), "", topLabels, topAnns, valOpts.preservedProtected); err != nil {
			return false, false, err
		}
		if obj.GetKind() == kindCronJob {
			jobLabels := stringMapAt(obj.Object, "spec", "jobTemplate", "metadata", "labels")
			jobAnns := stringMapAt(obj.Object, "spec", "jobTemplate", "metadata", "annotations")
			if err := rejectProtectedMetadata(kindCronJob, "spec.jobTemplate", jobLabels, jobAnns, valOpts.preservedProtected); err != nil {
				return false, false, err
			}
		}
	}

	topRDMA, err := parseRDMARequest(topLabels, topAnns)
	if err != nil {
		return false, false, err
	}

	if obj.GetKind() == kindTrainJob {
		if !trusted {
			if oErr := validateTrainJobOverrides(ctx, m.Client, namespace, obj.Object, nsInfo, effectiveQueue, isKueueCaller, valOpts); oErr != nil {
				return false, false, oErr
			}
		}
		mutated, rdma, tErr := m.mutateTrainJob(ctx, obj, topLabels, topAnns, defaultIT, optionalIT, trusted, cfg)
		return mutated, rdma || topRDMA, tErr
	}

	if obj.GetKind() == kindDevBox {
		return m.applyDevBoxInstanceType(ctx, obj, topLabels, topAnns, defaultIT, optionalIT, trusted, topRDMA, valOpts, cfg)
	}

	templates := collectPodTemplatesWithPaths(obj.Object)
	if len(templates) == 0 {
		if defaultIT != "" && instanceTypeFromMeta(topLabels, topAnns) == "" {
			if topLabels == nil {
				topLabels = map[string]string{}
			}
			topLabels[naming.LabelInstanceType] = defaultIT
			obj.SetLabels(topLabels)
			return true, topRDMA, nil
		}
		return false, topRDMA, nil
	}

	changed := false
	anyRDMA := topRDMA
	for _, entry := range templates {
		mutated, tmplRDMA, mErr := m.mutatePodTemplate(
			ctx, namespace, entry.path, entry.tmpl, topLabels, topAnns, nsInfo, defaultIT, optionalIT,
			trusted, isKueueCaller, effectiveQueue, injectQueueDefaults, valOpts, cfg,
		)
		if mErr != nil {
			return false, false, mErr
		}
		if mutated {
			changed = true
		}
		if tmplRDMA {
			anyRDMA = true
		}
	}
	return changed, anyRDMA, nil
}

func (m *WorkloadMutator) applyDevBoxInstanceType(
	ctx context.Context,
	obj *unstructured.Unstructured,
	topLabels, topAnns map[string]string,
	defaultIT string,
	optionalIT, trusted, topRDMA bool,
	valOpts tenantPodValidateOpts,
	cfg *platform.Config,
) (bool, bool, error) {
	itName := instanceTypeFromMeta(topLabels, topAnns)
	if itName == "" {
		itName = defaultIT
	}
	if itName != "" {
		it := &v1.InstanceType{}
		if getErr := m.catalogReader().Get(ctx, types.NamespacedName{Name: itName}, it); getErr == nil {
			if migErr := validateInstanceTypeMIGPolicy(it, cfg); migErr != nil {
				return false, false, migErr
			}
		} else if !apierrors.IsNotFound(getErr) {
			return false, false, fmt.Errorf("read instance type %q: %w", itName, getErr)
		}
	}
	if !trusted {
		if dErr := validateDevBoxWorkload(obj, topLabels, topAnns, defaultIT, optionalIT, valOpts, cfg); dErr != nil {
			return false, false, dErr
		}
	}
	if defaultIT != "" && instanceTypeFromMeta(topLabels, topAnns) == "" {
		if topLabels == nil {
			topLabels = map[string]string{}
		}
		topLabels[naming.LabelInstanceType] = defaultIT
		obj.SetLabels(topLabels)
		return true, topRDMA, nil
	}
	return false, topRDMA, nil
}

// validateDevBoxWorkload enforces tenant toleration and resource guardrails at
// the DevBox CR boundary so the trusted devbox-system controller cannot be used
// as a confused deputy to bypass Pod-level security checks.
func validateDevBoxWorkload(
	obj *unstructured.Unstructured,
	topLabels, topAnns map[string]string,
	defaultIT string,
	optionalIT bool,
	valOpts tenantPodValidateOpts,
	cfg *platform.Config,
) error {
	if rawTols, found, err := unstructured.NestedSlice(obj.Object, "spec", "tolerations"); err != nil {
		return fmt.Errorf("read DevBox spec.tolerations: %w", err)
	} else if found && len(rawTols) > 0 {
		b, err := json.Marshal(rawTols)
		if err != nil {
			return fmt.Errorf("marshal DevBox spec.tolerations: %w", err)
		}
		var tols []corev1.Toleration
		if err := json.Unmarshal(b, &tols); err != nil {
			return fmt.Errorf("invalid DevBox spec.tolerations: %w", err)
		}
		if err := validateTenantTolerations(tols, valOpts); err != nil {
			return err
		}
	}

	rawRes, foundRes, err := unstructured.NestedMap(obj.Object, "spec", "resources")
	if err != nil {
		return fmt.Errorf("read DevBox spec.resources: %w", err)
	}
	if !foundRes || len(rawRes) == 0 || valOpts.devBoxResourcesUnchanged {
		return nil
	}
	b, err := json.Marshal(rawRes)
	if err != nil {
		return fmt.Errorf("marshal DevBox spec.resources: %w", err)
	}
	var res corev1.ResourceRequirements
	if err := json.Unmarshal(b, &res); err != nil {
		return fmt.Errorf("invalid DevBox spec.resources: %w", err)
	}
	ps := &corev1.PodSpec{Containers: []corev1.Container{{Name: "devbox", Resources: res}}}
	var configuredRDMA corev1.ResourceList
	if cfg != nil {
		configuredRDMA = cfg.InstanceTypes.RDMA.Resources
	}
	if err := rejectOptionalUnauthorizedDevices(ps, configuredRDMA); err != nil {
		return err
	}
	itName := instanceTypeFromMeta(topLabels, topAnns)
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

// mutateTrainJob populates spec.trainer.resourcesPerNode on Kubeflow TrainJob
// from its InstanceType so Kueue's TrainJob integration computes exact quota,
// and ensures the InstanceType label sits on TrainJob metadata so the child
// JobSet inherits it.
func (m *WorkloadMutator) mutateTrainJob(
	ctx context.Context,
	obj *unstructured.Unstructured,
	topLabels, topAnns map[string]string,
	defaultIT string,
	optionalIT bool,
	trustedCaller bool,
	cfg *platform.Config,
) (bool, bool, error) {
	rdmaRequested, err := parseRDMARequest(topLabels, topAnns)
	if err != nil {
		return false, false, err
	}
	itName := instanceTypeFromMeta(topLabels, topAnns)
	if itName == "" {
		itName = defaultIT
	}
	if itName == "" {
		if !optionalIT {
			if !trustedCaller {
				return false, false, denyErr(reasonInstanceTypeMissing, "TrainJob must specify %s in labels or annotations", naming.LabelInstanceType)
			}
			return false, rdmaRequested, nil
		}
		return m.validateOptionalTrainJob(ctx, obj, rdmaRequested, cfg)
	}

	it, rdmaRequested, err := m.resolveAndValidateInstanceType(ctx, itName, topLabels, topAnns, topLabels, topAnns, cfg)
	if err != nil {
		return false, false, err
	}

	if topLabels == nil {
		topLabels = map[string]string{}
	}
	if topLabels[naming.LabelInstanceType] == "" {
		topLabels[naming.LabelInstanceType] = itName
	}
	if rdmaRequested && topLabels[naming.LabelNetworkRDMA] == "" {
		topLabels[naming.LabelNetworkRDMA] = valueTrue
	}
	obj.SetLabels(topLabels)

	res, _, err := decodeTrainJobResourcesPerNode(obj.Object)
	if err != nil {
		return false, false, err
	}
	overwriteFlavorResources(&res, instancetype.ResourceList(&it.Spec), it.Spec.GPU > 0, gpuExtraResources(cfg)...)
	if rdmaRequested && it.Spec.RDMA != nil {
		overwriteResources(&res, it.Spec.RDMA.Resources)
	}

	resBytes, err := json.Marshal(&res)
	if err != nil {
		return false, false, fmt.Errorf("marshal trainer resourcesPerNode: %w", err)
	}
	var resMap map[string]any
	if err := json.Unmarshal(resBytes, &resMap); err != nil {
		return false, false, fmt.Errorf("decode trainer resourcesPerNode: %w", err)
	}
	if err := unstructured.SetNestedMap(obj.Object, resMap, "spec", "trainer", "resourcesPerNode"); err != nil {
		return false, false, fmt.Errorf("set trainer resourcesPerNode: %w", err)
	}
	return true, rdmaRequested, nil
}

func ensureTopLevelQueueLabel(obj *unstructured.Unstructured, defaultQueue string) bool {
	labels := obj.GetLabels()
	if obj.GetKind() == kindCronJob {
		jobLabels := stringMapAt(obj.Object, "spec", "jobTemplate", "metadata", "labels")
		chosen := jobLabels[labelKueueQueueName]
		if chosen == "" {
			chosen = labels[labelKueueQueueName]
		}
		if chosen == "" {
			chosen = defaultQueue
		}
		changed := false
		if labels[labelKueueQueueName] != chosen {
			if labels == nil {
				labels = map[string]string{}
			}
			labels[labelKueueQueueName] = chosen
			obj.SetLabels(labels)
			changed = true
		}
		if jobLabels[labelKueueQueueName] != chosen {
			if jobLabels == nil {
				jobLabels = map[string]string{}
			}
			jobLabels[labelKueueQueueName] = chosen
			setStringMapAt(obj.Object, jobLabels, "spec", "jobTemplate", "metadata", "labels")
			changed = true
		}
		return changed
	}
	if labels[labelKueueQueueName] != "" {
		return false
	}
	if labels == nil {
		labels = map[string]string{}
	}
	labels[labelKueueQueueName] = defaultQueue
	obj.SetLabels(labels)
	return true
}

func (m *WorkloadMutator) resolveAndValidateInstanceType(
	ctx context.Context,
	itName string,
	tmplLabels, tmplAnns, topLabels, topAnns map[string]string,
	cfg *platform.Config,
) (*v1.InstanceType, bool, error) {
	it := &v1.InstanceType{}
	if err := m.catalogReader().Get(ctx, types.NamespacedName{Name: itName}, it); err != nil {
		return nil, false, denyErr(reasonInstanceTypeNotFound, "instance type %q not found: %v", itName, err)
	}
	if err := validateInstanceTypeMIGPolicy(it, cfg); err != nil {
		return nil, false, err
	}
	rdmaRequested, err := resolveTemplateRDMA(tmplLabels, tmplAnns, topLabels, topAnns)
	if err != nil {
		return nil, false, err
	}
	if rdmaRequested {
		if it.Spec.RDMA == nil {
			return nil, false, denyErr(
				reasonRDMAPolicy,
				"instance type %q does not support RDMA; only full-node RDMA instance types may set %s=true",
				itName, naming.LabelNetworkRDMA,
			)
		}
		if it.Spec.RDMA.Mode != "" && it.Spec.RDMA.Mode != v1.RDMAModeMultus && it.Spec.RDMA.Mode != v1.RDMAModeIB {
			return nil, false, denyErr(
				reasonRDMAPolicy,
				"instance type %q uses forbidden RDMA mode %q; only Multus (Spiderpool) or IB is allowed",
				itName, it.Spec.RDMA.Mode,
			)
		}
	}
	return it, rdmaRequested, nil
}

func decodeTrainJobResourcesPerNode(root map[string]any) (corev1.ResourceRequirements, bool, error) {
	var res corev1.ResourceRequirements
	rawRes, found, err := unstructured.NestedMap(root, "spec", "trainer", "resourcesPerNode")
	if err != nil {
		return res, false, fmt.Errorf("read spec.trainer.resourcesPerNode: %w", err)
	}
	if !found || len(rawRes) == 0 {
		return res, false, nil
	}
	b, err := json.Marshal(rawRes)
	if err != nil {
		return res, false, fmt.Errorf("marshal spec.trainer.resourcesPerNode: %w", err)
	}
	if err := json.Unmarshal(b, &res); err != nil {
		return res, false, fmt.Errorf("invalid spec.trainer.resourcesPerNode: %w", err)
	}
	return res, true, nil
}

func validateTrainJobOverrides(
	ctx context.Context,
	c client.Reader,
	namespace string,
	root map[string]any,
	nsInfo *admissionNamespaceInfo,
	effectiveQueue string,
	isKueueCaller bool,
	valOpts tenantPodValidateOpts,
) error {
	if err := validateTrainJobRuntimePatches(root, effectiveQueue, valOpts.kueueEnabled); err != nil {
		return err
	}
	overrides, found, err := unstructured.NestedSlice(root, "spec", "podTemplateOverrides")
	if err != nil {
		return fmt.Errorf("read spec.podTemplateOverrides: %w", err)
	}
	if !found {
		return nil
	}
	for idx, item := range overrides {
		ov, ok := item.(map[string]any)
		if !ok {
			continue
		}
		ovLabels := stringMapAt(ov, "metadata", "labels")
		ovAnns := stringMapAt(ov, "metadata", "annotations")
		ovScope := fmt.Sprintf("spec.podTemplateOverrides[%d]", idx)
		if err := rejectProtectedMetadata("PodTemplateOverride", ovScope, ovLabels, ovAnns, valOpts.preservedProtected); err != nil {
			return err
		}
		if valOpts.kueueEnabled && !isKueueCaller {
			if raw, exists := ovLabels[naming.LabelKueueMaxExecTimeSeconds]; exists {
				queue := effectiveQueue
				if q := ovLabels[labelKueueQueueName]; q != "" {
					queue = q
				}
				if queue == "" && nsInfo != nil {
					queue = nsInfo.defaultQueue
				}
				ceilingSecs, _ := nsInfo.maxExecTimeForQueue(queue)
				if err := validateMaxExecTimeValue(raw, ceilingSecs); err != nil {
					return err
				}
			}
		}
		if ovLabels[naming.LabelNetworkRDMA] != "" || ovAnns[naming.LabelNetworkRDMA] != "" {
			return denyErr(reasonRDMAPolicy, "%s on TrainJob must be set on top-level metadata, not spec.podTemplateOverrides", naming.LabelNetworkRDMA)
		}
		rawSpec, hasSpec := ov["spec"]
		if !hasSpec || rawSpec == nil {
			continue
		}
		b, err := json.Marshal(rawSpec)
		if err != nil {
			return fmt.Errorf("marshal podTemplateOverrides spec: %w", err)
		}
		var ps corev1.PodSpec
		if err := json.Unmarshal(b, &ps); err != nil {
			return fmt.Errorf("unmarshal podTemplateOverrides spec: %w", err)
		}
		if err := validateTenantPodTemplateSpec(&ps, valOpts); err != nil {
			return err
		}
		if _, err := alignQueuePriorityAndLabels(effectiveQueue, nil, &ps, false, false); err != nil {
			return err
		}
		if err := validateForbiddenEnvFrom(ctx, c, namespace, &ps); err != nil {
			return err
		}
		if err := validateForbiddenPlatformSecrets(ctx, c, namespace, &ps); err != nil {
			return err
		}
	}
	return nil
}

func validateTrainJobRuntimePatches(root map[string]any, effectiveQueue string, kueueEnabled bool) error {
	patches, found, err := unstructured.NestedSlice(root, "spec", "runtimePatches")
	if err != nil || !found {
		return err
	}
	var walk func(v any) error
	walk = func(v any) error {
		switch t := v.(type) {
		case map[string]any:
			if rawPrio, ok := t["priorityClassName"]; ok {
				if prio, isStr := rawPrio.(string); isStr && prio != "" {
					if err := validateTenantPriorityClass(prio, kueueEnabled); err != nil {
						return err
					}
					ps := corev1.PodSpec{PriorityClassName: prio}
					if _, err := alignQueuePriorityAndLabels(effectiveQueue, nil, &ps, false, false); err != nil {
						return err
					}
				}
			}
			for _, child := range t {
				if err := walk(child); err != nil {
					return err
				}
			}
		case []any:
			for _, child := range t {
				if err := walk(child); err != nil {
					return err
				}
			}
		}
		return nil
	}
	return walk(patches)
}

func (m *WorkloadMutator) validateOptionalTrainJob(
	ctx context.Context,
	obj *unstructured.Unstructured,
	rdmaRequested bool,
	cfg *platform.Config,
) (bool, bool, error) {
	res, found, err := decodeTrainJobResourcesPerNode(obj.Object)
	if err != nil {
		return false, false, err
	}
	if !found {
		if rdmaRequested {
			return false, false, denyErr(
				reasonRDMAPolicy,
				"%s=true on Optional TrainJob without InstanceType requires explicit spec.trainer.resourcesPerNode",
				naming.LabelNetworkRDMA,
			)
		}
		return false, false, nil
	}
	ps := &corev1.PodSpec{Containers: []corev1.Container{{Name: "trainer", Resources: res}}}
	changed, err := applyOptionalNativePodSpec(ctx, m.catalogReader(), ps, nil, rdmaRequested, false, cfg)
	if err != nil {
		return false, false, err
	}
	labelChanged := false
	if rdmaRequested {
		topLabels := obj.GetLabels()
		if topLabels[naming.LabelNetworkRDMA] == "" {
			if topLabels == nil {
				topLabels = map[string]string{}
			}
			topLabels[naming.LabelNetworkRDMA] = valueTrue
			obj.SetLabels(topLabels)
			labelChanged = true
		}
	}
	if !changed {
		return labelChanged, rdmaRequested, nil
	}
	resBytes, err := json.Marshal(&ps.Containers[0].Resources)
	if err != nil {
		return false, false, fmt.Errorf("marshal trainer resourcesPerNode: %w", err)
	}
	var resMap map[string]any
	if err := json.Unmarshal(resBytes, &resMap); err != nil {
		return false, false, fmt.Errorf("decode trainer resourcesPerNode: %w", err)
	}
	if err := unstructured.SetNestedMap(obj.Object, resMap, "spec", "trainer", "resourcesPerNode"); err != nil {
		return false, false, fmt.Errorf("set trainer resourcesPerNode: %w", err)
	}
	return true, rdmaRequested, nil
}

func (m *WorkloadMutator) validateTenantTemplate(
	ctx context.Context,
	namespace string,
	podSpec *corev1.PodSpec,
	valOpts tenantPodValidateOpts,
) error {
	if err := validateTenantPodTemplateSpec(podSpec, valOpts); err != nil {
		return err
	}
	if err := validateForbiddenEnvFrom(ctx, m.Client, namespace, podSpec); err != nil {
		return err
	}
	return validateForbiddenPlatformSecrets(ctx, m.Client, namespace, podSpec)
}

func resolveTemplateInstanceType(tmplLabels, tmplAnns, topLabels, topAnns map[string]string, defaultIT string) string {
	if itName := instanceTypeFromMeta(tmplLabels, tmplAnns); itName != "" {
		return itName
	}
	if itName := instanceTypeFromMeta(topLabels, topAnns); itName != "" {
		return itName
	}
	return defaultIT
}

func (m *WorkloadMutator) validatePodTemplateMetadata(
	tmplScope string,
	tmplLabels, tmplAnns map[string]string,
	nsInfo *admissionNamespaceInfo,
	trustedCaller, isKueueCaller bool,
	effectiveQueue string,
	valOpts tenantPodValidateOpts,
) (exempt bool, err error) {
	if tmplLabels[labelWorkloadRole] == workloadRoleHelper {
		if !trustedCaller && !isPreservedProtected(valOpts.preservedProtected, tmplScope, "labels", labelWorkloadRole, workloadRoleHelper) {
			return false, fmt.Errorf("label %s=%s is reserved for platform controllers", labelWorkloadRole, workloadRoleHelper)
		}
		return true, nil
	}
	if trustedCaller {
		return false, nil
	}
	if err := rejectProtectedMetadata("PodTemplate", tmplScope, tmplLabels, tmplAnns, valOpts.preservedProtected); err != nil {
		return false, err
	}
	if m.KueueEnabled && !isKueueCaller {
		if raw, exists := tmplLabels[naming.LabelKueueMaxExecTimeSeconds]; exists {
			queue := effectiveQueue
			if q := tmplLabels[labelKueueQueueName]; q != "" {
				queue = q
			}
			if queue == "" && nsInfo != nil {
				queue = nsInfo.defaultQueue
			}
			ceilingSecs, _ := nsInfo.maxExecTimeForQueue(queue)
			if err := validateMaxExecTimeValue(raw, ceilingSecs); err != nil {
				return false, err
			}
		}
	}
	return false, nil
}

func writeMutatedPodTemplateSpec(tmpl map[string]any, podSpec *corev1.PodSpec) error {
	mutatedSpecBytes, err := json.Marshal(podSpec)
	if err != nil {
		return fmt.Errorf("marshal mutated pod template spec: %w", err)
	}
	var mutatedSpec map[string]any
	if err := json.Unmarshal(mutatedSpecBytes, &mutatedSpec); err != nil {
		return fmt.Errorf("decode mutated pod template spec: %w", err)
	}
	tmpl["spec"] = mutatedSpec
	return nil
}

func (m *WorkloadMutator) mutatePodTemplate(
	ctx context.Context,
	namespace string,
	tmplScope string,
	tmpl map[string]any,
	topLabels, topAnns map[string]string,
	nsInfo *admissionNamespaceInfo,
	defaultIT string,
	optionalIT bool,
	trustedCaller bool,
	isKueueCaller bool,
	effectiveQueue string,
	injectQueueDefaults bool,
	valOpts tenantPodValidateOpts,
	cfg *platform.Config,
) (bool, bool, error) {
	tmplLabels := stringMapAt(tmpl, "metadata", "labels")
	tmplAnns := stringMapAt(tmpl, "metadata", "annotations")
	exempt, err := m.validatePodTemplateMetadata(
		tmplScope, tmplLabels, tmplAnns, nsInfo, trustedCaller, isKueueCaller,
		effectiveQueue, valOpts,
	)
	if err != nil || exempt {
		return false, false, err
	}

	rdmaRequested, err := resolveTemplateRDMA(tmplLabels, tmplAnns, topLabels, topAnns)
	if err != nil {
		return false, false, err
	}

	rawSpec, err := json.Marshal(tmpl["spec"])
	if err != nil {
		return false, false, fmt.Errorf("marshal pod template spec: %w", err)
	}
	var podSpec corev1.PodSpec
	if err := json.Unmarshal(rawSpec, &podSpec); err != nil {
		return false, false, fmt.Errorf("unmarshal pod template spec: %w", err)
	}

	if !trustedCaller {
		if err := m.validateTenantTemplate(ctx, namespace, &podSpec, valOpts); err != nil {
			return false, false, err
		}
	}

	queueAligned, qErr := alignQueuePriorityAndLabels(
		effectiveQueue, &tmplLabels, &podSpec, injectQueueDefaults, trustedCaller || isKueueCaller,
	)
	if qErr != nil {
		return false, false, qErr
	}

	itName := resolveTemplateInstanceType(tmplLabels, tmplAnns, topLabels, topAnns, defaultIT)
	if itName == "" {
		return m.mutatePodTemplateWithoutInstanceType(
			ctx, tmpl, &podSpec, tmplLabels, tmplAnns, rdmaRequested, optionalIT, trustedCaller, queueAligned, cfg,
		)
	}

	it, rdmaRequested, err := m.resolveAndValidateInstanceType(ctx, itName, tmplLabels, tmplAnns, topLabels, topAnns, cfg)
	if err != nil {
		return false, false, err
	}
	if !trustedCaller {
		if err := validateStrictSecondaryContainers(&podSpec, &it.Spec); err != nil {
			return false, false, err
		}
	}

	if tmplLabels == nil {
		tmplLabels = map[string]string{}
	}
	if tmplLabels[naming.LabelInstanceType] == "" {
		tmplLabels[naming.LabelInstanceType] = itName
	}
	if rdmaRequested && tmplLabels[naming.LabelNetworkRDMA] == "" {
		tmplLabels[naming.LabelNetworkRDMA] = valueTrue
	}
	setStringMapAt(tmpl, tmplLabels, "metadata", "labels")
	if trustedCaller {
		if tmplAnns == nil {
			tmplAnns = map[string]string{}
		}
		tmplAnns[naming.AnnotationTrustedWorkload] = valueTrue
	}

	extraGPUs := gpuExtraResources(cfg)
	// Defer CNI/Spiderpool and security.workspace.scclabs.dev/* grant annotations
	// to PodMutator so direct user-authored CNI/MIG grants on workload templates
	// are always rejected.
	applyInstanceTypeToPodSpec(&podSpec, &tmplAnns, it, rdmaRequested, false, extraGPUs...)
	if !trustedCaller {
		if err := validateFinalRuntimeClass(&podSpec, isMIGInstanceType(it), extraGPUs...); err != nil {
			return false, false, err
		}
	}

	if len(tmplAnns) > 0 {
		setStringMapAt(tmpl, tmplAnns, "metadata", "annotations")
	}
	if err := writeMutatedPodTemplateSpec(tmpl, &podSpec); err != nil {
		return false, false, err
	}
	return true, rdmaRequested, nil
}

func (m *WorkloadMutator) mutatePodTemplateWithoutInstanceType(
	ctx context.Context,
	tmpl map[string]any,
	podSpec *corev1.PodSpec,
	tmplLabels, tmplAnns map[string]string,
	rdmaRequested bool,
	optionalIT bool,
	trustedCaller bool,
	queueAligned bool,
	cfg *platform.Config,
) (bool, bool, error) {
	annChanged := false
	if trustedCaller && tmplAnns[naming.AnnotationTrustedWorkload] != valueTrue {
		if tmplAnns == nil {
			tmplAnns = map[string]string{}
		}
		tmplAnns[naming.AnnotationTrustedWorkload] = valueTrue
		setStringMapAt(tmpl, tmplAnns, "metadata", "annotations")
		annChanged = true
	}
	if !optionalIT {
		if !trustedCaller {
			return false, false, denyErr(reasonInstanceTypeMissing, "workload must specify %s in labels or annotations", naming.LabelInstanceType)
		}
		if !queueAligned {
			return annChanged, rdmaRequested, nil
		}
		if len(tmplLabels) > 0 {
			setStringMapAt(tmpl, tmplLabels, "metadata", "labels")
		}
		mutatedSpecBytes, err := json.Marshal(podSpec)
		if err != nil {
			return false, false, fmt.Errorf("marshal mutated pod template spec: %w", err)
		}
		var mutatedSpec map[string]any
		if err := json.Unmarshal(mutatedSpecBytes, &mutatedSpec); err != nil {
			return false, false, fmt.Errorf("decode mutated pod template spec: %w", err)
		}
		tmpl["spec"] = mutatedSpec
		return true, rdmaRequested, nil
	}
	optChanged, err := applyOptionalNativePodSpec(ctx, m.catalogReader(), podSpec, &tmplAnns, rdmaRequested, false, cfg)
	if err != nil {
		return false, false, err
	}
	if !trustedCaller {
		if err := validateFinalRuntimeClass(podSpec, false, gpuExtraResources(cfg)...); err != nil {
			return false, false, err
		}
	}
	labelChanged := false
	if rdmaRequested && tmplLabels[naming.LabelNetworkRDMA] == "" {
		if tmplLabels == nil {
			tmplLabels = map[string]string{}
		}
		tmplLabels[naming.LabelNetworkRDMA] = valueTrue
		labelChanged = true
	}
	if !optChanged && !labelChanged && !annChanged && !queueAligned {
		return false, rdmaRequested, nil
	}
	if len(tmplLabels) > 0 && (labelChanged || queueAligned) {
		setStringMapAt(tmpl, tmplLabels, "metadata", "labels")
	}
	if len(tmplAnns) > 0 {
		setStringMapAt(tmpl, tmplAnns, "metadata", "annotations")
	}
	mutatedSpecBytes, err := json.Marshal(podSpec)
	if err != nil {
		return false, false, fmt.Errorf("marshal mutated pod template spec: %w", err)
	}
	var mutatedSpec map[string]any
	if err := json.Unmarshal(mutatedSpecBytes, &mutatedSpec); err != nil {
		return false, false, fmt.Errorf("decode mutated pod template spec: %w", err)
	}
	tmpl["spec"] = mutatedSpec
	return true, rdmaRequested, nil
}

func validateTenantPodTemplateSpec(ps *corev1.PodSpec, opts tenantPodValidateOpts) error {
	if ps.HostNetwork {
		return fmt.Errorf("spec.hostNetwork is forbidden in Workspace namespaces; enable Multus/Spiderpool RDMA via %s=true on a multi-node workload", naming.LabelNetworkRDMA)
	}
	if ps.HostPID || ps.HostIPC || (ps.HostUsers != nil && !*ps.HostUsers) {
		return fmt.Errorf("hostPID, hostIPC, and hostUsers=false are forbidden in Workspace namespaces")
	}
	if ps.NodeName != "" {
		return fmt.Errorf("spec.nodeName cannot be set directly in Workspace namespaces")
	}
	if ps.RuntimeClassName != nil && !slices.Contains(allowedRuntimeClasses, *ps.RuntimeClassName) {
		return fmt.Errorf("runtimeClassName %q is not allowed in Workspace namespaces", *ps.RuntimeClassName)
	}
	if err := validateTenantPriorityClass(ps.PriorityClassName, opts.kueueEnabled); err != nil {
		return err
	}
	if err := validateTenantTolerations(ps.Tolerations, opts); err != nil {
		return err
	}
	if err := validateTenantPodSecurityContext(ps.SecurityContext); err != nil {
		return err
	}
	if err := validateTenantVolumes(ps.Volumes); err != nil {
		return err
	}
	for i := range ps.InitContainers {
		if err := validateTenantContainer(&ps.InitContainers[i]); err != nil {
			return err
		}
	}
	for i := range ps.Containers {
		if err := validateTenantContainer(&ps.Containers[i]); err != nil {
			return err
		}
	}
	return validateTenantEphemeralContainers(ps.EphemeralContainers)
}

func validateTenantPriorityClass(name string, kueueEnabled bool) error {
	if kueueEnabled {
		if !slices.Contains(allowedPriorityClasses, name) {
			return fmt.Errorf("priorityClassName %q is not allowed in Workspace namespaces", name)
		}
		return nil
	}
	if strings.HasPrefix(name, "system-") {
		return fmt.Errorf("priorityClassName %q is reserved for Kubernetes system components", name)
	}
	return nil
}

func validateTenantTolerations(tolerations []corev1.Toleration, opts tenantPodValidateOpts) error {
	for i := range tolerations {
		tol := &tolerations[i]
		if tol.Key == "" && tol.Operator == corev1.TolerationOpExists {
			return fmt.Errorf("wildcard Exists toleration is forbidden in Workspace namespaces")
		}
		if slices.Contains(forbiddenTolerationKeys, tol.Key) {
			return fmt.Errorf("toleration for %q is forbidden in Workspace namespaces", tol.Key)
		}
		if strings.HasPrefix(tol.Key, "workspace.scclabs.dev/") &&
			!opts.allowPoolTolerations && !slices.Contains(opts.existingPoolTols, *tol) {
			return fmt.Errorf("toleration for %q is platform-managed and forbidden in Workspace namespaces", tol.Key)
		}
	}
	return nil
}

func collectExistingPoolTolerations(oldObj *unstructured.Unstructured) []corev1.Toleration {
	if oldObj == nil || len(oldObj.Object) == 0 {
		return nil
	}
	var out []corev1.Toleration
	appendFromSpec := func(rawSpec any) {
		if rawSpec == nil {
			return
		}
		b, err := json.Marshal(rawSpec)
		if err != nil {
			return
		}
		var ps corev1.PodSpec
		if err := json.Unmarshal(b, &ps); err != nil {
			return
		}
		for _, t := range ps.Tolerations {
			if strings.HasPrefix(t.Key, "workspace.scclabs.dev/") && !slices.Contains(out, t) {
				out = append(out, t)
			}
		}
	}
	for _, tmpl := range collectPodTemplates(oldObj.Object) {
		appendFromSpec(tmpl["spec"])
	}
	if overrides, found, _ := unstructured.NestedSlice(oldObj.Object, "spec", "podTemplateOverrides"); found {
		for _, item := range overrides {
			if ov, ok := item.(map[string]any); ok {
				appendFromSpec(ov["spec"])
			}
		}
	}
	if rawTols, found, _ := unstructured.NestedSlice(oldObj.Object, "spec", "tolerations"); found && len(rawTols) > 0 {
		if b, err := json.Marshal(rawTols); err == nil {
			var tols []corev1.Toleration
			if err := json.Unmarshal(b, &tols); err == nil {
				for _, t := range tols {
					if strings.HasPrefix(t.Key, "workspace.scclabs.dev/") && !slices.Contains(out, t) {
						out = append(out, t)
					}
				}
			}
		}
	}
	return out
}

func validateTenantVolumes(volumes []corev1.Volume) error {
	for i := range volumes {
		v := &volumes[i]
		if !isAllowedVolume(v) {
			return fmt.Errorf("volume %q uses a forbidden volume source in Workspace namespaces", v.Name)
		}
		if v.EmptyDir != nil && v.EmptyDir.Medium == corev1.StorageMediumMemory {
			if v.EmptyDir.SizeLimit == nil || v.EmptyDir.SizeLimit.Sign() <= 0 {
				return fmt.Errorf("volume %q: emptyDir with medium=Memory must specify a positive sizeLimit", v.Name)
			}
		}
	}
	return nil
}

func validateTenantEphemeralContainers(containers []corev1.EphemeralContainer) error {
	for i := range containers {
		ec := &containers[i]
		if err := validateTenantContainer(&corev1.Container{
			Name:            ec.Name,
			Env:             ec.Env,
			EnvFrom:         ec.EnvFrom,
			SecurityContext: ec.SecurityContext,
		}); err != nil {
			return err
		}
	}
	return nil
}

func validateTenantPodSecurityContext(psc *corev1.PodSecurityContext) error {
	if psc == nil {
		return nil
	}
	if psc.SeccompProfile != nil && psc.SeccompProfile.Type == corev1.SeccompProfileTypeUnconfined {
		return fmt.Errorf("pod seccompProfile.type=Unconfined is forbidden in Workspace namespaces")
	}
	if psc.AppArmorProfile != nil && psc.AppArmorProfile.Type == corev1.AppArmorProfileTypeUnconfined {
		return fmt.Errorf("pod appArmorProfile.type=Unconfined is forbidden in Workspace namespaces")
	}
	if psc.SELinuxOptions != nil {
		return fmt.Errorf("pod seLinuxOptions is forbidden in Workspace namespaces")
	}
	if len(psc.Sysctls) > 0 {
		return fmt.Errorf("pod sysctls are forbidden in Workspace namespaces")
	}
	return nil
}

func isAllowedVolume(v *corev1.Volume) bool {
	return v.EmptyDir != nil ||
		v.PersistentVolumeClaim != nil ||
		v.ConfigMap != nil ||
		v.Secret != nil ||
		v.DownwardAPI != nil ||
		v.Projected != nil ||
		v.Ephemeral != nil
}

func validateTenantContainer(c *corev1.Container) error {
	for i := range c.Ports {
		if c.Ports[i].HostPort != 0 {
			return fmt.Errorf("container %q: hostPort is forbidden in Workspace namespaces", c.Name)
		}
	}
	for i := range c.Env {
		if isForbiddenNVIDIAEnvName(c.Env[i].Name) {
			return fmt.Errorf("container %q: env %q is forbidden in Workspace namespaces", c.Name, c.Env[i].Name)
		}
	}
	for i := range c.EnvFrom {
		if isForbiddenNVIDIAEnvPrefix(c.EnvFrom[i].Prefix) {
			return fmt.Errorf("container %q: envFrom prefix %q is forbidden in Workspace namespaces", c.Name, c.EnvFrom[i].Prefix)
		}
	}
	sc := c.SecurityContext
	if sc == nil {
		return nil
	}
	if sc.Privileged != nil && *sc.Privileged {
		return fmt.Errorf("container %q: privileged containers are forbidden in Workspace namespaces", c.Name)
	}
	if sc.AllowPrivilegeEscalation != nil && *sc.AllowPrivilegeEscalation {
		return fmt.Errorf("container %q: allowPrivilegeEscalation=true is forbidden in Workspace namespaces", c.Name)
	}
	if sc.ProcMount != nil && *sc.ProcMount == corev1.UnmaskedProcMount {
		return fmt.Errorf("container %q: procMount=Unmasked is forbidden in Workspace namespaces", c.Name)
	}
	if sc.SeccompProfile != nil && sc.SeccompProfile.Type == corev1.SeccompProfileTypeUnconfined {
		return fmt.Errorf("container %q: seccompProfile.type=Unconfined is forbidden in Workspace namespaces", c.Name)
	}
	if sc.AppArmorProfile != nil && sc.AppArmorProfile.Type == corev1.AppArmorProfileTypeUnconfined {
		return fmt.Errorf("container %q: appArmorProfile.type=Unconfined is forbidden in Workspace namespaces", c.Name)
	}
	if sc.SELinuxOptions != nil {
		return fmt.Errorf("container %q: seLinuxOptions is forbidden in Workspace namespaces", c.Name)
	}
	if sc.Capabilities != nil && len(sc.Capabilities.Add) > 0 {
		return fmt.Errorf(
			"container %q: adding capability %q is forbidden under PSA baseline; RDMA memlock is provided via node RLIMIT_MEMLOCK",
			c.Name, sc.Capabilities.Add[0],
		)
	}
	return nil
}

func validateMultinodeRDMAWorkload(obj *unstructured.Unstructured) error {
	topLabels := obj.GetLabels()
	topAnns := obj.GetAnnotations()
	if countWorkloadRDMAPods(obj, topLabels, topAnns) >= 2 {
		return nil
	}
	return fmt.Errorf(
		"%s=true is only permitted on multi-node distributed workloads with at least 2 RDMA-enabled replicas (got kind %s)",
		naming.LabelNetworkRDMA, obj.GetKind(),
	)
}

func templateHasRDMA(tmpl, topLabels, topAnns map[string]string) bool {
	on, err := resolveTemplateRDMA(tmpl, nil, topLabels, topAnns)
	return err == nil && on
}

func mapTemplateHasRDMA(tmpl map[string]any, topLabels, topAnns map[string]string) bool {
	if tmpl == nil {
		on, err := parseRDMARequest(topLabels, topAnns)
		return err == nil && on
	}
	on, err := resolveTemplateRDMA(
		stringMapAt(tmpl, "metadata", "labels"),
		stringMapAt(tmpl, "metadata", "annotations"),
		topLabels, topAnns,
	)
	return err == nil && on
}

func defaultOneIfOmitted(val int64, present bool) int64 {
	if !present {
		return 1
	}
	if val <= 0 {
		return 0
	}
	return val
}

func countWorkloadRDMAPods(obj *unstructured.Unstructured, topLabels, topAnns map[string]string) int64 {
	switch obj.GetKind() {
	case kindJob:
		tmpl, _, _ := unstructured.NestedMap(obj.Object, "spec", "template")
		if !mapTemplateHasRDMA(tmpl, topLabels, topAnns) {
			return 0
		}
		par, hasPar := nestedInt64(obj.Object, "spec", "parallelism")
		comp, hasComp := nestedInt64(obj.Object, "spec", "completions")
		effPar := defaultOneIfOmitted(par, hasPar)
		effComp := effPar
		if hasComp {
			effComp = max(comp, 0)
		}
		return min(effPar, effComp)
	case kindCronJob:
		return cronJobRDMAPods(obj.Object, topLabels, topAnns)
	case kindTrainJob:
		if !templateHasRDMA(nil, topLabels, topAnns) {
			return 0
		}
		numNodes, hasNodes := nestedInt64(obj.Object, "spec", "trainer", "numNodes")
		return defaultOneIfOmitted(numNodes, hasNodes)
	case kindJobSet:
		return jobSetRDMAPods(obj.Object, topLabels, topAnns)
	case kindMPIJob:
		return mpiJobRDMAPods(obj.Object, topLabels, topAnns)
	case kindPyTorchJob:
		return replicaSpecRDMAPods(obj.Object, topLabels, topAnns, "spec", "pytorchReplicaSpecs")
	case kindTFJob:
		return replicaSpecRDMAPods(obj.Object, topLabels, topAnns, "spec", "tfReplicaSpecs")
	case kindPaddleJob:
		return replicaSpecRDMAPods(obj.Object, topLabels, topAnns, "spec", "paddleReplicaSpecs")
	case kindXGBoostJob:
		return replicaSpecRDMAPods(obj.Object, topLabels, topAnns, "spec", "xgboostReplicaSpecs")
	case kindJAXJob:
		return replicaSpecRDMAPods(obj.Object, topLabels, topAnns, "spec", "jaxReplicaSpecs")
	case kindDeployment, kindReplicaSet, kindStatefulSet:
		tmpl, _, _ := unstructured.NestedMap(obj.Object, "spec", "template")
		if !mapTemplateHasRDMA(tmpl, topLabels, topAnns) {
			return 0
		}
		rep, hasRep := nestedInt64(obj.Object, "spec", "replicas")
		return defaultOneIfOmitted(rep, hasRep)
	case kindLeaderWorkerSet:
		return lwsRDMAPodsPerGroup(obj.Object, topLabels, topAnns)
	case kindRayCluster:
		return rayClusterRDMAPods(obj.Object, topLabels, topAnns, "spec")
	case kindRayJob:
		return rayClusterRDMAPods(obj.Object, topLabels, topAnns, "spec", "rayClusterSpec")
	}
	return 0
}

func cronJobRDMAPods(root map[string]any, topLabels, topAnns map[string]string) int64 {
	effLabels := maps.Clone(topLabels)
	if jl := stringMapAt(root, "spec", "jobTemplate", "metadata", "labels"); len(jl) > 0 {
		if effLabels == nil {
			effLabels = map[string]string{}
		}
		maps.Copy(effLabels, jl)
	}
	effAnns := maps.Clone(topAnns)
	if ja := stringMapAt(root, "spec", "jobTemplate", "metadata", "annotations"); len(ja) > 0 {
		if effAnns == nil {
			effAnns = map[string]string{}
		}
		maps.Copy(effAnns, ja)
	}
	tmpl, _, _ := unstructured.NestedMap(root, "spec", "jobTemplate", "spec", "template")
	if !mapTemplateHasRDMA(tmpl, effLabels, effAnns) {
		return 0
	}
	par, hasPar := nestedInt64(root, "spec", "jobTemplate", "spec", "parallelism")
	comp, hasComp := nestedInt64(root, "spec", "jobTemplate", "spec", "completions")
	effPar := defaultOneIfOmitted(par, hasPar)
	effComp := effPar
	if hasComp {
		effComp = max(comp, 0)
	}
	return min(effPar, effComp)
}

func mpiJobRDMAPods(root map[string]any, topLabels, topAnns map[string]string) int64 {
	workerTmpl, _, _ := unstructured.NestedMap(root, "spec", "mpiReplicaSpecs", "Worker", "template")
	if !mapTemplateHasRDMA(workerTmpl, topLabels, topAnns) {
		return 0
	}
	workers, hasW := nestedInt64(root, "spec", "mpiReplicaSpecs", "Worker", "replicas")
	if !hasW || workers < 2 {
		return 0
	}
	return workers
}

func lwsRDMAPodsPerGroup(root map[string]any, topLabels, topAnns map[string]string) int64 {
	rep, hasRep := nestedInt64(root, "spec", "replicas")
	if defaultOneIfOmitted(rep, hasRep) <= 0 {
		return 0
	}
	size, hasSize := nestedInt64(root, "spec", "leaderWorkerTemplate", "size")
	effSize := defaultOneIfOmitted(size, hasSize)
	if effSize < 2 {
		return 0
	}
	workerTmpl, _, _ := unstructured.NestedMap(root, "spec", "leaderWorkerTemplate", "workerTemplate")
	workerRDMA := mapTemplateHasRDMA(workerTmpl, topLabels, topAnns)
	leaderTmpl, hasLeader, _ := unstructured.NestedMap(root, "spec", "leaderWorkerTemplate", "leaderTemplate")
	if !hasLeader || len(leaderTmpl) == 0 {
		if workerRDMA {
			return effSize
		}
		return 0
	}
	var count int64
	if mapTemplateHasRDMA(leaderTmpl, topLabels, topAnns) {
		count++
	}
	if workerRDMA {
		count += effSize - 1
	}
	return count
}

func rayClusterRDMAPods(root map[string]any, topLabels, topAnns map[string]string, prefix ...string) int64 {
	spec, found, _ := unstructured.NestedMap(root, prefix...)
	if !found {
		return 0
	}
	var total int64
	headTmpl, hasHead, _ := unstructured.NestedMap(spec, "headGroupSpec", "template")
	if hasHead && mapTemplateHasRDMA(headTmpl, topLabels, topAnns) {
		total++
	}
	workers, found, _ := unstructured.NestedSlice(spec, "workerGroupSpecs")
	if !found {
		return total
	}
	for _, item := range workers {
		wg, ok := item.(map[string]any)
		if !ok {
			continue
		}
		tmpl, _, _ := unstructured.NestedMap(wg, "template")
		if !mapTemplateHasRDMA(tmpl, topLabels, topAnns) {
			continue
		}
		rep, hasRep := nestedInt64(wg, "replicas")
		total += defaultOneIfOmitted(rep, hasRep)
	}
	return total
}

func jobSetRDMAPods(root map[string]any, topLabels, topAnns map[string]string) int64 {
	rjs, found, _ := unstructured.NestedSlice(root, "spec", "replicatedJobs")
	if !found {
		return 0
	}
	var total int64
	for _, item := range rjs {
		rj, ok := item.(map[string]any)
		if !ok {
			continue
		}
		tmpl, _, _ := unstructured.NestedMap(rj, "template", "spec", "template")
		if !mapTemplateHasRDMA(tmpl, topLabels, topAnns) {
			continue
		}
		replicas, hasRep := nestedInt64(rj, "replicas")
		par, hasPar := nestedInt64(rj, "template", "spec", "parallelism")
		effPar := defaultOneIfOmitted(par, hasPar)
		if comp, hasComp := nestedInt64(rj, "template", "spec", "completions"); hasComp {
			effPar = min(effPar, max(comp, int64(0)))
		}
		total += defaultOneIfOmitted(replicas, hasRep) * effPar
	}
	return total
}

func replicaSpecRDMAPods(root map[string]any, topLabels, topAnns map[string]string, path ...string) int64 {
	specs, found, _ := unstructured.NestedMap(root, path...)
	if !found {
		return 0
	}
	var total int64
	for _, v := range specs {
		rs, ok := v.(map[string]any)
		if !ok {
			continue
		}
		tmpl, _, _ := unstructured.NestedMap(rs, "template")
		if !mapTemplateHasRDMA(tmpl, topLabels, topAnns) {
			continue
		}
		rep, hasRep := nestedInt64(rs, "replicas")
		total += defaultOneIfOmitted(rep, hasRep)
	}
	return total
}

func nestedInt64(obj map[string]any, fields ...string) (int64, bool) {
	val, found, err := unstructured.NestedFieldNoCopy(obj, fields...)
	if err != nil || !found || val == nil {
		return 0, false
	}
	switch n := val.(type) {
	case int64:
		return n, true
	case float64:
		return int64(n), true
	case int:
		return int64(n), true
	case int32:
		return int64(n), true
	default:
		return 0, false
	}
}

func resolveTemplateRDMA(tmplLabels, tmplAnns, topLabels, topAnns map[string]string) (bool, error) {
	if tmplLabels[naming.LabelNetworkRDMA] != "" || tmplAnns[naming.LabelNetworkRDMA] != "" {
		return parseRDMARequest(tmplLabels, tmplAnns)
	}
	return parseRDMARequest(topLabels, topAnns)
}

type podTemplateEntry struct {
	path string
	tmpl map[string]any
}

// collectPodTemplates finds embedded PodTemplateSpec maps across standard and
// third-party workload specs (Job spec.template, JobSet
// replicatedJobs[*].template.spec.template, MPIJob/PyTorchJob replicaSpecs).
func collectPodTemplates(root map[string]any) []map[string]any {
	entries := collectPodTemplatesWithPaths(root)
	out := make([]map[string]any, len(entries))
	for i, e := range entries {
		out[i] = e.tmpl
	}
	return out
}

func collectPodTemplatesWithPaths(root map[string]any) []podTemplateEntry {
	spec, ok := root["spec"].(map[string]any)
	if !ok {
		return nil
	}
	var out []podTemplateEntry
	walkForPodTemplates(spec, "spec", &out)
	return out
}

func walkForPodTemplates(node any, curPath string, out *[]podTemplateEntry) {
	switch cur := node.(type) {
	case map[string]any:
		if isPodTemplate(cur) {
			*out = append(*out, podTemplateEntry{path: curPath, tmpl: cur})
			return
		}
		for _, k := range slices.Sorted(maps.Keys(cur)) {
			walkForPodTemplates(cur[k], curPath+"."+k, out)
		}
	case []any:
		for i, item := range cur {
			walkForPodTemplates(item, fmt.Sprintf("%s[%d]", curPath, i), out)
		}
	}
}

func isPodTemplate(m map[string]any) bool {
	spec, ok := m["spec"].(map[string]any)
	if !ok {
		return false
	}
	_, hasContainers := spec["containers"]
	return hasContainers
}

func stringMapAt(obj map[string]any, fields ...string) map[string]string {
	raw, found, err := unstructured.NestedStringMap(obj, fields...)
	if err != nil || !found {
		return nil
	}
	return raw
}

func setStringMapAt(obj map[string]any, val map[string]string, fields ...string) {
	_ = unstructured.SetNestedStringMap(obj, val, fields...)
}
