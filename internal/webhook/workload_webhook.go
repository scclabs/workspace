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
	"net/http"

	corev1 "k8s.io/api/core/v1"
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
	"system:serviceaccount:kueue-system:",
	"system:serviceaccount:agent-sandbox-system:",
}

// WorkloadMutator injects the Workspace default Kueue queue onto root workloads
// (Job, JobSet, MPIJob, PyTorchJob, TrainJob, DevBox), pre-populates
// InstanceType resources on embedded PodTemplates (or TrainJob
// spec.trainer.resourcesPerNode), and validates multi-node RDMA and PodSpec
// safety constraints on tenant-submitted workloads.
type WorkloadMutator struct {
	Client client.Reader
	// Config optionally provides platform-wide Optional-mode resource guardrails.
	Config *platform.Loader
	// TrustedSAPrefixes optionally overrides the controller ServiceAccount
	// prefixes exempted from tenant PodSpec privilege checks.
	TrustedSAPrefixes []string
}

// Handle processes top-level workload CREATE and UPDATE admission requests.
func (m *WorkloadMutator) Handle(ctx context.Context, req admission.Request) admission.Response {
	obj := &unstructured.Unstructured{}
	if err := json.Unmarshal(req.Object.Raw, &obj.Object); err != nil {
		return admission.Errored(http.StatusBadRequest, err)
	}
	if obj.GetDeletionTimestamp() != nil {
		return admission.Allowed("deleting workload is exempt")
	}

	ws, skip, err := lookupWorkspaceForAdmission(ctx, m.Client, req.Namespace)
	if err != nil {
		return admission.Errored(http.StatusInternalServerError, err)
	}
	if skip {
		return admission.Allowed("namespace is not a managed workspace workload namespace")
	}

	changed := false
	hasParent := hasParentWorkloadOwner(obj.GetOwnerReferences())
	// Only stamp kueue.x-k8s.io/queue-name on root workloads; child JobSets of
	// TrainJobs and child Jobs of JobSets inherit admission from their parent.
	if !hasParent {
		if ensureTopLevelQueueLabel(obj, workspaceDefaultQueue(ws)) {
			changed = true
		}
	}

	defaultIT := ""
	if ws != nil && ws.Spec.Compute != nil {
		defaultIT = ws.Spec.Compute.DefaultInstanceType
	}
	optionalIT := isOptionalInstanceType(ws)

	mutated, anyRDMA, err := m.applyWorkloadInstanceType(ctx, obj, req.UserInfo.Username, defaultIT, optionalIT)
	if err != nil {
		return admission.Denied(err.Error())
	}
	if mutated {
		changed = true
	}

	if (!hasParent || obj.GetKind() == kindJobSet) && anyRDMA {
		if err := validateMultinodeRDMAWorkload(obj); err != nil {
			return admission.Denied(err.Error())
		}
	}

	if !changed {
		return admission.Allowed("no workload mutation needed")
	}
	return marshalPatch(req, obj.Object)
}

func (m *WorkloadMutator) isTrustedCaller(username string) bool {
	return isTrustedCallerWithPrefixes(username, m.TrustedSAPrefixes)
}

func (m *WorkloadMutator) applyWorkloadInstanceType(
	ctx context.Context,
	obj *unstructured.Unstructured,
	caller string,
	defaultIT string,
	optionalIT bool,
) (bool, bool, error) {
	trusted := m.isTrustedCaller(caller)
	topLabels := obj.GetLabels()
	topAnns := obj.GetAnnotations()
	if topLabels[labelWorkloadRole] == workloadRoleHelper {
		if !trusted {
			return false, false, fmt.Errorf("label %s=%s is reserved for platform controllers", labelWorkloadRole, workloadRoleHelper)
		}
		return false, false, nil
	}

	topRDMA, err := parseRDMARequest(topLabels, topAnns)
	if err != nil {
		return false, false, err
	}

	if obj.GetKind() == kindTrainJob {
		if !trusted {
			if oErr := validateTrainJobOverrides(obj.Object); oErr != nil {
				return false, false, oErr
			}
		}
		mutated, rdma, tErr := m.mutateTrainJob(ctx, obj, topLabels, topAnns, defaultIT, optionalIT, trusted)
		return mutated, rdma || topRDMA, tErr
	}

	templates := collectPodTemplates(obj.Object)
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
	for _, tmpl := range templates {
		mutated, tmplRDMA, mErr := m.mutatePodTemplate(ctx, tmpl, topLabels, topAnns, defaultIT, optionalIT, trusted)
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
				return false, false, fmt.Errorf("TrainJob must specify %s in labels or annotations", naming.LabelInstanceType)
			}
			return false, rdmaRequested, nil
		}
		return m.validateOptionalTrainJob(ctx, obj, rdmaRequested)
	}

	it, rdmaRequested, err := m.resolveAndValidateInstanceType(ctx, itName, topLabels, topAnns, topLabels, topAnns)
	if err != nil {
		return false, false, err
	}

	if topLabels == nil {
		topLabels = map[string]string{}
	}
	if topLabels[naming.LabelInstanceType] == "" {
		topLabels[naming.LabelInstanceType] = itName
	}
	obj.SetLabels(topLabels)

	res, _, err := decodeTrainJobResourcesPerNode(obj.Object)
	if err != nil {
		return false, false, err
	}
	overwriteFlavorResources(&res, instancetype.ResourceList(&it.Spec), it.Spec.GPU > 0)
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
) (*v1.InstanceType, bool, error) {
	it := &v1.InstanceType{}
	if err := m.Client.Get(ctx, types.NamespacedName{Name: itName}, it); err != nil {
		return nil, false, fmt.Errorf("instance type %q not found: %w", itName, err)
	}
	rdmaRequested, err := resolveTemplateRDMA(tmplLabels, tmplAnns, topLabels, topAnns)
	if err != nil {
		return nil, false, err
	}
	if rdmaRequested && it.Spec.RDMA == nil {
		return nil, false, fmt.Errorf(
			"instance type %q does not support RDMA; only full-node RDMA instance types may set %s=true",
			itName, naming.LabelNetworkRDMA,
		)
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

func validateTrainJobOverrides(root map[string]any) error {
	overrides, found, err := unstructured.NestedSlice(root, "spec", "podTemplateOverrides")
	if err != nil {
		return fmt.Errorf("read spec.podTemplateOverrides: %w", err)
	}
	if !found {
		return nil
	}
	for _, item := range overrides {
		ov, ok := item.(map[string]any)
		if !ok {
			continue
		}
		ovLabels := stringMapAt(ov, "metadata", "labels")
		ovAnns := stringMapAt(ov, "metadata", "annotations")
		if ovLabels[labelWorkloadRole] == workloadRoleHelper {
			return fmt.Errorf("label %s=%s is reserved for platform controllers", labelWorkloadRole, workloadRoleHelper)
		}
		if ovLabels[naming.LabelNetworkRDMA] != "" || ovAnns[naming.LabelNetworkRDMA] != "" {
			return fmt.Errorf("%s on TrainJob must be set on top-level metadata, not spec.podTemplateOverrides", naming.LabelNetworkRDMA)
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
		if err := validateTenantPodTemplateSpec(&ps); err != nil {
			return err
		}
	}
	return nil
}

func (m *WorkloadMutator) validateOptionalTrainJob(
	ctx context.Context,
	obj *unstructured.Unstructured,
	rdmaRequested bool,
) (bool, bool, error) {
	res, found, err := decodeTrainJobResourcesPerNode(obj.Object)
	if err != nil {
		return false, false, err
	}
	if !found {
		if rdmaRequested {
			return false, false, fmt.Errorf(
				"%s=true on Optional TrainJob without InstanceType requires explicit spec.trainer.resourcesPerNode",
				naming.LabelNetworkRDMA,
			)
		}
		return false, false, nil
	}
	cfg, err := loadPlatformConfig(ctx, m.Config)
	if err != nil {
		return false, false, err
	}
	ps := &corev1.PodSpec{Containers: []corev1.Container{{Name: "trainer", Resources: res}}}
	changed, err := applyOptionalNativePodSpec(ctx, m.Client, ps, nil, rdmaRequested, false, cfg)
	if err != nil {
		return false, false, err
	}
	if !changed {
		return false, rdmaRequested, nil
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

func (m *WorkloadMutator) mutatePodTemplate(
	ctx context.Context,
	tmpl map[string]any,
	topLabels, topAnns map[string]string,
	defaultIT string,
	optionalIT bool,
	trustedCaller bool,
) (bool, bool, error) {
	tmplLabels := stringMapAt(tmpl, "metadata", "labels")
	tmplAnns := stringMapAt(tmpl, "metadata", "annotations")
	if tmplLabels[labelWorkloadRole] == workloadRoleHelper {
		if !trustedCaller {
			return false, false, fmt.Errorf("label %s=%s is reserved for platform controllers", labelWorkloadRole, workloadRoleHelper)
		}
		return false, false, nil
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
		if err := validateTenantPodTemplateSpec(&podSpec); err != nil {
			return false, false, err
		}
	}

	itName := instanceTypeFromMeta(tmplLabels, tmplAnns)
	if itName == "" {
		itName = instanceTypeFromMeta(topLabels, topAnns)
	}
	if itName == "" {
		itName = defaultIT
	}
	if itName == "" {
		return m.mutatePodTemplateWithoutInstanceType(ctx, tmpl, &podSpec, tmplLabels, tmplAnns, rdmaRequested, optionalIT, trustedCaller)
	}

	it, rdmaRequested, err := m.resolveAndValidateInstanceType(ctx, itName, tmplLabels, tmplAnns, topLabels, topAnns)
	if err != nil {
		return false, false, err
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

	// Defer hostNetwork injection to PodMutator so direct user-authored
	// spec.hostNetwork=true on workload templates is always rejected.
	applyInstanceTypeToPodSpec(&podSpec, &tmplAnns, it, rdmaRequested, false)

	if len(tmplAnns) > 0 {
		setStringMapAt(tmpl, tmplAnns, "metadata", "annotations")
	}
	mutatedSpecBytes, err := json.Marshal(&podSpec)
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

func (m *WorkloadMutator) mutatePodTemplateWithoutInstanceType(
	ctx context.Context,
	tmpl map[string]any,
	podSpec *corev1.PodSpec,
	tmplLabels, tmplAnns map[string]string,
	rdmaRequested bool,
	optionalIT bool,
	trustedCaller bool,
) (bool, bool, error) {
	if !optionalIT {
		if !trustedCaller {
			return false, false, fmt.Errorf("workload must specify %s in labels or annotations", naming.LabelInstanceType)
		}
		return false, rdmaRequested, nil
	}
	cfg, err := loadPlatformConfig(ctx, m.Config)
	if err != nil {
		return false, false, err
	}
	optChanged, err := applyOptionalNativePodSpec(ctx, m.Client, podSpec, &tmplAnns, rdmaRequested, false, cfg)
	if err != nil {
		return false, false, err
	}
	labelChanged := false
	if rdmaRequested && tmplLabels[naming.LabelNetworkRDMA] == "" {
		if tmplLabels == nil {
			tmplLabels = map[string]string{}
		}
		tmplLabels[naming.LabelNetworkRDMA] = valueTrue
		setStringMapAt(tmpl, tmplLabels, "metadata", "labels")
		labelChanged = true
	}
	if !optChanged && !labelChanged {
		return false, rdmaRequested, nil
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

func validateTenantPodTemplateSpec(ps *corev1.PodSpec) error {
	if ps.HostNetwork {
		return fmt.Errorf("spec.hostNetwork cannot be set directly on workloads; enable RDMA via %s=true on a multi-node workload", naming.LabelNetworkRDMA)
	}
	if ps.HostPID || ps.HostIPC || (ps.HostUsers != nil && !*ps.HostUsers) {
		return fmt.Errorf("hostPID, hostIPC, and hostUsers=false are forbidden in Workspace namespaces")
	}
	for i := range ps.Volumes {
		if ps.Volumes[i].HostPath != nil {
			return fmt.Errorf("hostPath volume %q is forbidden in Workspace namespaces", ps.Volumes[i].Name)
		}
	}
	for _, c := range append(ps.InitContainers, ps.Containers...) {
		if err := validateTenantContainer(&c); err != nil {
			return err
		}
	}
	return nil
}

func validateTenantContainer(c *corev1.Container) error {
	for i := range c.Ports {
		if c.Ports[i].HostPort != 0 {
			return fmt.Errorf("container %q: hostPort is forbidden in Workspace namespaces", c.Name)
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
	if sc.Capabilities != nil {
		for _, capName := range sc.Capabilities.Add {
			if capName != "IPC_LOCK" {
				return fmt.Errorf("container %q: capability %q is forbidden; only IPC_LOCK is allowed", c.Name, capName)
			}
		}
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
	case kindTrainJob:
		if !templateHasRDMA(nil, topLabels, topAnns) {
			return 0
		}
		numNodes, hasNodes := nestedInt64(obj.Object, "spec", "trainer", "numNodes")
		return defaultOneIfOmitted(numNodes, hasNodes)
	case kindJobSet:
		return jobSetRDMAPods(obj.Object, topLabels, topAnns)
	case "MPIJob":
		return mpiJobRDMAPods(obj.Object, topLabels, topAnns)
	case "PyTorchJob":
		return replicaSpecRDMAPods(obj.Object, topLabels, topAnns, "spec", "pytorchReplicaSpecs")
	case "TFJob":
		return replicaSpecRDMAPods(obj.Object, topLabels, topAnns, "spec", "tfReplicaSpecs")
	case "PaddleJob":
		return replicaSpecRDMAPods(obj.Object, topLabels, topAnns, "spec", "paddleReplicaSpecs")
	case "XGBoostJob":
		return replicaSpecRDMAPods(obj.Object, topLabels, topAnns, "spec", "xgboostReplicaSpecs")
	case "JAXJob":
		return replicaSpecRDMAPods(obj.Object, topLabels, topAnns, "spec", "jaxReplicaSpecs")
	case kindLeaderWorkerSet:
		return lwsRDMAPodsPerGroup(obj.Object, topLabels, topAnns)
	case "RayCluster":
		return rayClusterRDMAPods(obj.Object, topLabels, topAnns, "spec")
	case "RayJob":
		return rayClusterRDMAPods(obj.Object, topLabels, topAnns, "spec", "rayClusterSpec")
	}
	return 0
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
		total += defaultOneIfOmitted(replicas, hasRep) * defaultOneIfOmitted(par, hasPar)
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

// collectPodTemplates finds embedded PodTemplateSpec maps across standard and
// third-party workload specs (Job spec.template, JobSet
// replicatedJobs[*].template.spec.template, MPIJob/PyTorchJob replicaSpecs).
func collectPodTemplates(root map[string]any) []map[string]any {
	spec, ok := root["spec"].(map[string]any)
	if !ok {
		return nil
	}
	var out []map[string]any
	walkForPodTemplates(spec, &out)
	return out
}

func walkForPodTemplates(node any, out *[]map[string]any) {
	switch cur := node.(type) {
	case map[string]any:
		if isPodTemplate(cur) {
			*out = append(*out, cur)
			return
		}
		for _, v := range cur {
			walkForPodTemplates(v, out)
		}
	case []any:
		for _, item := range cur {
			walkForPodTemplates(item, out)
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
