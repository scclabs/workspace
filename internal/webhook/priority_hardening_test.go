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
	"strings"
	"testing"

	admissionv1 "k8s.io/api/admission/v1"
	authenticationv1 "k8s.io/api/authentication/v1"
	corev1 "k8s.io/api/core/v1"
	schedulingv1 "k8s.io/api/scheduling/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/webhook/admission"

	v1 "github.com/scclabs/workspace/api/v1alpha1"
	"github.com/scclabs/workspace/internal/platformloader"
	"github.com/scclabs/workspace/pkg/naming"
	"github.com/scclabs/workspace/pkg/platform"
)

func buildPriorityHardeningTestEnv(t *testing.T, allowedPriorityClasses []string) (*PodMutator, *WorkloadMutator) {
	t.Helper()
	scheme := runtime.NewScheme()
	if err := corev1.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	if err := schedulingv1.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	if err := v1.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}

	ns := &corev1.Namespace{
		ObjectMeta: metav1.ObjectMeta{
			Name: "team-prio",
			Labels: map[string]string{
				naming.LabelWorkspace:      "team-prio",
				naming.LabelWebhookMutate:  "true",
				naming.LabelQueueManaged:   "true",
				naming.LabelKueueManaged:   "true",
				naming.LabelSecurityPolicy: "enforce",
			},
		},
	}
	ws := &v1.Workspace{
		ObjectMeta: metav1.ObjectMeta{Name: "team-prio"},
		Spec: v1.WorkspaceSpec{
			Compute: &v1.WorkspaceComputeSpec{
				DefaultQueue:           naming.OndemandQueueName,
				InstanceTypePolicy:     v1.InstanceTypePolicyOptional,
				AllowedPriorityClasses: allowedPriorityClasses,
				Reserved: &v1.WorkspaceReservedQueueSpec{
					Enabled: new(true),
					Quotas:  []v1.WorkspaceReservedQuota{{GPUModel: "h800", GPUs: 8}},
				},
				OnDemand: &v1.WorkspaceElasticQueueSpec{Enabled: new(true)},
				Spot:     &v1.WorkspaceElasticQueueSpec{Enabled: new(true)},
			},
		},
		Status: v1.WorkspaceStatus{
			LocalQueue: naming.OndemandQueueName,
		},
	}
	it := &v1.InstanceType{
		ObjectMeta: metav1.ObjectMeta{Name: "cpu-4c16g"},
		Spec: v1.InstanceTypeSpec{
			CPU:    resource.MustParse("4"),
			Memory: resource.MustParse("16Gi"),
		},
	}
	preemptLower := corev1.PreemptLowerPriority
	preemptNever := corev1.PreemptNever
	pcs := []runtime.Object{
		&schedulingv1.PriorityClass{ObjectMeta: metav1.ObjectMeta{Name: naming.PriorityServing}, Value: 10000, PreemptionPolicy: &preemptLower},
		&schedulingv1.PriorityClass{ObjectMeta: metav1.ObjectMeta{Name: naming.PriorityInteractive}, Value: 5000, PreemptionPolicy: &preemptLower},
		&schedulingv1.PriorityClass{ObjectMeta: metav1.ObjectMeta{Name: naming.PriorityBatch}, Value: 1000, PreemptionPolicy: &preemptLower},
		&schedulingv1.PriorityClass{ObjectMeta: metav1.ObjectMeta{Name: naming.PrioritySpot}, Value: -1000, PreemptionPolicy: &preemptNever},
	}
	cfgCM := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Name: platform.ConfigMapName, Namespace: platform.DefaultNamespace},
		Data: map[string]string{
			platform.ConfigKey: "integrations:\n  devbox: true\n",
		},
	}
	objs := append([]runtime.Object{ns, ws, it, cfgCM}, pcs...)
	cli := fake.NewClientBuilder().WithScheme(scheme).WithRuntimeObjects(objs...).Build()
	loader := &platformloader.Loader{Reader: cli, Namespace: platform.DefaultNamespace}
	integrations := map[string]bool{"devbox": true, "kubeflow": true}

	podMut := &PodMutator{
		Client:              cli,
		CatalogReader:       cli,
		Decoder:             admission.NewDecoder(scheme),
		Config:              loader,
		KueueEnabled:        true,
		EnabledIntegrations: integrations,
	}
	wlMut := &WorkloadMutator{
		Client:              cli,
		CatalogReader:       cli,
		Config:              loader,
		KueueEnabled:        true,
		EnabledIntegrations: integrations,
	}
	return podMut, wlMut
}

func admitPodCreate(t *testing.T, mut *PodMutator, user string, pod *corev1.Pod) admission.Response {
	t.Helper()
	raw, err := json.Marshal(pod)
	if err != nil {
		t.Fatal(err)
	}
	return mut.Handle(context.Background(), admission.Request{
		AdmissionRequest: admissionv1.AdmissionRequest{
			Operation: admissionv1.Create,
			Namespace: pod.Namespace,
			UserInfo:  authenticationv1.UserInfo{Username: user},
			Object:    runtime.RawExtension{Raw: raw},
		},
	})
}

func admitWorkloadReq(
	t *testing.T,
	mut *WorkloadMutator,
	op admissionv1.Operation,
	user string,
	obj, oldObj map[string]any,
) admission.Response {
	t.Helper()
	raw, err := json.Marshal(obj)
	if err != nil {
		t.Fatal(err)
	}
	var oldRaw []byte
	if oldObj != nil {
		oldRaw, err = json.Marshal(oldObj)
		if err != nil {
			t.Fatal(err)
		}
	}
	ns, _ := obj["metadata"].(map[string]any)["namespace"].(string)
	return mut.Handle(context.Background(), admission.Request{
		AdmissionRequest: admissionv1.AdmissionRequest{
			Operation: op,
			Namespace: ns,
			UserInfo:  authenticationv1.UserInfo{Username: user},
			Object:    runtime.RawExtension{Raw: raw},
			OldObject: runtime.RawExtension{Raw: oldRaw},
		},
	})
}

func TestPodMutatorRejectsSpoofedWorkloadPriorityClass(t *testing.T) {
	podMut, _ := buildPriorityHardeningTestEnv(t, nil)

	makePod := func(queue, wpc string) *corev1.Pod {
		labels := map[string]string{
			labelKueueQueueName: queue,
		}
		if wpc != "" {
			labels[naming.LabelKueuePriorityClass] = wpc
		}
		return &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "p-test",
				Namespace: "team-prio",
				Labels:    labels,
			},
			Spec: corev1.PodSpec{
				Containers: []corev1.Container{{Name: "app", Image: "ubuntu:24.04"}},
			},
		}
	}

	deniedCases := []struct {
		name  string
		queue string
		wpc   string
	}{
		{"ondemand spoofing ws-reserved", naming.OndemandQueueName, naming.WorkloadPriorityReserved},
		{"spot spoofing ws-ondemand", naming.SpotQueueName, naming.WorkloadPriorityOnDemand},
		{"spot spoofing ws-reserved", naming.SpotQueueName, naming.WorkloadPriorityReserved},
		{"reserved spoofing ws-ondemand", naming.ReservedQueueName, naming.WorkloadPriorityOnDemand},
		{"ondemand spoofing unknown wpc", naming.OndemandQueueName, "custom-high"},
	}
	for _, tc := range deniedCases {
		resp := admitPodCreate(t, podMut, "alice@example.com", makePod(tc.queue, tc.wpc))
		if resp.Allowed {
			t.Errorf("%s: expected denial, got allowed", tc.name)
		}
	}

	// Matching priority-class succeeds.
	if resp := admitPodCreate(t, podMut, "alice@example.com", makePod(naming.OndemandQueueName, naming.WorkloadPriorityOnDemand)); !resp.Allowed {
		t.Fatalf("expected matching ondemand/ws-ondemand pod allowed, got %+v", resp.Result)
	}
	if resp := admitPodCreate(t, podMut, "alice@example.com", makePod(naming.SpotQueueName, naming.WorkloadPrioritySpot)); !resp.Allowed {
		t.Fatalf("expected matching spot/ws-spot pod allowed, got %+v", resp.Result)
	}

	// Kueue controller is allowed even with mismatched label.
	if resp := admitPodCreate(t, podMut, "system:serviceaccount:kueue-system:controller", makePod(naming.OndemandQueueName, naming.WorkloadPriorityReserved)); !resp.Allowed {
		t.Fatalf("expected kueue-system caller allowed, got %+v", resp.Result)
	}

	// Spot Pod arriving with K8s-defaulted priority=0 and preemptionPolicy=PreemptLowerPriority
	// must be synced to ws-spot (-1000) and preemptionPolicy=Never so K8s Priority validation passes.
	preemptLower := corev1.PreemptLowerPriority
	spotDefaultedPod := makePod(naming.SpotQueueName, "")
	spotDefaultedPod.Spec.Priority = new(int32(0))
	spotDefaultedPod.Spec.PreemptionPolicy = &preemptLower
	respSpot := admitPodCreate(t, podMut, "alice@example.com", spotDefaultedPod)
	if !respSpot.Allowed {
		t.Fatalf("expected spot Pod allowed, got %+v", respSpot.Result)
	}
	var sawSpotPC, sawSpotPrio, sawPreemptNever bool
	for _, p := range respSpot.Patches {
		switch p.Path {
		case "/spec/priorityClassName":
			if p.Value == naming.PrioritySpot {
				sawSpotPC = true
			}
		case "/spec/priority":
			if fmt.Sprint(p.Value) == "-1000" {
				sawSpotPrio = true
			}
		case "/spec/preemptionPolicy":
			if p.Value == string(corev1.PreemptNever) {
				sawPreemptNever = true
			}
		}
	}
	if !sawSpotPC || !sawSpotPrio || !sawPreemptNever {
		t.Fatalf("expected spot Pod patches for ws-spot, -1000, and Never preemptionPolicy, got %+v", respSpot.Patches)
	}
}

func TestWorkloadMutatorEnforcesWorkloadPriorityClassAcrossKinds(t *testing.T) {
	_, wlMut := buildPriorityHardeningTestEnv(t, nil)

	// 1. Job in ondemand spoofing ws-reserved on top-level -> denied.
	spoofJob := map[string]any{
		"apiVersion": "batch/v1",
		"kind":       "Job",
		"metadata": map[string]any{
			"name":      "spoof-job",
			"namespace": "team-prio",
			"labels": map[string]any{
				labelKueueQueueName:            naming.OndemandQueueName,
				naming.LabelKueuePriorityClass: naming.WorkloadPriorityReserved,
			},
		},
		"spec": map[string]any{
			"template": map[string]any{
				"spec": map[string]any{
					"restartPolicy": "Never",
					"containers":    []any{map[string]any{"name": "c", "image": "ubuntu:24.04"}},
				},
			},
		},
	}
	if resp := admitWorkloadReq(t, wlMut, admissionv1.Create, "alice", spoofJob, nil); resp.Allowed {
		t.Fatal("expected ondemand Job spoofing ws-reserved to be denied")
	}
	if resp := admitWorkloadReq(t, wlMut, admissionv1.Create, "system:serviceaccount:kueue-system:controller", spoofJob, nil); !resp.Allowed {
		t.Fatalf("expected kueue-system caller allowed on Job, got %+v", resp.Result)
	}

	// 2. Job in spot spoofing ws-ondemand in pod template labels -> denied.
	spoofTmplJob := map[string]any{
		"apiVersion": "batch/v1",
		"kind":       "Job",
		"metadata": map[string]any{
			"name":      "spoof-tmpl-job",
			"namespace": "team-prio",
			"labels": map[string]any{
				labelKueueQueueName: naming.SpotQueueName,
			},
		},
		"spec": map[string]any{
			"template": map[string]any{
				"metadata": map[string]any{
					"labels": map[string]any{
						naming.LabelKueuePriorityClass: naming.WorkloadPriorityOnDemand,
					},
				},
				"spec": map[string]any{
					"restartPolicy": "Never",
					"containers":    []any{map[string]any{"name": "c", "image": "ubuntu:24.04"}},
				},
			},
		},
	}
	if resp := admitWorkloadReq(t, wlMut, admissionv1.Create, "alice", spoofTmplJob, nil); resp.Allowed {
		t.Fatal("expected spot Job spoofing ws-ondemand in pod template labels to be denied")
	}

	// 3. Deployment in ondemand omitting priority-class receives ws-ondemand on BOTH top-level and spec.template.metadata.labels.
	makeDep := func(topLabels, tmplLabels map[string]any) map[string]any {
		tmplMeta := map[string]any{}
		if tmplLabels != nil {
			tmplMeta["labels"] = tmplLabels
		}
		return map[string]any{
			"apiVersion": "apps/v1",
			"kind":       "Deployment",
			"metadata": map[string]any{
				"name":      "dep-wpc",
				"namespace": "team-prio",
				"labels":    topLabels,
			},
			"spec": map[string]any{
				"template": map[string]any{
					"metadata": tmplMeta,
					"spec": map[string]any{
						"containers": []any{map[string]any{"name": "app", "image": "ubuntu:24.04"}},
					},
				},
			},
		}
	}
	depCreate := makeDep(map[string]any{labelKueueQueueName: naming.OndemandQueueName}, map[string]any{"app": "web"})
	respDep := admitWorkloadReq(t, wlMut, admissionv1.Create, "alice", depCreate, nil)
	if !respDep.Allowed {
		t.Fatalf("expected valid Deployment allowed, got %+v", respDep.Result)
	}
	var sawTopWPC, sawTmplWPC bool
	for _, p := range respDep.Patches {
		v := fmt.Sprint(p.Value)
		if (p.Path == "/metadata/labels/kueue.x-k8s.io~1priority-class" && v == naming.WorkloadPriorityOnDemand) ||
			(p.Path == "/metadata/labels" && strings.Contains(v, naming.LabelKueuePriorityClass+":"+naming.WorkloadPriorityOnDemand)) {
			sawTopWPC = true
		}
		if (p.Path == "/spec/template/metadata/labels/kueue.x-k8s.io~1priority-class" && v == naming.WorkloadPriorityOnDemand) ||
			(p.Path == "/spec/template/metadata/labels" && strings.Contains(v, naming.LabelKueuePriorityClass+":"+naming.WorkloadPriorityOnDemand)) {
			sawTmplWPC = true
		}
	}
	if !sawTopWPC || !sawTmplWPC {
		t.Fatalf("expected Deployment to get ws-ondemand on both top-level and pod template, patches=%+v", respDep.Patches)
	}

	// 4. Deployment with spoofed ws-reserved in spec.template.metadata.labels -> denied.
	depSpoofTmpl := makeDep(
		map[string]any{labelKueueQueueName: naming.OndemandQueueName},
		map[string]any{"app": "web", naming.LabelKueuePriorityClass: naming.WorkloadPriorityReserved},
	)
	if resp := admitWorkloadReq(t, wlMut, admissionv1.Create, "alice", depSpoofTmpl, nil); resp.Allowed {
		t.Fatal("expected Deployment spoofing ws-reserved in pod template to be denied")
	}

	// 5. Deployment UPDATE escalating to ws-reserved -> denied; UPDATE omitting priority-class -> re-injected (never stripped).
	oldDep := makeDep(
		map[string]any{labelKueueQueueName: naming.OndemandQueueName, naming.LabelKueuePriorityClass: naming.WorkloadPriorityOnDemand},
		map[string]any{"app": "web", labelKueueQueueName: naming.OndemandQueueName, naming.LabelKueuePriorityClass: naming.WorkloadPriorityOnDemand},
	)
	escalateDep := makeDep(
		map[string]any{labelKueueQueueName: naming.OndemandQueueName, naming.LabelKueuePriorityClass: naming.WorkloadPriorityReserved},
		map[string]any{"app": "web", labelKueueQueueName: naming.OndemandQueueName, naming.LabelKueuePriorityClass: naming.WorkloadPriorityOnDemand},
	)
	if resp := admitWorkloadReq(t, wlMut, admissionv1.Update, "alice", escalateDep, oldDep); resp.Allowed {
		t.Fatal("expected Deployment UPDATE escalating to ws-reserved to be denied")
	}
	strippedDep := makeDep(
		map[string]any{labelKueueQueueName: naming.OndemandQueueName},
		map[string]any{"app": "web", labelKueueQueueName: naming.OndemandQueueName},
	)
	respStrip := admitWorkloadReq(t, wlMut, admissionv1.Update, "alice", strippedDep, oldDep)
	if !respStrip.Allowed {
		t.Fatalf("expected Deployment UPDATE omitting priority-class to be re-aligned, got %+v", respStrip.Result)
	}
	var sawReinjectedTop, sawReinjectedTmpl bool
	for _, p := range respStrip.Patches {
		v := fmt.Sprint(p.Value)
		if p.Path == "/metadata/labels/kueue.x-k8s.io~1priority-class" && v == naming.WorkloadPriorityOnDemand {
			sawReinjectedTop = true
		}
		if p.Path == "/spec/template/metadata/labels/kueue.x-k8s.io~1priority-class" && v == naming.WorkloadPriorityOnDemand {
			sawReinjectedTmpl = true
		}
	}
	if !sawReinjectedTop || !sawReinjectedTmpl {
		t.Fatalf("expected UPDATE to re-inject ws-ondemand on top and template, patches=%+v", respStrip.Patches)
	}

	// 6. CronJob spoofing ws-reserved in spec.jobTemplate.metadata.labels -> denied.
	spoofCron := map[string]any{
		"apiVersion": "batch/v1",
		"kind":       "CronJob",
		"metadata": map[string]any{
			"name":      "spoof-cron",
			"namespace": "team-prio",
			"labels":    map[string]any{labelKueueQueueName: naming.OndemandQueueName},
		},
		"spec": map[string]any{
			"schedule": "*/5 * * * *",
			"jobTemplate": map[string]any{
				"metadata": map[string]any{
					"labels": map[string]any{
						labelKueueQueueName:            naming.OndemandQueueName,
						naming.LabelKueuePriorityClass: naming.WorkloadPriorityReserved,
					},
				},
				"spec": map[string]any{
					"template": map[string]any{
						"spec": map[string]any{
							"restartPolicy": "Never",
							"containers":    []any{map[string]any{"name": "c", "image": "ubuntu:24.04"}},
						},
					},
				},
			},
		},
	}
	if resp := admitWorkloadReq(t, wlMut, admissionv1.Create, "alice", spoofCron, nil); resp.Allowed {
		t.Fatal("expected CronJob spoofing ws-reserved in jobTemplate to be denied")
	}

	// 7. TrainJob spoofing ws-reserved in podTemplateOverrides -> denied.
	spoofTJ := map[string]any{
		"apiVersion": "trainer.kubeflow.org/v1alpha1",
		"kind":       "TrainJob",
		"metadata": map[string]any{
			"name":      "spoof-tj",
			"namespace": "team-prio",
			"labels":    map[string]any{labelKueueQueueName: naming.OndemandQueueName},
		},
		"spec": map[string]any{
			"podTemplateOverrides": []any{
				map[string]any{
					"metadata": map[string]any{
						"labels": map[string]any{naming.LabelKueuePriorityClass: naming.WorkloadPriorityReserved},
					},
				},
			},
		},
	}
	if resp := admitWorkloadReq(t, wlMut, admissionv1.Create, "alice", spoofTJ, nil); resp.Allowed {
		t.Fatal("expected TrainJob spoofing ws-reserved in podTemplateOverrides to be denied")
	}

	// 8. DevBox spoofing ws-reserved on ondemand -> denied; kueue.x-k8s.io/* in DevBox annotations -> denied.
	spoofDevBox := map[string]any{
		"apiVersion": "devbox.scclabs.dev/v1alpha1",
		"kind":       "DevBox",
		"metadata": map[string]any{
			"name":      "spoof-db",
			"namespace": "team-prio",
			"labels": map[string]any{
				labelKueueQueueName:            naming.OndemandQueueName,
				naming.LabelKueuePriorityClass: naming.WorkloadPriorityReserved,
			},
		},
		"spec": map[string]any{"image": "ubuntu:24.04"},
	}
	if resp := admitWorkloadReq(t, wlMut, admissionv1.Create, "alice", spoofDevBox, nil); resp.Allowed {
		t.Fatal("expected DevBox spoofing ws-reserved on ondemand to be denied")
	}
	annDevBox := map[string]any{
		"apiVersion": "devbox.scclabs.dev/v1alpha1",
		"kind":       "DevBox",
		"metadata": map[string]any{
			"name":        "ann-db",
			"namespace":   "team-prio",
			"labels":      map[string]any{labelKueueQueueName: naming.OndemandQueueName},
			"annotations": map[string]any{naming.LabelKueuePriorityClass: naming.WorkloadPriorityOnDemand},
		},
		"spec": map[string]any{"image": "ubuntu:24.04"},
	}
	if resp := admitWorkloadReq(t, wlMut, admissionv1.Create, "alice", annDevBox, nil); resp.Allowed {
		t.Fatal("expected DevBox carrying kueue.x-k8s.io/priority-class in annotations to be denied")
	}
}

func TestWorkspaceAllowedPriorityClassesEnforcement(t *testing.T) {
	podMut, wlMut := buildPriorityHardeningTestEnv(t, []string{naming.PriorityBatch, naming.PrioritySpot})

	// 1. Pod requesting ws-serving when Workspace only allows [ws-batch, ws-spot] -> denied.
	servingPod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "p-serving",
			Namespace: "team-prio",
			Labels:    map[string]string{labelKueueQueueName: naming.OndemandQueueName},
		},
		Spec: corev1.PodSpec{
			PriorityClassName: naming.PriorityServing,
			Containers:        []corev1.Container{{Name: "app", Image: "ubuntu:24.04"}},
		},
	}
	if resp := admitPodCreate(t, podMut, "alice", servingPod); resp.Allowed {
		t.Fatal("expected Pod with ws-serving denied by Workspace allowedPriorityClasses")
	}

	// 2. Pod requesting ws-batch -> allowed.
	batchPod := servingPod.DeepCopy()
	batchPod.Spec.PriorityClassName = naming.PriorityBatch
	if resp := admitPodCreate(t, podMut, "alice", batchPod); !resp.Allowed {
		t.Fatalf("expected Pod with ws-batch allowed, got %+v", resp.Result)
	}

	// 3. DevBox-owned Pod omitting priorityClassName falls back from ws-interactive to ws-batch (and syncs priority=1000).
	devBoxPod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "db-pod",
			Namespace: "team-prio",
			Labels:    map[string]string{labelKueueQueueName: naming.OndemandQueueName},
			OwnerReferences: []metav1.OwnerReference{{
				APIVersion: "devbox.scclabs.dev/v1alpha1",
				Kind:       "DevBox",
				Name:       "box-1",
				UID:        types.UID("db-uid-1"),
				Controller: new(true),
			}},
		},
		Spec: corev1.PodSpec{
			Priority:   new(int32(0)),
			Containers: []corev1.Container{{Name: "devbox", Image: "ubuntu:24.04"}},
		},
	}
	respDBPod := admitPodCreate(t, podMut, "system:serviceaccount:devbox-system:controller", devBoxPod)
	if !respDBPod.Allowed {
		t.Fatalf("expected DevBox Pod allowed with fallback priority, got %+v", respDBPod.Result)
	}
	var sawBatchPrio, sawVal1000 bool
	for _, p := range respDBPod.Patches {
		if p.Path == "/spec/priorityClassName" && p.Value == naming.PriorityBatch {
			sawBatchPrio = true
		}
		if p.Path == "/spec/priority" && fmt.Sprint(p.Value) == "1000" {
			sawVal1000 = true
		}
	}
	if !sawBatchPrio || !sawVal1000 {
		t.Fatalf("expected DevBox Pod fallback to ws-batch (1000), got patches=%+v", respDBPod.Patches)
	}

	// 4. DevBox CR requesting ws-serving -> denied.
	servingDevBox := map[string]any{
		"apiVersion": "devbox.scclabs.dev/v1alpha1",
		"kind":       "DevBox",
		"metadata": map[string]any{
			"name":      "db-serving",
			"namespace": "team-prio",
			"labels":    map[string]any{labelKueueQueueName: naming.OndemandQueueName},
		},
		"spec": map[string]any{
			"image":             "ubuntu:24.04",
			"priorityClassName": naming.PriorityServing,
		},
	}
	if resp := admitWorkloadReq(t, wlMut, admissionv1.Create, "alice", servingDevBox, nil); resp.Allowed {
		t.Fatal("expected DevBox with ws-serving denied by Workspace allowedPriorityClasses")
	}

	// 5. Job requesting ws-serving -> denied.
	servingJob := map[string]any{
		"apiVersion": "batch/v1",
		"kind":       "Job",
		"metadata": map[string]any{
			"name":      "job-serving",
			"namespace": "team-prio",
			"labels":    map[string]any{labelKueueQueueName: naming.OndemandQueueName},
		},
		"spec": map[string]any{
			"template": map[string]any{
				"spec": map[string]any{
					"restartPolicy":     "Never",
					"priorityClassName": naming.PriorityServing,
					"containers":        []any{map[string]any{"name": "c", "image": "ubuntu:24.04"}},
				},
			},
		},
	}
	if resp := admitWorkloadReq(t, wlMut, admissionv1.Create, "alice", servingJob, nil); resp.Allowed {
		t.Fatal("expected Job with ws-serving denied by Workspace allowedPriorityClasses")
	}

	// 6. Workspace allowing only [ws-batch] denies spot Pod (ws-spot not allowed).
	podMutNoSpot, _ := buildPriorityHardeningTestEnv(t, []string{naming.PriorityBatch})
	spotPod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "p-spot-blocked",
			Namespace: "team-prio",
			Labels:    map[string]string{labelKueueQueueName: naming.SpotQueueName},
		},
		Spec: corev1.PodSpec{
			Containers: []corev1.Container{{Name: "app", Image: "ubuntu:24.04"}},
		},
	}
	if resp := admitPodCreate(t, podMutNoSpot, "alice", spotPod); resp.Allowed {
		t.Fatal("expected spot Pod denied when ws-spot is excluded from Workspace allowedPriorityClasses")
	}
}

func TestEnabledQueueNameEnforcement(t *testing.T) {
	s := testScheme(t)
	ns := &corev1.Namespace{
		ObjectMeta: metav1.ObjectMeta{
			Name: "team-queues",
			Labels: map[string]string{
				naming.LabelWorkspace:          "team-queues",
				naming.LabelInstanceTypePolicy: string(v1.InstanceTypePolicyOptional),
				naming.LabelQueueManaged:       "true",
			},
		},
	}
	// Workspace enables ondemand + spot only; reserved is explicitly disabled.
	ws := &v1.Workspace{
		ObjectMeta: metav1.ObjectMeta{Name: "team-queues"},
		Spec: v1.WorkspaceSpec{
			Compute: &v1.WorkspaceComputeSpec{
				InstanceTypePolicy: v1.InstanceTypePolicyOptional,
				DefaultQueue:       naming.OndemandQueueName,
				Reserved:           &v1.WorkspaceReservedQueueSpec{Enabled: new(false)},
				OnDemand:           &v1.WorkspaceElasticQueueSpec{Enabled: new(true)},
				Spot:               &v1.WorkspaceElasticQueueSpec{Enabled: new(true)},
			},
		},
	}
	c := fake.NewClientBuilder().WithScheme(s).WithObjects(ns, ws).Build()
	cfg := newPlatformLoaderForTest(t, s, "integrations:\n  devbox: true\n")
	podMut := &PodMutator{
		Client:              c,
		CatalogReader:       c,
		Decoder:             admission.NewDecoder(s),
		Config:              cfg,
		KueueEnabled:        true,
		EnabledIntegrations: map[string]bool{"devbox": true},
	}
	wlMut := &WorkloadMutator{
		Client:              c,
		CatalogReader:       c,
		Config:              cfg,
		KueueEnabled:        true,
		EnabledIntegrations: map[string]bool{"devbox": true},
	}

	makeDevBox := func(queue string) map[string]any {
		return map[string]any{
			"apiVersion": "devbox.scclabs.dev/v1alpha1",
			"kind":       "DevBox",
			"metadata": map[string]any{
				"name":      "db-q",
				"namespace": "team-queues",
				"labels":    map[string]any{labelKueueQueueName: queue},
			},
			"spec": map[string]any{"image": "ubuntu:24.04"},
		}
	}

	// 1. Disabled queue ("reserved") and nonexistent queue ("bogus") on DevBox CREATE -> denied.
	for _, badQ := range []string{naming.ReservedQueueName, "nonexistent-q"} {
		resp := admitWorkloadReq(t, wlMut, admissionv1.Create, "alice", makeDevBox(badQ), nil)
		if resp.Allowed {
			t.Fatalf("expected DevBox targeting %q to be denied", badQ)
		}
		if resp.Result == nil || !strings.Contains(resp.Result.Message, "is not enabled in this Workspace") {
			t.Fatalf("unexpected denial message for %q: %+v", badQ, resp.Result)
		}
	}

	// 2. Enabled queues ("ondemand", "spot") on DevBox CREATE -> allowed.
	for _, goodQ := range []string{naming.OndemandQueueName, naming.SpotQueueName} {
		resp := admitWorkloadReq(t, wlMut, admissionv1.Create, "alice", makeDevBox(goodQ), nil)
		if !resp.Allowed {
			t.Fatalf("expected DevBox targeting enabled queue %q to be allowed, got %+v", goodQ, resp.Result)
		}
	}

	// 3. Existing DevBox with unchanged disabled queue on UPDATE remains editable (e.g. stop).
	existingReserved := makeDevBox(naming.ReservedQueueName)
	if resp := admitWorkloadReq(t, wlMut, admissionv1.Update, "alice", existingReserved, existingReserved); !resp.Allowed {
		t.Fatalf("expected UPDATE keeping existing disabled queue to be allowed, got %+v", resp.Result)
	}

	// 4. Standalone Pod targeting disabled or nonexistent queue -> denied; enabled queue -> allowed.
	for _, badQ := range []string{naming.ReservedQueueName, "nonexistent-q"} {
		p := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "p-badq",
				Namespace: "team-queues",
				Labels:    map[string]string{labelKueueQueueName: badQ},
			},
			Spec: corev1.PodSpec{Containers: []corev1.Container{{Name: "app", Image: "ubuntu:24.04"}}},
		}
		if resp := admitPodCreate(t, podMut, "alice", p); resp.Allowed {
			t.Fatalf("expected standalone Pod targeting %q to be denied", badQ)
		}
	}
	goodPod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "p-goodq",
			Namespace: "team-queues",
			Labels:    map[string]string{labelKueueQueueName: naming.SpotQueueName},
		},
		Spec: corev1.PodSpec{Containers: []corev1.Container{{Name: "app", Image: "ubuntu:24.04"}}},
	}
	if resp := admitPodCreate(t, podMut, "alice", goodPod); !resp.Allowed {
		t.Fatalf("expected standalone Pod targeting enabled spot queue to be allowed, got %+v", resp.Result)
	}
}
