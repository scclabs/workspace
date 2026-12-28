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
	"strings"
	"testing"

	admissionv1 "k8s.io/api/admission/v1"
	appsv1 "k8s.io/api/apps/v1"
	authnv1 "k8s.io/api/authentication/v1"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	storagev1 "k8s.io/api/storage/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/webhook/admission"

	v1 "github.com/scclabs/workspace/api/v1alpha1"
	"github.com/scclabs/workspace/pkg/naming"
)

func TestDeepAudit_C02_OptionalRDMAIdempotency(t *testing.T) {
	// C-02: Optional-mode RDMA must allow platform-configured RDMA resource on containers[0]
	// during Kueue reinvocation / UPDATE / child Pod creation while rejecting MIG everywhere
	// and rejecting RDMA on non-primary containers or unconfigured RDMA resource names.
	pod := &corev1.Pod{
		Spec: corev1.PodSpec{
			Containers: []corev1.Container{
				{
					Name:  "trainer",
					Image: "nvcr.io/nvidia/pytorch:24.07",
					Resources: corev1.ResourceRequirements{
						Requests: corev1.ResourceList{"rdma/hca": resource.MustParse("1")},
						Limits:   corev1.ResourceList{"rdma/hca": resource.MustParse("1")},
					},
				},
				{Name: "sidecar", Image: "busybox:1.36"},
			},
		},
	}
	allowedRDMA := corev1.ResourceList{"rdma/hca": resource.MustParse("1")}
	if err := rejectOptionalUnauthorizedDevicesForRDMA(&pod.Spec, allowedRDMA); err != nil {
		t.Fatalf("expected Optional-mode RDMA idempotency on containers[0] to pass, got %v", err)
	}

	// Non-primary container carrying rdma/hca must still be denied.
	badSidecar := pod.DeepCopy()
	badSidecar.Spec.Containers[1].Resources.Limits = corev1.ResourceList{"rdma/hca": resource.MustParse("1")}
	if err := rejectOptionalUnauthorizedDevicesForRDMA(&badSidecar.Spec, allowedRDMA); err == nil {
		t.Fatal("expected RDMA on sidecar container to be rejected")
	}

	// Unconfigured RDMA device name on containers[0] must be denied once matched IT RDMA resources are enforced.
	badDev := pod.DeepCopy()
	badDev.Spec.Containers[0].Resources.Limits["rdma/other"] = resource.MustParse("1")
	if err := rejectUnauthorizedPrimaryRDMAResources(&badDev.Spec, allowedRDMA, allowedRDMA); err == nil {
		t.Fatal("expected unconfigured RDMA resource rdma/other on containers[0] to be rejected")
	}

	// MIG resource on containers[0] must remain rejected even when RDMA is allowed.
	badMIG := pod.DeepCopy()
	badMIG.Spec.Containers[0].Resources.Limits["nvidia.com/mig-1g.5gb"] = resource.MustParse("1")
	if err := rejectOptionalUnauthorizedDevicesForRDMA(&badMIG.Spec, allowedRDMA); err == nil {
		t.Fatal("expected MIG resource in Optional mode to be rejected")
	}
}

func TestDeepAudit_C03_H03_H04_H05_KueueVerificationHardening(t *testing.T) {
	s := testScheme(t)
	ns := &corev1.Namespace{
		ObjectMeta: metav1.ObjectMeta{
			Name: "team-audit",
			Labels: map[string]string{
				naming.LabelWorkspace:          "team-audit",
				naming.LabelInstanceTypePolicy: string(v1.InstanceTypePolicyStrict),
			},
		},
	}
	ws := &v1.Workspace{
		ObjectMeta: metav1.ObjectMeta{Name: "team-audit"},
		Spec: v1.WorkspaceSpec{
			Compute: &v1.WorkspaceComputeSpec{
				InstanceTypePolicy: v1.InstanceTypePolicyStrict,
				DefaultQueue:       naming.OndemandQueueName,
				Reserved:           &v1.WorkspaceReservedQueueSpec{Enabled: new(false)},
				OnDemand:           &v1.WorkspaceElasticQueueSpec{Enabled: new(true)},
				Spot:               &v1.WorkspaceElasticQueueSpec{Enabled: new(true)},
			},
		},
	}
	itCPU := &v1.InstanceType{
		ObjectMeta: metav1.ObjectMeta{Name: "cpu-2c4g"},
		Spec: v1.InstanceTypeSpec{
			CPU:    resource.MustParse("2"),
			Memory: resource.MustParse("4Gi"),
		},
	}
	cfg := newPlatformLoaderForTest(t, s, `
security:
  trustedControllerNamespaces:
  - kube-system
  - kueue-system
  - lws-system
`)

	rfCPU := newTestResourceFlavor("shared-cpu", corev1.Toleration{
		Key: "workspace.scclabs.dev/pool", Value: "shared", Effect: corev1.TaintEffectNoSchedule,
	})
	rfVIP := newTestResourceFlavor("vip-gpu", corev1.Toleration{
		Key: "workspace.scclabs.dev/pool", Value: "vip", Effect: corev1.TaintEffectNoSchedule,
	})

	// Multi-podSet Workload: "driver" -> shared-cpu, "worker" -> vip-gpu.
	multiJob := &batchv1.Job{
		ObjectMeta: metav1.ObjectMeta{Name: "multi-job", Namespace: "team-audit", UID: "uid-multi-job"},
	}
	multiWL := newTestKueueWorkload("team-audit", "wl-multi", naming.SpotQueueName, "uid-multi-job", true)
	multiWL.Object["status"].(map[string]any)["admission"] = map[string]any{
		"podSetAssignments": []any{
			map[string]any{"name": "driver", "flavors": map[string]any{"cpu": "shared-cpu"}},
			map[string]any{"name": "worker", "flavors": map[string]any{"cpu": "vip-gpu"}},
		},
	}

	// Finished Workload with Admitted=True must be rejected by isKueueWorkloadAdmitted (H-05).
	finishedWL := newTestKueueWorkload("team-audit", "wl-finished", naming.OndemandQueueName, "uid-fin", true, "shared-cpu")
	finishedWL.Object["status"].(map[string]any)["conditions"] = []any{
		map[string]any{"type": "Admitted", "status": "True"},
		map[string]any{"type": "Finished", "status": "True"},
	}
	if isKueueWorkloadAdmitted(finishedWL) {
		t.Fatal("H-05: Finished=True Workload must not be considered actively admitted")
	}

	// Evicted=True Workload must be rejected (H-05).
	evictedWL := newTestKueueWorkload("team-audit", "wl-evicted", naming.OndemandQueueName, "uid-ev", true, "shared-cpu")
	evictedWL.Object["status"].(map[string]any)["conditions"] = []any{
		map[string]any{"type": "Admitted", "status": "True"},
		map[string]any{"type": "Evicted", "status": "True"},
	}
	if isKueueWorkloadAdmitted(evictedWL) {
		t.Fatal("H-05: Evicted=True Workload must not be considered actively admitted")
	}

	// spec.active=false Workload must be rejected (H-05).
	inactiveWL := newTestKueueWorkload("team-audit", "wl-inactive", naming.OndemandQueueName, "uid-inact", true, "shared-cpu")
	inactiveWL.Object["spec"].(map[string]any)["active"] = false
	if isKueueWorkloadAdmitted(inactiveWL) {
		t.Fatal("H-05: spec.active=false Workload must not be considered actively admitted")
	}

	// Deleting Workload must be rejected (H-05).
	deletingWL := newTestKueueWorkload("team-audit", "wl-del", naming.OndemandQueueName, "uid-del", true, "shared-cpu")
	now := metav1.Now()
	deletingWL.SetDeletionTimestamp(&now)
	if isKueueWorkloadAdmitted(deletingWL) {
		t.Fatal("H-05: terminating Workload must not be considered actively admitted")
	}

	// H-03: extractWorkloadAssignedFlavors must scope to the exact podSet.
	driverFlavors := extractWorkloadAssignedFlavors(multiWL, "driver")
	if len(driverFlavors) != 1 || driverFlavors[0] != "shared-cpu" {
		t.Fatalf("H-03: driver podSet flavors = %v, want [shared-cpu]", driverFlavors)
	}
	workerFlavors := extractWorkloadAssignedFlavors(multiWL, "worker")
	if len(workerFlavors) != 1 || workerFlavors[0] != "vip-gpu" {
		t.Fatalf("H-03: worker podSet flavors = %v, want [vip-gpu]", workerFlavors)
	}

	lwsSTS := &appsv1.StatefulSet{
		ObjectMeta: metav1.ObjectMeta{Name: "my-lws", Namespace: "team-audit", UID: "uid-lws-sts"},
	}
	fc := fake.NewClientBuilder().WithScheme(s).
		WithObjects(ns, ws, itCPU, multiJob, lwsSTS).
		WithRuntimeObjects(rfCPU, rfVIP, multiWL).
		Build()
	m := &PodMutator{
		Client:       fc,
		Decoder:      admission.NewDecoder(s),
		Config:       cfg,
		KueueEnabled: true,
	}

	// H-03: Driver pod trying to smuggle worker's VIP pool toleration must be DENIED.
	driverPod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "driver-0",
			Namespace: "team-audit",
			Labels: map[string]string{
				naming.LabelInstanceType: "cpu-2c4g",
				"kueue.x-k8s.io/podset":  "driver",
			},
			OwnerReferences: []metav1.OwnerReference{{
				APIVersion: "batch/v1",
				Kind:       "Job",
				Name:       "multi-job",
				UID:        "uid-multi-job",
				Controller: new(true),
			}},
		},
		Spec: corev1.PodSpec{
			Tolerations: []corev1.Toleration{{
				Key:      "workspace.scclabs.dev/pool",
				Operator: corev1.TolerationOpEqual,
				Value:    "vip",
				Effect:   corev1.TaintEffectNoSchedule,
			}},
			Containers: []corev1.Container{{Name: "c", Image: "busybox:1.36"}},
		},
	}
	rawDriver, _ := json.Marshal(driverPod)
	resp := m.Handle(context.Background(), admission.Request{
		AdmissionRequest: admissionv1.AdmissionRequest{
			Operation: admissionv1.Create,
			Namespace: "team-audit",
			Resource:  metav1.GroupVersionResource{Version: "v1", Resource: "pods"},
			UserInfo:  authnv1.UserInfo{Username: "system:serviceaccount:kube-system:job-controller"},
			Object:    runtime.RawExtension{Raw: rawDriver},
		},
	})
	if resp.Allowed {
		t.Fatal("H-03: expected driver Pod smuggling worker VIP pool toleration to be denied")
	}

	// H-04: Child pod claiming ondemand queue when Workload was admitted on spot must be DENIED.
	spoofQueuePod := driverPod.DeepCopy()
	spoofQueuePod.Name = "driver-spoof-queue"
	spoofQueuePod.Spec.Tolerations = []corev1.Toleration{{
		Key: "workspace.scclabs.dev/pool", Operator: corev1.TolerationOpEqual,
		Value: "shared", Effect: corev1.TaintEffectNoSchedule,
	}}
	spoofQueuePod.Labels["kueue.x-k8s.io/queue-name"] = naming.OndemandQueueName
	rawSpoof, _ := json.Marshal(spoofQueuePod)
	respSpoof := m.Handle(context.Background(), admission.Request{
		AdmissionRequest: admissionv1.AdmissionRequest{
			Operation: admissionv1.Create,
			Namespace: "team-audit",
			Resource:  metav1.GroupVersionResource{Version: "v1", Resource: "pods"},
			UserInfo:  authnv1.UserInfo{Username: "system:serviceaccount:kube-system:job-controller"},
			Object:    runtime.RawExtension{Raw: rawSpoof},
		},
	})
	if respSpoof.Allowed {
		t.Fatal("H-04: expected child Pod with conflicting queue-name=ondemand on spot-admitted Workload to be denied")
	}

	// C-03: Pre-admission LWS Pod (has pod-suspending-parent annotation, no pool tolerations,
	// no podset/workload marker) must NOT deadlock waiting for a nonexistent Workload.
	lwsPod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "lws-pre-admit-0",
			Namespace: "team-audit",
			Labels: map[string]string{
				naming.LabelInstanceType:    "cpu-2c4g",
				"kueue.x-k8s.io/queue-name": naming.OndemandQueueName,
			},
			Annotations: map[string]string{
				"kueue.x-k8s.io/pod-suspending-parent": "leaderworkerset.x-k8s.io/leaderworkerset",
			},
			OwnerReferences: []metav1.OwnerReference{{
				APIVersion: "apps/v1",
				Kind:       "StatefulSet",
				Name:       "my-lws",
				UID:        "uid-lws-sts",
				Controller: new(true),
			}},
		},
		Spec: corev1.PodSpec{
			Containers: []corev1.Container{{Name: "c", Image: "busybox:1.36"}},
		},
	}
	rawLWS, _ := json.Marshal(lwsPod)
	respLWS := m.Handle(context.Background(), admission.Request{
		AdmissionRequest: admissionv1.AdmissionRequest{
			Operation: admissionv1.Create,
			Namespace: "team-audit",
			Resource:  metav1.GroupVersionResource{Version: "v1", Resource: "pods"},
			UserInfo:  authnv1.UserInfo{Username: "system:serviceaccount:lws-system:lws-controller"},
			Object:    runtime.RawExtension{Raw: rawLWS},
		},
	})
	if !respLWS.Allowed {
		t.Fatalf("C-03: expected pre-admission LWS Pod without pool tolerations to pass through to Kueue, got denied: %v", respLWS.Result)
	}
}

func TestDeepAudit_C04_DevBoxHelperSecurityEnforcement(t *testing.T) {
	s := testScheme(t)
	ns := &corev1.Namespace{
		ObjectMeta: metav1.ObjectMeta{
			Name:   "team-db",
			Labels: map[string]string{naming.LabelWorkspace: "team-db"},
		},
	}
	cfg := newPlatformLoaderForTest(t, s, `
integrations:
  devbox: true
security:
  reservedSecretPrefixes:
  - devbox-commit-
`)
	fc := fake.NewClientBuilder().WithScheme(s).WithObjects(ns).Build()
	pm := &PodMutator{
		Client:              fc,
		Decoder:             admission.NewDecoder(s),
		Config:              cfg,
		EnabledIntegrations: map[string]bool{"devbox": true},
	}

	// Legitimate DevBox commit helper Pod with *-rootdisk PVC and devbox-commit-* Secret -> ALLOWED.
	jobOwner := []metav1.OwnerReference{{
		APIVersion: "batch/v1",
		Kind:       "Job",
		Name:       "devbox-commit-ok",
		UID:        "uid-helper-job",
		Controller: new(true),
	}}
	goodPod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:            "devbox-commit-ok-abc",
			Namespace:       "team-db",
			Labels:          map[string]string{"devbox.scclabs.dev/workload-role": "helper"},
			OwnerReferences: jobOwner,
		},
		Spec: corev1.PodSpec{
			Volumes: []corev1.Volume{
				{Name: "disk", VolumeSource: corev1.VolumeSource{PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{ClaimName: "box1-rootdisk"}}},
				{Name: "auth", VolumeSource: corev1.VolumeSource{Secret: &corev1.SecretVolumeSource{SecretName: "devbox-commit-1234-auth"}}},
			},
			Containers: []corev1.Container{{Name: "commit", Image: "ghcr.io/scclabs/devbox-commit:0.16.0"}},
		},
	}
	rawGood, _ := json.Marshal(goodPod)
	respGood := pm.Handle(context.Background(), admission.Request{
		AdmissionRequest: admissionv1.AdmissionRequest{
			Operation: admissionv1.Create,
			Namespace: "team-db",
			Resource:  metav1.GroupVersionResource{Version: "v1", Resource: "pods"},
			UserInfo:  authnv1.UserInfo{Username: "system:serviceaccount:kube-system:job-controller"},
			Object:    runtime.RawExtension{Raw: rawGood},
		},
	})
	if !respGood.Allowed {
		t.Fatalf("C-04: expected valid DevBox helper Pod to be allowed, got %v", respGood.Result)
	}

	// Privileged DevBox helper Pod -> DENIED.
	privPod := goodPod.DeepCopy()
	privPod.Spec.Containers[0].SecurityContext = &corev1.SecurityContext{Privileged: new(true)}
	rawPriv, _ := json.Marshal(privPod)
	respPriv := pm.Handle(context.Background(), admission.Request{
		AdmissionRequest: admissionv1.AdmissionRequest{
			Operation: admissionv1.Create,
			Namespace: "team-db",
			Resource:  metav1.GroupVersionResource{Version: "v1", Resource: "pods"},
			UserInfo:  authnv1.UserInfo{Username: "system:serviceaccount:kube-system:job-controller"},
			Object:    runtime.RawExtension{Raw: rawPriv},
		},
	})
	if respPriv.Allowed {
		t.Fatal("C-04: expected privileged DevBox helper Pod to be denied")
	}

	// DevBox helper Pod mounting reserved platform Secret (workspace-platform) -> DENIED.
	badSecPod := goodPod.DeepCopy()
	badSecPod.Spec.Volumes[1].Secret.SecretName = "workspace-platform"
	rawBadSec, _ := json.Marshal(badSecPod)
	respBadSec := pm.Handle(context.Background(), admission.Request{
		AdmissionRequest: admissionv1.AdmissionRequest{
			Operation: admissionv1.Create,
			Namespace: "team-db",
			Resource:  metav1.GroupVersionResource{Version: "v1", Resource: "pods"},
			UserInfo:  authnv1.UserInfo{Username: "system:serviceaccount:kube-system:job-controller"},
			Object:    runtime.RawExtension{Raw: rawBadSec},
		},
	})
	if respBadSec.Allowed {
		t.Fatal("C-04: expected DevBox helper Pod mounting workspace-platform Secret to be denied")
	}

	// DevBox helper Job with hostNetwork=true -> DENIED by WorkloadMutator.
	wm := &WorkloadMutator{
		Client:              fc,
		Config:              cfg,
		EnabledIntegrations: map[string]bool{"devbox": true},
	}
	badJob := &unstructured.Unstructured{
		Object: map[string]any{
			"apiVersion": "batch/v1",
			"kind":       "Job",
			"metadata": map[string]any{
				"name":      "devbox-commit-bad-hostnet",
				"namespace": "team-db",
				"labels":    map[string]any{"devbox.scclabs.dev/workload-role": "helper"},
			},
			"spec": map[string]any{
				"template": map[string]any{
					"spec": map[string]any{
						"hostNetwork": true,
						"containers": []any{
							map[string]any{"name": "commit", "image": "ghcr.io/scclabs/devbox-commit:0.16.0"},
						},
					},
				},
			},
		},
	}
	rawJob, _ := json.Marshal(badJob.Object)
	respJob := wm.Handle(context.Background(), admission.Request{
		AdmissionRequest: admissionv1.AdmissionRequest{
			Operation: admissionv1.Create,
			Namespace: "team-db",
			Resource:  metav1.GroupVersionResource{Group: "batch", Version: "v1", Resource: "jobs"},
			UserInfo:  authnv1.UserInfo{Username: "system:serviceaccount:devbox-system:devbox-controller"},
			Object:    runtime.RawExtension{Raw: rawJob},
		},
	})
	if respJob.Allowed {
		t.Fatal("C-04: expected DevBox helper Job with hostNetwork=true to be denied")
	}
}

func TestDeepAudit_H06_M03_TrainJobInferenceMetadataAndQueueGuards(t *testing.T) {
	s := testScheme(t)
	ns := &corev1.Namespace{
		ObjectMeta: metav1.ObjectMeta{
			Name:   "team-tr",
			Labels: map[string]string{naming.LabelWorkspace: "team-tr"},
		},
	}
	cfg := newPlatformLoaderForTest(t, s, `
integrations:
  inference: true
`)
	fc := fake.NewClientBuilder().WithScheme(s).WithObjects(ns).Build()
	wm := &WorkloadMutator{
		Client:              fc,
		Config:              cfg,
		EnabledIntegrations: map[string]bool{"kubeflow": true, "inference": true},
	}

	// H-06: TrainJob podTemplateOverrides injecting inference.scclabs.dev/* label must be DENIED.
	tj := &unstructured.Unstructured{
		Object: map[string]any{
			"apiVersion": "trainer.kubeflow.org/v1alpha1",
			"kind":       "TrainJob",
			"metadata": map[string]any{
				"name":      "spoof-inf",
				"namespace": "team-tr",
				"labels":    map[string]any{"kueue.x-k8s.io/queue-name": naming.OndemandQueueName},
			},
			"spec": map[string]any{
				"podTemplateOverrides": []any{
					map[string]any{
						"metadata": map[string]any{
							"labels": map[string]any{"inference.scclabs.dev/pool": "hijacked"},
						},
					},
				},
			},
		},
	}
	rawTJ, _ := json.Marshal(tj.Object)
	resp := wm.Handle(context.Background(), admission.Request{
		AdmissionRequest: admissionv1.AdmissionRequest{
			Operation: admissionv1.Create,
			Namespace: "team-tr",
			Resource:  metav1.GroupVersionResource{Group: "trainer.kubeflow.org", Version: "v1alpha1", Resource: "trainjobs"},
			UserInfo:  authnv1.UserInfo{Username: "tenant-alice"},
			Object:    runtime.RawExtension{Raw: rawTJ},
		},
	})
	if resp.Allowed || !strings.Contains(resp.Result.Message, "inference.scclabs.dev/") {
		t.Fatalf("H-06: expected TrainJob podTemplateOverrides with inference.scclabs.dev/* to be denied, got allowed=%v msg=%v", resp.Allowed, resp.Result)
	}

	// M-03: TrainJob podTemplateOverrides forging kueue.x-k8s.io/podset must be DENIED.
	tjKueue := tj.DeepCopy()
	tjKueue.Object["spec"].(map[string]any)["podTemplateOverrides"] = []any{
		map[string]any{
			"metadata": map[string]any{
				"labels": map[string]any{"kueue.x-k8s.io/podset": "forged"},
			},
		},
	}
	rawTJK, _ := json.Marshal(tjKueue.Object)
	respK := wm.Handle(context.Background(), admission.Request{
		AdmissionRequest: admissionv1.AdmissionRequest{
			Operation: admissionv1.Create,
			Namespace: "team-tr",
			Resource:  metav1.GroupVersionResource{Group: "trainer.kubeflow.org", Version: "v1alpha1", Resource: "trainjobs"},
			UserInfo:  authnv1.UserInfo{Username: "tenant-alice"},
			Object:    runtime.RawExtension{Raw: rawTJK},
		},
	})
	if respK.Allowed {
		t.Fatal("M-03: expected TrainJob podTemplateOverrides forging kueue.x-k8s.io/podset to be denied")
	}

	// M-02: pvcNeedsStaticPVFallback must return true for kubernetes.io/no-provisioner StorageClass.
	sc := &storagev1.StorageClass{
		ObjectMeta:  metav1.ObjectMeta{Name: "static-local"},
		Provisioner: "kubernetes.io/no-provisioner",
	}
	resolver := &csiVolumeResolver{
		scProv:     map[string]string{"static-local": noProvisionerName},
		defaultSC:  sc,
		defaultGot: true,
	}
	scName := "static-local"
	if !resolver.pvcNeedsStaticPVFallback(&scName) {
		t.Fatal("M-02: expected kubernetes.io/no-provisioner StorageClass to trigger static PV fallback")
	}
	if !resolver.pvcNeedsStaticPVFallback(nil) {
		t.Fatal("M-02: expected default kubernetes.io/no-provisioner StorageClass to trigger static PV fallback")
	}
}

func TestDeepAudit_M04_EphemeralContainerSeccompInjection(t *testing.T) {
	s := testScheme(t)
	ns := &corev1.Namespace{
		ObjectMeta: metav1.ObjectMeta{
			Name:   "team-eph",
			Labels: map[string]string{naming.LabelWorkspace: "team-eph"},
		},
	}
	fc := fake.NewClientBuilder().WithScheme(s).WithObjects(ns).Build()
	pm := &PodMutator{
		Client:  fc,
		Decoder: admission.NewDecoder(s),
		Config:  newPlatformLoaderForTest(t, s, ""),
	}

	oldPod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: "app-0", Namespace: "team-eph"},
		Spec: corev1.PodSpec{
			Containers: []corev1.Container{{
				Name:  "app",
				Image: "busybox:1.36",
				SecurityContext: &corev1.SecurityContext{
					Capabilities:   &corev1.Capabilities{Drop: []corev1.Capability{"NET_RAW"}},
					SeccompProfile: &corev1.SeccompProfile{Type: corev1.SeccompProfileTypeRuntimeDefault},
				},
			}},
		},
	}
	newPod := oldPod.DeepCopy()
	newPod.Spec.EphemeralContainers = []corev1.EphemeralContainer{{
		EphemeralContainerCommon: corev1.EphemeralContainerCommon{
			Name:  "dbg",
			Image: "busybox:1.36",
		},
	}}
	rawOld, _ := json.Marshal(oldPod)
	rawNew, _ := json.Marshal(newPod)
	resp := pm.Handle(context.Background(), admission.Request{
		AdmissionRequest: admissionv1.AdmissionRequest{
			Operation:   admissionv1.Update,
			SubResource: "ephemeralcontainers",
			Namespace:   "team-eph",
			Resource:    metav1.GroupVersionResource{Version: "v1", Resource: "pods"},
			UserInfo:    authnv1.UserInfo{Username: "tenant-alice"},
			OldObject:   runtime.RawExtension{Raw: rawOld},
			Object:      runtime.RawExtension{Raw: rawNew},
		},
	})
	if !resp.Allowed {
		t.Fatalf("M-04: expected ephemeral container update to be allowed, got %v", resp.Result)
	}
	var sawSeccomp bool
	for _, p := range resp.Patches {
		if strings.Contains(p.Path, "/spec/ephemeralContainers/0/securityContext") {
			b, _ := json.Marshal(p.Value)
			if strings.Contains(string(b), "RuntimeDefault") {
				sawSeccomp = true
			}
		}
	}
	if !sawSeccomp {
		t.Fatalf("M-04: expected RuntimeDefault seccompProfile patch on ephemeral container, got patches=%+v", resp.Patches)
	}
}
