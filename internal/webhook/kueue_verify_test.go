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
	authnv1 "k8s.io/api/authentication/v1"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/webhook/admission"

	v1 "github.com/scclabs/workspace/api/v1alpha1"
	"github.com/scclabs/workspace/internal/integration/kueue"
	"github.com/scclabs/workspace/pkg/naming"
)

func newTestKueueWorkload(
	namespace, name, queueName string,
	ownerUID types.UID,
	admitted bool,
	assignedFlavors ...string,
) *unstructured.Unstructured {
	wl := &unstructured.Unstructured{}
	wl.SetGroupVersionKind(kueue.WorkloadGVK)
	wl.SetNamespace(namespace)
	wl.SetName(name)
	if ownerUID != "" {
		wl.SetLabels(map[string]string{labelKueueJobUID: string(ownerUID)})
	}
	condStatus := "False"
	if admitted {
		condStatus = "True"
	}
	status := map[string]any{
		"conditions": []any{
			map[string]any{"type": "Admitted", "status": condStatus},
		},
	}
	if len(assignedFlavors) > 0 {
		flavorsMap := map[string]any{}
		for i, flv := range assignedFlavors {
			key := "cpu"
			if i == 1 {
				key = "memory"
			} else if i > 1 {
				key = "gpu"
			}
			flavorsMap[key] = flv
		}
		status["admission"] = map[string]any{
			"podSetAssignments": []any{
				map[string]any{
					"name":    "main",
					"flavors": flavorsMap,
				},
			},
		}
	}
	wl.Object["spec"] = map[string]any{
		"queueName": queueName,
	}
	wl.Object["status"] = status
	return wl
}

func newTestResourceFlavor(name string, poolTolerations ...corev1.Toleration) *unstructured.Unstructured {
	rf := &unstructured.Unstructured{}
	rf.SetGroupVersionKind(kueue.ResourceFlavorGVK)
	rf.SetName(name)
	if len(poolTolerations) > 0 {
		rawBytes, _ := json.Marshal(poolTolerations)
		var rawSlice []any
		_ = json.Unmarshal(rawBytes, &rawSlice)
		rf.Object["spec"] = map[string]any{"tolerations": rawSlice}
	}
	return rf
}

func TestPodMutator_VerifyKueueAdmittedParentAndFlavorPoolTolerations(t *testing.T) {
	s := testScheme(t)
	ns := &corev1.Namespace{
		ObjectMeta: metav1.ObjectMeta{
			Name: "team-kv",
			Labels: map[string]string{
				naming.LabelWorkspace:          "team-kv",
				naming.LabelInstanceTypePolicy: string(v1.InstanceTypePolicyStrict),
			},
		},
	}
	ws := &v1.Workspace{
		ObjectMeta: metav1.ObjectMeta{Name: "team-kv"},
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
  - future-ai-system
`)

	rfShared := newTestResourceFlavor("shared-cpu", corev1.Toleration{
		Key:    "workspace.scclabs.dev/pool",
		Value:  "shared",
		Effect: corev1.TaintEffectNoSchedule,
		// Omit Operator intentionally to verify Equal normalization against Pod default.
	})
	rfVIP := newTestResourceFlavor("vip-gpu", corev1.Toleration{
		Key:      "workspace.scclabs.dev/pool",
		Operator: corev1.TolerationOpEqual,
		Value:    "vip",
		Effect:   corev1.TaintEffectNoSchedule,
	})

	// Multi-hop chain: Pod -> Job -> JobSet -> TrainJob (root Workload matches TrainJob UID).
	trainJob := &unstructured.Unstructured{}
	trainJob.SetGroupVersionKind(schema.GroupVersionKind{Group: "trainer.kubeflow.org", Version: "v1alpha1", Kind: "TrainJob"})
	trainJob.SetNamespace("team-kv")
	trainJob.SetName("tj-1")
	trainJob.SetUID(types.UID("uid-trainjob-1"))

	jobSet := &unstructured.Unstructured{}
	jobSet.SetGroupVersionKind(schema.GroupVersionKind{Group: "jobset.x-k8s.io", Version: "v1alpha2", Kind: "JobSet"})
	jobSet.SetNamespace("team-kv")
	jobSet.SetName("js-1")
	jobSet.SetUID(types.UID("uid-jobset-1"))
	jobSet.SetOwnerReferences([]metav1.OwnerReference{{
		APIVersion: "trainer.kubeflow.org/v1alpha1",
		Kind:       "TrainJob",
		Name:       "tj-1",
		UID:        trainJob.GetUID(),
		Controller: new(true),
	}})

	childJob := &batchv1.Job{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "js-1-worker-0",
			Namespace: "team-kv",
			UID:       types.UID("uid-job-1"),
			OwnerReferences: []metav1.OwnerReference{{
				APIVersion: "jobset.x-k8s.io/v1alpha2",
				Kind:       "JobSet",
				Name:       "js-1",
				UID:        jobSet.GetUID(),
				Controller: new(true),
			}},
		},
	}

	wlTrainAdmitted := newTestKueueWorkload("team-kv", "trainjob-tj-1-aaa", naming.OndemandQueueName, trainJob.GetUID(), true, "shared-cpu")
	wlUnadmitted := newTestKueueWorkload("team-kv", "job-pending-bbb", naming.OndemandQueueName, types.UID("uid-job-pending"), false, "shared-cpu")
	wlDisabledQueue := newTestKueueWorkload("team-kv", "job-reserved-ccc", naming.ReservedQueueName, types.UID("uid-job-reserved"), true, "shared-cpu")
	wlFutureCRD := newTestKueueWorkload("team-kv", "futureai-run-1-ddd", naming.SpotQueueName, types.UID("uid-future-1"), true, "shared-cpu")

	c := fake.NewClientBuilder().WithScheme(s).WithObjects(
		ns, ws, itCPU, rfShared, rfVIP, trainJob, jobSet, childJob,
		wlTrainAdmitted, wlUnadmitted, wlDisabledQueue, wlFutureCRD,
	).Build()

	pm := &PodMutator{
		Client:       c,
		Decoder:      admission.NewDecoder(s),
		Config:       cfg,
		KueueEnabled: true,
	}

	admit := func(user string, pod *corev1.Pod) admission.Response {
		raw, _ := json.Marshal(pod)
		return pm.Handle(context.Background(), admission.Request{
			AdmissionRequest: admissionv1.AdmissionRequest{
				Operation: admissionv1.Create,
				Namespace: "team-kv",
				UserInfo:  authnv1.UserInfo{Username: user},
				Object:    runtime.RawExtension{Raw: raw},
			},
		})
	}

	// 1. Multi-hop Pod -> Job -> JobSet -> TrainJob with assigned shared-cpu ResourceFlavor toleration:
	//    ADMITTED and stamped security.workspace.scclabs.dev/kueue-admitted=true.
	validTrainPod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "js-1-worker-0-pod",
			Namespace: "team-kv",
			Labels: map[string]string{
				naming.LabelInstanceType: "cpu-2c4g",
				labelKueuePodSet:         "worker",
			},
			Annotations: map[string]string{
				labelKueueWorkload: "trainjob-tj-1-aaa",
			},
			OwnerReferences: []metav1.OwnerReference{{
				APIVersion: "batch/v1",
				Kind:       kindJob,
				Name:       childJob.Name,
				UID:        childJob.UID,
				Controller: new(true),
			}},
		},
		Spec: corev1.PodSpec{
			Tolerations: []corev1.Toleration{{
				Key:      "workspace.scclabs.dev/pool",
				Operator: corev1.TolerationOpEqual,
				Value:    "shared",
				Effect:   corev1.TaintEffectNoSchedule,
			}},
			Containers: []corev1.Container{{Name: "train", Image: "ghcr.io/example/train:v1"}},
		},
	}
	resp := admit(saJobController, validTrainPod)
	if !resp.Allowed {
		t.Fatalf("expected verified TrainJob child Pod allowed, got %+v", resp.Result)
	}
	if v, ok := patchValueByPath(resp, "/metadata/annotations/security.workspace.scclabs.dev~1kueue-admitted"); !ok || v != valueTrue {
		t.Fatalf("expected security.workspace.scclabs.dev/kueue-admitted=true patch, got %+v", resp.Patches)
	}

	// 2. Same TrainJob Pod smuggling VIP pool toleration (not on assigned shared-cpu ResourceFlavor) -> DENIED!
	vipSmuggle := validTrainPod.DeepCopy()
	vipSmuggle.Spec.Tolerations = append(vipSmuggle.Spec.Tolerations, corev1.Toleration{
		Key:      "workspace.scclabs.dev/pool",
		Operator: corev1.TolerationOpEqual,
		Value:    "vip",
		Effect:   corev1.TaintEffectNoSchedule,
	})
	if r := admit(saJobController, vipSmuggle); r.Allowed {
		t.Fatal("expected Pod smuggling unauthorized VIP pool toleration to be denied")
	}

	// 3. Brand-new unknown CRD FutureAIJob (no CRD registered in workspace) with Admitted spot Workload:
	//    ADMITTED, stamped kueue-admitted=true, and defaulted priorityClassName=ws-spot.
	futurePod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "future-run-1-0",
			Namespace: "team-kv",
			Labels: map[string]string{
				naming.LabelInstanceType: "cpu-2c4g",
				labelKueuePodSet:         "worker",
			},
			OwnerReferences: []metav1.OwnerReference{{
				APIVersion: "future.ai.example.io/v1alpha1",
				Kind:       "FutureAIJob",
				Name:       "run-1",
				UID:        types.UID("uid-future-1"),
				Controller: new(true),
			}},
		},
		Spec: corev1.PodSpec{
			Containers: []corev1.Container{{Name: "worker", Image: "ghcr.io/example/ai:v1"}},
		},
	}
	respFuture := admit("system:serviceaccount:future-ai-system:controller", futurePod)
	if !respFuture.Allowed {
		t.Fatalf("expected brand-new FutureAIJob Pod with Admitted Kueue Workload allowed, got %+v", respFuture.Result)
	}
	if v, ok := patchValueByPath(respFuture, "/spec/priorityClassName"); !ok || v != naming.PrioritySpot {
		t.Fatalf("expected spot FutureAIJob Pod to default priorityClassName=ws-spot, got %+v", respFuture.Patches)
	}

	// 4. Unadmitted Workload (Admitted=False) -> DENIED.
	unadmittedPod := validTrainPod.DeepCopy()
	unadmittedPod.Annotations = map[string]string{labelKueueWorkload: "job-pending-bbb"}
	unadmittedPod.OwnerReferences[0].Name = "pending-job"
	unadmittedPod.OwnerReferences[0].UID = types.UID("uid-job-pending")
	if r := admit(saJobController, unadmittedPod); r.Allowed {
		t.Fatal("expected Pod whose Kueue Workload is not Admitted to be denied")
	}

	// 5. Replaying another Workload's annotation on an unrelated Job UID -> DENIED.
	replayedPod := validTrainPod.DeepCopy()
	replayedPod.OwnerReferences[0].Name = "rogue-job"
	replayedPod.OwnerReferences[0].UID = types.UID("uid-unrelated-rogue")
	if r := admit(saJobController, replayedPod); r.Allowed {
		t.Fatal("expected Pod replaying another Workload's kueue.x-k8s.io/workload annotation to be denied")
	}

	// 6. Spoofing Job UID mismatch against real childJob -> DENIED.
	mismatchPod := validTrainPod.DeepCopy()
	mismatchPod.OwnerReferences[0].UID = types.UID("uid-spoofed-wrong")
	if r := admit(saJobController, mismatchPod); r.Allowed {
		t.Fatal("expected Pod with mismatched Job UID to be denied")
	}

	// 7. Workload on disabled queue (reserved disabled in ws) -> DENIED.
	disabledQPod := validTrainPod.DeepCopy()
	disabledQPod.Annotations = map[string]string{labelKueueWorkload: "job-reserved-ccc"}
	disabledQPod.OwnerReferences[0].Name = "reserved-job"
	disabledQPod.OwnerReferences[0].UID = types.UID("uid-job-reserved")
	if r := admit(saJobController, disabledQPod); r.Allowed {
		t.Fatal("expected Pod referencing disabled Workspace queue to be denied")
	}

	// 8. Tenant forging kueue.x-k8s.io/podset or annotation kueue.x-k8s.io/workload on standalone Pod -> DENIED.
	tenantForged := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "forged-pod",
			Namespace: "team-kv",
			Labels: map[string]string{
				naming.LabelInstanceType: "cpu-2c4g",
				labelKueuePodSet:         "main",
			},
		},
		Spec: corev1.PodSpec{Containers: []corev1.Container{{Name: "c", Image: "busybox:1.36"}}},
	}
	if r := admit("alice", tenantForged); r.Allowed {
		t.Fatal("expected tenant Pod forging kueue.x-k8s.io/podset to be denied")
	}
}

func TestPodMutator_NonTrustedDevBoxSurgicalEnforcement(t *testing.T) {
	s := testScheme(t)
	ns := &corev1.Namespace{
		ObjectMeta: metav1.ObjectMeta{
			Name: "team-db",
			Labels: map[string]string{
				naming.LabelWorkspace:          "team-db",
				naming.LabelInstanceTypePolicy: string(v1.InstanceTypePolicyStrict),
			},
		},
	}
	ws := &v1.Workspace{
		ObjectMeta: metav1.ObjectMeta{Name: "team-db"},
		Spec: v1.WorkspaceSpec{
			AgentAccess: &v1.WorkspaceAgentAccessSpec{Mode: v1.AgentAccessModeRunner},
			Compute: &v1.WorkspaceComputeSpec{
				InstanceTypePolicy: v1.InstanceTypePolicyStrict,
				DefaultQueue:       naming.OndemandQueueName,
			},
		},
	}
	itCPU := &v1.InstanceType{
		ObjectMeta: metav1.ObjectMeta{Name: "cpu-4c8g"},
		Spec: v1.InstanceTypeSpec{
			CPU:    resource.MustParse("4"),
			Memory: resource.MustParse("8Gi"),
		},
	}
	obsSecret := &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "observability-credentials",
			Namespace: "team-db",
			Labels:    map[string]string{naming.LabelPlatformSecret: valueTrue},
		},
	}
	cfg := newPlatformLoaderForTest(t, s, `
integrations:
  devbox: true
  overlayNRI: true
`)
	c := fake.NewClientBuilder().WithScheme(s).WithObjects(ns, ws, itCPU, obsSecret).Build()
	pm := &PodMutator{
		Client:              c,
		Decoder:             admission.NewDecoder(s),
		Config:              cfg,
		KueueEnabled:        true,
		EnabledIntegrations: map[string]bool{integrationKeyDevBox: true},
		TrustedSAPrefixes:   BuildTrustedSAPrefixes("workspace-system", "manager", nil), // devbox-system NOT trusted!
	}
	wm := &WorkloadMutator{
		Client:              c,
		Config:              cfg,
		KueueEnabled:        true,
		EnabledIntegrations: map[string]bool{integrationKeyDevBox: true},
		TrustedSAPrefixes:   BuildTrustedSAPrefixes("workspace-system", "manager", nil),
	}

	devboxSA := "system:serviceaccount:devbox-system:devbox-controller-manager"
	admitPod := func(pod *corev1.Pod) admission.Response {
		raw, _ := json.Marshal(pod)
		return pm.Handle(context.Background(), admission.Request{
			AdmissionRequest: admissionv1.AdmissionRequest{
				Operation: admissionv1.Create,
				Namespace: "team-db",
				UserInfo:  authnv1.UserInfo{Username: devboxSA},
				Object:    runtime.RawExtension{Raw: raw},
			},
		})
	}

	compliantDevBoxPod := func() *corev1.Pod {
		return &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "box-1",
				Namespace: "team-db",
				Labels: map[string]string{
					naming.LabelInstanceType:       "cpu-4c8g",
					"app.kubernetes.io/managed-by": "devbox",
					"devbox.scclabs.dev/devbox":    "box-1",
				},
				Annotations: map[string]string{
					"devbox.scclabs.dev/spec-hash":                    "abc123",
					"overlay.nri.scclabs.dev/shm-size-percent.devbox": "50",
					"docker.nri.scclabs.dev/enabled":                  "true",
					"resview.nri.scclabs.dev/enabled":                 "true",
				},
				OwnerReferences: []metav1.OwnerReference{{
					APIVersion: "devbox.scclabs.dev/v1alpha1",
					Kind:       kindDevBox,
					Name:       "box-1",
					UID:        types.UID("uid-box-1"),
					Controller: new(true),
				}},
			},
			Spec: corev1.PodSpec{
				ServiceAccountName: naming.ServiceAccountAgentRunner,
				SecurityContext: &corev1.PodSecurityContext{
					SeccompProfile: &corev1.SeccompProfile{Type: corev1.SeccompProfileTypeRuntimeDefault},
					Sysctls:        []corev1.Sysctl{{Name: "net.ipv4.ping_group_range", Value: "0 2147483647"}},
				},
				InitContainers: []corev1.Container{{
					Name:  "devbox-init",
					Image: "ghcr.io/scclabs/devbox-init:0.16.0",
					SecurityContext: &corev1.SecurityContext{
						AllowPrivilegeEscalation: new(false),
						Capabilities:             &corev1.Capabilities{Drop: []corev1.Capability{"ALL"}},
					},
				}},
				Containers: []corev1.Container{{
					Name:  "devbox",
					Image: "harbor.example.com/team/ubuntu:24.04",
					SecurityContext: &corev1.SecurityContext{
						AllowPrivilegeEscalation: new(false),
						Capabilities: &corev1.Capabilities{
							Drop: []corev1.Capability{"ALL"},
							Add:  []corev1.Capability{"CHOWN", "DAC_OVERRIDE", "FOWNER", "FSETID", "KILL", "NET_BIND_SERVICE", "SETGID", "SETUID", "SYS_CHROOT"},
						},
					},
					VolumeMounts: []corev1.VolumeMount{{Name: "shm", MountPath: "/dev/shm"}},
				}},
				Volumes: []corev1.Volume{
					{Name: "rootdisk", VolumeSource: corev1.VolumeSource{PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{ClaimName: "box-1-rootdisk"}}},
					{Name: "docker", VolumeSource: corev1.VolumeSource{PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{ClaimName: "box-1-docker"}}},
					{Name: "hostkey", VolumeSource: corev1.VolumeSource{Secret: &corev1.SecretVolumeSource{SecretName: "box-1-hostkey"}}},
					{Name: "shm", VolumeSource: corev1.VolumeSource{EmptyDir: &corev1.EmptyDirVolumeSource{Medium: corev1.StorageMediumMemory}}},
				},
			},
		}
	}

	// 1. Real compliant DevBox Pod is admitted with agent-kubeapi label & /dev/shm sizeLimit backfilled & NRI annotations kept.
	resp := admitPod(compliantDevBoxPod())
	if !resp.Allowed {
		t.Fatalf("expected compliant non-trusted DevBox Pod allowed, got %+v", resp.Result)
	}
	if v, ok := patchValueByPath(resp, "/metadata/labels/security.workspace.scclabs.dev~1agent-kubeapi"); !ok || v != valueTrue {
		t.Fatalf("expected agent-kubeapi=true stamped on DevBox Pod, got %+v", resp.Patches)
	}
	if _, ok := patchValueByPath(resp, "/spec/volumes/3/emptyDir/sizeLimit"); !ok {
		t.Fatalf("expected /dev/shm sizeLimit backfilled on DevBox Pod, got %+v", resp.Patches)
	}
	for _, p := range resp.Patches {
		if p.Operation == "remove" && (strings.Contains(p.Path, "overlay.nri") || strings.Contains(p.Path, "docker.nri") || strings.Contains(p.Path, "resview.nri")) {
			t.Fatalf("DevBox Pod NRI annotations must not be stripped: %+v", p)
		}
	}

	// 2. Reinvocation pass (with security.workspace.scclabs.dev/agent-kubeapi=true already stamped) also succeeds.
	reinvoked := compliantDevBoxPod()
	reinvoked.Labels[naming.LabelAgentKubeAPIAccess] = valueTrue
	if r := admitPod(reinvoked); !r.Allowed {
		t.Fatalf("expected reinvoked DevBox Pod allowed, got %+v", r.Result)
	}

	// 3. Malicious DevBox Pods from devbox-system MUST be denied (zero confused-deputy trust).
	maliciousCases := []struct {
		name   string
		mutate func(*corev1.Pod)
	}{
		{"hostNetwork", func(p *corev1.Pod) { p.Spec.HostNetwork = true }},
		{"privileged", func(p *corev1.Pod) { p.Spec.Containers[0].SecurityContext.Privileged = new(true) }},
		{"cap-SYS_ADMIN", func(p *corev1.Pod) {
			p.Spec.Containers[0].SecurityContext.Capabilities.Add = []corev1.Capability{"SYS_ADMIN"}
		}},
		{"cap-NET_RAW", func(p *corev1.Pod) {
			p.Spec.Containers[0].SecurityContext.Capabilities.Add = []corev1.Capability{"NET_RAW"}
		}},
		{"cap-on-initContainer", func(p *corev1.Pod) {
			p.Spec.InitContainers[0].SecurityContext.Capabilities.Add = []corev1.Capability{"CHOWN"}
		}},
		{"unsafe-sysctl", func(p *corev1.Pod) {
			p.Spec.SecurityContext.Sysctls = []corev1.Sysctl{{Name: "kernel.shm_rmid_forced", Value: "1"}}
		}},
		{"other-devbox-hostkey", func(p *corev1.Pod) { p.Spec.Volumes[2].Secret.SecretName = "other-box-hostkey" }},
		{"other-devbox-rootdisk", func(p *corev1.Pod) { p.Spec.Volumes[0].PersistentVolumeClaim.ClaimName = "other-box-rootdisk" }},
		{"platform-secret-volume", func(p *corev1.Pod) { p.Spec.Volumes[2].Secret.SecretName = "observability-credentials" }},
		{"hostPath-volume", func(p *corev1.Pod) {
			p.Spec.Volumes = append(p.Spec.Volumes, corev1.Volume{Name: "hp", VolumeSource: corev1.VolumeSource{HostPath: &corev1.HostPathVolumeSource{Path: "/"}}})
		}},
		{"vip-pool-toleration", func(p *corev1.Pod) {
			p.Spec.Tolerations = []corev1.Toleration{{Key: "workspace.scclabs.dev/pool", Value: "vip", Effect: corev1.TaintEffectNoSchedule}}
		}},
		{"extra-unsized-memory-emptydir", func(p *corev1.Pod) {
			p.Spec.Volumes = append(p.Spec.Volumes, corev1.Volume{Name: "unbounded", VolumeSource: corev1.VolumeSource{EmptyDir: &corev1.EmptyDirVolumeSource{Medium: corev1.StorageMediumMemory}}})
		}},
	}
	for _, tc := range maliciousCases {
		t.Run("malicious-devbox-pod/"+tc.name, func(t *testing.T) {
			p := compliantDevBoxPod()
			tc.mutate(p)
			if r := admitPod(p); r.Allowed {
				t.Fatalf("expected malicious DevBox Pod %q to be denied even from devbox-system", tc.name)
			}
		})
	}

	// 4. DevBoxCommit helper Job from devbox-system is allowed without queue/IT,
	//    but cannot smuggle security.workspace.scclabs.dev/trusted-workload.
	helperJobRaw, _ := json.Marshal(map[string]any{
		"apiVersion": "batch/v1",
		"kind":       kindJob,
		"metadata": map[string]any{
			"name":      "devbox-commit-1",
			"namespace": "team-db",
			"labels":    map[string]string{labelWorkloadRole: workloadRoleHelper, "devbox.scclabs.dev/devbox": "box-1"},
		},
		"spec": map[string]any{
			"template": map[string]any{
				"metadata": map[string]any{"labels": map[string]string{labelWorkloadRole: workloadRoleHelper}},
				"spec": map[string]any{
					"containers": []any{map[string]any{"name": "commit", "image": "ghcr.io/scclabs/devbox-commit:0.16.0"}},
				},
			},
		},
	})
	respHelper := wm.Handle(context.Background(), admission.Request{
		AdmissionRequest: admissionv1.AdmissionRequest{
			Operation: admissionv1.Create,
			Namespace: "team-db",
			UserInfo:  authnv1.UserInfo{Username: devboxSA},
			Object:    runtime.RawExtension{Raw: helperJobRaw},
		},
	})
	if !respHelper.Allowed || len(respHelper.Patches) != 0 {
		t.Fatalf("expected DevBoxCommit helper Job allowed with no patches, got allowed=%v patches=%+v result=%+v",
			respHelper.Allowed, respHelper.Patches, respHelper.Result)
	}

	smuggledHelperRaw, _ := json.Marshal(map[string]any{
		"apiVersion": "batch/v1",
		"kind":       kindJob,
		"metadata": map[string]any{
			"name":        "devbox-commit-bad",
			"namespace":   "team-db",
			"labels":      map[string]string{labelWorkloadRole: workloadRoleHelper},
			"annotations": map[string]string{naming.AnnotationTrustedWorkload: valueTrue},
		},
		"spec": map[string]any{
			"template": map[string]any{
				"spec": map[string]any{
					"containers": []any{map[string]any{"name": "commit", "image": "ghcr.io/scclabs/devbox-commit:0.16.0"}},
				},
			},
		},
	})
	if r := wm.Handle(context.Background(), admission.Request{
		AdmissionRequest: admissionv1.AdmissionRequest{
			Operation: admissionv1.Create,
			Namespace: "team-db",
			UserInfo:  authnv1.UserInfo{Username: devboxSA},
			Object:    runtime.RawExtension{Raw: smuggledHelperRaw},
		},
	}); r.Allowed {
		t.Fatal("expected DevBoxCommit helper Job smuggling trusted-workload annotation to be denied")
	}
}
