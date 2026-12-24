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
	authenticationv1 "k8s.io/api/authentication/v1"
	autoscalingv1 "k8s.io/api/autoscaling/v1"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	storagev1 "k8s.io/api/storage/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/webhook/admission"

	v1 "github.com/scclabs/workspace/api/v1alpha1"
	"github.com/scclabs/workspace/pkg/naming"
	"github.com/scclabs/workspace/pkg/platform"
)

func TestAuditFixes_AgentRunnerPodAndWorkloadSecurityHardening(t *testing.T) {
	ctx := context.Background()
	scheme := runtime.NewScheme()
	_ = corev1.AddToScheme(scheme)
	_ = appsv1.AddToScheme(scheme)
	_ = batchv1.AddToScheme(scheme)
	_ = v1.AddToScheme(scheme)

	ns := &corev1.Namespace{
		ObjectMeta: metav1.ObjectMeta{
			Name: "team-a",
			Labels: map[string]string{
				naming.LabelWorkspace:          "team-a",
				naming.LabelWebhookMutate:      "true",
				naming.LabelInstanceTypePolicy: "Optional",
				naming.LabelQueueManaged:       "true",
			},
		},
	}
	ws := &v1.Workspace{
		ObjectMeta: metav1.ObjectMeta{Name: "team-a"},
		Spec: v1.WorkspaceSpec{
			AgentAccess: &v1.WorkspaceAgentAccessSpec{Mode: v1.AgentAccessModeRunner},
			Compute: &v1.WorkspaceComputeSpec{
				DefaultQueue: naming.ReservedQueueName,
				Reserved:     &v1.WorkspaceReservedQueueSpec{Enabled: new(true)},
				OnDemand:     &v1.WorkspaceElasticQueueSpec{Enabled: new(true)},
			},
		},
	}
	c := fake.NewClientBuilder().WithScheme(scheme).WithObjects(ns, ws).Build()
	pm := &PodMutator{
		Client:        c,
		CatalogReader: c,
		Decoder:       admission.NewDecoder(scheme),
		KueueEnabled:  true,
	}
	wm := &WorkloadMutator{
		Client:        c,
		CatalogReader: c,
		KueueEnabled:  true,
	}
	agentUser := authenticationv1.UserInfo{
		Username: "system:serviceaccount:team-a:" + naming.ServiceAccountAgentRunner,
		Extra:    map[string]authenticationv1.ExtraValue{"authentication.kubernetes.io/pod-name": {"agent-dev-0"}},
	}

	// CRIT-02: Compliant ws-agent-runner Pod gets automountServiceAccountToken=false auto-injected.
	okPod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: "p-ok", Namespace: "team-a"},
		Spec:       corev1.PodSpec{Containers: []corev1.Container{{Name: "app", Image: "ubuntu:24.04"}}},
	}
	rawOK, _ := json.Marshal(okPod)
	respOK := pm.Handle(ctx, admission.Request{
		AdmissionRequest: admissionv1.AdmissionRequest{
			Operation: admissionv1.Create,
			Namespace: "team-a",
			UserInfo:  agentUser,
			Object:    runtime.RawExtension{Raw: rawOK},
		},
	})
	if !respOK.Allowed {
		t.Fatalf("expected compliant agent Pod allowed, got: %v", respOK.Result)
	}
	var injectedAutomountFalse bool
	for _, p := range respOK.Patches {
		if p.Path == "/spec/automountServiceAccountToken" && p.Value == false {
			injectedAutomountFalse = true
		}
	}
	if !injectedAutomountFalse {
		t.Fatalf("expected automountServiceAccountToken=false patch for ws-agent-runner Pod, got patches: %+v", respOK.Patches)
	}

	// CRIT-02: ws-agent-runner Pod mounting a Secret volume or envFrom Secret or ephemeral PVC must be denied.
	denyPods := []struct {
		name string
		pod  *corev1.Pod
	}{
		{
			name: "secret-volume",
			pod: &corev1.Pod{
				ObjectMeta: metav1.ObjectMeta{Name: "p-sec-vol", Namespace: "team-a"},
				Spec: corev1.PodSpec{
					Volumes:    []corev1.Volume{{Name: "s", VolumeSource: corev1.VolumeSource{Secret: &corev1.SecretVolumeSource{SecretName: "tenant-db-creds"}}}},
					Containers: []corev1.Container{{Name: "app", Image: "ubuntu:24.04"}},
				},
			},
		},
		{
			name: "secret-env",
			pod: &corev1.Pod{
				ObjectMeta: metav1.ObjectMeta{Name: "p-sec-env", Namespace: "team-a"},
				Spec: corev1.PodSpec{
					Containers: []corev1.Container{{
						Name:  "app",
						Image: "ubuntu:24.04",
						Env: []corev1.EnvVar{{
							Name:      "SECRET_KEY",
							ValueFrom: &corev1.EnvVarSource{SecretKeyRef: &corev1.SecretKeySelector{LocalObjectReference: corev1.LocalObjectReference{Name: "tenant-db-creds"}, Key: "k"}},
						}},
					}},
				},
			},
		},
		{
			name: "ephemeral-pvc",
			pod: &corev1.Pod{
				ObjectMeta: metav1.ObjectMeta{Name: "p-eph", Namespace: "team-a"},
				Spec: corev1.PodSpec{
					Volumes: []corev1.Volume{{Name: "e", VolumeSource: corev1.VolumeSource{Ephemeral: &corev1.EphemeralVolumeSource{
						VolumeClaimTemplate: &corev1.PersistentVolumeClaimTemplate{},
					}}}},
					Containers: []corev1.Container{{Name: "app", Image: "ubuntu:24.04"}},
				},
			},
		},
		{
			name: "deprecated-serviceAccount",
			pod: &corev1.Pod{
				ObjectMeta: metav1.ObjectMeta{Name: "p-depsa", Namespace: "team-a"},
				Spec: corev1.PodSpec{
					DeprecatedServiceAccount: naming.ServiceAccountAgentRunner,
					Containers:               []corev1.Container{{Name: "app", Image: "ubuntu:24.04"}},
				},
			},
		},
	}
	for _, tc := range denyPods {
		raw, _ := json.Marshal(tc.pod)
		resp := pm.Handle(ctx, admission.Request{
			AdmissionRequest: admissionv1.AdmissionRequest{
				Operation: admissionv1.Create,
				Namespace: "team-a",
				UserInfo:  agentUser,
				Object:    runtime.RawExtension{Raw: raw},
			},
		})
		if resp.Allowed {
			t.Fatalf("expected agent Pod %q to be denied, but it was allowed", tc.name)
		}
	}

	// CRIT-02: ws-agent-runner CronJob with parallelism > 4 must be denied.
	badCron := &batchv1.CronJob{
		TypeMeta:   metav1.TypeMeta{APIVersion: "batch/v1", Kind: "CronJob"},
		ObjectMeta: metav1.ObjectMeta{Name: "cj-fanout", Namespace: "team-a"},
		Spec: batchv1.CronJobSpec{
			Schedule: "*/5 * * * *",
			JobTemplate: batchv1.JobTemplateSpec{
				Spec: batchv1.JobSpec{
					Parallelism: new(int32(8)),
					Template: corev1.PodTemplateSpec{
						Spec: corev1.PodSpec{
							RestartPolicy: corev1.RestartPolicyNever,
							Containers:    []corev1.Container{{Name: "c", Image: "ubuntu:24.04"}},
						},
					},
				},
			},
		},
	}
	rawCron, _ := json.Marshal(badCron)
	respCron := wm.Handle(ctx, admission.Request{
		AdmissionRequest: admissionv1.AdmissionRequest{
			Operation: admissionv1.Create,
			Namespace: "team-a",
			UserInfo:  agentUser,
			Object:    runtime.RawExtension{Raw: rawCron},
		},
	})
	if respCron.Allowed {
		t.Fatal("expected ws-agent-runner CronJob with parallelism=8 to be denied")
	}
}

func TestAuditFixes_RDMAScaleZeroToOneAndDeletingOwnerRefAndConflictingQueue(t *testing.T) {
	ctx := context.Background()
	scheme := runtime.NewScheme()
	_ = corev1.AddToScheme(scheme)
	_ = appsv1.AddToScheme(scheme)
	_ = v1.AddToScheme(scheme)

	ns := &corev1.Namespace{
		ObjectMeta: metav1.ObjectMeta{
			Name: "team-a",
			Labels: map[string]string{
				naming.LabelWorkspace:          "team-a",
				naming.LabelWebhookMutate:      "true",
				naming.LabelInstanceTypePolicy: "Optional",
				naming.LabelQueueManaged:       "true",
			},
		},
	}
	ws := &v1.Workspace{
		ObjectMeta: metav1.ObjectMeta{Name: "team-a"},
		Spec: v1.WorkspaceSpec{
			Compute: &v1.WorkspaceComputeSpec{
				DefaultQueue: naming.ReservedQueueName,
				Reserved:     &v1.WorkspaceReservedQueueSpec{Enabled: new(true)},
				OnDemand:     &v1.WorkspaceElasticQueueSpec{Enabled: new(true)},
			},
		},
	}
	// Existing RDMA Deployment scaled down to 0 replicas.
	rdmaDep := &appsv1.Deployment{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "rdma-svc",
			Namespace: "team-a",
			Labels: map[string]string{
				naming.LabelNetworkRDMA: "true",
			},
		},
		Spec: appsv1.DeploymentSpec{
			Replicas: new(int32(0)),
			Selector: &metav1.LabelSelector{MatchLabels: map[string]string{"app": "rdma"}},
			Template: corev1.PodTemplateSpec{
				ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{"app": "rdma"}},
				Spec:       corev1.PodSpec{Containers: []corev1.Container{{Name: "c", Image: "ubuntu:24.04"}}},
			},
		},
	}
	c := fake.NewClientBuilder().WithScheme(scheme).WithObjects(ns, ws, rdmaDep).Build()
	wm := &WorkloadMutator{
		Client:        c,
		CatalogReader: c,
		KueueEnabled:  true,
	}

	// HIGH-10: Scaling RDMA Deployment from 0 -> 1 via /scale must be denied.
	scaleObj := &autoscalingv1.Scale{
		ObjectMeta: metav1.ObjectMeta{Name: "rdma-svc", Namespace: "team-a"},
		Spec:       autoscalingv1.ScaleSpec{Replicas: 1},
	}
	rawScale, _ := json.Marshal(scaleObj)
	respScale := wm.Handle(ctx, admission.Request{
		AdmissionRequest: admissionv1.AdmissionRequest{
			Operation:   admissionv1.Update,
			Namespace:   "team-a",
			Name:        "rdma-svc",
			SubResource: "scale",
			Resource:    metav1.GroupVersionResource{Group: "apps", Version: "v1", Resource: "deployments"},
			UserInfo:    authenticationv1.UserInfo{Username: "tenant-alice"},
			Object:      runtime.RawExtension{Raw: rawScale},
		},
	})
	if respScale.Allowed {
		t.Fatal("expected RDMA Deployment /scale 0 -> 1 to be denied")
	}

	// HIGH-10: Deleting workload UPDATE that adds OwnerReferences must NOT hit deleting exemption.
	now := metav1.Now()
	oldDel := &appsv1.Deployment{
		TypeMeta:   metav1.TypeMeta{APIVersion: "apps/v1", Kind: "Deployment"},
		ObjectMeta: metav1.ObjectMeta{Name: "del-dep", Namespace: "team-a", DeletionTimestamp: &now, Finalizers: []string{"test"}},
		Spec:       rdmaDep.Spec,
	}
	newDel := oldDel.DeepCopy()
	newDel.OwnerReferences = []metav1.OwnerReference{{APIVersion: "v1", Kind: "Pod", Name: "fake", UID: "123"}}
	rawOldDel, _ := json.Marshal(oldDel)
	rawNewDel, _ := json.Marshal(newDel)
	var envNew workloadEnvelope
	_ = json.Unmarshal(rawNewDel, &envNew)
	if isDeletingFinalizerOnlyUpdate(admission.Request{
		AdmissionRequest: admissionv1.AdmissionRequest{
			Operation: admissionv1.Update,
			OldObject: runtime.RawExtension{Raw: rawOldDel},
		},
	}, &envNew) {
		t.Fatal("expected deleting UPDATE that modifies OwnerReferences NOT to be exempted")
	}

	// HIGH-12: Conflicting queue-name inside PodTemplate must be denied.
	conflictDep := &appsv1.Deployment{
		TypeMeta: metav1.TypeMeta{APIVersion: "apps/v1", Kind: "Deployment"},
		ObjectMeta: metav1.ObjectMeta{
			Name:      "q-conflict",
			Namespace: "team-a",
			Labels:    map[string]string{labelKueueQueueName: naming.ReservedQueueName},
		},
		Spec: appsv1.DeploymentSpec{
			Replicas: new(int32(1)),
			Selector: &metav1.LabelSelector{MatchLabels: map[string]string{"app": "q"}},
			Template: corev1.PodTemplateSpec{
				ObjectMeta: metav1.ObjectMeta{
					Labels: map[string]string{"app": "q", labelKueueQueueName: naming.OndemandQueueName},
				},
				Spec: corev1.PodSpec{Containers: []corev1.Container{{Name: "c", Image: "ubuntu:24.04"}}},
			},
		},
	}
	rawConflict, _ := json.Marshal(conflictDep)
	respConflict := wm.Handle(ctx, admission.Request{
		AdmissionRequest: admissionv1.AdmissionRequest{
			Operation: admissionv1.Create,
			Namespace: "team-a",
			UserInfo:  authenticationv1.UserInfo{Username: "tenant-alice"},
			Object:    runtime.RawExtension{Raw: rawConflict},
		},
	})
	if respConflict.Allowed || !strings.Contains(respConflict.Result.Message, "conflicting kueue.x-k8s.io/queue-name") {
		t.Fatalf("expected conflicting template queue-name denied, got allowed=%v msg=%v", respConflict.Allowed, respConflict.Result)
	}

	// MED-06: spec.Overhead on PodTemplate must be denied.
	overheadDep := conflictDep.DeepCopy()
	overheadDep.Name = "overhead-dep"
	overheadDep.Spec.Template.Labels = map[string]string{"app": "q"}
	overheadDep.Spec.Template.Spec.Overhead = corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("4")}
	rawOverhead, _ := json.Marshal(overheadDep)
	respOverhead := wm.Handle(ctx, admission.Request{
		AdmissionRequest: admissionv1.AdmissionRequest{
			Operation: admissionv1.Create,
			Namespace: "team-a",
			UserInfo:  authenticationv1.UserInfo{Username: "tenant-alice"},
			Object:    runtime.RawExtension{Raw: rawOverhead},
		},
	})
	if respOverhead.Allowed {
		t.Fatal("expected PodTemplate with spec.Overhead to be denied")
	}

	// MED-06: LeaderWorkerSet must skip default non-spot maxExecutionTime injection; Sandbox gets queue propagation.
	lws := &unstructured.Unstructured{
		Object: map[string]any{
			"apiVersion": "leaderworkerset.x-k8s.io/v1",
			"kind":       "LeaderWorkerSet",
			"metadata": map[string]any{
				"name":      "lws-serve",
				"namespace": "team-a",
				"labels":    map[string]any{labelKueueQueueName: naming.ReservedQueueName},
			},
			"spec": map[string]any{
				"replicas": int64(1),
				"leaderWorkerTemplate": map[string]any{
					"size": int64(1),
					"workerTemplate": map[string]any{
						"spec": map[string]any{
							"containers": []any{map[string]any{"name": "w", "image": "ubuntu:24.04"}},
						},
					},
				},
			},
		},
	}
	rawLWS, _ := json.Marshal(lws.Object)
	respLWS := wm.Handle(ctx, admission.Request{
		AdmissionRequest: admissionv1.AdmissionRequest{
			Operation: admissionv1.Create,
			Namespace: "team-a",
			UserInfo:  authenticationv1.UserInfo{Username: "tenant-alice"},
			Object:    runtime.RawExtension{Raw: rawLWS},
		},
	})
	if !respLWS.Allowed {
		t.Fatalf("expected LeaderWorkerSet allowed, got %v", respLWS.Result)
	}
	for _, p := range respLWS.Patches {
		if strings.Contains(p.Path, "max-exec-time") {
			t.Fatalf("LeaderWorkerSet must not receive default non-spot max-exec-time injection: %+v", p)
		}
	}
}

func TestAuditFixes_BoundStaticPVStillMaskedAndMultiRuleCacheNotPoisoned(t *testing.T) {
	// HIGH-11: A PVC referencing a non-empty static StorageClass provisioner (not matching the rule)
	// whose bound PV uses the CSI driver (e.g. csi.juicefs.com) MUST still match the masking rule!
	ctx := context.Background()
	scheme := runtime.NewScheme()
	_ = corev1.AddToScheme(scheme)
	_ = storagev1.AddToScheme(scheme)

	scStatic := &storagev1.StorageClass{
		ObjectMeta:  metav1.ObjectMeta{Name: "static-jfs"},
		Provisioner: "kubernetes.io/no-provisioner",
	}
	pv := &corev1.PersistentVolume{
		ObjectMeta: metav1.ObjectMeta{Name: "pv-jfs-1"},
		Spec: corev1.PersistentVolumeSpec{
			PersistentVolumeSource: corev1.PersistentVolumeSource{
				CSI: &corev1.CSIPersistentVolumeSource{
					Driver:       "csi.juicefs.com",
					VolumeHandle: "vol-1",
				},
			},
		},
	}
	pvc := &corev1.PersistentVolumeClaim{
		ObjectMeta: metav1.ObjectMeta{Name: "data-pvc", Namespace: "team-a", UID: types.UID("pvc-uid-1")},
		Spec: corev1.PersistentVolumeClaimSpec{
			StorageClassName: new("static-jfs"),
			VolumeName:       "pv-jfs-1",
		},
	}
	c := fake.NewClientBuilder().WithScheme(scheme).WithObjects(scStatic, pv, pvc).Build()
	rules := []platform.CSIConfigMaskRule{
		{
			Provisioner:   "csi.juicefs.com",
			ConfigMapName: "workspace-jfs-mask",
			MountSubPath:  ".config",
			MaskFileName:  "empty",
		},
	}
	res := &csiVolumeResolver{
		pvcReader: c,
		scReader:  c,
		namespace: "team-a",
		rules:     rules,
	}
	matched, ok, err := res.matchPVC(ctx, "data", "data-pvc")
	if err != nil {
		t.Fatalf("matchPVC: %v", err)
	}
	if !ok || matched.ConfigMapName != "workspace-jfs-mask" {
		t.Fatalf("expected static PV with csi.juicefs.com driver to match even with no-provisioner SC, got ok=%v rule=%+v", ok, matched)
	}
}
