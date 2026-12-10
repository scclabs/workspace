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
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	corev1 "k8s.io/api/core/v1"
	storagev1 "k8s.io/api/storage/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"

	v1 "github.com/scclabs/workspace/api/v1alpha1"
	"github.com/scclabs/workspace/pkg/naming"
)

// simulatePVCProtectionRemoval clears the storage object in-use finalizer of a
// terminating claim so deletion completes in envtest.
func simulatePVCProtectionRemoval(ns, name, finalizer string) error {
	pvc := &corev1.PersistentVolumeClaim{}
	err := k8sClient.Get(context.Background(), types.NamespacedName{Namespace: ns, Name: name}, pvc)
	if apierrors.IsNotFound(err) {
		return nil
	}
	if err != nil {
		return err
	}
	if pvc.DeletionTimestamp.IsZero() || !controllerutil.ContainsFinalizer(pvc, finalizer) {
		return nil
	}
	controllerutil.RemoveFinalizer(pvc, finalizer)
	if err := k8sClient.Update(context.Background(), pvc); err != nil && !apierrors.IsConflict(err) {
		return err
	}
	return nil
}

var _ = Describe("NamespaceStorage controller", func() {
	const (
		timeout  = 15 * time.Second
		interval = 150 * time.Millisecond
	)

	createStorageClass := func(name string) {
		sc := &storagev1.StorageClass{
			ObjectMeta:  metav1.ObjectMeta{Name: name},
			Provisioner: "example.com/" + name,
		}
		Expect(k8sClient.Create(ctx, sc)).To(Succeed())
		DeferCleanup(func() { _ = client.IgnoreNotFound(k8sClient.Delete(ctx, sc)) })
	}

	createNamespace := func(name string) {
		Expect(k8sClient.Create(ctx, &corev1.Namespace{
			ObjectMeta: metav1.ObjectMeta{Name: name},
		})).To(Succeed())
		DeferCleanup(func() {
			_ = client.IgnoreNotFound(k8sClient.Delete(ctx, &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: name}}))
		})
	}

	It("projects volumes and read-only shared datasets as claims", func() {
		const (
			nsName    = "nsstorage-project-a"
			className = "nsstorage-project-sc"
		)
		createNamespace(nsName)
		createStorageClass(className)

		pv := &corev1.PersistentVolume{
			ObjectMeta: metav1.ObjectMeta{Name: "nsstorage-project-pv"},
			Spec: corev1.PersistentVolumeSpec{
				Capacity:                      corev1.ResourceList{corev1.ResourceStorage: resource.MustParse("2Ti")},
				AccessModes:                   []corev1.PersistentVolumeAccessMode{corev1.ReadOnlyMany},
				PersistentVolumeReclaimPolicy: corev1.PersistentVolumeReclaimRetain,
				StorageClassName:              className,
				PersistentVolumeSource: corev1.PersistentVolumeSource{
					HostPath: &corev1.HostPathVolumeSource{Path: "/mnt/datasets/models"},
				},
			},
		}
		Expect(k8sClient.Create(ctx, pv)).To(Succeed())
		DeferCleanup(func() { _ = client.IgnoreNotFound(k8sClient.Delete(ctx, pv)) })

		st := &v1.NamespaceStorage{
			ObjectMeta: metav1.ObjectMeta{Name: nsName},
			Spec: v1.NamespaceStorageSpec{
				StoragePools: []string{className},
				Volumes: []v1.StorageVolumeSpec{{
					Name:             "scratch",
					StorageClassName: className,
					Size:             resource.MustParse("500Gi"),
				}},
				SharedDatasets: []v1.SharedDatasetSpec{{
					Name:       "models",
					VolumeName: pv.Name,
				}},
			},
		}
		Expect(k8sClient.Create(ctx, st)).To(Succeed())
		DeferCleanup(func() { _ = client.IgnoreNotFound(k8sClient.Delete(ctx, st)) })

		Eventually(func(g Gomega) {
			cur := &v1.NamespaceStorage{}
			g.Expect(k8sClient.Get(ctx, types.NamespacedName{Name: nsName}, cur)).To(Succeed())
			g.Expect(meta.IsStatusConditionTrue(cur.Status.Conditions, v1.ConditionReady)).To(BeTrue())
			g.Expect(cur.Status.ObservedGeneration).To(Equal(cur.Generation))
			g.Expect(cur.Status.Volumes).To(HaveLen(2))

			volume := &corev1.PersistentVolumeClaim{}
			g.Expect(k8sClient.Get(ctx, types.NamespacedName{Namespace: nsName, Name: "scratch"}, volume)).To(Succeed())
			g.Expect(volume.Labels[naming.LabelManagedBy]).To(Equal(naming.ManagedBy))
			g.Expect(volume.Labels[naming.LabelOwnerKind]).To(Equal(naming.OwnerKindNamespaceStorage))
			g.Expect(volume.Labels[naming.LabelStorageVolumeKind]).To(Equal(naming.StorageVolumeKindVolume))
			g.Expect(volume.Spec.AccessModes).To(ConsistOf(corev1.ReadWriteMany))
			g.Expect(volume.Spec.StorageClassName).NotTo(BeNil())
			g.Expect(*volume.Spec.StorageClassName).To(Equal(className))
			g.Expect(volume.Spec.Resources.Requests[corev1.ResourceStorage]).To(Equal(resource.MustParse("500Gi")))

			dataset := &corev1.PersistentVolumeClaim{}
			g.Expect(k8sClient.Get(ctx, types.NamespacedName{
				Namespace: nsName, Name: naming.DatasetPVCName("models"),
			}, dataset)).To(Succeed())
			g.Expect(dataset.Labels[naming.LabelManagedDataset]).To(Equal(valueTrue))
			g.Expect(dataset.Labels[naming.LabelDatasetName]).To(Equal("models"))
			g.Expect(dataset.Labels[naming.LabelStorageVolumeKind]).To(Equal(naming.StorageVolumeKindSharedDataset))
			g.Expect(dataset.Spec.AccessModes).To(ConsistOf(corev1.ReadOnlyMany))
			g.Expect(dataset.Spec.VolumeName).To(Equal(pv.Name))
			g.Expect(dataset.Spec.Resources.Requests[corev1.ResourceStorage]).To(Equal(resource.MustParse("2Ti")))
		}, timeout, interval).Should(Succeed())
	})

	It("rejects StorageClasses outside the storagePools allowlist", func() {
		const (
			nsName    = "nsstorage-pool-a"
			allowedSC = "nsstorage-pool-allowed"
			otherSC   = "nsstorage-pool-other"
		)
		createNamespace(nsName)
		createStorageClass(allowedSC)
		createStorageClass(otherSC)

		st := &v1.NamespaceStorage{
			ObjectMeta: metav1.ObjectMeta{Name: nsName},
			Spec: v1.NamespaceStorageSpec{
				StoragePools: []string{allowedSC},
				Volumes: []v1.StorageVolumeSpec{{
					Name:             "denied",
					StorageClassName: otherSC,
					Size:             resource.MustParse("10Gi"),
				}},
			},
		}
		Expect(k8sClient.Create(ctx, st)).To(Succeed())
		DeferCleanup(func() { _ = client.IgnoreNotFound(k8sClient.Delete(ctx, st)) })

		Eventually(func(g Gomega) {
			cur := &v1.NamespaceStorage{}
			g.Expect(k8sClient.Get(ctx, types.NamespacedName{Name: nsName}, cur)).To(Succeed())
			cond := meta.FindStatusCondition(cur.Status.Conditions, v1.ConditionReady)
			g.Expect(cond).NotTo(BeNil())
			g.Expect(cond.Status).To(Equal(metav1.ConditionFalse))
			g.Expect(cond.Reason).To(Equal(reasonStorageClassNotAllowed))
			g.Expect(cur.Status.Volumes).To(HaveLen(1))
			g.Expect(cur.Status.Volumes[0].Phase).To(Equal(storagePhaseInvalid))
		}, timeout, interval).Should(Succeed())

		Consistently(func(g Gomega) {
			g.Expect(apierrors.IsNotFound(k8sClient.Get(ctx, types.NamespacedName{
				Namespace: nsName, Name: "denied",
			}, &corev1.PersistentVolumeClaim{}))).To(BeTrue())
		}, 2*time.Second, interval).Should(Succeed())
	})

	It("protects reserved namespaces", func() {
		st := &v1.NamespaceStorage{
			ObjectMeta: metav1.ObjectMeta{Name: "kube-system"},
			Spec: v1.NamespaceStorageSpec{
				Volumes: []v1.StorageVolumeSpec{{
					Name:             "reserved",
					StorageClassName: "standard",
					Size:             resource.MustParse("1Gi"),
				}},
			},
		}
		Expect(k8sClient.Create(ctx, st)).To(Succeed())
		DeferCleanup(func() { _ = client.IgnoreNotFound(k8sClient.Delete(ctx, st)) })

		Eventually(func(g Gomega) {
			cur := &v1.NamespaceStorage{}
			g.Expect(k8sClient.Get(ctx, types.NamespacedName{Name: "kube-system"}, cur)).To(Succeed())
			cond := meta.FindStatusCondition(cur.Status.Conditions, v1.ConditionReady)
			g.Expect(cond).NotTo(BeNil())
			g.Expect(cond.Reason).To(Equal(reasonReservedNamespace))
		}, timeout, interval).Should(Succeed())

		Expect(apierrors.IsNotFound(k8sClient.Get(ctx, types.NamespacedName{
			Namespace: "kube-system", Name: "reserved",
		}, &corev1.PersistentVolumeClaim{}))).To(BeTrue())
	})

	It("honours reclaimPolicy on teardown: Retain detaches, Delete removes, datasets survive", func() {
		const (
			nsName    = "nsstorage-reclaim-a"
			className = "nsstorage-reclaim-sc"
			// pvcProtectionFinalizer is added by the API server but only cleared by
			// kube-controller-manager, which envtest does not run.
			pvcProtectionFinalizer = "kubernetes.io/pvc-protection"
		)
		createNamespace(nsName)
		createStorageClass(className)

		st := &v1.NamespaceStorage{
			ObjectMeta: metav1.ObjectMeta{Name: nsName},
			Spec: v1.NamespaceStorageSpec{
				StoragePools: []string{className},
				Volumes: []v1.StorageVolumeSpec{
					{Name: "kept", StorageClassName: className, Size: resource.MustParse("1Gi")},
					{
						Name:             "dropped",
						StorageClassName: className,
						Size:             resource.MustParse("1Gi"),
						ReclaimPolicy:    v1.DeletionDelete,
					},
				},
				SharedDatasets: []v1.SharedDatasetSpec{{
					Name:             "weights",
					StorageClassName: className,
					Size:             new(resource.MustParse("10Gi")),
				}},
			},
		}
		Expect(k8sClient.Create(ctx, st)).To(Succeed())

		Eventually(func(g Gomega) {
			cur := &v1.NamespaceStorage{}
			g.Expect(k8sClient.Get(ctx, types.NamespacedName{Name: nsName}, cur)).To(Succeed())
			g.Expect(meta.IsStatusConditionTrue(cur.Status.Conditions, v1.ConditionReady)).To(BeTrue())
			for _, name := range []string{"kept", "dropped", naming.DatasetPVCName("weights")} {
				g.Expect(k8sClient.Get(ctx, types.NamespacedName{
					Namespace: nsName, Name: name,
				}, &corev1.PersistentVolumeClaim{})).To(Succeed())
			}
		}, timeout, interval).Should(Succeed())

		Expect(k8sClient.Delete(ctx, st)).To(Succeed())

		Eventually(func(g Gomega) {
			g.Expect(apierrors.IsNotFound(k8sClient.Get(ctx, types.NamespacedName{
				Name: nsName,
			}, &v1.NamespaceStorage{}))).To(BeTrue())

			// The operator requests deletion; clearing the protection finalizer
			// stands in for the missing kube-controller-manager.
			g.Expect(simulatePVCProtectionRemoval(nsName, "dropped", pvcProtectionFinalizer)).To(Succeed())

			g.Expect(apierrors.IsNotFound(k8sClient.Get(ctx, types.NamespacedName{
				Namespace: nsName, Name: "dropped",
			}, &corev1.PersistentVolumeClaim{}))).To(BeTrue())

			kept := &corev1.PersistentVolumeClaim{}
			g.Expect(k8sClient.Get(ctx, types.NamespacedName{Namespace: nsName, Name: "kept"}, kept)).To(Succeed())
			g.Expect(kept.Labels).NotTo(HaveKey(naming.LabelManagedBy))
			g.Expect(kept.Labels).NotTo(HaveKey(naming.LabelOwnerKind))
			g.Expect(kept.Annotations).NotTo(HaveKey(naming.AnnotationReclaimPolicy))

			dataset := &corev1.PersistentVolumeClaim{}
			g.Expect(k8sClient.Get(ctx, types.NamespacedName{
				Namespace: nsName, Name: naming.DatasetPVCName("weights"),
			}, dataset)).To(Succeed())
			g.Expect(dataset.Labels[naming.LabelManagedDataset]).To(Equal(valueTrue))
			g.Expect(dataset.Labels).NotTo(HaveKey(naming.LabelOwnerKind))
		}, timeout, interval).Should(Succeed())
	})
})
