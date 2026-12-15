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
	"errors"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	corev1 "k8s.io/api/core/v1"
	schedulingv1 "k8s.io/api/scheduling/v1"
	storagev1 "k8s.io/api/storage/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes/scheme"
	"sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"

	v1 "github.com/scclabs/workspace/api/v1alpha1"
	"github.com/scclabs/workspace/pkg/platform"
)

var _ = Describe("Dedicated webhook cache prewarming", func() {
	It("serves prewarmed catalog objects while failing closed on uncached high-cardinality types", func() {
		cacheOpts := BuildWebhookCacheOptions(configNamespace)
		cacheOpts.Scheme = scheme.Scheme

		whCache, err := cache.New(cfg, cacheOpts)
		Expect(err).NotTo(HaveOccurred())

		Expect(PrewarmWebhookCache(ctx, whCache, configNamespace)).To(Succeed())

		cacheCtx, cacheCancel := context.WithCancel(ctx)
		defer cacheCancel()
		cacheDone := make(chan error, 1)
		go func() {
			cacheDone <- whCache.Start(cacheCtx)
		}()

		syncCtx, syncCancel := context.WithTimeout(cacheCtx, 15*time.Second)
		defer syncCancel()
		Expect(whCache.WaitForCacheSync(syncCtx)).To(BeTrue())

		cachedClient, err := client.New(cfg, client.Options{
			Scheme: scheme.Scheme,
			Cache:  &client.CacheOptions{Reader: whCache},
		})
		Expect(err).NotTo(HaveOccurred())

		// Every catalog/policy object used by WorkspaceMutator/PodMutator/WorkloadMutator must resolve from cache.
		cm := &corev1.ConfigMap{}
		Expect(cachedClient.Get(cacheCtx, types.NamespacedName{Namespace: configNamespace, Name: platform.ConfigMapName}, cm)).To(Succeed())
		Expect(cm.Data[platform.ConfigKey]).NotTo(BeEmpty())

		ns := &corev1.Namespace{}
		Expect(cachedClient.Get(cacheCtx, types.NamespacedName{Name: configNamespace}, ns)).To(Succeed())

		Expect(cachedClient.List(cacheCtx, &v1.WorkspaceList{})).To(Succeed())
		Expect(cachedClient.List(cacheCtx, &v1.WorkspaceTemplateList{})).To(Succeed())
		Expect(cachedClient.List(cacheCtx, &v1.InstanceTypeList{})).To(Succeed())
		Expect(cachedClient.List(cacheCtx, &schedulingv1.PriorityClassList{})).To(Succeed())
		Expect(cachedClient.List(cacheCtx, &storagev1.StorageClassList{})).To(Succeed())
		Expect(cachedClient.List(cacheCtx, &corev1.ResourceQuotaList{})).To(Succeed())

		// High-cardinality objects must still fail closed (ReaderFailOnMissingInformer=true)
		// without lazily spinning up cluster-wide Secret/Pod informers.
		var notCached *cache.ErrResourceNotCached
		err = cachedClient.Get(cacheCtx, types.NamespacedName{Namespace: configNamespace, Name: "any-secret"}, &corev1.Secret{})
		Expect(errors.As(err, &notCached)).To(BeTrue(), "expected Secret read to fail closed with ErrResourceNotCached, got: %v", err)

		err = cachedClient.Get(cacheCtx, types.NamespacedName{Namespace: configNamespace, Name: "any-pod"}, &corev1.Pod{})
		Expect(errors.As(err, &notCached)).To(BeTrue(), "expected Pod read to fail closed with ErrResourceNotCached, got: %v", err)

		cacheCancel()
		Eventually(cacheDone, 10*time.Second).Should(Receive(BeNil()))
	})
})
