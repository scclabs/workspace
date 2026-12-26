//go:build e2e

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

package e2e

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"

	workspacev1alpha1 "github.com/scclabs/workspace/api/v1alpha1"
	"github.com/scclabs/workspace/internal/integration/harbor"
	"github.com/scclabs/workspace/pkg/access"
	"github.com/scclabs/workspace/pkg/naming"
)

var _ = Describe("Faults, Concurrency Conflicts, Timeouts, Restarts & Orphan Recovery", func() {
	It("rejects illegal CRD inputs, immutable field mutations, and invalid CLI/SDK arguments", func() {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
		defer cancel()

		By("1. Rejecting invalid Workspace CRD specs via OpenAPI/CEL")
		invalidWorkspaces := []*workspacev1alpha1.Workspace{
			{
				ObjectMeta: metav1.ObjectMeta{Name: "this-workspace-name-is-definitely-longer-than-40-chars"},
				Spec:       workspacev1alpha1.WorkspaceSpec{},
			},
			{
				ObjectMeta: metav1.ObjectMeta{Name: env.Name("bad-deny")},
				Spec: workspacev1alpha1.WorkspaceSpec{
					Network: &workspacev1alpha1.WorkspaceNetworkSpec{
						EgressMode:       workspacev1alpha1.EgressModeDenyAll,
						EgressAllowCIDRs: []string{"1.1.1.1/32"},
					},
				},
			},
			{
				ObjectMeta: metav1.ObjectMeta{Name: env.Name("bad-denyapi")},
				Spec: workspacev1alpha1.WorkspaceSpec{
					Network: &workspacev1alpha1.WorkspaceNetworkSpec{
						EgressMode:         workspacev1alpha1.EgressModeDenyAll,
						AllowKubeAPIServer: new(true),
					},
				},
			},
			{
				ObjectMeta: metav1.ObjectMeta{Name: env.Name("bad-resns")},
				Spec: workspacev1alpha1.WorkspaceSpec{
					Network: &workspacev1alpha1.WorkspaceNetworkSpec{
						EgressAllowNamespaces: []string{"kube-system"},
					},
				},
			},
			{
				ObjectMeta: metav1.ObjectMeta{Name: env.Name("bad-cohort")},
				Spec: workspacev1alpha1.WorkspaceSpec{
					Compute: &workspacev1alpha1.WorkspaceComputeSpec{
						Cohort:   naming.RootCohort,
						OnDemand: &workspacev1alpha1.WorkspaceElasticQueueSpec{Enabled: new(true)},
					},
				},
			},
			{
				ObjectMeta: metav1.ObjectMeta{Name: env.Name("bad-defq")},
				Spec: workspacev1alpha1.WorkspaceSpec{
					Compute: &workspacev1alpha1.WorkspaceComputeSpec{
						DefaultQueue: naming.ReservedQueueName,
						OnDemand:     &workspacev1alpha1.WorkspaceElasticQueueSpec{Enabled: new(true)},
					},
				},
			},
			{
				ObjectMeta: metav1.ObjectMeta{Name: env.Name("bad-noq")},
				Spec: workspacev1alpha1.WorkspaceSpec{
					Compute: &workspacev1alpha1.WorkspaceComputeSpec{
						Reserved: &workspacev1alpha1.WorkspaceReservedQueueSpec{Enabled: new(false)},
						OnDemand: &workspacev1alpha1.WorkspaceElasticQueueSpec{Enabled: new(false)},
						Spot:     &workspacev1alpha1.WorkspaceElasticQueueSpec{Enabled: new(false)},
					},
				},
			},
			{
				ObjectMeta: metav1.ObjectMeta{Name: env.Name("bad-lr")},
				Spec: workspacev1alpha1.WorkspaceSpec{
					Quota: &workspacev1alpha1.WorkspaceQuota{
						LimitRange: &workspacev1alpha1.ContainerLimitRange{
							DefaultRequestCPU: ptrQuantity("4"),
							DefaultCPU:        ptrQuantity("2"),
						},
					},
				},
			},
			{
				ObjectMeta: metav1.ObjectMeta{Name: env.Name("bad-nsmeta")},
				Spec: workspacev1alpha1.WorkspaceSpec{
					NamespaceMetadata: &workspacev1alpha1.NamespaceMetadataSpec{
						Labels: map[string]string{"workspace.scclabs.dev/evil": "1"},
					},
				},
			},
			{
				ObjectMeta: metav1.ObjectMeta{Name: env.Name("bad-bareip")},
				Spec: workspacev1alpha1.WorkspaceSpec{
					Network: &workspacev1alpha1.WorkspaceNetworkSpec{
						EgressMode:       workspacev1alpha1.EgressModeAllowlist,
						EgressAllowCIDRs: []string{"1.2.3.4"},
					},
				},
			},
			{
				ObjectMeta: metav1.ObjectMeta{Name: env.Name("bad-lend")},
				Spec: workspacev1alpha1.WorkspaceSpec{
					Compute: &workspacev1alpha1.WorkspaceComputeSpec{
						Reserved: &workspacev1alpha1.WorkspaceReservedQueueSpec{
							Quotas: []workspacev1alpha1.WorkspaceReservedQuota{{
								GPUModel:         "5090",
								GPUs:             2,
								LendingLimitGPUs: new(int32(4)),
							}},
						},
					},
				},
			},
		}
		for _, bad := range invalidWorkspaces {
			err := env.Client.Create(ctx, bad)
			Expect(err).To(HaveOccurred(), "invalid Workspace %s must be rejected by CEL", bad.Name)
		}

		By("2. Rejecting immutable field mutations on existing Workspace (spec.namespace, adoptExistingNamespace)")
		immName := env.Name("imm-ws")
		env.CreateWorkspace(ctx, &workspacev1alpha1.Workspace{
			ObjectMeta: metav1.ObjectMeta{Name: immName},
			Spec: workspacev1alpha1.WorkspaceSpec{
				Namespace:      immName,
				DeletionPolicy: workspacev1alpha1.DeletionDelete,
			},
		})
		cur := env.WaitWorkspaceReady(ctx, immName)

		mutNS := cur.DeepCopy()
		mutNS.Spec.Namespace = env.Name("other-ns")
		Expect(env.Client.Update(ctx, mutNS)).To(HaveOccurred(), "mutating spec.namespace must fail CEL immutability")

		mutAdopt := cur.DeepCopy()
		mutAdopt.Spec.AdoptExistingNamespace = true
		Expect(env.Client.Update(ctx, mutAdopt)).To(HaveOccurred(), "mutating spec.adoptExistingNamespace must fail CEL immutability")

		By("3. Rejecting invalid InstanceType and ResourcePool CRD specs")
		Expect(env.Client.Create(ctx, &workspacev1alpha1.InstanceType{
			ObjectMeta: metav1.ObjectMeta{Name: env.Name("bad-it-gpu")},
			Spec: workspacev1alpha1.InstanceTypeSpec{
				CPU:    resource.MustParse("4"),
				Memory: resource.MustParse("8Gi"),
				GPU:    1, // missing gpuModel
			},
		})).To(HaveOccurred())

		Expect(env.Client.Create(ctx, &workspacev1alpha1.InstanceType{
			ObjectMeta: metav1.ObjectMeta{Name: env.Name("bad-it-eph0")},
			Spec: workspacev1alpha1.InstanceTypeSpec{
				CPU:              resource.MustParse("2"),
				Memory:           resource.MustParse("4Gi"),
				EphemeralStorage: ptrQuantity("0"),
			},
		})).To(HaveOccurred(), "ephemeralStorage=0 must be rejected by CEL")

		Expect(env.Client.Create(ctx, &workspacev1alpha1.InstanceType{
			ObjectMeta: metav1.ObjectMeta{Name: env.Name("bad-it-ib")},
			Spec: workspacev1alpha1.InstanceTypeSpec{
				CPU:      resource.MustParse("4"),
				Memory:   resource.MustParse("8Gi"),
				GPU:      8,
				GPUModel: "5090",
				RDMA: &workspacev1alpha1.InstanceTypeRDMASpec{
					Mode:        workspacev1alpha1.RDMAModeIB,
					Resources:   corev1.ResourceList{corev1.ResourceName("rdma/hca"): resource.MustParse("1")},
					Annotations: map[string]string{"k8s.v1.cni.cncf.io/networks": "roce"},
				},
			},
		})).To(HaveOccurred(), "IB mode with Multus annotations must be rejected")

		Expect(env.Client.Create(ctx, &workspacev1alpha1.ResourcePool{
			ObjectMeta: metav1.ObjectMeta{Name: env.Name("bad-rp-hc")},
			Spec: workspacev1alpha1.ResourcePoolSpec{
				HealthCheck: &workspacev1alpha1.ResourcePoolHealthCheck{}, // empty healthCheck
			},
		})).To(HaveOccurred())

		Expect(env.Client.Create(ctx, &workspacev1alpha1.ResourcePool{
			ObjectMeta: metav1.ObjectMeta{Name: env.Name("bad-rp-topo")},
			Spec: workspacev1alpha1.ResourcePoolSpec{
				TopologyLevels: []string{"kubernetes.io/hostname", "kubernetes.io/hostname"},
			},
		})).To(HaveOccurred(), "duplicate topologyLevels must be rejected")

		By("4. Rejecting illegal CLI & SDK access inputs")
		_, _, err := env.RunCLI(ctx, "access", "create", "u1", "-w", immName, "-n", immName)
		Expect(err).To(HaveOccurred(), "mutually exclusive -w and -n must fail")

		_, _, err = env.RunCLI(ctx, "access", "create", "system:masters", "-w", immName, "--kind", "Group")
		Expect(err).To(HaveOccurred(), "reserved system: subject must fail")

		_, _, err = env.RunCLI(ctx, "access", "create", "u2", "-w", immName, "--expires-at", "2020-01-01T00:00:00Z")
		Expect(err).To(HaveOccurred(), "past --expires-at must fail")

		_, _, err = env.RunCLI(ctx, "access", "create", "u3", "-w", immName, "--ttl", "-5m")
		Expect(err).To(HaveOccurred(), "negative --ttl must fail")

		_, err = env.AccessClient.Grant(ctx, access.GrantOptions{
			Namespace: "kube-system",
			Kind:      access.KindServiceAccount,
			Subject:   "evil",
			Role:      naming.AccessRoleView,
		})
		Expect(err).To(HaveOccurred(), "SDK Grant against reserved kube-system namespace must fail")
	})

	It("handles optimistic-lock 409 conflicts, concurrent multi-shard provisioning, concurrent access grants, and NamespaceConflict safely", func() {
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
		defer cancel()

		By("1. Triggering real 409 Conflict on stale ResourceVersion and verifying concurrent retried updates converge")
		wsName := env.Name("conc-ws")
		env.CreateWorkspace(ctx, &workspacev1alpha1.Workspace{
			ObjectMeta: metav1.ObjectMeta{Name: wsName},
			Spec: workspacev1alpha1.WorkspaceSpec{
				DeletionPolicy: workspacev1alpha1.DeletionDelete,
				Quota:          &workspacev1alpha1.WorkspaceQuota{MaxPods: 10},
				NamespaceMetadata: &workspacev1alpha1.NamespaceMetadataSpec{
					Labels: map[string]string{"seed": "true"},
				},
			},
		})
		staleCopy := env.WaitWorkspaceReady(ctx, wsName).DeepCopy()

		// Advance ResourceVersion once, then prove staleCopy update hits real 409 Conflict.
		Expect(retryOnConflict(ctx, func() error {
			var cur workspacev1alpha1.Workspace
			if err := env.Client.Get(ctx, types.NamespacedName{Name: wsName}, &cur); err != nil {
				return err
			}
			cur.Spec.DisplayName = "v1"
			return env.Client.Update(ctx, &cur)
		})).To(Succeed())

		staleCopy.Spec.DisplayName = "stale-write"
		conflictErr := env.Client.Update(ctx, staleCopy)
		Expect(apierrors.IsConflict(conflictErr)).To(BeTrue(), "updating stale ResourceVersion must return 409 Conflict")

		// Run 6 concurrent goroutines each adding a unique label under retryOnConflict; verify zero lost updates!
		var wg sync.WaitGroup
		errCh := make(chan error, 6)
		for i := range 6 {
			wg.Add(1)
			go func(idx int) {
				defer wg.Done()
				errCh <- retryOnConflict(ctx, func() error {
					var cur workspacev1alpha1.Workspace
					if err := env.Client.Get(ctx, types.NamespacedName{Name: wsName}, &cur); err != nil {
						return err
					}
					if cur.Spec.NamespaceMetadata == nil {
						cur.Spec.NamespaceMetadata = &workspacev1alpha1.NamespaceMetadataSpec{}
					}
					if cur.Spec.NamespaceMetadata.Labels == nil {
						cur.Spec.NamespaceMetadata.Labels = map[string]string{}
					}
					cur.Spec.NamespaceMetadata.Labels[fmt.Sprintf("worker-%d", idx)] = "ok"
					return env.Client.Update(ctx, &cur)
				})
			}(i)
		}
		wg.Wait()
		close(errCh)
		for e := range errCh {
			Expect(e).NotTo(HaveOccurred())
		}

		env.WaitWorkspaceReady(ctx, wsName)
		Eventually(func(g Gomega) {
			ns, err := env.Kube.CoreV1().Namespaces().Get(ctx, wsName, metav1.GetOptions{})
			g.Expect(err).NotTo(HaveOccurred())
			for i := range 6 {
				g.Expect(ns.Labels[fmt.Sprintf("worker-%d", i)]).To(Equal("ok"), "concurrent label update worker-%d lost", i)
			}
		}, fastTimeout, pollInterval).Should(Succeed())

		By("2. Running concurrent Tier 2 access grants on the same Workspace")
		var accWG sync.WaitGroup
		accErrCh := make(chan error, 4)
		for i := range 4 {
			accWG.Add(1)
			go func(idx int) {
				defer accWG.Done()
				subj := fmt.Sprintf("conc-u%d", idx)
				_, err := env.AccessClient.Grant(ctx, access.GrantOptions{
					Namespace: wsName,
					Workspace: wsName,
					Kind:      access.KindServiceAccount,
					Subject:   subj,
					Role:      naming.AccessRoleView,
				})
				accErrCh <- err
			}(i)
		}
		accWG.Wait()
		close(accErrCh)
		for e := range accErrCh {
			Expect(e).NotTo(HaveOccurred())
		}
		records, err := env.AccessClient.List(ctx, wsName, wsName)
		Expect(err).NotTo(HaveOccurred())
		Expect(records).To(HaveLen(4))
		for i := range 4 {
			_, stderr, delErr := env.RunCLI(ctx, "access", "delete", fmt.Sprintf("conc-u%d", i), "-w", wsName)
			Expect(delErr).NotTo(HaveOccurred(), "delete concurrent user failed: %s", stderr)
		}

		By("3. Provisioning 4 Workspaces in parallel across shards")
		parallelNames := make([]string, 4)
		for i := range 4 {
			parallelNames[i] = env.Name(fmt.Sprintf("par-%d", i))
		}
		var parWG sync.WaitGroup
		parErrCh := make(chan error, 4)
		for _, n := range parallelNames {
			wsObj := &workspacev1alpha1.Workspace{
				ObjectMeta: metav1.ObjectMeta{
					Name:   n,
					Labels: env.RunLabels(),
				},
				Spec: workspacev1alpha1.WorkspaceSpec{
					DeletionPolicy: workspacev1alpha1.DeletionDelete,
					Quota:          &workspacev1alpha1.WorkspaceQuota{MaxPods: 4},
				},
			}
			DeferCleanup(func(name string) func() {
				return func() {
					cleanCtx, cancelClean := context.WithTimeout(context.Background(), 2*time.Minute)
					defer cancelClean()
					_ = env.ForceDeleteWorkspace(cleanCtx, name)
				}
			}(n))
			parWG.Add(1)
			go func(obj *workspacev1alpha1.Workspace) {
				defer parWG.Done()
				parErrCh <- env.Client.Create(ctx, obj)
			}(wsObj)
		}
		parWG.Wait()
		close(parErrCh)
		for e := range parErrCh {
			Expect(e).NotTo(HaveOccurred())
		}
		for _, n := range parallelNames {
			env.WaitWorkspaceReady(ctx, n)
		}

		By("4. Pre-existing unlabeled Namespace without adoptExistingNamespace=true triggers NamespaceConflict and stays untouched")
		conflictNS := env.Name("unowned-ns")
		conflictWS := env.Name("hijack-ws")
		_, err = env.Kube.CoreV1().Namespaces().Create(ctx, &corev1.Namespace{
			ObjectMeta: metav1.ObjectMeta{
				Name:        conflictNS,
				Labels:      env.RunLabels(),
				Annotations: map[string]string{"untouched.e2e.io/marker": "alive"},
			},
		}, metav1.CreateOptions{})
		Expect(err).NotTo(HaveOccurred())
		DeferCleanup(func() {
			_ = env.Kube.CoreV1().Namespaces().Delete(context.Background(), conflictNS, metav1.DeleteOptions{})
		})

		env.CreateWorkspace(ctx, &workspacev1alpha1.Workspace{
			ObjectMeta: metav1.ObjectMeta{Name: conflictWS},
			Spec: workspacev1alpha1.WorkspaceSpec{
				Namespace:      conflictNS,
				DeletionPolicy: workspacev1alpha1.DeletionDelete,
			},
		})
		env.WaitWorkspaceCondition(ctx, conflictWS, workspacev1alpha1.ConditionNamespace, metav1.ConditionFalse, "NamespaceConflict")

		Expect(env.ForceDeleteWorkspace(ctx, conflictWS)).To(Succeed())
		nsAfter, err := env.Kube.CoreV1().Namespaces().Get(ctx, conflictNS, metav1.GetOptions{})
		Expect(err).NotTo(HaveOccurred(), "conflicting Workspace deletion must NEVER delete pre-existing unowned Namespace")
		Expect(nsAfter.Labels).NotTo(HaveKey(naming.LabelWorkspace))
		Expect(nsAfter.Annotations["untouched.e2e.io/marker"]).To(Equal("alive"))
	})

	It("handles dependency unavailability, Harbor HTTP timeouts/TCP disconnects & circuit-breaker recovery, and CLI blackhole timeout", func() {
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
		defer cancel()

		By("1. Missing WorkspaceTemplate dependency reports TemplateResolved=False and converges once template arrives")
		lateTplName := env.Name("late-tpl")
		lateWSName := env.Name("late-ws")
		env.CreateWorkspace(ctx, &workspacev1alpha1.Workspace{
			ObjectMeta: metav1.ObjectMeta{Name: lateWSName},
			Spec: workspacev1alpha1.WorkspaceSpec{
				DeletionPolicy: workspacev1alpha1.DeletionDelete,
				TemplateRef:    &workspacev1alpha1.WorkspaceTemplateRef{Name: lateTplName},
			},
		})
		env.WaitWorkspaceCondition(ctx, lateWSName, naming.ConditionTemplateResolved, metav1.ConditionFalse, "")

		lateTpl := &workspacev1alpha1.WorkspaceTemplate{
			ObjectMeta: metav1.ObjectMeta{Name: lateTplName, Labels: env.RunLabels()},
			Spec: workspacev1alpha1.WorkspaceTemplateSpec{
				Defaults: workspacev1alpha1.WorkspaceTemplateDefaults{
					Quota: &workspacev1alpha1.WorkspaceQuota{MaxPods: 9},
				},
			},
		}
		Expect(env.Client.Create(ctx, lateTpl)).To(Succeed())
		DeferCleanup(func() {
			_ = env.Client.Delete(context.Background(), lateTpl)
		})

		readyLate := env.WaitWorkspaceReady(ctx, lateWSName)
		Expect(readyLate.Spec.Quota).NotTo(BeNil())
		Expect(readyLate.Spec.Quota.MaxPods).To(Equal(int32(9)), "delayed template must materialize cleanly on recovery")

		By("2. Real Harbor Client: slow timeout, abrupt TCP disconnect, 503 circuit-breaker open & half-open recovery")
		var mode atomic.Int32 // 0=hang, 1=disconnect, 2=503, 3=healthy
		srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			switch mode.Load() {
			case 0: // slow blackhole triggering client context deadline
				select {
				case <-r.Context().Done():
				case <-time.After(10 * time.Second):
				}
			case 1: // abrupt TCP disconnect mid-request
				if hj, ok := w.(http.Hijacker); ok {
					if conn, _, err := hj.Hijack(); err == nil {
						_ = conn.Close()
						return
					}
				}
				w.WriteHeader(http.StatusBadGateway)
			case 2: // HTTP 503 outage
				w.WriteHeader(http.StatusServiceUnavailable)
				_, _ = w.Write([]byte("service unavailable"))
			default: // healthy response
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(http.StatusOK)
				_, _ = w.Write([]byte(`{"id":42,"name":"robot$e2e"}`))
			}
		}))
		defer srv.Close()

		hc, err := harbor.NewClient(harbor.Config{
			URL:            srv.URL,
			Username:       "admin",
			Password:       "secret",
			ClusterName:    "e2e",
			Insecure:       true,
			RateLimitQPS:   100,
			RateLimitBurst: 100,
		})
		Expect(err).NotTo(HaveOccurred())

		// (a) Slow blackhole triggers DeadlineExceeded.
		mode.Store(0)
		timeoutCtx, timeoutCancel := context.WithTimeout(ctx, 200*time.Millisecond)
		_, _, err = hc.GetRobot(timeoutCtx, 42)
		timeoutCancel()
		Expect(errors.Is(err, context.DeadlineExceeded)).To(BeTrue(), "slow Harbor upstream must fail with DeadlineExceeded, got %v", err)

		// (b) Abrupt TCP disconnect triggers transport error.
		mode.Store(1)
		_, _, err = hc.GetRobot(ctx, 42)
		Expect(err).To(HaveOccurred(), "abrupt TCP disconnect must return an error")

		// (c) Trip the 5-failure circuit breaker with 503s and confirm fast-fail ErrCircuitOpen.
		mode.Store(2)
		var openErr error
		for range 8 {
			_, _, callErr := hc.GetRobot(ctx, 42)
			if errors.Is(callErr, harbor.ErrCircuitOpen) {
				openErr = callErr
				break
			}
		}
		Expect(errors.Is(openErr, harbor.ErrCircuitOpen)).To(BeTrue(), "consecutive upstream failures must trip circuit breaker")

		// Verify open breaker fast-fails immediately (< 500ms) even if server is hanging.
		mode.Store(0)
		start := time.Now()
		_, _, fastErr := hc.GetRobot(ctx, 42)
		Expect(errors.Is(fastErr, harbor.ErrCircuitOpen)).To(BeTrue())
		Expect(time.Since(start)).To(BeNumerically("<", 500*time.Millisecond), "open circuit breaker must fail fast")

		// (d) Restore upstream healthy and wait for 30s cooldown -> half-open probe must recover!
		mode.Store(3)
		Eventually(func(g Gomega) {
			rob, exists, getErr := hc.GetRobot(ctx, 42)
			g.Expect(getErr).NotTo(HaveOccurred())
			g.Expect(exists).To(BeTrue())
			g.Expect(rob).NotTo(BeNil())
			g.Expect(rob.Name).To(Equal("robot$e2e"))
		}, 40*time.Second, time.Second).Should(Succeed(), "circuit breaker must recover via half-open probe once Harbor returns healthy")

		By("3. CLI unreachable/blackhole API server fails cleanly on timeout without leaking temp files")
		ln, err := net.Listen("tcp", "127.0.0.1:0")
		Expect(err).NotTo(HaveOccurred())
		defer func() { _ = ln.Close() }()
		go func() {
			for {
				conn, accErr := ln.Accept()
				if accErr != nil {
					return
				}
				// Hold connection open silently (blackhole) until listener closes.
				go func(c net.Conn) {
					defer func() { _ = c.Close() }()
					time.Sleep(15 * time.Second)
				}(conn)
			}
		}()

		blackholeKC := filepath.Join(env.TempDir, "blackhole.kubeconfig")
		kcYAML := fmt.Sprintf(`apiVersion: v1
kind: Config
clusters:
- name: blackhole
  cluster:
    server: https://%s
    insecure-skip-tls-verify: true
contexts:
- name: blackhole
  context:
    cluster: blackhole
    user: blackhole
current-context: blackhole
users:
- name: blackhole
  user:
    token: fake-token
`, ln.Addr().String())
		Expect(os.WriteFile(blackholeKC, []byte(kcYAML), 0o600)).To(Succeed())

		cliTimeoutCtx, cliCancel := context.WithTimeout(ctx, 3*time.Second)
		defer cliCancel()
		_, _, cliErr := env.RunCLI(cliTimeoutCtx, "--kubeconfig", blackholeKC, "status")
		Expect(cliErr).To(HaveOccurred(), "CLI against blackhole API server must fail on timeout")
	})

	It("recovers cleanly across shard controller restart, global leader failover, and webhook HA failover", func() {
		if strings.EqualFold(os.Getenv("E2E_SKIP_DISRUPTIVE"), "true") {
			Skip("Disruptive pod-restart failover tests skipped via E2E_SKIP_DISRUPTIVE=true")
		}

		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
		defer cancel()

		By("1. Deleting the owning shard pod mid-reconcile and verifying recovery + convergence")
		shardWS := env.Name("rst-shard")
		env.CreateWorkspace(ctx, &workspacev1alpha1.Workspace{
			ObjectMeta: metav1.ObjectMeta{Name: shardWS},
			Spec: workspacev1alpha1.WorkspaceSpec{
				DeletionPolicy: workspacev1alpha1.DeletionDelete,
				Quota:          &workspacev1alpha1.WorkspaceQuota{MaxPods: 6},
				Compute: &workspacev1alpha1.WorkspaceComputeSpec{
					InstanceTypePolicy: workspacev1alpha1.InstanceTypePolicyOptional,
				},
			},
		})
		curShardWS := env.WaitWorkspaceReady(ctx, shardWS)

		var shardPodName string
		if env.Capabilities.SplitControlPlane {
			ordinal := curShardWS.Labels[naming.LabelShard]
			Expect(ordinal).NotTo(BeEmpty(), "sharded Workspace must carry shard label")
			shardPodName = fmt.Sprintf("workspace-controller-manager-%s", ordinal)
		} else {
			pods := env.WaitAllControlPlanePodsReady(ctx)
			shardPodName = pods[0].Name
		}

		oldShardPod, err := env.Kube.CoreV1().Pods(env.Namespace).Get(ctx, shardPodName, metav1.GetOptions{})
		Expect(err).NotTo(HaveOccurred())
		oldShardUID := oldShardPod.UID

		// Delete shard pod and immediately submit a spec mutation while it restarts.
		Expect(env.Kube.CoreV1().Pods(env.Namespace).Delete(ctx, shardPodName, metav1.DeleteOptions{})).To(Succeed())
		Expect(retryOnConflict(ctx, func() error {
			var cur workspacev1alpha1.Workspace
			if err := env.Client.Get(ctx, types.NamespacedName{Name: shardWS}, &cur); err != nil {
				return err
			}
			cur.Spec.Quota.MaxPods = 14
			return env.Client.Update(ctx, &cur)
		})).To(Succeed())

		Eventually(func(g Gomega) {
			p, getErr := env.Kube.CoreV1().Pods(env.Namespace).Get(ctx, shardPodName, metav1.GetOptions{})
			g.Expect(getErr).NotTo(HaveOccurred())
			g.Expect(p.UID).NotTo(Equal(oldShardUID), "shard pod must be recreated")
			g.Expect(isPodReady(p)).To(BeTrue(), "restarted shard pod must reach Ready=True")
		}, 3*time.Minute, time.Second).Should(Succeed())

		env.WaitWorkspaceReady(ctx, shardWS)
		Eventually(func(g Gomega) {
			rq, getErr := env.Kube.CoreV1().ResourceQuotas(shardWS).Get(ctx, naming.NamespaceResourceQuotaName, metav1.GetOptions{})
			g.Expect(getErr).NotTo(HaveOccurred())
			g.Expect(rq.Spec.Hard[corev1.ResourcePods]).To(Equal(resource.MustParse("14")))
		}, defaultTimeout, pollInterval).Should(Succeed(), "restarted shard controller must reconcile in-flight update")

		By("2. Failing over global-controller leader pod and verifying lease transfer + catalog health")
		if env.Capabilities.SplitControlPlane {
			lease, leaseErr := env.Kube.CoordinationV1().Leases(env.Namespace).Get(ctx, "workspace.scclabs.dev-global", metav1.GetOptions{})
			Expect(leaseErr).NotTo(HaveOccurred())
			Expect(lease.Spec.HolderIdentity).NotTo(BeNil())
			oldHolder := *lease.Spec.HolderIdentity
			leaderPodName, _, _ := strings.Cut(oldHolder, "_")
			Expect(leaderPodName).NotTo(BeEmpty())

			Expect(env.Kube.CoreV1().Pods(env.Namespace).Delete(ctx, leaderPodName, metav1.DeleteOptions{})).To(Succeed())

			Eventually(func(g Gomega) {
				curLease, err := env.Kube.CoordinationV1().Leases(env.Namespace).Get(ctx, "workspace.scclabs.dev-global", metav1.GetOptions{})
				g.Expect(err).NotTo(HaveOccurred())
				g.Expect(curLease.Spec.HolderIdentity).NotTo(BeNil())
				g.Expect(*curLease.Spec.HolderIdentity).NotTo(Equal(oldHolder), "leader lease must fail over to a new holder")
			}, 2*time.Minute, time.Second).Should(Succeed())

			env.WaitAllControlPlanePodsReady(ctx)
		}

		By("3. Deleting one webhook replica under continuous concurrent DryRun admission traffic (zero-downtime HA)")
		webhookPods, err := env.Kube.CoreV1().Pods(env.Namespace).List(ctx, metav1.ListOptions{
			LabelSelector: "control-plane=webhook-server",
		})
		Expect(err).NotTo(HaveOccurred())
		if len(webhookPods.Items) >= 2 {
			targetWebhook := webhookPods.Items[0].Name
			stopTraffic := make(chan struct{})
			var trafficErrs atomic.Int32
			var trafficOK atomic.Int32
			var firstTrafficErr atomic.Value
			var trafficWG sync.WaitGroup

			trafficWG.Go(func() {
				dryRun := metav1.CreateOptions{DryRun: []string{metav1.DryRunAll}}
				pod := &corev1.Pod{
					ObjectMeta: metav1.ObjectMeta{Name: "ha-probe", Namespace: shardWS},
					Spec: corev1.PodSpec{
						Containers: []corev1.Container{{Name: "c", Image: env.SafeImage()}},
					},
				}
				for {
					select {
					case <-stopTraffic:
						return
					default:
						if _, callErr := env.Kube.CoreV1().Pods(shardWS).Create(ctx, pod, dryRun); callErr != nil {
							trafficErrs.Add(1)
							firstTrafficErr.CompareAndSwap(nil, callErr.Error())
						} else {
							trafficOK.Add(1)
						}
						time.Sleep(150 * time.Millisecond)
					}
				}
			})

			Expect(env.Kube.CoreV1().Pods(env.Namespace).Delete(ctx, targetWebhook, metav1.DeleteOptions{})).To(Succeed())
			// Wait for the deleted pod to finish draining and exit AND for >= 2 ready replacement replicas to be serving.
			Eventually(func(g Gomega) {
				_, getErr := env.Kube.CoreV1().Pods(env.Namespace).Get(ctx, targetWebhook, metav1.GetOptions{})
				g.Expect(apierrors.IsNotFound(getErr)).To(BeTrue(), "deleted webhook pod %s must finish draining and terminate", targetWebhook)

				curList, listErr := env.Kube.CoreV1().Pods(env.Namespace).List(ctx, metav1.ListOptions{
					LabelSelector: "control-plane=webhook-server",
				})
				g.Expect(listErr).NotTo(HaveOccurred())
				readyCount := 0
				for i := range curList.Items {
					if curList.Items[i].DeletionTimestamp.IsZero() && isPodReady(&curList.Items[i]) {
						readyCount++
					}
				}
				g.Expect(readyCount).To(BeNumerically(">=", 2), "replacement webhook pod must become Ready")
			}, 3*time.Minute, time.Second).Should(Succeed())
			close(stopTraffic)
			trafficWG.Wait()

			Expect(trafficOK.Load()).To(BeNumerically(">", 5), "expected active admission requests during webhook failover")
			Expect(trafficErrs.Load()).To(Equal(int32(0)), "HA webhook failover must not drop admission requests (firstErr=%v)", firstTrafficErr.Load())
		}
	})

	It("recovers cleanly from stuck foreign finalizers and reclaims 100% of resources after simulated mid-flight crash", func() {
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
		defer cancel()

		By("1. Foreign finalizer holds Workspace in Terminating cleanly; removing it completes full teardown with zero orphans")
		finWS := env.Name("stuck-fin")
		env.CreateWorkspace(ctx, &workspacev1alpha1.Workspace{
			ObjectMeta: metav1.ObjectMeta{
				Name:       finWS,
				Finalizers: []string{e2eForeignFin},
			},
			Spec: workspacev1alpha1.WorkspaceSpec{
				DeletionPolicy: workspacev1alpha1.DeletionDelete,
				Quota:          &workspacev1alpha1.WorkspaceQuota{MaxPods: 8},
				Compute: &workspacev1alpha1.WorkspaceComputeSpec{
					OnDemand: &workspacev1alpha1.WorkspaceElasticQueueSpec{Enabled: new(true)},
				},
			},
		})
		env.WaitWorkspaceReady(ctx, finWS)

		// Attach a Tier 2 account before deletion.
		_, err := env.AccessClient.Grant(ctx, access.GrantOptions{
			Namespace: finWS,
			Workspace: finWS,
			Kind:      access.KindServiceAccount,
			Subject:   "fin-user",
			Role:      naming.AccessRoleView,
		})
		Expect(err).NotTo(HaveOccurred())

		// Issue DELETE while foreign finalizer holds Workspace open.
		Expect(env.Client.Delete(ctx, &workspacev1alpha1.Workspace{ObjectMeta: metav1.ObjectMeta{Name: finWS}})).To(Succeed())

		Eventually(func(g Gomega) {
			var cur workspacev1alpha1.Workspace
			g.Expect(env.Client.Get(ctx, types.NamespacedName{Name: finWS}, &cur)).To(Succeed())
			g.Expect(cur.DeletionTimestamp.IsZero()).To(BeFalse(), "Workspace must have DeletionTimestamp set")
			g.Expect(cur.Finalizers).To(ContainElement(e2eForeignFin))
		}, fastTimeout, pollInterval).Should(Succeed())

		// Unblock by removing the foreign finalizer; controller must clean up Workspace, Namespace, and Queues.
		Expect(retryOnConflict(ctx, func() error {
			var cur workspacev1alpha1.Workspace
			if err := env.Client.Get(ctx, types.NamespacedName{Name: finWS}, &cur); err != nil {
				return err
			}
			controllerutil.RemoveFinalizer(&cur, e2eForeignFin)
			return env.Client.Update(ctx, &cur)
		})).To(Succeed())

		Eventually(func() bool {
			var cur workspacev1alpha1.Workspace
			return apierrors.IsNotFound(env.Client.Get(ctx, types.NamespacedName{Name: finWS}, &cur))
		}, defaultTimeout, pollInterval).Should(BeTrue(), "unblocked Workspace must finish deleting cleanly")
		env.WaitNamespaceGone(ctx, finWS)

		// Verify Tier 2 SA in workspace-accounts is also cleaned up cleanly when Workspace is deleted (or deleted via CLI/Kube).
		finSAName := naming.TenantServiceAccountName(finWS, "fin-user")
		Eventually(func() bool {
			_, getErr := env.Kube.CoreV1().ServiceAccounts(env.AccountsNS).Get(ctx, finSAName, metav1.GetOptions{})
			return apierrors.IsNotFound(getErr)
		}, fastTimeout, pollInterval).Should(BeTrue(), "Workspace deletion must clean up Tier 2 ServiceAccount in workspace-accounts")

		By("2. Simulating an aborted/crashed run with protected Workspace, foreign finalizer, templates, pools, and Tier 1/2 accounts, then sweeping 100% orphans")
		crashRunID := generateRunID()
		crashLabels := env.RunLabelsFor(crashRunID)
		crashWS := env.NameForRun(crashRunID, "crash-ws")
		crashTpl := env.NameForRun(crashRunID, "crash-tpl")
		crashIT := env.NameForRun(crashRunID, "crash-it")
		crashRP := env.NameForRun(crashRunID, "crash-rp")
		crashAdoptedNS := env.NameForRun(crashRunID, "crash-ns")
		crashMgr := env.NameForRun(crashRunID, "mgr")

		// Always ensure even a failure inside this block won't leak crashRunID resources.
		DeferCleanup(func() {
			cleanCtx, cleanCancel := context.WithTimeout(context.Background(), 2*time.Minute)
			defer cleanCancel()
			_ = env.SweepOrphans(cleanCtx, crashRunID)
		})

		Expect(env.Client.Create(ctx, &workspacev1alpha1.WorkspaceTemplate{
			ObjectMeta: metav1.ObjectMeta{Name: crashTpl, Labels: crashLabels},
			Spec: workspacev1alpha1.WorkspaceTemplateSpec{
				Defaults: workspacev1alpha1.WorkspaceTemplateDefaults{
					Quota: &workspacev1alpha1.WorkspaceQuota{MaxPods: 5},
				},
			},
		})).To(Succeed())

		Expect(env.Client.Create(ctx, &workspacev1alpha1.InstanceType{
			ObjectMeta: metav1.ObjectMeta{Name: crashIT, Labels: crashLabels},
			Spec: workspacev1alpha1.InstanceTypeSpec{
				CPU:    resource.MustParse("1"),
				Memory: resource.MustParse("1Gi"),
			},
		})).To(Succeed())

		Expect(env.Client.Create(ctx, &workspacev1alpha1.ResourcePool{
			ObjectMeta: metav1.ObjectMeta{Name: crashRP, Labels: crashLabels},
			Spec: workspacev1alpha1.ResourcePoolSpec{
				NodeSelector: map[string]string{"e2e.scclabs.dev/crash": crashRunID},
			},
		})).To(Succeed())

		_, err = env.Kube.CoreV1().Namespaces().Create(ctx, &corev1.Namespace{
			ObjectMeta: metav1.ObjectMeta{Name: crashAdoptedNS, Labels: crashLabels},
		}, metav1.CreateOptions{})
		Expect(err).NotTo(HaveOccurred())

		Expect(env.Client.Create(ctx, &workspacev1alpha1.Workspace{
			ObjectMeta: metav1.ObjectMeta{
				Name:       crashWS,
				Labels:     crashLabels,
				Finalizers: []string{e2eForeignFin},
			},
			Spec: workspacev1alpha1.WorkspaceSpec{
				DeletionProtection: new(true),
				DeletionPolicy:     workspacev1alpha1.DeletionDelete,
				TemplateRef:        &workspacev1alpha1.WorkspaceTemplateRef{Name: crashTpl},
			},
		})).To(Succeed())
		env.WaitWorkspaceReady(ctx, crashWS)

		// Create Tier 1 and Tier 2 identity resources simulating mid-test abort before cleanup.
		_, stderr, err := env.RunCLI(ctx, "platform", "create", crashMgr)
		Expect(err).NotTo(HaveOccurred(), "create crash Tier 1 manager failed: %s", stderr)

		_, err = env.AccessClient.Grant(ctx, access.GrantOptions{
			Namespace: crashWS,
			Workspace: crashWS,
			Kind:      access.KindServiceAccount,
			Subject:   "orphaned-user",
			Role:      naming.AccessRoleView,
		})
		Expect(err).NotTo(HaveOccurred())

		// Invoke crash-recovery orphan sweeper and assert 0 leftover resources across the entire cluster!
		Expect(env.SweepOrphans(ctx, crashRunID)).To(Succeed())
		env.AssertZeroOrphans(ctx, crashRunID)
	})
})
