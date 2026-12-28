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
	"encoding/json"
	"net/http"
	"os"
	"strings"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/scclabs/workspace/pkg/naming"
)

func metricsReaderClusterRole() string {
	if v := strings.TrimSpace(os.Getenv("METRICS_READER_CLUSTER_ROLE")); v != "" {
		return v
	}
	return "workspace-metrics-reader"
}

var _ = Describe("Control Plane, Admission Plumbing & Metrics", func() {
	It("runs all control-plane components cleanly without RBAC errors or panics", func() {
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
		defer cancel()

		pods := env.WaitAllControlPlanePodsReady(ctx)
		Expect(pods).NotTo(BeEmpty())

		tailLines := int64(200)
		for i := range pods {
			p := &pods[i]
			raw, err := env.Kube.CoreV1().Pods(env.Namespace).GetLogs(p.Name, &corev1.PodLogOptions{
				TailLines: &tailLines,
			}).DoRaw(ctx)
			Expect(err).NotTo(HaveOccurred(), "fetch logs for pod %s", p.Name)
			logs := string(raw)
			Expect(logs).NotTo(ContainSubstring("is forbidden:"), "pod %s must not have 403 RBAC errors", p.Name)
			Expect(logs).NotTo(ContainSubstring("Observed a panic"), "pod %s must not have controller panics", p.Name)
		}

		By("verifying refactored ValidatingAdmissionPolicies, retired CRD VAP absence, zero CEL warnings, and MutatingWebhookConfiguration")
		vaps, err := env.Kube.AdmissionregistrationV1().ValidatingAdmissionPolicies().List(ctx, metav1.ListOptions{})
		Expect(err).NotTo(HaveOccurred())
		vapNames := make(map[string]bool, len(vaps.Items))
		for i := range vaps.Items {
			vap := &vaps.Items[i]
			vapNames[vap.Name] = true
			if strings.HasPrefix(vap.Name, "workspace-") && vap.Status.TypeChecking != nil {
				Expect(vap.Status.TypeChecking.ExpressionWarnings).To(BeEmpty(),
					"VAP %s must have zero CEL type-checking warnings", vap.Name)
			}
		}
		requiredVAPs := []string{
			"workspace-adopt-scope-policy",
			"workspace-job-helper-policy",
			"workspace-namespace-label-guard",
			"workspace-platform-rb-scope-policy",
			"workspace-pod-hardening-policy",
			"workspace-secret-policy",
			"workspace-service-policy",
			"workspace-tenant-policy",
			"workspace-workload-hardening-policy",
			"workspace-workspace-deletion-guard",
		}
		if env.Capabilities.HasKueue {
			requiredVAPs = append(requiredVAPs,
				"workspace-workload-queue-policy",
				"workspace-kueue-workload-policy",
			)
		}
		if env.Capabilities.HasGatewayAPI && env.Capabilities.SharedGatewayName != "" {
			requiredVAPs = append(requiredVAPs, "workspace-httproute-policy")
		}
		for _, required := range requiredVAPs {
			Expect(vapNames[required]).To(BeTrue(), "expected active VAP %s", required)
		}
		// Retired third-party workload CRD VAPs must remain absent after Pod/Kueue-Workload decoupling.
		for _, retired := range []string{
			"workspace-devbox-policy",
			"workspace-devbox-hardening-policy",
			"workspace-devbox-image-policy",
			"workspace-crd-workload-policy",
		} {
			Expect(vapNames[retired]).To(BeFalse(), "retired third-party CRD VAP %s must not be installed", retired)
		}

		mwcs, err := env.Kube.AdmissionregistrationV1().MutatingWebhookConfigurations().List(ctx, metav1.ListOptions{})
		Expect(err).NotTo(HaveOccurred())
		foundMWC := false
		for i := range mwcs.Items {
			if strings.Contains(mwcs.Items[i].Name, "workspace") {
				foundMWC = true
				Expect(mwcs.Items[i].Webhooks).NotTo(BeEmpty())
				break
			}
		}
		Expect(foundMWC).To(BeTrue(), "expected workspace MutatingWebhookConfiguration")

		By("verifying hardware catalog ConfigMap is published with consistent cohort invariant state")
		if env.Capabilities.HasKueue {
			cm, err := env.Kube.CoreV1().ConfigMaps(env.Namespace).Get(ctx, naming.HardwareCatalogConfigMapName, metav1.GetOptions{})
			Expect(err).NotTo(HaveOccurred(), "hardware catalog ConfigMap must exist")
			var catalog struct {
				Phase         string            `json:"phase"`
				InvariantHeld bool              `json:"invariantHeld"`
				Reason        string            `json:"reason"`
				PoolFamilies  map[string]string `json:"poolFamilies"`
			}
			Expect(json.Unmarshal([]byte(cm.Data["catalog.json"]), &catalog)).To(Succeed())
			if env.ExistingCluster {
				Expect(catalog.Phase).To(Or(Equal("Ready"), Equal("Degraded")), "hardware catalog phase must be Ready or Degraded")
				if catalog.Phase == "Ready" {
					Expect(catalog.InvariantHeld).To(BeTrue(), "invariantHeld must be true when catalog phase is Ready")
				}
				Expect(catalog.Reason).NotTo(BeEmpty(), "hardware catalog must publish a non-empty reason")
			} else {
				Expect(catalog.Phase).To(Equal("Ready"))
				Expect(catalog.InvariantHeld).To(BeTrue())
			}
			if env.Capabilities.AvailableGPUModel != "" {
				Expect(catalog.PoolFamilies).NotTo(BeEmpty(), "hardware catalog should serialize poolFamilies")
			}
		}
	})

	It("enforces metrics authentication (401/403) and serves authenticated Prometheus metrics on every component", func() {
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
		defer cancel()

		pods := env.WaitAllControlPlanePodsReady(ctx)

		// Pick one pod per control-plane role; for global-controller, resolve the active leader
		// from the leader-election Lease so reconciler metrics are deterministic regardless of spec order.
		rolePods := map[string]string{}
		for i := range pods {
			role := pods[i].Labels["control-plane"]
			if role == "" {
				role = "controller-manager"
			}
			if _, exists := rolePods[role]; !exists {
				rolePods[role] = pods[i].Name
			}
		}
		if _, hasGlobal := rolePods["global-controller"]; hasGlobal {
			if lease, leaseErr := env.Kube.CoordinationV1().Leases(env.Namespace).Get(
				ctx, "workspace.scclabs.dev-global", metav1.GetOptions{},
			); leaseErr == nil && lease.Spec.HolderIdentity != nil {
				if leaderPod, _, _ := strings.Cut(*lease.Spec.HolderIdentity, "_"); leaderPod != "" {
					for i := range pods {
						if pods[i].Name == leaderPod {
							rolePods["global-controller"] = leaderPod
							break
						}
					}
				}
			}
		}
		Expect(rolePods).NotTo(BeEmpty())

		// Create an ephemeral unprivileged SA (for 403 check) and an authorized SA bound to workspace-metrics-reader (for 200 check).
		unprivSA := &corev1.ServiceAccount{
			ObjectMeta: metav1.ObjectMeta{
				Name:      env.Name("metrics-unpriv"),
				Namespace: env.Namespace,
				Labels:    env.RunLabels(),
			},
		}
		Expect(env.Kube.CoreV1().ServiceAccounts(env.Namespace).Create(ctx, unprivSA, metav1.CreateOptions{})).Error().NotTo(HaveOccurred())
		DeferCleanup(func() {
			_ = env.Kube.CoreV1().ServiceAccounts(env.Namespace).Delete(context.Background(), unprivSA.Name, metav1.DeleteOptions{})
		})

		readerSA := &corev1.ServiceAccount{
			ObjectMeta: metav1.ObjectMeta{
				Name:      env.Name("metrics-reader"),
				Namespace: env.Namespace,
				Labels:    env.RunLabels(),
			},
		}
		Expect(env.Kube.CoreV1().ServiceAccounts(env.Namespace).Create(ctx, readerSA, metav1.CreateOptions{})).Error().NotTo(HaveOccurred())
		DeferCleanup(func() {
			_ = env.Kube.CoreV1().ServiceAccounts(env.Namespace).Delete(context.Background(), readerSA.Name, metav1.DeleteOptions{})
		})

		crbName := env.Name("metrics-reader-crb")
		crb := &rbacv1.ClusterRoleBinding{
			ObjectMeta: metav1.ObjectMeta{
				Name:   crbName,
				Labels: env.RunLabels(),
			},
			RoleRef: rbacv1.RoleRef{
				APIGroup: rbacv1.GroupName,
				Kind:     "ClusterRole",
				Name:     metricsReaderClusterRole(),
			},
			Subjects: []rbacv1.Subject{{
				Kind:      rbacv1.ServiceAccountKind,
				Name:      readerSA.Name,
				Namespace: env.Namespace,
			}},
		}
		Expect(env.Kube.RbacV1().ClusterRoleBindings().Create(ctx, crb, metav1.CreateOptions{})).Error().NotTo(HaveOccurred())
		DeferCleanup(func() {
			_ = env.Kube.RbacV1().ClusterRoleBindings().Delete(context.Background(), crbName, metav1.DeleteOptions{})
		})

		unprivToken, err := env.MintServiceAccountToken(ctx, env.Namespace, unprivSA.Name, 600)
		Expect(err).NotTo(HaveOccurred())
		readerToken, err := env.MintServiceAccountToken(ctx, env.Namespace, readerSA.Name, 600)
		Expect(err).NotTo(HaveOccurred())

		for role, podName := range rolePods {
			By("verifying unauthenticated /metrics returns 401 on " + role + " (" + podName + ")")
			status, _, err := env.PortForwardMetrics(ctx, podName, "")
			Expect(err).NotTo(HaveOccurred())
			Expect(status).To(Equal(http.StatusUnauthorized), "unauthenticated /metrics must be rejected with 401 on %s", podName)

			By("verifying unauthorized SA token returns 403 on " + role + " (" + podName + ")")
			status, _, err = env.PortForwardMetrics(ctx, podName, unprivToken)
			Expect(err).NotTo(HaveOccurred())
			Expect(status).To(Equal(http.StatusForbidden), "unauthorized /metrics must be rejected with 403 on %s", podName)

			By("verifying authorized metrics-reader token returns 200 OK and valid Prometheus output on " + role)
			Eventually(func(g Gomega) {
				code, body, reqErr := env.PortForwardMetrics(ctx, podName, readerToken)
				g.Expect(reqErr).NotTo(HaveOccurred())
				g.Expect(code).To(Equal(http.StatusOK))
				g.Expect(body).To(ContainSubstring("go_goroutines"))
				g.Expect(body).NotTo(ContainSubstring("workspace_cohort_invariant_held 0"),
					"cohort invariant gauge must never emit false-positive 0")
				switch role {
				case "controller-manager":
					g.Expect(body).To(ContainSubstring("controller_runtime_reconcile_total"))
				case "global-controller":
					g.Expect(body).To(ContainSubstring("controller_runtime_reconcile_total"))
					g.Expect(body).To(ContainSubstring("workspace_platform_config_valid 1"))
				case "webhook-server":
					g.Expect(body).To(ContainSubstring("controller_runtime_webhook_requests_total"))
				}
			}, fastTimeout, time.Second).Should(Succeed())
		}
	})
})
