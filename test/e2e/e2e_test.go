//go:build e2e
// +build e2e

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
	"fmt"
	"os"
	"os/exec"
	"strings"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"github.com/scclabs/workspace/test/utils"
)

const (
	namespace                 = "workspace-system"
	serviceAccountName        = "workspace-controller-manager"
	metricsServiceName        = "workspace-controller-manager-metrics-service"
	metricsClusterRoleBinding = "workspace-e2e-metrics-binding"
	curlMetricsPodName        = "curl-metrics"
	curlImage                 = "curlimages/curl:8.12.1"
	e2eTemplateName           = "e2e-default-tpl"
	e2eWorkspaceName          = "e2e-smoke-ws"
)

// metricsReaderClusterRole is the ClusterRole granting /metrics scrape access.
func metricsReaderClusterRole() string {
	if v := os.Getenv("METRICS_READER_CLUSTER_ROLE"); v != "" {
		return v
	}
	return "workspace-metrics-reader"
}

var _ = Describe("Manager", Ordered, func() {
	var controllerPodName string

	BeforeAll(func() {
		By("creating manager namespace")
		cmd := exec.Command("kubectl", "create", "ns", namespace)
		_, err := utils.Run(cmd)
		Expect(err).NotTo(HaveOccurred(), "Failed to create namespace")

		By("labeling the namespace to enforce the restricted security policy")
		cmd = exec.Command("kubectl", "label", "--overwrite", "ns", namespace,
			"pod-security.kubernetes.io/enforce=restricted")
		_, err = utils.Run(cmd)
		Expect(err).NotTo(HaveOccurred(), "Failed to label namespace with restricted policy")

		// BUG-27: Deploy via Helm only (chart installs CRDs directly without colliding with `make install`).
		By("deploying the controller-manager and CRDs via Helm")
		cmd = exec.Command("make", "helm-deploy",
			fmt.Sprintf("IMG=%s", managerImage),
			fmt.Sprintf("HELM_NAMESPACE=%s", namespace),
		)
		_, err = utils.Run(cmd)
		Expect(err).NotTo(HaveOccurred(), "Failed to deploy the controller-manager")
	})

	AfterAll(func() {
		By("cleaning up e2e Workspace and WorkspaceTemplate CRs")
		_, _ = utils.Run(exec.Command("kubectl", "delete", "workspace", e2eWorkspaceName, "--ignore-not-found"))
		_, _ = utils.Run(exec.Command("kubectl", "delete", "workspacetemplate", e2eTemplateName, "--ignore-not-found"))
		_, _ = utils.Run(exec.Command("kubectl", "delete", "ns", e2eWorkspaceName, "--ignore-not-found"))

		By("cleaning up the curl pod and metrics ClusterRoleBinding")
		_, _ = utils.Run(exec.Command("kubectl", "delete", "pod", curlMetricsPodName, "-n", namespace, "--ignore-not-found"))
		_, _ = utils.Run(exec.Command("kubectl", "delete", "clusterrolebinding", metricsClusterRoleBinding, "--ignore-not-found"))

		By("uninstalling the controller-manager Helm release")
		_, _ = utils.Run(exec.Command("make", "helm-uninstall", fmt.Sprintf("HELM_NAMESPACE=%s", namespace)))

		By("uninstalling CRDs")
		_, _ = utils.Run(exec.Command("make", "uninstall"))

		By("removing manager namespace")
		_, _ = utils.Run(exec.Command("kubectl", "delete", "ns", namespace, "--ignore-not-found"))
	})

	AfterEach(func() {
		specReport := CurrentSpecReport()
		if specReport.Failed() {
			if controllerPodName != "" {
				By("Fetching controller manager pod logs")
				if controllerLogs, err := utils.Run(exec.Command("kubectl", "logs", controllerPodName, "-n", namespace)); err == nil {
					_, _ = fmt.Fprintf(GinkgoWriter, "Controller logs:\n %s", controllerLogs)
				}
				By("Fetching controller manager pod description")
				if podDescription, err := utils.Run(exec.Command("kubectl", "describe", "pod", controllerPodName, "-n", namespace)); err == nil {
					_, _ = fmt.Fprintf(GinkgoWriter, "Pod description:\n%s", podDescription)
				}
			}

			By("Fetching Kubernetes events")
			if eventsOutput, err := utils.Run(exec.Command("kubectl", "get", "events", "-n", namespace, "--sort-by=.lastTimestamp")); err == nil {
				_, _ = fmt.Fprintf(GinkgoWriter, "Kubernetes events:\n%s", eventsOutput)
			}

			By("Fetching curl-metrics logs")
			if metricsOutput, err := utils.Run(exec.Command("kubectl", "logs", curlMetricsPodName, "-n", namespace)); err == nil {
				_, _ = fmt.Fprintf(GinkgoWriter, "Metrics logs:\n%s", metricsOutput)
			}
		}
	})

	SetDefaultEventuallyTimeout(2 * time.Minute)
	SetDefaultEventuallyPollingInterval(time.Second)

	Context("Manager", func() {
		It("should run cleanly and become Ready without RBAC errors", func() {
			By("validating that the controller-manager pod is running and Ready")
			verifyControllerUp := func(g Gomega) {
				cmd := exec.Command("kubectl", "get",
					"pods", "-l", "control-plane=controller-manager",
					"-o", "go-template={{ range .items }}"+
						"{{ if not .metadata.deletionTimestamp }}"+
						"{{ .metadata.name }}"+
						"{{ \"\\n\" }}{{ end }}{{ end }}",
					"-n", namespace,
				)
				podOutput, err := utils.Run(cmd)
				g.Expect(err).NotTo(HaveOccurred(), "Failed to retrieve controller-manager pod information")
				podNames := utils.GetNonEmptyLines(podOutput)
				g.Expect(podNames).To(HaveLen(1), "expected 1 controller pod running")
				controllerPodName = podNames[0]
				g.Expect(controllerPodName).To(ContainSubstring("controller-manager"))

				phase, err := utils.Run(exec.Command("kubectl", "get", "pods", controllerPodName,
					"-o", "jsonpath={.status.phase}", "-n", namespace))
				g.Expect(err).NotTo(HaveOccurred())
				g.Expect(phase).To(Equal("Running"))

				ready, err := utils.Run(exec.Command("kubectl", "get", "pod", controllerPodName, "-n", namespace,
					"-o", "jsonpath={.status.conditions[?(@.type=='Ready')].status}"))
				g.Expect(err).NotTo(HaveOccurred())
				g.Expect(ready).To(Equal("True"), "Controller pod must reach Ready=True (BUG-01)")
			}
			Eventually(verifyControllerUp, 3*time.Minute, time.Second).Should(Succeed())

			By("verifying controller logs contain zero Forbidden RBAC errors")
			logs, err := utils.Run(exec.Command("kubectl", "logs", controllerPodName, "-n", namespace))
			Expect(err).NotTo(HaveOccurred())
			Expect(logs).NotTo(ContainSubstring("is forbidden:"), "Default installation must not trigger 403 RBAC errors")
		})

		It("should serve authenticated metrics via projected ServiceAccount token", func() {
			By("creating a ClusterRoleBinding for metrics scraping")
			_, err := utils.Run(exec.Command("kubectl", "create", "clusterrolebinding", metricsClusterRoleBinding,
				fmt.Sprintf("--clusterrole=%s", metricsReaderClusterRole()),
				fmt.Sprintf("--serviceaccount=%s:%s", namespace, serviceAccountName),
			))
			Expect(err).NotTo(HaveOccurred(), "Failed to create ClusterRoleBinding")

			By("validating that the metrics service is available")
			_, err = utils.Run(exec.Command("kubectl", "get", "service", metricsServiceName, "-n", namespace))
			Expect(err).NotTo(HaveOccurred(), "Metrics service should exist")

			By("verifying that the controller manager is serving the metrics server")
			Eventually(func(g Gomega) {
				output, err := utils.Run(exec.Command("kubectl", "logs", controllerPodName, "-n", namespace))
				g.Expect(err).NotTo(HaveOccurred())
				g.Expect(output).To(ContainSubstring("Serving metrics server"))
			}, 3*time.Minute, time.Second).Should(Succeed())

			// BUG-27: Use a projected serviceAccountToken volume instead of passing a raw
			// bearer token on the Pod command line, use a pinned curl image, and force HTTP/1.1
			// or accept HTTP/2 200 status lines.
			By("creating the curl-metrics pod with a projected ServiceAccount token volume")
			podManifest := fmt.Sprintf(`{
				"apiVersion": "v1",
				"kind": "Pod",
				"metadata": {"name": "%s", "namespace": "%s"},
				"spec": {
					"restartPolicy": "Never",
					"serviceAccountName": "%s",
					"volumes": [{
						"name": "metrics-token",
						"projected": {
							"sources": [{
								"serviceAccountToken": {
									"path": "token",
									"expirationSeconds": 600
								}
							}]
						}
					}],
					"containers": [{
						"name": "curl",
						"image": "%s",
						"command": ["/bin/sh", "-c"],
						"args": [
							"TOKEN=$(cat /var/run/secrets/metrics/token); for i in $(seq 1 30); do curl -sS -i --http1.1 -k -H \"Authorization: Bearer ${TOKEN}\" https://%s.%s.svc.cluster.local:8443/metrics && exit 0 || sleep 2; done; exit 1"
						],
						"volumeMounts": [{
							"name": "metrics-token",
							"mountPath": "/var/run/secrets/metrics",
							"readOnly": true
						}],
						"securityContext": {
							"readOnlyRootFilesystem": true,
							"allowPrivilegeEscalation": false,
							"capabilities": {"drop": ["ALL"]},
							"runAsNonRoot": true,
							"runAsUser": 1000,
							"seccompProfile": {"type": "RuntimeDefault"}
						}
					}]
				}
			}`, curlMetricsPodName, namespace, serviceAccountName, curlImage, metricsServiceName, namespace)
			cmd := exec.Command("kubectl", "apply", "-f", "-")
			cmd.Stdin = strings.NewReader(podManifest)
			_, err = utils.Run(cmd)
			Expect(err).NotTo(HaveOccurred(), "Failed to create curl-metrics pod")

			By("waiting for the curl-metrics pod to complete")
			Eventually(func(g Gomega) {
				output, err := utils.Run(exec.Command("kubectl", "get", "pods", curlMetricsPodName,
					"-o", "jsonpath={.status.phase}", "-n", namespace))
				g.Expect(err).NotTo(HaveOccurred())
				g.Expect(output).To(Equal("Succeeded"))
			}, 3*time.Minute, time.Second).Should(Succeed())

			By("checking metrics response and confirming no false-positive cohort invariant alarm")
			Eventually(func(g Gomega) {
				metricsOutput, err := getMetricsOutput()
				g.Expect(err).NotTo(HaveOccurred(), "Failed to retrieve logs from curl pod")
				g.Expect(metricsOutput).NotTo(BeEmpty())
				g.Expect(metricsOutput).To(SatisfyAny(
					ContainSubstring("HTTP/1.1 200 OK"),
					ContainSubstring("HTTP/2 200"),
				))
				g.Expect(metricsOutput).To(ContainSubstring("controller_runtime_reconcile_total"))
				g.Expect(metricsOutput).NotTo(ContainSubstring("workspace_cohort_invariant_held 0"),
					"Cohort invariant gauge must not emit 0 when no CohortProjectionReconciler observation has run (BUG-07)")
			}, 2*time.Minute, time.Second).Should(Succeed())
		})

		It("should materialize WorkspaceTemplate and reconcile a Workspace to Ready=True", func() {
			By("creating a WorkspaceTemplate and referencing Workspace")
			manifests := fmt.Sprintf(`apiVersion: workspace.scclabs.dev/v1alpha1
kind: WorkspaceTemplate
metadata:
  name: %s
spec:
  defaults:
    quota:
      maxPods: 16
    network:
      egressMode: AllowAll
---
apiVersion: workspace.scclabs.dev/v1alpha1
kind: Workspace
metadata:
  name: %s
spec:
  displayName: E2E Smoke Workspace
  templateRef:
    name: %s
  deletionPolicy: Delete
`, e2eTemplateName, e2eWorkspaceName, e2eTemplateName)
			cmd := exec.Command("kubectl", "apply", "-f", "-")
			cmd.Stdin = strings.NewReader(manifests)
			_, err := utils.Run(cmd)
			Expect(err).NotTo(HaveOccurred(), "Failed to apply WorkspaceTemplate and Workspace")

			By("waiting for Workspace to materialize template defaults and reach Ready=True")
			Eventually(func(g Gomega) {
				ready, err := utils.Run(exec.Command("kubectl", "get", "workspace", e2eWorkspaceName,
					"-o", "jsonpath={.status.conditions[?(@.type=='Ready')].status}"))
				g.Expect(err).NotTo(HaveOccurred())
				g.Expect(ready).To(Equal("True"))

				nsName, err := utils.Run(exec.Command("kubectl", "get", "workspace", e2eWorkspaceName,
					"-o", "jsonpath={.status.namespace}"))
				g.Expect(err).NotTo(HaveOccurred())
				g.Expect(nsName).To(Equal(e2eWorkspaceName))

				appliedTpl, err := utils.Run(exec.Command("kubectl", "get", "workspace", e2eWorkspaceName,
					"-o", "jsonpath={.status.appliedTemplate.name}"))
				g.Expect(err).NotTo(HaveOccurred())
				g.Expect(appliedTpl).To(Equal(e2eTemplateName))

				maxPods, err := utils.Run(exec.Command("kubectl", "get", "workspace", e2eWorkspaceName,
					"-o", "jsonpath={.spec.quota.maxPods}"))
				g.Expect(err).NotTo(HaveOccurred())
				g.Expect(maxPods).To(Equal("16"))
			}, 2*time.Minute, time.Second).Should(Succeed())

			By("verifying managed Namespace and ResourceQuota were created")
			_, err = utils.Run(exec.Command("kubectl", "get", "resourcequota", "namespace-quota", "-n", e2eWorkspaceName))
			Expect(err).NotTo(HaveOccurred(), "Expected namespace-quota ResourceQuota in Workspace namespace")
		})
	})
})

func getMetricsOutput() (string, error) {
	By("getting the curl-metrics logs")
	cmd := exec.Command("kubectl", "logs", curlMetricsPodName, "-n", namespace)
	return utils.Run(cmd)
}
