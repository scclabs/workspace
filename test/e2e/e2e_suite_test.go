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
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	logf "sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/log/zap"

	"github.com/scclabs/workspace/test/utils"
)

var (
	// managerImage is the manager image used only in isolated Kind install mode.
	managerImage = "example.com/workspace:v0.0.1"
	// shouldCleanupCertManager tracks whether CertManager was installed by this suite.
	shouldCleanupCertManager = false
	// env holds the shared E2E cluster clients, run isolation ID, and capability flags.
	env *TestEnv
)

// TestE2E runs the full automated workspace E2E test suite.
//
// Execution modes:
//   - Existing cluster mode (default when workspace is already deployed in WORKSPACE_NAMESPACE,
//     or when E2E_EXISTING_CLUSTER=true): attaches to the live cluster (e.g. bz1-dev1) without
//     reinstalling or uninstalling the Helm release, isolates every created resource by run ID,
//     and verifies zero leftover orphans on teardown.
//   - Isolated Kind install mode (E2E_EXISTING_CLUSTER=false or E2E_INSTALL_CHART=true): builds
//     and loads the image into Kind, installs cert-manager and the Helm chart, runs the suite,
//     and uninstalls the release in AfterSuite.
func TestE2E(t *testing.T) {
	RegisterFailHandler(Fail)
	_, _ = fmt.Fprintf(GinkgoWriter, "Starting workspace automated E2E test suite\n")
	RunSpecs(t, "workspace e2e suite")
}

var _ = BeforeSuite(func() {
	logf.SetLogger(zap.New(zap.WriteTo(GinkgoWriter), zap.UseDevMode(true)))
	SetDefaultEventuallyTimeout(2 * time.Minute)
	SetDefaultEventuallyPollingInterval(1 * time.Second)
	SetDefaultConsistentlyDuration(5 * time.Second)
	SetDefaultConsistentlyPollingInterval(500 * time.Millisecond)

	configureKubectlKubeRC()

	if img := strings.TrimSpace(os.Getenv("E2E_IMAGE")); img != "" {
		managerImage = img
	}

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()

	var err error
	env, err = NewTestEnv(ctx)
	Expect(err).NotTo(HaveOccurred(), "Failed to initialize E2E cluster environment")

	if !env.ExistingCluster {
		installChartIntoCluster()
		env.InstalledBySuite = true
		Expect(env.RefreshCapabilities(ctx)).To(Succeed(), "Failed to discover cluster capabilities after chart install")
	}

	By("building kubectl-ws CLI binary for E2E contract tests")
	projectDir, err := utils.GetProjectDir()
	Expect(err).NotTo(HaveOccurred())
	cliPath := filepath.Join(env.TempDir, "kubectl-ws")
	buildCmd := exec.Command("go", "build", "-trimpath", "-o", cliPath, "./cmd/kubectl-ws")
	buildCmd.Dir = projectDir
	out, err := buildCmd.CombinedOutput()
	Expect(err).NotTo(HaveOccurred(), "Failed to build kubectl-ws binary: %s", string(out))
	env.CLIPath = cliPath

	_, _ = fmt.Fprintf(GinkgoWriter,
		"E2E environment ready: runID=%s namespace=%s existingCluster=%t split=%t shards=%d kueue=%t cilium=%t harbor=%t jobset=%t trainjob=%t gatewayAPI=%t inference=%t lws=%t\n",
		env.RunID, env.Namespace, env.ExistingCluster,
		env.Capabilities.SplitControlPlane, env.Capabilities.ShardCount,
		env.Capabilities.HasKueue, env.Capabilities.HasCilium, env.Capabilities.HasHarbor,
		env.Capabilities.HasJobSet, env.Capabilities.HasTrainJob, env.Capabilities.HasGatewayAPI,
		env.Capabilities.HasInference, env.Capabilities.HasLWS,
	)
})

var _ = ReportAfterEach(func(report SpecReport) {
	if report.Failed() && env != nil {
		env.DumpDiagnostics(report.FullText())
	}
})

var _ = AfterSuite(func() {
	if env != nil {
		ctx, cancel := context.WithTimeout(context.Background(), 4*time.Minute)
		defer cancel()

		By(fmt.Sprintf("sweeping all E2E resources for runID=%s", env.RunID))
		sweepErr := env.SweepOrphans(ctx, env.RunID)
		if sweepErr != nil {
			_, _ = fmt.Fprintf(GinkgoWriter, "warning: final sweep returned error: %v\n", sweepErr)
		}

		By(fmt.Sprintf("verifying zero orphaned E2E resources remain for runID=%s", env.RunID))
		env.AssertZeroOrphans(ctx, env.RunID)

		if env.InstalledBySuite {
			uninstallChartFromCluster(env.Namespace)
		}

		if env.TempDir != "" {
			_ = os.RemoveAll(env.TempDir)
		}
	}
	teardownCertManager()
})

func installChartIntoCluster() {
	By("building the manager image")
	cmd := exec.Command("make", "docker-build", fmt.Sprintf("IMG=%s", managerImage))
	_, err := utils.Run(cmd)
	ExpectWithOffset(1, err).NotTo(HaveOccurred(), "Failed to build the manager image")

	if os.Getenv("E2E_SKIP_IMAGE_LOAD") != "true" {
		By("loading the manager image on Kind")
		err = utils.LoadImageToKindClusterWithName(managerImage)
		ExpectWithOffset(1, err).NotTo(HaveOccurred(), "Failed to load the manager image into Kind")
	}

	setupCertManager()

	By("creating manager namespace with restricted PodSecurity")
	_, _ = utils.Run(exec.Command("kubectl", "create", "ns", env.Namespace))
	_, err = utils.Run(exec.Command("kubectl", "label", "--overwrite", "ns", env.Namespace,
		"pod-security.kubernetes.io/enforce=restricted"))
	ExpectWithOffset(1, err).NotTo(HaveOccurred(), "Failed to label namespace with restricted policy")

	By("deploying workspace controller-manager and CRDs via Helm")
	cmd = exec.Command("make", "helm-deploy",
		fmt.Sprintf("IMG=%s", managerImage),
		fmt.Sprintf("HELM_NAMESPACE=%s", env.Namespace),
	)
	_, err = utils.Run(cmd)
	ExpectWithOffset(1, err).NotTo(HaveOccurred(), "Failed to deploy workspace via Helm")
}

func uninstallChartFromCluster(ns string) {
	By("uninstalling the workspace Helm release")
	_, _ = utils.Run(exec.Command("make", "helm-uninstall", fmt.Sprintf("HELM_NAMESPACE=%s", ns)))
	By("uninstalling CRDs")
	_, _ = utils.Run(exec.Command("make", "uninstall"))
	By("removing manager namespace")
	_, _ = utils.Run(exec.Command("kubectl", "delete", "ns", ns, "--ignore-not-found"))
}

// Disable kubectl kuberc by default for test isolation.
func configureKubectlKubeRC() {
	if os.Getenv("KUBECTL_KUBERC") != "true" {
		By("disabling kubectl kuberc for test isolation")
		err := os.Setenv("KUBECTL_KUBERC", "false")
		ExpectWithOffset(1, err).NotTo(HaveOccurred(), "Failed to disable kubectl kuberc")
	}
}

func setupCertManager() {
	if os.Getenv("CERT_MANAGER_INSTALL_SKIP") == "true" {
		return
	}
	if utils.IsCertManagerCRDsInstalled() {
		return
	}
	shouldCleanupCertManager = true
	By("installing CertManager")
	Expect(utils.InstallCertManager()).To(Succeed(), "Failed to install CertManager")
}

func teardownCertManager() {
	if !shouldCleanupCertManager {
		return
	}
	By("uninstalling CertManager")
	utils.UninstallCertManager()
}
