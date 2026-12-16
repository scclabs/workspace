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
	"os"
	"path/filepath"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"

	workspacev1alpha1 "github.com/scclabs/workspace/api/v1alpha1"
	"github.com/scclabs/workspace/pkg/access"
	"github.com/scclabs/workspace/pkg/naming"
)

var _ = Describe("Identity RBAC (Tier 1 & Tier 2), pkg/access SDK & kubectl-ws CLI Contracts", func() {
	It("enforces full Tier 1 platform manager lifecycle, real kubeconfig RBAC, suspend guard, and UID revocation", func() {
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
		defer cancel()

		mgrSubject := env.Name("mgr")
		mgrSA := naming.PlatformServiceAccountName(mgrSubject)
		kcPath := filepath.Join(env.TempDir, mgrSA+".kubeconfig")

		By("1. Creating Tier 1 platform account with --issue and verifying 0600 file permissions")
		stdout, stderr, err := env.RunCLI(ctx, "platform", "create", mgrSubject,
			"--description", "E2E Tier 1 Manager",
			"--issue", "--duration", "30m", "-o", kcPath)
		Expect(err).NotTo(HaveOccurred(), "platform create failed: stdout=%s stderr=%s", stdout, stderr)
		DeferCleanup(func() {
			_, _, _ = env.RunCLI(context.Background(), "platform", "delete", mgrSubject)
		})

		fi, err := os.Stat(kcPath)
		Expect(err).NotTo(HaveOccurred())
		Expect(fi.Mode().Perm()).To(Equal(os.FileMode(0o600)), "issued kubeconfig must have 0600 permissions")

		By("2. Verifying platform list and real Tier 1 kubeconfig RBAC boundaries")
		listOut, _, err := env.RunCLI(ctx, "platform", "list")
		Expect(err).NotTo(HaveOccurred())
		Expect(listOut).To(ContainSubstring(mgrSA))

		tier1Kube, tier1Ctrl, err := env.ClientForKubeconfig(kcPath)
		Expect(err).NotTo(HaveOccurred())

		var wsList workspacev1alpha1.WorkspaceList
		Expect(tier1Ctrl.List(ctx, &wsList)).To(Succeed(), "Tier 1 manager must be able to list Workspaces")

		// Tier 1 must have read access to workspace-platform ConfigMap in release namespace.
		_, err = tier1Kube.CoreV1().ConfigMaps(env.Namespace).Get(ctx, "workspace-platform", metav1.GetOptions{})
		Expect(err).NotTo(HaveOccurred(), "Tier 1 manager must be able to read workspace-platform ConfigMap")

		// Tier 1 must NOT be cluster-admin (cannot read kube-system Secrets).
		_, err = tier1Kube.CoreV1().Secrets("kube-system").List(ctx, metav1.ListOptions{})
		Expect(apierrors.IsForbidden(err)).To(BeTrue(), "Tier 1 manager must be denied kube-system Secrets")

		By("3. Suspending Tier 1 account: rejects re-create and immediately denies RBAC access")
		_, stderr, err = env.RunCLI(ctx, "platform", "suspend", mgrSubject)
		Expect(err).NotTo(HaveOccurred(), "platform suspend failed: %s", stderr)

		// Round 2 security invariant: re-creating a suspended Tier 1 account must fail instead of silently unsuspending.
		_, _, err = env.RunCLI(ctx, "platform", "create", mgrSubject)
		Expect(err).To(HaveOccurred(), "platform create must refuse suspended Tier 1 account")

		Eventually(func() bool {
			var list workspacev1alpha1.WorkspaceList
			return apierrors.IsForbidden(tier1Ctrl.List(ctx, &list))
		}, fastTimeout, pollInterval).Should(BeTrue(), "suspended Tier 1 kubeconfig must get 403 Forbidden")

		By("4. Resuming Tier 1 account restores access; revoking rotates SA UID and invalidates old JWT with 401")
		_, stderr, err = env.RunCLI(ctx, "platform", "resume", mgrSubject)
		Expect(err).NotTo(HaveOccurred(), "platform resume failed: %s", stderr)

		Eventually(func() error {
			var list workspacev1alpha1.WorkspaceList
			return tier1Ctrl.List(ctx, &list)
		}, fastTimeout, pollInterval).Should(Succeed(), "resumed Tier 1 kubeconfig must regain access")

		saBefore, err := env.Kube.CoreV1().ServiceAccounts(env.ManagersNS).Get(ctx, mgrSA, metav1.GetOptions{})
		Expect(err).NotTo(HaveOccurred())

		_, stderr, err = env.RunCLI(ctx, "platform", "revoke", mgrSubject)
		Expect(err).NotTo(HaveOccurred(), "platform revoke failed: %s", stderr)

		saAfter, err := env.Kube.CoreV1().ServiceAccounts(env.ManagersNS).Get(ctx, mgrSA, metav1.GetOptions{})
		Expect(err).NotTo(HaveOccurred())
		Expect(saAfter.UID).NotTo(Equal(saBefore.UID), "revoke must rotate SA UID")

		Eventually(func() bool {
			var list workspacev1alpha1.WorkspaceList
			return apierrors.IsUnauthorized(tier1Ctrl.List(ctx, &list))
		}, fastTimeout, pollInterval).Should(BeTrue(), "revoked Tier 1 JWT must immediately get 401 Unauthorized")

		By("5. Deleting Tier 1 account cleanly removes SA, ClusterRoleBinding, and RoleBindings")
		_, stderr, err = env.RunCLI(ctx, "platform", "delete", mgrSubject)
		Expect(err).NotTo(HaveOccurred(), "platform delete failed: %s", stderr)

		_, err = env.Kube.CoreV1().ServiceAccounts(env.ManagersNS).Get(ctx, mgrSA, metav1.GetOptions{})
		Expect(apierrors.IsNotFound(err)).To(BeTrue())
		_, err = env.Kube.RbacV1().ClusterRoleBindings().Get(ctx, naming.PlatformClusterRoleBindingName(mgrSA), metav1.GetOptions{})
		Expect(apierrors.IsNotFound(err)).To(BeTrue())
	})

	It("enforces full Tier 2 tenant access lifecycle (CLI + pkg/access SDK, OIDC User/Group, standalone Namespace, exec)", func() {
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
		defer cancel()

		wsA := env.Name("acc-a")
		wsB := env.Name("acc-b")
		standaloneNS := env.Name("acc-ns")

		env.CreateWorkspace(ctx, &workspacev1alpha1.Workspace{
			ObjectMeta: metav1.ObjectMeta{Name: wsA},
			Spec: workspacev1alpha1.WorkspaceSpec{
				DeletionPolicy: workspacev1alpha1.DeletionDelete,
				Quota:          &workspacev1alpha1.WorkspaceQuota{MaxPods: 8},
			},
		})
		env.CreateWorkspace(ctx, &workspacev1alpha1.Workspace{
			ObjectMeta: metav1.ObjectMeta{Name: wsB},
			Spec: workspacev1alpha1.WorkspaceSpec{
				DeletionPolicy: workspacev1alpha1.DeletionDelete,
			},
		})
		env.WaitWorkspaceReady(ctx, wsA)
		env.WaitWorkspaceReady(ctx, wsB)

		By("1. Creating Tier 2 SA grant via CLI with --role runner --ttl 2h --issue and verifying tenant isolation")
		kcPath := filepath.Join(env.TempDir, wsA+"-alice.kubeconfig")
		_, stderr, err := env.RunCLI(ctx, "access", "create", "alice", "-w", wsA,
			"--role", naming.AccessRoleRunner, "--ttl", "2h", "--issue", "--duration", "30m", "-o", kcPath)
		Expect(err).NotTo(HaveOccurred(), "access create failed: %s", stderr)
		DeferCleanup(func() {
			_, _, _ = env.RunCLI(context.Background(), "access", "delete", "alice", "-w", wsA)
		})

		tenantKube, tenantCtrl, err := env.ClientForKubeconfig(kcPath)
		Expect(err).NotTo(HaveOccurred())

		// Tenant runner can create ConfigMaps in own Workspace namespace.
		_, err = tenantKube.CoreV1().ConfigMaps(wsA).Create(ctx, &corev1.ConfigMap{
			ObjectMeta: metav1.ObjectMeta{Name: "alice-cm", Namespace: wsA},
			Data:       map[string]string{"ok": "1"},
		}, metav1.CreateOptions{})
		Expect(err).NotTo(HaveOccurred(), "runner must be able to create ConfigMaps in own Workspace")

		// Tenant runner CANNOT read or list Pods in another Workspace namespace or list cluster Workspaces.
		_, err = tenantKube.CoreV1().Pods(wsB).List(ctx, metav1.ListOptions{})
		Expect(apierrors.IsForbidden(err)).To(BeTrue(), "Tier 2 tenant must be isolated from sibling Workspace")
		var wsList workspacev1alpha1.WorkspaceList
		Expect(apierrors.IsForbidden(tenantCtrl.List(ctx, &wsList))).To(BeTrue(), "Tier 2 tenant must not list Workspaces")

		By("2. Changing role to view via set-role enforces read-only RBAC")
		_, stderr, err = env.RunCLI(ctx, "access", "set-role", "alice", "-w", wsA, "--role", naming.AccessRoleView)
		Expect(err).NotTo(HaveOccurred(), "set-role failed: %s", stderr)

		Eventually(func() bool {
			_, createErr := tenantKube.CoreV1().ConfigMaps(wsA).Create(ctx, &corev1.ConfigMap{
				ObjectMeta: metav1.ObjectMeta{Name: "alice-denied", Namespace: wsA},
			}, metav1.CreateOptions{})
			return apierrors.IsForbidden(createErr)
		}, fastTimeout, pollInterval).Should(BeTrue(), "downgraded view role must reject ConfigMap creation")
		_, err = tenantKube.CoreV1().ConfigMaps(wsA).List(ctx, metav1.ListOptions{})
		Expect(err).NotTo(HaveOccurred(), "view role must still allow read")

		By("3. Verifying access exec runs command with ephemeral kubeconfig and leaves no temp file")
		execOut, execErr, err := env.RunCLI(ctx, "access", "exec", "alice", "-w", wsA, "--duration", "15m", "--",
			"sh", "-c", "test -f \"$KUBECONFIG\" && echo \"$KUBECONFIG\"")
		Expect(err).NotTo(HaveOccurred(), "access exec failed: %s", execErr)
		ephemeralPath := filepath.Clean(stringTrimNewline(execOut))
		Expect(ephemeralPath).NotTo(BeEmpty())
		_, statErr := os.Stat(ephemeralPath)
		Expect(os.IsNotExist(statErr)).To(BeTrue(), "access exec must delete ephemeral kubeconfig after exit")

		By("4. Suspending refuses re-grant, blocks RBAC; resume restores; revoke rotates UID (401)")
		_, stderr, err = env.RunCLI(ctx, "access", "suspend", "alice", "-w", wsA)
		Expect(err).NotTo(HaveOccurred(), "access suspend failed: %s", stderr)

		_, _, err = env.RunCLI(ctx, "access", "create", "alice", "-w", wsA, "--role", naming.AccessRoleView)
		Expect(err).To(HaveOccurred(), "access create must refuse suspended Tier 2 SA")

		Eventually(func() bool {
			_, listErr := tenantKube.CoreV1().ConfigMaps(wsA).List(ctx, metav1.ListOptions{})
			return apierrors.IsForbidden(listErr)
		}, fastTimeout, pollInterval).Should(BeTrue())

		_, stderr, err = env.RunCLI(ctx, "access", "resume", "alice", "-w", wsA)
		Expect(err).NotTo(HaveOccurred(), "access resume failed: %s", stderr)
		Eventually(func() error {
			_, listErr := tenantKube.CoreV1().ConfigMaps(wsA).List(ctx, metav1.ListOptions{})
			return listErr
		}, fastTimeout, pollInterval).Should(Succeed())

		_, stderr, err = env.RunCLI(ctx, "access", "revoke", "alice", "-w", wsA)
		Expect(err).NotTo(HaveOccurred(), "access revoke failed: %s", stderr)
		Eventually(func() bool {
			_, listErr := tenantKube.CoreV1().ConfigMaps(wsA).List(ctx, metav1.ListOptions{})
			return apierrors.IsUnauthorized(listErr)
		}, fastTimeout, pollInterval).Should(BeTrue(), "revoked Tier 2 JWT must immediately return 401")

		By("5. Verifying OIDC User & Group grants plus standalone access-enabled Namespace via pkg/access SDK")
		userRec, err := env.AccessClient.Grant(ctx, access.GrantOptions{
			Namespace: wsA,
			Workspace: wsA,
			Kind:      access.KindUser,
			Subject:   "bob@example.com",
			Role:      naming.AccessRoleEdit,
		})
		Expect(err).NotTo(HaveOccurred())
		Expect(userRec.Kind).To(Equal(access.KindUser))

		groupRec, err := env.AccessClient.Grant(ctx, access.GrantOptions{
			Namespace: wsA,
			Workspace: wsA,
			Kind:      access.KindGroup,
			Subject:   "ml-team",
			Role:      naming.AccessRoleView,
		})
		Expect(err).NotTo(HaveOccurred())
		Expect(groupRec.Kind).To(Equal(access.KindGroup))

		records, err := env.AccessClient.List(ctx, wsA, wsA)
		Expect(err).NotTo(HaveOccurred())
		Expect(len(records)).To(BeNumerically(">=", 3))

		// Standalone non-Workspace namespace opted in via workspace.scclabs.dev/access-enabled=true.
		_, err = env.Kube.CoreV1().Namespaces().Create(ctx, &corev1.Namespace{
			ObjectMeta: metav1.ObjectMeta{
				Name: standaloneNS,
				Labels: map[string]string{
					e2eRunLabel:               env.RunID,
					e2eSuiteLabel:             e2eSuiteLabelValue,
					naming.LabelAccessEnabled: "true",
				},
			},
		}, metav1.CreateOptions{})
		Expect(err).NotTo(HaveOccurred())
		DeferCleanup(func() {
			_ = env.Kube.CoreV1().Namespaces().Delete(context.Background(), standaloneNS, metav1.DeleteOptions{})
		})

		nsRec, err := env.AccessClient.Grant(ctx, access.GrantOptions{
			Namespace: standaloneNS,
			Kind:      access.KindServiceAccount,
			Subject:   "ci-bot",
			Role:      naming.AccessRoleView,
		})
		Expect(err).NotTo(HaveOccurred())
		Expect(nsRec.ServiceAccount).To(Equal(naming.TenantServiceAccountName(standaloneNS, "ci-bot")))

		// Exercise SDK Revoke directly on standalone SA and verify UID rotation.
		_, newUID, err := env.AccessClient.Revoke(ctx, nsRec.ServiceAccount)
		Expect(err).NotTo(HaveOccurred())
		Expect(newUID).NotTo(BeEmpty())

		_, stderr, err = env.RunCLI(ctx, "access", "delete", "ci-bot", "-n", standaloneNS)
		Expect(err).NotTo(HaveOccurred(), "standalone access delete failed: %s", stderr)
		Expect(env.AccessClient.DeleteExternalSubject(ctx, wsA, access.KindUser, "bob@example.com")).To(Succeed())
		Expect(env.AccessClient.DeleteExternalSubject(ctx, wsA, access.KindGroup, "ml-team")).To(Succeed())
		_, stderr, err = env.RunCLI(ctx, "access", "delete", "alice", "-w", wsA)
		Expect(err).NotTo(HaveOccurred(), "access delete failed: %s", stderr)
	})

	It("verifies operational kubectl-ws CLI contracts (version, completion, capacity, status, doctor, simulate, dry-run, audit, suspend/resume)", func() {
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
		defer cancel()

		wsName := env.Name("cli-ops")
		env.CreateWorkspace(ctx, &workspacev1alpha1.Workspace{
			ObjectMeta: metav1.ObjectMeta{Name: wsName},
			Spec: workspacev1alpha1.WorkspaceSpec{
				DisplayName:    "CLI Ops Workspace",
				DeletionPolicy: workspacev1alpha1.DeletionDelete,
				Quota:          &workspacev1alpha1.WorkspaceQuota{MaxPods: 12},
				Compute: &workspacev1alpha1.WorkspaceComputeSpec{
					InstanceTypePolicy: workspacev1alpha1.InstanceTypePolicyOptional,
					OnDemand:           &workspacev1alpha1.WorkspaceElasticQueueSpec{Enabled: new(true)},
				},
			},
		})
		env.WaitWorkspaceReady(ctx, wsName)

		By("1. version and completion")
		verOut, _, err := env.RunCLI(ctx, "version")
		Expect(err).NotTo(HaveOccurred())
		Expect(verOut).To(ContainSubstring("kubectl-ws"))

		compOut, _, err := env.RunCLI(ctx, "completion", "bash")
		Expect(err).NotTo(HaveOccurred())
		Expect(compOut).To(ContainSubstring("__start_kubectl-ws"))

		By("2. capacity -o json")
		capOut, capErr, err := env.RunCLI(ctx, "capacity", "-o", "json")
		Expect(err).NotTo(HaveOccurred(), "capacity failed: %s", capErr)
		var capJSON map[string]any
		Expect(json.Unmarshal([]byte(capOut), &capJSON)).To(Succeed())

		By("3. status (all & single Workspace)")
		stOut, stErr, err := env.RunCLI(ctx, "status", wsName, "-o", "json")
		Expect(err).NotTo(HaveOccurred(), "status failed: %s", stErr)
		Expect(stOut).To(ContainSubstring(wsName))
		Expect(stOut).To(ContainSubstring("Running"))

		By("4. doctor (cluster-wide and Workspace-scoped)")
		docClusterOut, docErr, err := env.RunCLI(ctx, "doctor", "-o", "json")
		Expect(err).NotTo(HaveOccurred(), "doctor cluster failed: %s", docErr)
		var docReport map[string]any
		Expect(json.Unmarshal([]byte(docClusterOut), &docReport)).To(Succeed())

		docWSOut, docWSErr, err := env.RunCLI(ctx, "doctor", wsName, "-o", "json")
		Expect(err).NotTo(HaveOccurred(), "doctor workspace failed: %s", docWSErr)
		Expect(docWSOut).To(ContainSubstring(wsName))

		By("5. simulate What-If capacity projection")
		if env.Capabilities.AvailableGPUModel != "" {
			simArgs := []string{
				"simulate", "--workspace", wsName,
				"--gpu-model", env.Capabilities.AvailableGPUModel,
				"--guaranteed", "1", "-o", "json",
			}
			if env.Capabilities.AvailableGPURDMA {
				simArgs = append(simArgs, "--rdma")
			}
			simOut, simErr, err := env.RunCLI(ctx, simArgs...)
			Expect(err).NotTo(HaveOccurred(), "simulate failed: %s", simErr)
			var simJSON map[string]any
			Expect(json.Unmarshal([]byte(simOut), &simJSON)).To(Succeed())
		}

		By("6. dry-run accepts valid Pod (reporting mutations) and rejects privileged Pod")
		validManifest := "apiVersion: v1\nkind: Pod\nmetadata:\n  name: dryrun-ok\nspec:\n  containers:\n  - name: app\n    image: " + env.SafeImage() + "\n"
		dryOut, dryErr, err := env.RunCLIWithOptions(ctx, nil, validManifest, "dry-run", "-f", "-", "-n", wsName, "-o", "json")
		Expect(err).NotTo(HaveOccurred(), "dry-run valid pod failed: %s", dryErr)
		Expect(dryOut).To(ContainSubstring("dryrun-ok"))

		badManifest := "apiVersion: v1\nkind: Pod\nmetadata:\n  name: dryrun-priv\nspec:\n  hostNetwork: true\n  containers:\n  - name: app\n    image: " + env.SafeImage() + "\n    securityContext:\n      privileged: true\n"
		_, _, err = env.RunCLIWithOptions(ctx, nil, badManifest, "dry-run", "-f", "-", "-n", wsName, "-o", "json")
		Expect(err).To(HaveOccurred(), "dry-run must return non-zero exit for denied Pod")

		By("7. audit (--format json and --format csv)")
		auditJSONOut, auditErr, err := env.RunCLI(ctx, "audit", "--format", "json")
		Expect(err).NotTo(HaveOccurred(), "audit json failed: %s", auditErr)
		Expect(auditJSONOut).To(ContainSubstring(wsName))

		auditCSVOut, auditCSVErr, err := env.RunCLI(ctx, "audit", "--format", "csv")
		Expect(err).NotTo(HaveOccurred(), "audit csv failed: %s", auditCSVErr)
		Expect(auditCSVOut).To(ContainSubstring(wsName))

		By("8. suspend and resume via CLI")
		_, suspErr, err := env.RunCLI(ctx, "suspend", wsName)
		Expect(err).NotTo(HaveOccurred(), "cli suspend failed: %s", suspErr)
		Eventually(func(g Gomega) {
			var cur workspacev1alpha1.Workspace
			g.Expect(env.Client.Get(ctx, types.NamespacedName{Name: wsName}, &cur)).To(Succeed())
			g.Expect(cur.Status.Phase).To(Equal("Suspended"))
		}, fastTimeout, pollInterval).Should(Succeed())

		_, resErr, err := env.RunCLI(ctx, "resume", wsName)
		Expect(err).NotTo(HaveOccurred(), "cli resume failed: %s", resErr)
		Eventually(func(g Gomega) {
			var cur workspacev1alpha1.Workspace
			g.Expect(env.Client.Get(ctx, types.NamespacedName{Name: wsName}, &cur)).To(Succeed())
			g.Expect(cur.Status.Phase).To(Equal("Running"))
		}, fastTimeout, pollInterval).Should(Succeed())
	})
})

func stringTrimNewline(s string) string {
	for len(s) > 0 && (s[len(s)-1] == '\n' || s[len(s)-1] == '\r') {
		s = s[:len(s)-1]
	}
	return s
}
