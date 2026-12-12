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

package ws

import (
	"bytes"
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	authnv1 "k8s.io/api/authentication/v1"
	corev1 "k8s.io/api/core/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes/fake"
	k8stesting "k8s.io/client-go/testing"
	"k8s.io/client-go/tools/clientcmd"
	clientcmdapi "k8s.io/client-go/tools/clientcmd/api"

	v1 "github.com/scclabs/workspace/api/v1alpha1"
	"github.com/scclabs/workspace/pkg/naming"
)

type fakeWSReader struct {
	items map[string]*v1.Workspace
}

func (f *fakeWSReader) GetWorkspace(_ context.Context, name string) (*v1.Workspace, error) {
	ws, ok := f.items[name]
	if !ok {
		return nil, apierrors.NewNotFound(schema.GroupResource{Group: v1.GroupVersion.Group, Resource: "workspaces"}, name)
	}
	return ws.DeepCopy(), nil
}

func (f *fakeWSReader) ListWorkspaces(_ context.Context) (*v1.WorkspaceList, error) {
	list := &v1.WorkspaceList{}
	for _, ws := range f.items {
		list.Items = append(list.Items, *ws.DeepCopy())
	}
	return list, nil
}

func newTestService(t *testing.T, objs ...runtime.Object) (*Service, *fake.Clientset, *fakeWSReader, *bytes.Buffer, *bytes.Buffer) {
	t.Helper()
	accNS := &corev1.Namespace{
		ObjectMeta: metav1.ObjectMeta{
			Name:   "workspace-accounts",
			Labels: map[string]string{naming.LabelIdentity: naming.IdentityAccounts},
		},
	}
	mgrNS := &corev1.Namespace{
		ObjectMeta: metav1.ObjectMeta{
			Name:   "workspace-managers",
			Labels: map[string]string{naming.LabelIdentity: naming.IdentityManagers},
		},
	}
	teamNS := &corev1.Namespace{
		ObjectMeta: metav1.ObjectMeta{
			Name:   "team-llm",
			Labels: map[string]string{naming.LabelWorkspace: "team-llm"},
		},
	}
	platformCR := &rbacv1.ClusterRole{ObjectMeta: metav1.ObjectMeta{Name: naming.ClusterRolePlatformClient}}
	issuerRole := &rbacv1.Role{ObjectMeta: metav1.ObjectMeta{Name: naming.RoleAccountsIssuer, Namespace: "workspace-accounts"}}

	allObjs := append([]runtime.Object{accNS, mgrNS, teamNS, platformCR, issuerRole}, objs...)
	kube := fake.NewClientset(allObjs...)

	var uidSeq atomic.Int64
	kube.PrependReactor("create", "serviceaccounts", func(action k8stesting.Action) (bool, runtime.Object, error) {
		ca, ok := action.(k8stesting.CreateAction)
		if !ok {
			return false, nil, nil
		}
		if action.GetSubresource() == "token" {
			tr := ca.GetObject().(*authnv1.TokenRequest).DeepCopy()
			exp := int64(3600)
			if tr.Spec.ExpirationSeconds != nil {
				exp = *tr.Spec.ExpirationSeconds
			}
			tr.Status.Token = fmt.Sprintf("jwt-token-%d", uidSeq.Add(1))
			tr.Status.ExpirationTimestamp = metav1.NewTime(time.Date(2026, 12, 5, 0, 0, 0, 0, time.UTC).Add(time.Duration(exp) * time.Second))
			return true, tr, nil
		}
		sa := ca.GetObject().(*corev1.ServiceAccount)
		if sa.UID == "" {
			sa.UID = types.UID(fmt.Sprintf("sa-uid-%d", uidSeq.Add(1)))
		}
		return false, nil, nil
	})
	kube.PrependReactor("create", "selfsubjectreviews", func(_ k8stesting.Action) (bool, runtime.Object, error) {
		return true, &authnv1.SelfSubjectReview{
			Status: authnv1.SelfSubjectReviewStatus{
				UserInfo: authnv1.UserInfo{Username: "cluster-admin-tester"},
			},
		}, nil
	})

	wsReader := &fakeWSReader{
		items: map[string]*v1.Workspace{
			"team-llm": {
				ObjectMeta: metav1.ObjectMeta{Name: "team-llm"},
				Status: v1.WorkspaceStatus{
					Namespace: "team-llm",
					Conditions: []metav1.Condition{{
						Type:   v1.ConditionNamespace,
						Status: metav1.ConditionTrue,
					}},
				},
			},
		},
	}

	outBuf := &bytes.Buffer{}
	errBuf := &bytes.Buffer{}
	svc := &Service{
		Clients: &Clients{
			Kube: kube,
			WS:   wsReader,
			Endpoint: ClusterEndpoint{
				ClusterName: "bz1-dev1",
				Server:      "https://api.bz1-dev1.example.com:6443",
				CAData:      []byte("FAKE-CA-DATA"),
			},
		},
		AccountsNS:      "workspace-accounts",
		ManagersNS:      "workspace-managers",
		PlatformNS:      "workspace-system",
		Out:             outBuf,
		Err:             errBuf,
		Now:             func() time.Time { return time.Date(2026, 12, 4, 12, 0, 0, 0, time.UTC) },
		PollInterval:    5 * time.Millisecond,
		ConvergeTimeout: 50 * time.Millisecond,
	}
	return svc, kube, wsReader, outBuf, errBuf
}

func TestExtractClusterEndpointUsesSelectedContext(t *testing.T) {
	raw := clientcmdapi.NewConfig()
	raw.Clusters["cluster-a"] = &clientcmdapi.Cluster{
		Server:                   "https://a.example.com:6443",
		CertificateAuthorityData: []byte("CA-A"),
	}
	raw.Clusters["cluster-b"] = &clientcmdapi.Cluster{
		Server:                   "https://b.example.com:6443",
		CertificateAuthorityData: []byte("CA-B"),
	}
	raw.Contexts["ctx-a"] = &clientcmdapi.Context{Cluster: "cluster-a", AuthInfo: "user-a"}
	raw.Contexts["ctx-b"] = &clientcmdapi.Context{Cluster: "cluster-b", AuthInfo: "user-b"}
	raw.CurrentContext = "ctx-a"

	ep, err := ExtractClusterEndpoint(raw, "ctx-b")
	if err != nil {
		t.Fatalf("ExtractClusterEndpoint(ctx-b): %v", err)
	}
	if ep.ClusterName != "cluster-b" || ep.Server != "https://b.example.com:6443" || string(ep.CAData) != "CA-B" {
		t.Fatalf("expected cluster-b endpoint, got %+v", ep)
	}
}

func TestBoundedNameAndValidation(t *testing.T) {
	longSub := strings.Repeat("verylongsubjectname", 5)
	n1 := naming.TenantServiceAccountName("team-extremely-long-workspace-name", longSub)
	n2 := naming.TenantServiceAccountName("team-extremely-long-workspace-name", longSub)
	if len(n1) > 63 {
		t.Fatalf("expected bounded name <= 63 chars, got %d (%q)", len(n1), n1)
	}
	if n1 != n2 {
		t.Fatalf("bounded name must be deterministic: %q != %q", n1, n2)
	}
	if _, err := ValidateDuration(300 * time.Second); err == nil {
		t.Fatal("expected duration < 600s to be rejected")
	}
	if sec, err := ValidateDuration(600 * time.Second); err != nil || sec != 600 {
		t.Fatalf("expected 600s to succeed, got sec=%d err=%v", sec, err)
	}
}

func TestPlatformLifecycleRevokeSuspendResume(t *testing.T) {
	ctx := context.Background()
	svc, kube, _, outBuf, errBuf := newTestService(t)

	outPath := filepath.Join(t.TempDir(), "platform.kubeconfig")
	if err := svc.CreatePlatform(ctx, PlatformCreateOptions{
		Subject:  "kubeport",
		Issue:    true,
		Duration: 24 * time.Hour,
		Output:   outPath,
	}); err != nil {
		t.Fatalf("CreatePlatform: %v", err)
	}

	// Verify 0600 file permissions and rendered kubeconfig contents.
	fi, err := os.Stat(outPath)
	if err != nil {
		t.Fatalf("stat kubeconfig: %v", err)
	}
	if fi.Mode().Perm() != 0o600 {
		t.Fatalf("expected 0600 kubeconfig perms, got %o", fi.Mode().Perm())
	}
	loaded, err := clientcmd.LoadFromFile(outPath)
	if err != nil {
		t.Fatalf("load rendered kubeconfig: %v", err)
	}
	if loaded.Contexts[loaded.CurrentContext].Namespace != "workspace-system" {
		t.Fatalf("unexpected context namespace: %+v", loaded.Contexts[loaded.CurrentContext])
	}

	// Name collision check (KubePort vs kubeport).
	if err := svc.CreatePlatform(ctx, PlatformCreateOptions{Subject: "KubePort"}); err == nil {
		t.Fatal("expected case/sanitization collision to error")
	}

	saBefore, err := kube.CoreV1().ServiceAccounts("workspace-managers").Get(ctx, "wsm-kubeport", metav1.GetOptions{})
	if err != nil {
		t.Fatalf("get platform SA: %v", err)
	}
	if saBefore.Annotations[naming.AnnotationLastIssuedBy] != "cluster-admin-tester" {
		t.Fatalf("expected audit last-issued-by annotation, got %+v", saBefore.Annotations)
	}

	// Revoke rotates UID and increments revocation-generation while keeping CRB/RB intact.
	if err := svc.RevokePlatform(ctx, "kubeport", ""); err != nil {
		t.Fatalf("RevokePlatform: %v", err)
	}
	saAfter, err := kube.CoreV1().ServiceAccounts("workspace-managers").Get(ctx, "wsm-kubeport", metav1.GetOptions{})
	if err != nil {
		t.Fatalf("get rotated platform SA: %v", err)
	}
	if saAfter.UID == saBefore.UID {
		t.Fatalf("expected UID to change on revoke, stayed %s", saAfter.UID)
	}
	if saAfter.Annotations[naming.AnnotationRevocationGeneration] != "1" {
		t.Fatalf("expected rev-gen=1, got %q", saAfter.Annotations[naming.AnnotationRevocationGeneration])
	}
	if _, err := kube.RbacV1().ClusterRoleBindings().Get(ctx, "wsm-kubeport-platform", metav1.GetOptions{}); err != nil {
		t.Fatalf("expected CRB to remain intact after revoke: %v", err)
	}

	// Suspend sets annotation before deleting bindings and refuses issuance.
	var suspendEvents []string
	kube.PrependReactor("update", "serviceaccounts", func(action k8stesting.Action) (bool, runtime.Object, error) {
		ua := action.(k8stesting.UpdateAction)
		sa := ua.GetObject().(*corev1.ServiceAccount)
		if sa.Name == "wsm-kubeport" && sa.Annotations[naming.AnnotationSuspended] == valueTrue {
			suspendEvents = append(suspendEvents, "annotate-suspended")
		}
		return false, nil, nil
	})
	kube.PrependReactor("delete", "clusterrolebindings", func(action k8stesting.Action) (bool, runtime.Object, error) {
		da := action.(k8stesting.DeleteAction)
		if da.GetName() == "wsm-kubeport-platform" {
			suspendEvents = append(suspendEvents, "delete-crb")
		}
		return false, nil, nil
	})
	if err := svc.SuspendPlatform(ctx, "kubeport", ""); err != nil {
		t.Fatalf("SuspendPlatform: %v", err)
	}
	if len(suspendEvents) < 2 || suspendEvents[0] != "annotate-suspended" || suspendEvents[1] != "delete-crb" {
		t.Fatalf("expected annotate-suspended BEFORE delete-crb, got %v", suspendEvents)
	}
	if err := svc.IssuePlatformKubeconfig(ctx, KubeconfigOptions{SubjectOrName: "kubeport", Stdout: true}); err == nil {
		t.Fatal("expected issuing kubeconfig for suspended platform account to fail")
	}

	// Resume restores bindings; List prints account; Delete removes everything.
	if err := svc.ResumePlatform(ctx, "kubeport", ""); err != nil {
		t.Fatalf("ResumePlatform: %v", err)
	}
	if _, err := kube.RbacV1().ClusterRoleBindings().Get(ctx, "wsm-kubeport-platform", metav1.GetOptions{}); err != nil {
		t.Fatalf("expected CRB restored after resume: %v", err)
	}
	outBuf.Reset()
	if err := svc.ListPlatforms(ctx); err != nil {
		t.Fatalf("ListPlatforms: %v", err)
	}
	if !strings.Contains(outBuf.String(), "wsm-kubeport") {
		t.Fatalf("expected ListPlatforms output to contain wsm-kubeport, got %q", outBuf.String())
	}
	if err := svc.DeletePlatform(ctx, "kubeport", ""); err != nil {
		t.Fatalf("DeletePlatform: %v", err)
	}
	if _, err := kube.CoreV1().ServiceAccounts("workspace-managers").Get(ctx, "wsm-kubeport", metav1.GetOptions{}); !apierrors.IsNotFound(err) {
		t.Fatalf("expected platform SA deleted, got err=%v (stderr=%s)", err, errBuf.String())
	}
}

func TestAccessLifecycleSetRoleExecAndAdoptLegacy(t *testing.T) {
	ctx := context.Background()
	legacySA := &corev1.ServiceAccount{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "tenant-team-llm",
			Namespace: "workspace-accounts",
			UID:       "legacy-uid-42",
		},
	}
	svc, kube, wsReader, outBuf, _ := newTestService(t, legacySA)

	// Invalid role rejected.
	if err := svc.CreateAccess(ctx, AccessCreateOptions{Subject: "alice", Workspace: "team-llm", Role: "superadmin"}); err == nil {
		t.Fatal("expected invalid role to be rejected")
	}

	// Create runner access and check RoleBinding labels.
	outPath := filepath.Join(t.TempDir(), "alice.kubeconfig")
	if err := svc.CreateAccess(ctx, AccessCreateOptions{
		Subject:   "a.b",
		Workspace: "team-llm",
		Role:      "runner",
		Issue:     true,
		Duration:  24 * time.Hour,
		Output:    outPath,
	}); err != nil {
		t.Fatalf("CreateAccess: %v", err)
	}

	// Collision check: a-b sanitizes to the same SA as a.b and MUST be rejected.
	if err := svc.CreateAccess(ctx, AccessCreateOptions{Subject: "a-b", Workspace: "team-llm", Role: "runner"}); err == nil {
		t.Fatal("expected sanitized name collision between a.b and a-b to fail")
	}

	rb, err := kube.RbacV1().RoleBindings("team-llm").Get(ctx, "wsa-team-llm-a-b-binding", metav1.GetOptions{})
	if err != nil {
		t.Fatalf("get tenant RoleBinding: %v", err)
	}
	if rb.Labels[naming.LabelManagedBy] != naming.ManagedBy || rb.Labels[naming.LabelWorkspace] != "team-llm" {
		t.Fatalf("tenant RoleBinding must carry managed-by and workspace labels, got %+v", rb.Labels)
	}
	if rb.RoleRef.Name != naming.ClusterRoleExternalRunner {
		t.Fatalf("expected roleRef %s, got %s", naming.ClusterRoleExternalRunner, rb.RoleRef.Name)
	}

	// set-role replaces immutable roleRef.
	if err := svc.SetAccessRole(ctx, "team-llm", "", "", "a.b", "", "view"); err != nil {
		t.Fatalf("SetAccessRole: %v", err)
	}
	rbView, err := kube.RbacV1().RoleBindings("team-llm").Get(ctx, "wsa-team-llm-a-b-binding", metav1.GetOptions{})
	if err != nil || rbView.RoleRef.Name != naming.ClusterRoleWorkspaceView {
		t.Fatalf("expected updated roleRef=%s, got rb=%+v err=%v", naming.ClusterRoleWorkspaceView, rbView, err)
	}

	// Exec runs command with ephemeral KUBECONFIG and removes temp dir afterwards without changing SA audit annotations.
	saPreExec, _ := kube.CoreV1().ServiceAccounts("workspace-accounts").Get(ctx, "wsa-team-llm-a-b", metav1.GetOptions{})
	outBuf.Reset()
	code, err := svc.ExecAccess(ctx, AccessExecOptions{
		SubjectOrName: "a.b",
		Workspace:     "team-llm",
		Duration:      15 * time.Minute,
		Command:       []string{"sh", "-c", "printf '%s' \"$KUBECONFIG\""},
	})
	if err != nil || code != 0 {
		t.Fatalf("ExecAccess failed: code=%d err=%v", code, err)
	}
	kcPath := strings.TrimSpace(outBuf.String())
	if kcPath == "" {
		t.Fatal("expected KUBECONFIG env var to be injected into exec subprocess")
	}
	if _, statErr := os.Stat(filepath.Dir(kcPath)); !os.IsNotExist(statErr) {
		t.Fatalf("expected ephemeral exec temp dir %q to be deleted after exit", filepath.Dir(kcPath))
	}
	saPostExec, _ := kube.CoreV1().ServiceAccounts("workspace-accounts").Get(ctx, "wsa-team-llm-a-b", metav1.GetOptions{})
	if saPostExec.ResourceVersion != saPreExec.ResourceVersion {
		t.Fatalf("exec must not mutate SA annotations")
	}

	// Revoke rotates UID and keeps RoleBinding intact.
	if err := svc.RevokeAccess(ctx, "team-llm", "", "a.b", ""); err != nil {
		t.Fatalf("RevokeAccess: %v", err)
	}
	saRot, _ := kube.CoreV1().ServiceAccounts("workspace-accounts").Get(ctx, "wsa-team-llm-a-b", metav1.GetOptions{})
	if saRot.UID == saPreExec.UID {
		t.Fatalf("expected tenant SA UID to rotate on revoke")
	}
	if _, err := kube.RbacV1().RoleBindings("team-llm").Get(ctx, "wsa-team-llm-a-b-binding", metav1.GetOptions{}); err != nil {
		t.Fatalf("expected tenant RoleBinding intact after revoke: %v", err)
	}

	// Suspend removes RoleBinding; Resume restores view RoleBinding.
	if err := svc.SuspendAccess(ctx, "team-llm", "", "", "a.b", ""); err != nil {
		t.Fatalf("SuspendAccess: %v", err)
	}
	if _, err := kube.RbacV1().RoleBindings("team-llm").Get(ctx, "wsa-team-llm-a-b-binding", metav1.GetOptions{}); !apierrors.IsNotFound(err) {
		t.Fatalf("expected tenant RoleBinding removed on suspend, got err=%v", err)
	}
	if err := svc.ResumeAccess(ctx, "team-llm", "", "", "a.b", ""); err != nil {
		t.Fatalf("ResumeAccess: %v", err)
	}
	rbResumed, err := kube.RbacV1().RoleBindings("team-llm").Get(ctx, "wsa-team-llm-a-b-binding", metav1.GetOptions{})
	if err != nil || rbResumed.RoleRef.Name != naming.ClusterRoleWorkspaceView {
		t.Fatalf("expected view RoleBinding restored on resume, got rb=%+v err=%v", rbResumed, err)
	}

	// Adopt legacy tenant-team-llm without rotating UID.
	outBuf.Reset()
	if err := svc.AdoptLegacyAccess(ctx, "team-llm", true); err != nil {
		t.Fatalf("AdoptLegacyAccess dry-run: %v", err)
	}
	if !strings.Contains(outBuf.String(), "[dry-run] adopt workspace-accounts/tenant-team-llm") {
		t.Fatalf("unexpected dry-run output: %q", outBuf.String())
	}
	if err := svc.AdoptLegacyAccess(ctx, "team-llm", false); err != nil {
		t.Fatalf("AdoptLegacyAccess: %v", err)
	}
	adoptedSA, _ := kube.CoreV1().ServiceAccounts("workspace-accounts").Get(ctx, "tenant-team-llm", metav1.GetOptions{})
	if adoptedSA.UID != "legacy-uid-42" || adoptedSA.Labels[naming.LabelWorkspace] != "team-llm" {
		t.Fatalf("expected legacy SA adopted in-place preserving UID, got %+v", adoptedSA)
	}

	// Namespace resolution invariant rejects conflicted Workspace pointing to kube-system.
	wsReader.items["evil"] = &v1.Workspace{
		ObjectMeta: metav1.ObjectMeta{Name: "evil"},
		Status: v1.WorkspaceStatus{
			Namespace: "kube-system",
			Conditions: []metav1.Condition{{
				Type:   v1.ConditionNamespace,
				Status: metav1.ConditionFalse,
				Reason: "NamespaceConflict",
			}},
		},
	}
	if _, _, err := svc.ResolveWorkspaceNamespace(ctx, "evil"); err == nil {
		t.Fatal("expected NamespaceConflict Workspace to be rejected")
	}

	// Opt-in namespace account discovery and kubeconfig issuance via --namespace.
	_, err = kube.CoreV1().Namespaces().Create(ctx, &corev1.Namespace{
		ObjectMeta: metav1.ObjectMeta{
			Name:   "standalone-team",
			Labels: map[string]string{naming.LabelAccessEnabled: "true"},
		},
	}, metav1.CreateOptions{})
	if err != nil {
		t.Fatalf("create standalone namespace: %v", err)
	}
	wsnName := naming.NamespaceAccountName("standalone-team", "alice")
	_, err = kube.CoreV1().ServiceAccounts("workspace-accounts").Create(ctx, &corev1.ServiceAccount{
		ObjectMeta: metav1.ObjectMeta{
			Name:      wsnName,
			Namespace: "workspace-accounts",
			Labels: map[string]string{
				naming.LabelManagedBy:       naming.ManagedBy,
				naming.LabelIdentityTier:    naming.IdentityTierTenant,
				naming.LabelOwnerKind:       naming.OwnerKindNamespaceAccess,
				naming.LabelAccessNamespace: "standalone-team",
				naming.LabelAccessRole:      naming.AccessRoleRunner,
			},
			Annotations: map[string]string{
				naming.AnnotationSubject: "alice",
			},
		},
	}, metav1.CreateOptions{})
	if err != nil {
		t.Fatalf("create wsn SA: %v", err)
	}

	outBuf.Reset()
	if err := svc.ListAccessFiltered(ctx, "", "standalone-team"); err != nil {
		t.Fatalf("ListAccessFiltered: %v", err)
	}
	if !strings.Contains(outBuf.String(), wsnName) || !strings.Contains(outBuf.String(), "ns:standalone-team") {
		t.Fatalf("expected wsn SA in filtered list output, got:\n%s", outBuf.String())
	}

	outBuf.Reset()
	if err := svc.IssueAccessKubeconfig(ctx, KubeconfigOptions{
		SubjectOrName: "alice",
		Namespace:     "standalone-team",
		Duration:      30 * time.Minute,
		Stdout:        true,
	}); err != nil {
		t.Fatalf("IssueAccessKubeconfig with --namespace: %v", err)
	}
	if !strings.Contains(outBuf.String(), "namespace: standalone-team") {
		t.Fatalf("expected standalone-team namespace in issued kubeconfig:\n%s", outBuf.String())
	}
}
