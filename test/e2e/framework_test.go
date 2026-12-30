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
	"bufio"
	"bytes"
	"context"
	"crypto/rand"
	"crypto/tls"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"net/http"
	"os"
	"os/exec"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	admissionv1 "k8s.io/api/admissionregistration/v1"
	appsv1 "k8s.io/api/apps/v1"
	authv1 "k8s.io/api/authentication/v1"
	batchv1 "k8s.io/api/batch/v1"
	coordinationv1 "k8s.io/api/coordination/v1"
	corev1 "k8s.io/api/core/v1"
	networkingv1 "k8s.io/api/networking/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	storagev1 "k8s.io/api/storage/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/dynamic"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/clientcmd"
	ctrlclient "sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"

	workspacev1alpha1 "github.com/scclabs/workspace/api/v1alpha1"
	"github.com/scclabs/workspace/pkg/access"
	"github.com/scclabs/workspace/pkg/naming"
	"github.com/scclabs/workspace/pkg/platform"
)

const (
	e2eRunLabel        = "e2e.scclabs.dev/run"
	e2eSuiteLabel      = "e2e.scclabs.dev/suite"
	e2eSuiteLabelValue = "workspace-e2e"
	e2eForeignFin      = "e2e.scclabs.dev/hold-test"
	defaultOperatorNS  = "workspace-system"

	defaultTimeout = 90 * time.Second
	fastTimeout    = 30 * time.Second
	pollInterval   = 500 * time.Millisecond
)

var (
	gvrClusterQueue   = schema.GroupVersionResource{Group: "kueue.x-k8s.io", Version: "v1beta2", Resource: "clusterqueues"}
	gvrLocalQueue     = schema.GroupVersionResource{Group: "kueue.x-k8s.io", Version: "v1beta2", Resource: "localqueues"}
	gvrKueueWorkload  = schema.GroupVersionResource{Group: "kueue.x-k8s.io", Version: "v1beta2", Resource: "workloads"}
	gvrCohort         = schema.GroupVersionResource{Group: "kueue.x-k8s.io", Version: "v1beta2", Resource: "cohorts"}
	gvrTopology       = schema.GroupVersionResource{Group: "kueue.x-k8s.io", Version: "v1beta2", Resource: "topologies"}
	gvrFlavor         = schema.GroupVersionResource{Group: "kueue.x-k8s.io", Version: "v1beta2", Resource: "resourceflavors"}
	gvrCiliumNP       = schema.GroupVersionResource{Group: "cilium.io", Version: "v2", Resource: "ciliumnetworkpolicies"}
	gvrJobSet         = schema.GroupVersionResource{Group: "jobset.x-k8s.io", Version: "v1alpha2", Resource: "jobsets"}
	gvrTrainJob       = schema.GroupVersionResource{Group: "trainer.kubeflow.org", Version: "v1alpha1", Resource: "trainjobs"}
	gvrDevBox         = schema.GroupVersionResource{Group: "devbox.scclabs.dev", Version: "v1alpha1", Resource: "devboxes"}
	gvrHTTPRoute      = schema.GroupVersionResource{Group: "gateway.networking.k8s.io", Version: "v1", Resource: "httproutes"}
	gvrReferenceGrant = schema.GroupVersionResource{Group: "gateway.networking.k8s.io", Version: "v1beta1", Resource: "referencegrants"}
	gvrLWS            = schema.GroupVersionResource{Group: "leaderworkerset.x-k8s.io", Version: "v1", Resource: "leaderworkersets"}
	gvrCRD            = schema.GroupVersionResource{Group: "apiextensions.k8s.io", Version: "v1", Resource: "customresourcedefinitions"}
)

// ClusterCapabilities records live optional CRDs, integrations, and hardware discovered on the target cluster.
type ClusterCapabilities struct {
	SplitControlPlane    bool
	ShardCount           int
	HasKueue             bool
	HasCilium            bool
	HasJobSet            bool
	HasTrainJob          bool
	HasDevBox            bool
	HasGatewayAPI        bool
	HasInference         bool
	HasLWS               bool
	HasHarbor            bool
	HarborPullSecretName string
	SharedConfigMapName  string
	SharedSecretName     string
	HasJuiceFSMask       bool
	JuiceFSMaskCMName    string
	JuiceFSStorageClass  string
	OtherStorageClass    string
	EgressProxyProfile   string
	EgressDomainProfile  string
	SharedGatewayNS      string
	SharedGatewayName    string
	AvailableGPUModel    string
	AvailableGPURDMA     bool
	AvailableGPUIT       string
	AvailableFullNodeIT  string
	AvailableCPUIT       string
	AvailableTrainRT     string
	ImageAllowedPrefix   string
	ForbidLatestTag      bool
	PlatformConfig       *platform.Config
}

// TestEnv bundles Kubernetes clients, unique run isolation IDs, CLI runner, and cleanup helpers.
type TestEnv struct {
	RunID            string
	Namespace        string
	AccountsNS       string
	ManagersNS       string
	RestConfig       *rest.Config
	Scheme           *runtime.Scheme
	Kube             kubernetes.Interface
	Dynamic          dynamic.Interface
	Client           ctrlclient.Client
	AccessClient     *access.Client
	CLIPath          string
	TempDir          string
	ExistingCluster  bool
	InstalledBySuite bool
	Capabilities     ClusterCapabilities
}

// NewTestEnv loads kubeconfig, constructs typed & dynamic clients, generates a unique run ID,
// and detects whether an existing workspace deployment is already running on the target cluster.
func NewTestEnv(ctx context.Context) (*TestEnv, error) {
	restCfg, err := loadRestConfig()
	if err != nil {
		return nil, fmt.Errorf("load kubeconfig: %w", err)
	}
	restCfg.QPS = 100
	restCfg.Burst = 200

	scheme := buildE2EScheme()
	kubeClient, err := kubernetes.NewForConfig(restCfg)
	if err != nil {
		return nil, fmt.Errorf("create kubernetes client: %w", err)
	}
	dynClient, err := dynamic.NewForConfig(restCfg)
	if err != nil {
		return nil, fmt.Errorf("create dynamic client: %w", err)
	}
	ctrlClient, err := ctrlclient.New(restCfg, ctrlclient.Options{Scheme: scheme})
	if err != nil {
		return nil, fmt.Errorf("create controller-runtime client: %w", err)
	}

	ns := strings.TrimSpace(os.Getenv("WORKSPACE_NAMESPACE"))
	if ns == "" {
		ns = defaultOperatorNS
	}
	accountsNS := strings.TrimSpace(os.Getenv("WORKSPACE_ACCOUNTS_NAMESPACE"))
	if accountsNS == "" {
		accountsNS = naming.AccountsNamespace
	}
	managersNS := strings.TrimSpace(os.Getenv("WORKSPACE_MANAGERS_NAMESPACE"))
	if managersNS == "" {
		managersNS = naming.ManagersNamespace
	}

	tempDir, err := os.MkdirTemp("", "workspace-e2e-*")
	if err != nil {
		return nil, fmt.Errorf("create temp dir: %w", err)
	}

	accClient := access.NewClient(kubeClient)
	accClient.AccountsNS = accountsNS
	accClient.ManagersNS = managersNS
	accClient.PlatformNS = ns

	e := &TestEnv{
		RunID:        generateRunID(),
		Namespace:    ns,
		AccountsNS:   accountsNS,
		ManagersNS:   managersNS,
		RestConfig:   restCfg,
		Scheme:       scheme,
		Kube:         kubeClient,
		Dynamic:      dynClient,
		Client:       ctrlClient,
		AccessClient: accClient,
		TempDir:      tempDir,
	}

	e.ExistingCluster = e.detectExistingCluster(ctx)
	if e.ExistingCluster {
		if err := e.RefreshCapabilities(ctx); err != nil {
			return nil, fmt.Errorf("discover existing cluster capabilities: %w", err)
		}
	}
	return e, nil
}

func loadRestConfig() (*rest.Config, error) {
	rules := clientcmd.NewDefaultClientConfigLoadingRules()
	if kc := strings.TrimSpace(os.Getenv("KUBECONFIG")); kc != "" {
		rules.ExplicitPath = kc
	}
	overrides := &clientcmd.ConfigOverrides{}
	if ctxName := strings.TrimSpace(os.Getenv("E2E_KUBE_CONTEXT")); ctxName != "" {
		overrides.CurrentContext = ctxName
	}
	return clientcmd.NewNonInteractiveDeferredLoadingClientConfig(rules, overrides).ClientConfig()
}

func buildE2EScheme() *runtime.Scheme {
	s := runtime.NewScheme()
	Expect(corev1.AddToScheme(s)).To(Succeed())
	Expect(appsv1.AddToScheme(s)).To(Succeed())
	Expect(batchv1.AddToScheme(s)).To(Succeed())
	Expect(rbacv1.AddToScheme(s)).To(Succeed())
	Expect(networkingv1.AddToScheme(s)).To(Succeed())
	Expect(storagev1.AddToScheme(s)).To(Succeed())
	Expect(coordinationv1.AddToScheme(s)).To(Succeed())
	Expect(admissionv1.AddToScheme(s)).To(Succeed())
	Expect(workspacev1alpha1.AddToScheme(s)).To(Succeed())
	return s
}

func generateRunID() string {
	var b [2]byte
	if _, err := rand.Read(b[:]); err != nil {
		return fmt.Sprintf("e2e-%04x", time.Now().UnixNano()&0xffff)
	}
	return "e2e-" + hex.EncodeToString(b[:])
}

func (e *TestEnv) detectExistingCluster(ctx context.Context) bool {
	if strings.EqualFold(os.Getenv("E2E_INSTALL_CHART"), "true") {
		return false
	}
	if v := strings.TrimSpace(os.Getenv("E2E_EXISTING_CLUSTER")); v != "" {
		return strings.EqualFold(v, "true") || v == "1"
	}
	// Auto-detect: if workspace-controller-manager Deployment or StatefulSet already exists in Namespace,
	// attach to the live cluster safely instead of reinstalling.
	if _, err := e.Kube.AppsV1().StatefulSets(e.Namespace).Get(ctx, "workspace-controller-manager", metav1.GetOptions{}); err == nil {
		return true
	}
	if _, err := e.Kube.AppsV1().Deployments(e.Namespace).Get(ctx, "workspace-controller-manager", metav1.GetOptions{}); err == nil {
		return true
	}
	return false
}

// RefreshCapabilities inspects the live cluster CRDs, operator args, platform ConfigMap,
// StorageClasses, InstanceTypes, and ResourcePools so tests assert exact live contracts.
func (e *TestEnv) RefreshCapabilities(ctx context.Context) error {
	caps := ClusterCapabilities{
		ShardCount:           1,
		HarborPullSecretName: naming.DefaultRegistryPullSecretName,
		ImageAllowedPrefix:   "docker.io/library/",
	}

	// Detect split control-plane StatefulSet vs single Deployment and parse Harbor/shard flags.
	var managerArgs []string
	if sts, err := e.Kube.AppsV1().StatefulSets(e.Namespace).Get(ctx, "workspace-controller-manager", metav1.GetOptions{}); err == nil {
		caps.SplitControlPlane = true
		if sts.Spec.Replicas != nil && *sts.Spec.Replicas > 0 {
			caps.ShardCount = int(*sts.Spec.Replicas)
		}
		if len(sts.Spec.Template.Spec.Containers) > 0 {
			managerArgs = sts.Spec.Template.Spec.Containers[0].Args
		}
	} else if dep, err := e.Kube.AppsV1().Deployments(e.Namespace).Get(ctx, "workspace-controller-manager", metav1.GetOptions{}); err == nil {
		if len(dep.Spec.Template.Spec.Containers) > 0 {
			managerArgs = dep.Spec.Template.Spec.Containers[0].Args
		}
	}
	for _, arg := range managerArgs {
		switch {
		case strings.HasPrefix(arg, "--shard-count="):
			if n, err := strconv.Atoi(strings.TrimPrefix(arg, "--shard-count=")); err == nil && n > 0 {
				caps.ShardCount = n
			}
		case strings.HasPrefix(arg, "--harbor-url="):
			if strings.TrimSpace(strings.TrimPrefix(arg, "--harbor-url=")) != "" {
				caps.HasHarbor = true
			}
		case strings.HasPrefix(arg, "--harbor-pull-secret-name="):
			if s := strings.TrimSpace(strings.TrimPrefix(arg, "--harbor-pull-secret-name=")); s != "" {
				caps.HarborPullSecretName = s
			}
		}
	}

	// Discover installed optional CRDs.
	crdList, err := e.Dynamic.Resource(gvrCRD).List(ctx, metav1.ListOptions{})
	if err == nil {
		crdSet := make(map[string]bool, len(crdList.Items))
		for i := range crdList.Items {
			crdSet[crdList.Items[i].GetName()] = true
		}
		caps.HasKueue = crdSet["clusterqueues.kueue.x-k8s.io"] && crdSet["localqueues.kueue.x-k8s.io"]
		caps.HasCilium = crdSet["ciliumnetworkpolicies.cilium.io"]
		caps.HasJobSet = crdSet["jobsets.jobset.x-k8s.io"]
		caps.HasTrainJob = crdSet["trainjobs.trainer.kubeflow.org"]
		caps.HasDevBox = crdSet["devboxes.devbox.scclabs.dev"]
		caps.HasGatewayAPI = crdSet["httproutes.gateway.networking.k8s.io"]
		caps.HasInference = crdSet["inferencedeployments.inference.scclabs.dev"]
		caps.HasLWS = crdSet["leaderworkersets.leaderworkerset.x-k8s.io"]
	}

	// Parse workspace-platform ConfigMap.
	if cfg, parseErr := platform.LoadFromKube(ctx, e.Kube, e.Namespace); parseErr == nil && cfg != nil {
		caps.PlatformConfig = cfg
		caps.HasInference = caps.HasInference && (cfg.Integrations.Inference || cfg.Gateway.AllowInferencePool)
		if len(cfg.SharedResources.ConfigMaps) > 0 {
			caps.SharedConfigMapName = cfg.SharedResources.ConfigMaps[0].Name
		}
		if len(cfg.SharedResources.Secrets) > 0 {
			caps.SharedSecretName = cfg.SharedResources.Secrets[0].Name
		}
		for _, mask := range cfg.Storage.CSIConfigMasks {
			if mask.ConfigMapName != "" {
				caps.HasJuiceFSMask = true
				caps.JuiceFSMaskCMName = mask.ConfigMapName
				break
			}
		}
		for name, prof := range cfg.Network.EgressProfiles {
			if prof.HTTPProxy != "" && caps.EgressProxyProfile == "" {
				caps.EgressProxyProfile = name
			}
			if len(prof.Domains) > 0 && caps.EgressDomainProfile == "" {
				caps.EgressDomainProfile = name
			}
		}
		caps.SharedGatewayNS = cfg.Gateway.Namespace
		caps.SharedGatewayName = cfg.Gateway.Name
	}

	// Detect workspace-image-policy presence.
	if _, err := e.Kube.AdmissionregistrationV1().ValidatingAdmissionPolicies().Get(ctx, "workspace-image-policy", metav1.GetOptions{}); err == nil {
		caps.ForbidLatestTag = true
	}

	// Discover StorageClasses (JuiceFS + a non-JuiceFS class for storagePools allowlist tests).
	if scList, err := e.Kube.StorageV1().StorageClasses().List(ctx, metav1.ListOptions{}); err == nil {
		for i := range scList.Items {
			sc := &scList.Items[i]
			if sc.Provisioner == "csi.juicefs.com" && caps.JuiceFSStorageClass == "" {
				caps.JuiceFSStorageClass = sc.Name
			} else if sc.Provisioner != "csi.juicefs.com" && caps.OtherStorageClass == "" {
				caps.OtherStorageClass = sc.Name
			}
		}
	}

	// Discover available InstanceTypes.
	var itList workspacev1alpha1.InstanceTypeList
	if err := e.Client.List(ctx, &itList); err == nil {
		slices.SortFunc(itList.Items, func(a, b workspacev1alpha1.InstanceType) int {
			return strings.Compare(a.Name, b.Name)
		})
		for i := range itList.Items {
			it := &itList.Items[i]
			if it.Spec.GPU == 0 && caps.AvailableCPUIT == "" {
				caps.AvailableCPUIT = it.Name
			}
			if it.Spec.GPU == 1 && caps.AvailableGPUIT == "" {
				caps.AvailableGPUIT = it.Name
			}
			if it.Spec.GPU > 1 && it.Spec.RDMA != nil && caps.AvailableFullNodeIT == "" {
				caps.AvailableFullNodeIT = it.Name
			}
		}
	}

	// Discover available ResourcePool GPU family.
	var rpList workspacev1alpha1.ResourcePoolList
	if err := e.Client.List(ctx, &rpList); err == nil {
		for i := range rpList.Items {
			rp := &rpList.Items[i]
			if rp.Spec.GPUModel != "" && rp.Status.HealthyNodes > 0 {
				caps.AvailableGPUModel = rp.Spec.GPUModel
				caps.AvailableGPURDMA = rp.Spec.RDMA
				break
			}
		}
	}

	// Discover ClusterTrainingRuntime if TrainJob CRD exists.
	if caps.HasTrainJob {
		gvrCTR := schema.GroupVersionResource{Group: "trainer.kubeflow.org", Version: "v1alpha1", Resource: "clustertrainingruntimes"}
		if ctrList, err := e.Dynamic.Resource(gvrCTR).List(ctx, metav1.ListOptions{}); err == nil && len(ctrList.Items) > 0 {
			caps.AvailableTrainRT = ctrList.Items[0].GetName()
		}
	}

	e.Capabilities = caps
	return nil
}

// Name builds a DNS-safe object name scoped to the current run ID (always <= 40 chars for Workspace CRD CEL).
func (e *TestEnv) Name(suffix string) string {
	return e.NameForRun(e.RunID, suffix)
}

// NameForRun builds a DNS-safe object name scoped to an arbitrary run ID (<= 40 chars).
func (e *TestEnv) NameForRun(runID, suffix string) string {
	raw := naming.SanitizeName(runID + "-" + suffix)
	if len(raw) <= 40 {
		return raw
	}
	bounded := naming.BoundedName(raw)
	if len(bounded) <= 40 {
		return bounded
	}
	return strings.TrimRight(bounded[:40], "-")
}

// RunLabels returns the standard non-reserved labels attached to every E2E test resource.
func (e *TestEnv) RunLabels() map[string]string {
	return e.RunLabelsFor(e.RunID)
}

// RunLabelsFor returns isolation labels for a specific run ID.
func (e *TestEnv) RunLabelsFor(runID string) map[string]string {
	return map[string]string{
		e2eRunLabel:   runID,
		e2eSuiteLabel: e2eSuiteLabelValue,
	}
}

// SafeImage returns an image reference permitted by workspace-image-policy (pinned digest/tag, allowed registry).
func (e *TestEnv) SafeImage() string {
	return "docker.io/library/busybox:1.36.1"
}

// RunCLI executes the compiled kubectl-ws binary against the current cluster context.
func (e *TestEnv) RunCLI(ctx context.Context, args ...string) (string, string, error) {
	return e.RunCLIWithOptions(ctx, nil, "", args...)
}

// RunCLIWithOptions executes kubectl-ws with optional extra environment variables and stdin.
func (e *TestEnv) RunCLIWithOptions(ctx context.Context, extraEnv []string, stdin string, args ...string) (string, string, error) {
	fullArgs := append([]string{
		"--platform-namespace", e.Namespace,
		"--accounts-namespace", e.AccountsNS,
		"--managers-namespace", e.ManagersNS,
	}, args...)
	cmd := exec.CommandContext(ctx, e.CLIPath, fullArgs...)
	cmd.Env = append(os.Environ(), extraEnv...)
	if stdin != "" {
		cmd.Stdin = strings.NewReader(stdin)
	}
	var outBuf, errBuf bytes.Buffer
	cmd.Stdout = &outBuf
	cmd.Stderr = &errBuf
	err := cmd.Run()
	return outBuf.String(), errBuf.String(), err
}

// ImpersonateClients returns kubernetes and dynamic clients impersonating a specific user and groups.
func (e *TestEnv) ImpersonateClients(user string, groups ...string) (kubernetes.Interface, dynamic.Interface, error) {
	cfg := rest.CopyConfig(e.RestConfig)
	cfg.Impersonate = rest.ImpersonationConfig{
		UserName: user,
		Groups:   groups,
	}
	kc, err := kubernetes.NewForConfig(cfg)
	if err != nil {
		return nil, nil, err
	}
	dc, err := dynamic.NewForConfig(cfg)
	if err != nil {
		return nil, nil, err
	}
	return kc, dc, nil
}

// ClientForKubeconfig constructs real Kubernetes clients from an issued kubeconfig file path.
func (e *TestEnv) ClientForKubeconfig(kubeconfigPath string) (kubernetes.Interface, ctrlclient.Client, error) {
	cfg, err := clientcmd.BuildConfigFromFlags("", kubeconfigPath)
	if err != nil {
		return nil, nil, fmt.Errorf("build config from %s: %w", kubeconfigPath, err)
	}
	cfg.Timeout = 15 * time.Second
	kc, err := kubernetes.NewForConfig(cfg)
	if err != nil {
		return nil, nil, err
	}
	cc, err := ctrlclient.New(cfg, ctrlclient.Options{Scheme: e.Scheme})
	if err != nil {
		return nil, nil, err
	}
	return kc, cc, nil
}

// MintServiceAccountToken requests a short-lived TokenRequest JWT for a ServiceAccount.
func (e *TestEnv) MintServiceAccountToken(ctx context.Context, ns, saName string, expirationSeconds int64) (string, error) {
	req := &authv1.TokenRequest{
		Spec: authv1.TokenRequestSpec{
			ExpirationSeconds: &expirationSeconds,
		},
	}
	resp, err := e.Kube.CoreV1().ServiceAccounts(ns).CreateToken(ctx, saName, req, metav1.CreateOptions{})
	if err != nil {
		return "", err
	}
	return resp.Status.Token, nil
}

var portForwardLineRe = regexp.MustCompile(`127\.0\.0\.1:(\d+)\s+->\s+8443`)

// PortForwardMetrics opens a temporary kubectl port-forward to podName:8443 and fetches /metrics over HTTPS.
func (e *TestEnv) PortForwardMetrics(ctx context.Context, podName, bearerToken string) (int, string, error) {
	pfCtx, pfCancel := context.WithCancel(ctx)
	defer pfCancel()

	args := []string{"port-forward", "-n", e.Namespace, "pod/" + podName, ":8443", "--address=127.0.0.1"}
	if ctxName := strings.TrimSpace(os.Getenv("E2E_KUBE_CONTEXT")); ctxName != "" {
		args = append([]string{"--context", ctxName}, args...)
	}
	cmd := exec.CommandContext(pfCtx, "kubectl", args...)
	stdoutPipe, err := cmd.StdoutPipe()
	if err != nil {
		return 0, "", fmt.Errorf("port-forward stdout pipe: %w", err)
	}
	var stderrBuf bytes.Buffer
	cmd.Stderr = &stderrBuf
	if err := cmd.Start(); err != nil {
		return 0, "", fmt.Errorf("start kubectl port-forward: %w", err)
	}
	defer func() {
		pfCancel()
		_ = cmd.Wait()
	}()

	portCh := make(chan string, 1)
	go func() {
		scanner := bufio.NewScanner(stdoutPipe)
		for scanner.Scan() {
			if m := portForwardLineRe.FindStringSubmatch(scanner.Text()); len(m) == 2 {
				portCh <- m[1]
				return
			}
		}
		close(portCh)
	}()

	var localPort string
	select {
	case p, ok := <-portCh:
		if !ok || p == "" {
			return 0, "", fmt.Errorf("kubectl port-forward exited before binding port: %s", stderrBuf.String())
		}
		localPort = p
	case <-time.After(15 * time.Second):
		return 0, "", fmt.Errorf("timed out waiting for kubectl port-forward on %s: %s", podName, stderrBuf.String())
	case <-ctx.Done():
		return 0, "", ctx.Err()
	}

	httpClient := &http.Client{
		Timeout: 15 * time.Second,
		Transport: &http.Transport{
			TLSClientConfig: &tls.Config{InsecureSkipVerify: true}, //nolint:gosec // self-signed in-cluster metrics cert
		},
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet,
		fmt.Sprintf("https://127.0.0.1:%s/metrics", localPort), nil)
	if err != nil {
		return 0, "", err
	}
	if bearerToken != "" {
		req.Header.Set("Authorization", "Bearer "+bearerToken)
	}
	resp, err := httpClient.Do(req)
	if err != nil {
		return 0, "", fmt.Errorf("scrape metrics via port-forward: %w", err)
	}
	defer func() { _ = resp.Body.Close() }()

	body, err := io.ReadAll(io.LimitReader(resp.Body, 4<<20))
	if err != nil {
		return resp.StatusCode, "", err
	}
	return resp.StatusCode, string(body), nil
}

// CreateWorkspace creates a Workspace labeled with the current run ID and registers DeferCleanup.
func (e *TestEnv) CreateWorkspace(ctx context.Context, ws *workspacev1alpha1.Workspace) {
	GinkgoHelper()
	if ws.Labels == nil {
		ws.Labels = map[string]string{}
	}
	maps.Copy(ws.Labels, e.RunLabels())
	Expect(e.Client.Create(ctx, ws)).To(Succeed(), "create Workspace %s", ws.Name)
	DeferCleanup(func() {
		cleanCtx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
		defer cancel()
		_ = e.ForceDeleteWorkspace(cleanCtx, ws.Name)
	})
}

// WaitWorkspaceReady waits until Workspace has Ready=True and ObservedGeneration == Generation.
func (e *TestEnv) WaitWorkspaceReady(ctx context.Context, name string) *workspacev1alpha1.Workspace {
	GinkgoHelper()
	var latest workspacev1alpha1.Workspace
	Eventually(func(g Gomega) {
		g.Expect(e.Client.Get(ctx, types.NamespacedName{Name: name}, &latest)).To(Succeed())
		g.Expect(latest.Status.ObservedGeneration).To(Equal(latest.Generation),
			"workspace %s observedGeneration lag (phase=%s)", name, latest.Status.Phase)
		cond := meta.FindStatusCondition(latest.Status.Conditions, workspacev1alpha1.ConditionReady)
		g.Expect(cond).NotTo(BeNil(), "workspace %s missing Ready condition", name)
		g.Expect(cond.Status).To(Equal(metav1.ConditionTrue),
			"workspace %s Ready=%s reason=%s msg=%s", name, cond.Status, cond.Reason, cond.Message)
	}, defaultTimeout, pollInterval).Should(Succeed())
	return &latest
}

// WaitWorkspaceCondition waits until a specific Workspace condition matches expected status and optional reason.
func (e *TestEnv) WaitWorkspaceCondition(
	ctx context.Context, name, condType string, status metav1.ConditionStatus, reason string,
) *workspacev1alpha1.Workspace {
	GinkgoHelper()
	var latest workspacev1alpha1.Workspace
	Eventually(func(g Gomega) {
		g.Expect(e.Client.Get(ctx, types.NamespacedName{Name: name}, &latest)).To(Succeed())
		cond := meta.FindStatusCondition(latest.Status.Conditions, condType)
		g.Expect(cond).NotTo(BeNil(), "workspace %s missing condition %s", name, condType)
		g.Expect(cond.Status).To(Equal(status),
			"workspace %s %s=%s (want %s) reason=%s msg=%s", name, condType, cond.Status, status, cond.Reason, cond.Message)
		if reason != "" {
			g.Expect(cond.Reason).To(Equal(reason),
				"workspace %s %s reason=%s (want %s) msg=%s", name, condType, cond.Reason, reason, cond.Message)
		}
	}, defaultTimeout, pollInterval).Should(Succeed())
	return &latest
}

// ForceDeleteWorkspace clears deletionProtection and foreign E2E finalizers if present, deletes the Workspace,
// and waits until it is fully removed.
func (e *TestEnv) ForceDeleteWorkspace(ctx context.Context, name string) error {
	var ws workspacev1alpha1.Workspace
	if err := e.Client.Get(ctx, types.NamespacedName{Name: name}, &ws); err != nil {
		if apierrors.IsNotFound(err) {
			return nil
		}
		return err
	}

	// Clear deletionProtection and any foreign E2E finalizers before issuing DELETE.
	if err := retryOnConflict(ctx, func() error {
		var cur workspacev1alpha1.Workspace
		if err := e.Client.Get(ctx, types.NamespacedName{Name: name}, &cur); err != nil {
			return err
		}
		changed := false
		if cur.Spec.DeletionProtection != nil && *cur.Spec.DeletionProtection {
			f := false
			cur.Spec.DeletionProtection = &f
			changed = true
		}
		if removeE2EFinalizers(&cur) {
			changed = true
		}
		if !changed {
			return nil
		}
		return e.Client.Update(ctx, &cur)
	}); err != nil && !apierrors.IsNotFound(err) {
		return err
	}

	if err := e.Client.Delete(ctx, &ws); err != nil && !apierrors.IsNotFound(err) {
		return err
	}

	deadline := time.Now().Add(2 * time.Minute)
	for time.Now().Before(deadline) {
		var cur workspacev1alpha1.Workspace
		err := e.Client.Get(ctx, types.NamespacedName{Name: name}, &cur)
		if apierrors.IsNotFound(err) {
			return nil
		}
		if err == nil && removeE2EFinalizers(&cur) {
			_ = e.Client.Update(ctx, &cur)
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(pollInterval):
		}
	}
	return fmt.Errorf("timed out waiting for Workspace %s deletion", name)
}

func removeE2EFinalizers(obj ctrlclient.Object) bool {
	removed := false
	for _, fin := range slices.Clone(obj.GetFinalizers()) {
		if strings.HasPrefix(fin, "e2e.scclabs.dev/") {
			if controllerutil.RemoveFinalizer(obj, fin) {
				removed = true
			}
		}
	}
	return removed
}

func retryOnConflict(ctx context.Context, fn func() error) error {
	var lastErr error
	for range 12 {
		lastErr = fn()
		if lastErr == nil || !apierrors.IsConflict(lastErr) {
			return lastErr
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(150 * time.Millisecond):
		}
	}
	return lastErr
}

// WaitNamespaceGone waits for a Kubernetes Namespace to completely terminate.
func (e *TestEnv) WaitNamespaceGone(ctx context.Context, ns string) {
	GinkgoHelper()
	Eventually(func() bool {
		_, err := e.Kube.CoreV1().Namespaces().Get(ctx, ns, metav1.GetOptions{})
		return apierrors.IsNotFound(err)
	}, 2*time.Minute, pollInterval).Should(BeTrue(), "Namespace %s should be fully deleted", ns)
}

// WaitAllControlPlanePodsReady waits until all workspace control-plane pods are Running and Ready=True.
func (e *TestEnv) WaitAllControlPlanePodsReady(ctx context.Context) []corev1.Pod {
	GinkgoHelper()
	var pods []corev1.Pod
	Eventually(func(g Gomega) {
		list, err := e.Kube.CoreV1().Pods(e.Namespace).List(ctx, metav1.ListOptions{
			LabelSelector: "app.kubernetes.io/name=workspace",
		})
		g.Expect(err).NotTo(HaveOccurred())
		if len(list.Items) == 0 {
			// Fallback to control-plane label used by minimal charts.
			list, err = e.Kube.CoreV1().Pods(e.Namespace).List(ctx, metav1.ListOptions{
				LabelSelector: "control-plane=controller-manager",
			})
			g.Expect(err).NotTo(HaveOccurred())
		}
		g.Expect(list.Items).NotTo(BeEmpty(), "expected workspace control-plane pods in %s", e.Namespace)

		active := make([]corev1.Pod, 0, len(list.Items))
		for i := range list.Items {
			p := list.Items[i]
			if !p.DeletionTimestamp.IsZero() {
				continue
			}
			active = append(active, p)
			g.Expect(p.Status.Phase).To(Equal(corev1.PodRunning), "pod %s phase=%s", p.Name, p.Status.Phase)
			g.Expect(isPodReady(&p)).To(BeTrue(), "pod %s not Ready", p.Name)
		}
		if e.Capabilities.SplitControlPlane {
			var shards, globals, webhooks int
			for i := range active {
				switch active[i].Labels["control-plane"] {
				case "controller-manager":
					shards++
				case "global-controller":
					globals++
				case "webhook-server":
					webhooks++
				}
			}
			g.Expect(shards).To(Equal(e.Capabilities.ShardCount), "expected %d shard pods", e.Capabilities.ShardCount)
			g.Expect(globals).To(BeNumerically(">=", 1), "expected global-controller pod(s)")
			g.Expect(webhooks).To(BeNumerically(">=", 1), "expected webhook pod(s)")
		}
		pods = active
	}, 3*time.Minute, time.Second).Should(Succeed())
	return pods
}

func isPodReady(p *corev1.Pod) bool {
	for i := range p.Status.Conditions {
		if p.Status.Conditions[i].Type == corev1.PodReady && p.Status.Conditions[i].Status == corev1.ConditionTrue {
			return true
		}
	}
	return false
}

// SweepOrphans idempotently removes every resource belonging to runID, including protected Workspaces,
// objects carrying foreign E2E finalizers, adopted/retained Namespaces, Tier 1/Tier 2 RBAC & SAs,
// WorkspaceTemplates, InstanceTypes, ResourcePools, and any Kueue/Cohort artifacts.
func (e *TestEnv) SweepOrphans(ctx context.Context, runID string) error {
	sel := labels.SelectorFromSet(map[string]string{e2eRunLabel: runID})
	listOpts := metav1.ListOptions{LabelSelector: sel.String()}
	var errs []error

	// 0. Delete any DevBox CRs in run-scoped namespaces first so devbox-controller-manager
	// can finalize them cleanly while namespace ServiceAccounts (e.g. ws-agent-runner) still exist.
	if e.Capabilities.HasDevBox {
		if dbList, err := e.Dynamic.Resource(gvrDevBox).Namespace(metav1.NamespaceAll).List(ctx, metav1.ListOptions{}); err == nil {
			var pendingBoxes []types.NamespacedName
			for i := range dbList.Items {
				db := &dbList.Items[i]
				if db.GetLabels()[e2eRunLabel] == runID || strings.HasPrefix(db.GetNamespace(), runID+"-") {
					_ = e.Dynamic.Resource(gvrDevBox).Namespace(db.GetNamespace()).Delete(ctx, db.GetName(), metav1.DeleteOptions{})
					pendingBoxes = append(pendingBoxes, types.NamespacedName{Namespace: db.GetNamespace(), Name: db.GetName()})
				}
			}
			for _, key := range pendingBoxes {
				deadline := time.Now().Add(45 * time.Second)
				for time.Now().Before(deadline) {
					_, getErr := e.Dynamic.Resource(gvrDevBox).Namespace(key.Namespace).Get(ctx, key.Name, metav1.GetOptions{})
					if apierrors.IsNotFound(getErr) {
						break
					}
					select {
					case <-ctx.Done():
						return ctx.Err()
					case <-time.After(pollInterval):
					}
				}
				// Fallback: if DevBox is still stuck on its operator finalizer (e.g. after a namespace-level crash),
				// clear kubernetesAccess + finalizers so namespace teardown never stalls.
				if _, getErr := e.Dynamic.Resource(gvrDevBox).Namespace(key.Namespace).Get(ctx, key.Name, metav1.GetOptions{}); getErr == nil {
					_, _ = e.Dynamic.Resource(gvrDevBox).Namespace(key.Namespace).Patch(
						ctx, key.Name, types.MergePatchType,
						[]byte(`{"spec":{"kubernetesAccess":null},"metadata":{"finalizers":[]}}`),
						metav1.PatchOptions{},
					)
				}
			}
		}
	}

	// 1. Delete Workspaces first so controllers cleanly reclaim ClusterQueues, LocalQueues, Harbor projects, and managed Namespaces.
	var wsList workspacev1alpha1.WorkspaceList
	if err := e.Client.List(ctx, &wsList, ctrlclient.MatchingLabels{e2eRunLabel: runID}); err != nil {
		errs = append(errs, fmt.Errorf("list workspaces: %w", err))
	} else {
		for i := range wsList.Items {
			if err := e.ForceDeleteWorkspace(ctx, wsList.Items[i].Name); err != nil {
				errs = append(errs, fmt.Errorf("delete workspace %s: %w", wsList.Items[i].Name, err))
			}
		}
	}
	// Catch any unlabeled Workspace whose name starts with runID-.
	var allWS workspacev1alpha1.WorkspaceList
	if err := e.Client.List(ctx, &allWS); err == nil {
		for i := range allWS.Items {
			if strings.HasPrefix(allWS.Items[i].Name, runID+"-") {
				if err := e.ForceDeleteWorkspace(ctx, allWS.Items[i].Name); err != nil {
					errs = append(errs, fmt.Errorf("delete prefix workspace %s: %w", allWS.Items[i].Name, err))
				}
			}
		}
	}

	// 2. Delete WorkspaceTemplates, InstanceTypes, ResourcePools.
	var wstList workspacev1alpha1.WorkspaceTemplateList
	if err := e.Client.List(ctx, &wstList); err == nil {
		for i := range wstList.Items {
			obj := &wstList.Items[i]
			if obj.Labels[e2eRunLabel] == runID || strings.HasPrefix(obj.Name, runID+"-") {
				_ = e.Client.Delete(ctx, obj)
			}
		}
	}
	var itList workspacev1alpha1.InstanceTypeList
	if err := e.Client.List(ctx, &itList); err == nil {
		for i := range itList.Items {
			obj := &itList.Items[i]
			if obj.Labels[e2eRunLabel] == runID || strings.HasPrefix(obj.Name, runID+"-") {
				_ = e.Client.Delete(ctx, obj)
			}
		}
	}
	var rpList workspacev1alpha1.ResourcePoolList
	if err := e.Client.List(ctx, &rpList); err == nil {
		for i := range rpList.Items {
			obj := &rpList.Items[i]
			if obj.Labels[e2eRunLabel] == runID || strings.HasPrefix(obj.Name, runID+"-") {
				if removeE2EFinalizers(obj) {
					_ = e.Client.Update(ctx, obj)
				}
				_ = e.Client.Delete(ctx, obj)
			}
		}
	}

	// 3. Clean up Tier 1 & Tier 2 ServiceAccounts, RoleBindings, and ClusterRoleBindings created for this runID.
	e.sweepIdentityResources(ctx, runID)

	// 4. Delete leftover Namespaces (e.g., adopted, retained, or standalone access-enabled).
	var nsToWait []string
	if nsList, err := e.Kube.CoreV1().Namespaces().List(ctx, metav1.ListOptions{}); err == nil {
		for i := range nsList.Items {
			ns := &nsList.Items[i]
			if ns.Labels[e2eRunLabel] == runID || strings.HasPrefix(ns.Name, runID+"-") {
				if err := e.Kube.CoreV1().Namespaces().Delete(ctx, ns.Name, metav1.DeleteOptions{}); err != nil && !apierrors.IsNotFound(err) {
					errs = append(errs, fmt.Errorf("delete namespace %s: %w", ns.Name, err))
				}
				nsToWait = append(nsToWait, ns.Name)
			}
		}
	}

	// 5. Clean up any labeled E2E ClusterRoleBindings (e.g., metrics scrape test CRB).
	if crbList, err := e.Kube.RbacV1().ClusterRoleBindings().List(ctx, listOpts); err == nil {
		for i := range crbList.Items {
			_ = e.Kube.RbacV1().ClusterRoleBindings().Delete(ctx, crbList.Items[i].Name, metav1.DeleteOptions{})
		}
	}

	// 6. Clean up any leftover Kueue ClusterQueues / Cohorts / ResourceFlavors / Topologies prefixed by runID.
	if e.Capabilities.HasKueue {
		if ul, err := e.Dynamic.Resource(gvrFlavor).List(ctx, metav1.ListOptions{}); err == nil {
			for i := range ul.Items {
				name := ul.Items[i].GetName()
				pool := ul.Items[i].GetLabels()[naming.LabelPool]
				if strings.HasPrefix(name, runID+"-") || strings.HasPrefix(pool, runID+"-") {
					_ = e.Dynamic.Resource(gvrFlavor).Delete(ctx, name, metav1.DeleteOptions{})
				}
			}
		}
		for _, gvr := range []schema.GroupVersionResource{gvrClusterQueue, gvrCohort, gvrTopology} {
			if ul, err := e.Dynamic.Resource(gvr).List(ctx, metav1.ListOptions{}); err == nil {
				for i := range ul.Items {
					name := ul.Items[i].GetName()
					if strings.HasPrefix(name, runID+"-") ||
						strings.HasPrefix(name, "ws-topo-"+runID+"-") ||
						strings.HasPrefix(name, "shared-"+runID+"-") {
						_ = e.Dynamic.Resource(gvr).Delete(ctx, name, metav1.DeleteOptions{})
					}
				}
			}
		}
	}

	// Wait for all deleted Namespaces to finish terminating.
	for _, nsName := range nsToWait {
		deadline := time.Now().Add(2 * time.Minute)
		for time.Now().Before(deadline) {
			_, err := e.Kube.CoreV1().Namespaces().Get(ctx, nsName, metav1.GetOptions{})
			if apierrors.IsNotFound(err) {
				break
			}
			select {
			case <-ctx.Done():
				return errors.Join(append(errs, ctx.Err())...)
			case <-time.After(pollInterval):
			}
		}
	}

	return errors.Join(errs...)
}

func (e *TestEnv) sweepIdentityResources(ctx context.Context, runID string) {
	// Tier 1 SAs in ManagersNS + their ClusterRoleBindings & issuer/config-reader RoleBindings.
	if saList, err := e.Kube.CoreV1().ServiceAccounts(e.ManagersNS).List(ctx, metav1.ListOptions{}); err == nil {
		for i := range saList.Items {
			sa := &saList.Items[i]
			if sa.Labels[e2eRunLabel] == runID || strings.HasPrefix(sa.Name, "wsm-"+runID+"-") {
				_ = e.Kube.RbacV1().ClusterRoleBindings().Delete(ctx, naming.PlatformClusterRoleBindingName(sa.Name), metav1.DeleteOptions{})
				_ = e.Kube.RbacV1().RoleBindings(e.AccountsNS).Delete(ctx, naming.PlatformIssuerRoleBindingName(sa.Name), metav1.DeleteOptions{})
				_ = e.Kube.RbacV1().RoleBindings(e.Namespace).Delete(ctx, naming.BoundedName(sa.Name+"-config-reader"), metav1.DeleteOptions{})
				_ = e.Kube.CoreV1().ServiceAccounts(e.ManagersNS).Delete(ctx, sa.Name, metav1.DeleteOptions{})
			}
		}
	}

	// Tier 2 SAs in AccountsNS + any matching RoleBindings.
	if saList, err := e.Kube.CoreV1().ServiceAccounts(e.AccountsNS).List(ctx, metav1.ListOptions{}); err == nil {
		for i := range saList.Items {
			sa := &saList.Items[i]
			wsLabel := sa.Labels[naming.LabelWorkspace]
			nsLabel := sa.Labels[naming.LabelAccessNamespace]
			if sa.Labels[e2eRunLabel] == runID ||
				strings.HasPrefix(sa.Name, "wsa-"+runID+"-") ||
				strings.HasPrefix(sa.Name, "wsn-"+runID+"-") ||
				strings.HasPrefix(wsLabel, runID+"-") ||
				strings.HasPrefix(nsLabel, runID+"-") {
				if nsLabel != "" {
					_ = e.Kube.RbacV1().RoleBindings(nsLabel).Delete(ctx, naming.TenantRoleBindingName(sa.Name), metav1.DeleteOptions{})
				}
				_ = e.Kube.CoreV1().ServiceAccounts(e.AccountsNS).Delete(ctx, sa.Name, metav1.DeleteOptions{})
			}
		}
	}

	// Sweep any lingering CRBs/RBs in platform/accounts namespaces matching runID prefix.
	if crbList, err := e.Kube.RbacV1().ClusterRoleBindings().List(ctx, metav1.ListOptions{}); err == nil {
		for i := range crbList.Items {
			name := crbList.Items[i].Name
			if crbList.Items[i].Labels[e2eRunLabel] == runID ||
				strings.HasPrefix(name, runID+"-") ||
				strings.HasPrefix(name, "wsm-"+runID+"-") {
				_ = e.Kube.RbacV1().ClusterRoleBindings().Delete(ctx, name, metav1.DeleteOptions{})
			}
		}
	}
	for _, rbNS := range []string{e.AccountsNS, e.Namespace} {
		if rbList, err := e.Kube.RbacV1().RoleBindings(rbNS).List(ctx, metav1.ListOptions{}); err == nil {
			for i := range rbList.Items {
				name := rbList.Items[i].Name
				if rbList.Items[i].Labels[e2eRunLabel] == runID || strings.HasPrefix(name, "wsm-"+runID+"-") {
					_ = e.Kube.RbacV1().RoleBindings(rbNS).Delete(ctx, name, metav1.DeleteOptions{})
				}
			}
		}
	}
}

// AssertZeroOrphans verifies that zero cluster or namespace resources remain for runID.
func (e *TestEnv) AssertZeroOrphans(ctx context.Context, runID string) {
	GinkgoHelper()
	Eventually(func(g Gomega) {
		var wsList workspacev1alpha1.WorkspaceList
		g.Expect(e.Client.List(ctx, &wsList)).To(Succeed())
		for i := range wsList.Items {
			g.Expect(wsList.Items[i].Labels[e2eRunLabel]).NotTo(Equal(runID), "orphaned Workspace %s", wsList.Items[i].Name)
			g.Expect(wsList.Items[i].Name).NotTo(HavePrefix(runID+"-"), "orphaned Workspace %s", wsList.Items[i].Name)
		}

		var wstList workspacev1alpha1.WorkspaceTemplateList
		g.Expect(e.Client.List(ctx, &wstList)).To(Succeed())
		for i := range wstList.Items {
			g.Expect(wstList.Items[i].Labels[e2eRunLabel]).NotTo(Equal(runID), "orphaned WorkspaceTemplate %s", wstList.Items[i].Name)
			g.Expect(wstList.Items[i].Name).NotTo(HavePrefix(runID+"-"), "orphaned WorkspaceTemplate %s", wstList.Items[i].Name)
		}

		var itList workspacev1alpha1.InstanceTypeList
		g.Expect(e.Client.List(ctx, &itList)).To(Succeed())
		for i := range itList.Items {
			g.Expect(itList.Items[i].Labels[e2eRunLabel]).NotTo(Equal(runID), "orphaned InstanceType %s", itList.Items[i].Name)
			g.Expect(itList.Items[i].Name).NotTo(HavePrefix(runID+"-"), "orphaned InstanceType %s", itList.Items[i].Name)
		}

		var rpList workspacev1alpha1.ResourcePoolList
		g.Expect(e.Client.List(ctx, &rpList)).To(Succeed())
		for i := range rpList.Items {
			g.Expect(rpList.Items[i].Labels[e2eRunLabel]).NotTo(Equal(runID), "orphaned ResourcePool %s", rpList.Items[i].Name)
			g.Expect(rpList.Items[i].Name).NotTo(HavePrefix(runID+"-"), "orphaned ResourcePool %s", rpList.Items[i].Name)
		}

		nsList, err := e.Kube.CoreV1().Namespaces().List(ctx, metav1.ListOptions{})
		g.Expect(err).NotTo(HaveOccurred())
		for i := range nsList.Items {
			g.Expect(nsList.Items[i].Labels[e2eRunLabel]).NotTo(Equal(runID), "orphaned Namespace %s", nsList.Items[i].Name)
			g.Expect(nsList.Items[i].Name).NotTo(HavePrefix(runID+"-"), "orphaned Namespace %s", nsList.Items[i].Name)
		}

		saAccounts, err := e.Kube.CoreV1().ServiceAccounts(e.AccountsNS).List(ctx, metav1.ListOptions{})
		g.Expect(err).NotTo(HaveOccurred())
		for i := range saAccounts.Items {
			sa := &saAccounts.Items[i]
			g.Expect(sa.Labels[e2eRunLabel]).NotTo(Equal(runID), "orphaned Tier2 SA %s", sa.Name)
			g.Expect(sa.Name).NotTo(HavePrefix("wsa-"+runID+"-"), "orphaned Tier2 SA %s", sa.Name)
			g.Expect(sa.Name).NotTo(HavePrefix("wsn-"+runID+"-"), "orphaned Tier2 SA %s", sa.Name)
		}

		saManagers, err := e.Kube.CoreV1().ServiceAccounts(e.ManagersNS).List(ctx, metav1.ListOptions{})
		g.Expect(err).NotTo(HaveOccurred())
		for i := range saManagers.Items {
			sa := &saManagers.Items[i]
			g.Expect(sa.Labels[e2eRunLabel]).NotTo(Equal(runID), "orphaned Tier1 SA %s", sa.Name)
			g.Expect(sa.Name).NotTo(HavePrefix("wsm-"+runID+"-"), "orphaned Tier1 SA %s", sa.Name)
		}

		crbList, err := e.Kube.RbacV1().ClusterRoleBindings().List(ctx, metav1.ListOptions{})
		g.Expect(err).NotTo(HaveOccurred())
		for i := range crbList.Items {
			crb := &crbList.Items[i]
			g.Expect(crb.Labels[e2eRunLabel]).NotTo(Equal(runID), "orphaned CRB %s", crb.Name)
			g.Expect(crb.Name).NotTo(HavePrefix("wsm-"+runID+"-"), "orphaned CRB %s", crb.Name)
		}

		if e.Capabilities.HasKueue {
			rfList, err := e.Dynamic.Resource(gvrFlavor).List(ctx, metav1.ListOptions{})
			g.Expect(err).NotTo(HaveOccurred())
			for i := range rfList.Items {
				name := rfList.Items[i].GetName()
				pool := rfList.Items[i].GetLabels()[naming.LabelPool]
				g.Expect(name).NotTo(HavePrefix(runID+"-"), "orphaned resourceflavors/%s", name)
				g.Expect(pool).NotTo(HavePrefix(runID+"-"), "orphaned resourceflavors/%s (pool=%s)", name, pool)
			}
			for _, gvr := range []schema.GroupVersionResource{gvrClusterQueue, gvrCohort, gvrTopology} {
				ul, err := e.Dynamic.Resource(gvr).List(ctx, metav1.ListOptions{})
				g.Expect(err).NotTo(HaveOccurred())
				for i := range ul.Items {
					name := ul.Items[i].GetName()
					g.Expect(name).NotTo(HavePrefix(runID+"-"), "orphaned %s/%s", gvr.Resource, name)
					g.Expect(name).NotTo(HavePrefix("ws-topo-"+runID+"-"), "orphaned %s/%s", gvr.Resource, name)
					g.Expect(name).NotTo(HavePrefix("shared-"+runID+"-"), "orphaned %s/%s", gvr.Resource, name)
				}
			}
			wlList, err := e.Dynamic.Resource(gvrKueueWorkload).Namespace(metav1.NamespaceAll).List(ctx, metav1.ListOptions{})
			g.Expect(err).NotTo(HaveOccurred())
			for i := range wlList.Items {
				wl := &wlList.Items[i]
				g.Expect(wl.GetNamespace()).NotTo(HavePrefix(runID+"-"), "orphaned kueue Workload %s/%s", wl.GetNamespace(), wl.GetName())
				g.Expect(wl.GetLabels()[e2eRunLabel]).NotTo(Equal(runID), "orphaned kueue Workload %s/%s", wl.GetNamespace(), wl.GetName())
			}
		}
		if e.Capabilities.HasDevBox {
			dbList, err := e.Dynamic.Resource(gvrDevBox).Namespace(metav1.NamespaceAll).List(ctx, metav1.ListOptions{})
			g.Expect(err).NotTo(HaveOccurred())
			for i := range dbList.Items {
				db := &dbList.Items[i]
				g.Expect(db.GetNamespace()).NotTo(HavePrefix(runID+"-"), "orphaned DevBox %s/%s", db.GetNamespace(), db.GetName())
				g.Expect(db.GetLabels()[e2eRunLabel]).NotTo(Equal(runID), "orphaned DevBox %s/%s", db.GetNamespace(), db.GetName())
			}
		}
	}, 90*time.Second, time.Second).Should(Succeed())
}

// DumpDiagnostics prints concise cluster diagnostics to GinkgoWriter when a spec fails.
func (e *TestEnv) DumpDiagnostics(specName string) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	_, _ = fmt.Fprintf(GinkgoWriter, "\n=== E2E FAILURE DIAGNOSTICS (%s) ===\n", specName)

	var wsList workspacev1alpha1.WorkspaceList
	if err := e.Client.List(ctx, &wsList, ctrlclient.MatchingLabels{e2eRunLabel: e.RunID}); err == nil {
		for i := range wsList.Items {
			ws := &wsList.Items[i]
			raw, _ := json.Marshal(ws.Status)
			_, _ = fmt.Fprintf(GinkgoWriter, "Workspace %s (gen=%d): status=%s\n", ws.Name, ws.Generation, string(raw))
		}
	}

	pods, err := e.Kube.CoreV1().Pods(e.Namespace).List(ctx, metav1.ListOptions{
		LabelSelector: "app.kubernetes.io/name=workspace",
	})
	if err == nil {
		tailLines := int64(30)
		for i := range pods.Items {
			p := &pods.Items[i]
			_, _ = fmt.Fprintf(GinkgoWriter, "Pod %s phase=%s ready=%t restarts=%d\n",
				p.Name, p.Status.Phase, isPodReady(p), podRestartCount(p))
			if req := e.Kube.CoreV1().Pods(e.Namespace).GetLogs(p.Name, &corev1.PodLogOptions{TailLines: &tailLines}); req != nil {
				if logs, logErr := req.DoRaw(ctx); logErr == nil && len(logs) > 0 {
					_, _ = fmt.Fprintf(GinkgoWriter, "--- tail logs %s ---\n%s\n", p.Name, string(logs))
				}
			}
		}
	}
	_, _ = fmt.Fprintf(GinkgoWriter, "=== END E2E FAILURE DIAGNOSTICS ===\n")
}

func podRestartCount(p *corev1.Pod) int32 {
	var total int32
	for i := range p.Status.ContainerStatuses {
		total += p.Status.ContainerStatuses[i].RestartCount
	}
	return total
}

func unstructuredNestedString(obj *unstructured.Unstructured, fields ...string) string {
	val, _, _ := unstructured.NestedString(obj.Object, fields...)
	return val
}
