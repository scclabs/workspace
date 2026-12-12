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
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/serializer"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/clientcmd"
	clientcmdapi "k8s.io/client-go/tools/clientcmd/api"
	ctrlclient "sigs.k8s.io/controller-runtime/pkg/client"

	v1 "github.com/scclabs/workspace/api/v1alpha1"
	"github.com/scclabs/workspace/pkg/naming"
	"github.com/scclabs/workspace/pkg/platform"
)

const (
	envAccountsNamespace = "WORKSPACE_ACCOUNTS_NAMESPACE"
	envManagersNamespace = "WORKSPACE_MANAGERS_NAMESPACE"
)

// KubeFlags holds common cluster and namespace selection flags shared by all subcommands.
type KubeFlags struct {
	Kubeconfig        string
	Context           string
	AccountsNamespace string
	ManagersNamespace string
	PlatformNamespace string
}

// EffectiveAccountsNamespace resolves the Tier 2 accounts namespace from flag -> env -> default.
func (f *KubeFlags) EffectiveAccountsNamespace() string {
	if s := strings.TrimSpace(f.AccountsNamespace); s != "" {
		return s
	}
	if s := strings.TrimSpace(os.Getenv(envAccountsNamespace)); s != "" {
		return s
	}
	return naming.AccountsNamespace
}

// EffectiveManagersNamespace resolves the Tier 1 managers namespace from flag -> env -> default.
func (f *KubeFlags) EffectiveManagersNamespace() string {
	if s := strings.TrimSpace(f.ManagersNamespace); s != "" {
		return s
	}
	if s := strings.TrimSpace(os.Getenv(envManagersNamespace)); s != "" {
		return s
	}
	return naming.ManagersNamespace
}

// EffectivePlatformNamespace resolves the operator release namespace from flag -> WORKSPACE_NAMESPACE -> default.
func (f *KubeFlags) EffectivePlatformNamespace() string {
	if s := strings.TrimSpace(f.PlatformNamespace); s != "" {
		return s
	}
	return platform.Namespace()
}

// ClusterEndpoint captures the APIServer endpoint and CA extracted from the selected kubeconfig context.
type ClusterEndpoint struct {
	ClusterName           string
	Server                string
	CAData                []byte
	InsecureSkipTLSVerify bool
}

// WorkspaceReader reads Workspace CRs from the cluster.
type WorkspaceReader interface {
	GetWorkspace(ctx context.Context, name string) (*v1.Workspace, error)
	ListWorkspaces(ctx context.Context) (*v1.WorkspaceList, error)
}

// Clients bundles Kubernetes clients and selected cluster endpoint metadata.
type Clients struct {
	Kube        kubernetes.Interface
	WS          WorkspaceReader
	Ctrl        ctrlclient.Client
	Endpoint    ClusterEndpoint
	EndpointErr error
}

// NewClientScheme returns a runtime.Scheme with corev1 and workspace.scclabs.dev/v1alpha1 registered.
func NewClientScheme() (*runtime.Scheme, error) {
	scheme := runtime.NewScheme()
	if err := corev1.AddToScheme(scheme); err != nil {
		return nil, err
	}
	if err := v1.AddToScheme(scheme); err != nil {
		return nil, err
	}
	return scheme, nil
}

type ctrlWorkspaceReader struct {
	client ctrlclient.Client
}

// NewCtrlWorkspaceReader adapts a controller-runtime client to WorkspaceReader.
func NewCtrlWorkspaceReader(c ctrlclient.Client) WorkspaceReader {
	return ctrlWorkspaceReader{client: c}
}

func (r ctrlWorkspaceReader) GetWorkspace(ctx context.Context, name string) (*v1.Workspace, error) {
	ws := &v1.Workspace{}
	if err := r.client.Get(ctx, types.NamespacedName{Name: name}, ws); err != nil {
		return nil, err
	}
	return ws, nil
}

func (r ctrlWorkspaceReader) ListWorkspaces(ctx context.Context) (*v1.WorkspaceList, error) {
	list := &v1.WorkspaceList{}
	if err := r.client.List(ctx, list); err != nil {
		return nil, err
	}
	return list, nil
}

// kubeConfigMapReader adapts kubernetes.Interface to ctrlclient.Reader for platform.Load.
type kubeConfigMapReader struct {
	kube kubernetes.Interface
}

func (r kubeConfigMapReader) Get(
	ctx context.Context,
	key ctrlclient.ObjectKey,
	obj ctrlclient.Object,
	_ ...ctrlclient.GetOption,
) error {
	cm, ok := obj.(*corev1.ConfigMap)
	if !ok {
		return fmt.Errorf("kubeConfigMapReader only supports ConfigMap, got %T", obj)
	}
	got, err := r.kube.CoreV1().ConfigMaps(key.Namespace).Get(ctx, key.Name, metav1.GetOptions{})
	if err != nil {
		return err
	}
	got.DeepCopyInto(cm)
	return nil
}

func (r kubeConfigMapReader) List(_ context.Context, _ ctrlclient.ObjectList, _ ...ctrlclient.ListOption) error {
	return errors.New("kubeConfigMapReader does not support List")
}

// restWorkspaceReader queries workspace.scclabs.dev/v1alpha1 via a standard RESTClient.
type restWorkspaceReader struct {
	restClient rest.Interface
}

func newRESTWorkspaceReader(cfg *rest.Config) (*restWorkspaceReader, error) {
	scheme := runtime.NewScheme()
	if err := v1.AddToScheme(scheme); err != nil {
		return nil, err
	}
	gv := v1.GroupVersion
	c := rest.CopyConfig(cfg)
	c.GroupVersion = &gv
	c.APIPath = "/apis"
	c.NegotiatedSerializer = serializer.NewCodecFactory(scheme).WithoutConversion()
	if c.UserAgent == "" {
		c.UserAgent = rest.DefaultKubernetesUserAgent()
	}
	rc, err := rest.RESTClientFor(c)
	if err != nil {
		return nil, err
	}
	return &restWorkspaceReader{restClient: rc}, nil
}

func (r *restWorkspaceReader) GetWorkspace(ctx context.Context, name string) (*v1.Workspace, error) {
	raw, err := r.restClient.Get().Resource("workspaces").Name(name).DoRaw(ctx)
	if err != nil {
		return nil, err
	}
	ws := &v1.Workspace{}
	if err := json.Unmarshal(raw, ws); err != nil {
		return nil, fmt.Errorf("decode Workspace %q: %w", name, err)
	}
	return ws, nil
}

func (r *restWorkspaceReader) ListWorkspaces(ctx context.Context) (*v1.WorkspaceList, error) {
	raw, err := r.restClient.Get().Resource("workspaces").DoRaw(ctx)
	if err != nil {
		return nil, err
	}
	list := &v1.WorkspaceList{}
	if err := json.Unmarshal(raw, list); err != nil {
		return nil, fmt.Errorf("decode WorkspaceList: %w", err)
	}
	return list, nil
}

// LoadClients loads client-go clients and extracts the active context's exact cluster server and CA.
func LoadClients(flags *KubeFlags) (*Clients, error) {
	loadingRules := clientcmd.NewDefaultClientConfigLoadingRules()
	if flags != nil && strings.TrimSpace(flags.Kubeconfig) != "" {
		loadingRules.ExplicitPath = strings.TrimSpace(flags.Kubeconfig)
	}
	overrides := &clientcmd.ConfigOverrides{}
	if flags != nil && strings.TrimSpace(flags.Context) != "" {
		overrides.CurrentContext = strings.TrimSpace(flags.Context)
	}
	clientCfg := clientcmd.NewNonInteractiveDeferredLoadingClientConfig(loadingRules, overrides)

	restCfg, err := clientCfg.ClientConfig()
	if err != nil {
		return nil, fmt.Errorf("load kubeconfig: %w", err)
	}
	var (
		endpoint    ClusterEndpoint
		endpointErr error
	)
	if rawCfg, rawErr := clientCfg.RawConfig(); rawErr != nil {
		endpointErr = fmt.Errorf("read raw kubeconfig: %w", rawErr)
	} else {
		endpoint, endpointErr = ExtractClusterEndpoint(&rawCfg, overrides.CurrentContext)
	}

	kubeClient, err := kubernetes.NewForConfig(restCfg)
	if err != nil {
		return nil, fmt.Errorf("build kubernetes client: %w", err)
	}
	wsReader, err := newRESTWorkspaceReader(restCfg)
	if err != nil {
		return nil, fmt.Errorf("build workspace client: %w", err)
	}
	scheme, err := NewClientScheme()
	if err != nil {
		return nil, fmt.Errorf("build client scheme: %w", err)
	}
	ctrlClient, err := ctrlclient.New(restCfg, ctrlclient.Options{Scheme: scheme})
	if err != nil {
		return nil, fmt.Errorf("build controller-runtime client: %w", err)
	}
	return &Clients{
		Kube:        kubeClient,
		WS:          wsReader,
		Ctrl:        ctrlClient,
		Endpoint:    endpoint,
		EndpointErr: endpointErr,
	}, nil
}

// ExtractClusterEndpoint resolves server and CA strictly from the selected context's cluster
// (never blindly indexing clusters[0]).
func ExtractClusterEndpoint(rawCfg *clientcmdapi.Config, contextOverride string) (ClusterEndpoint, error) {
	if rawCfg == nil {
		return ClusterEndpoint{}, errors.New("kubeconfig is empty")
	}
	ctxName := strings.TrimSpace(contextOverride)
	if ctxName == "" {
		ctxName = strings.TrimSpace(rawCfg.CurrentContext)
	}
	if ctxName == "" {
		return ClusterEndpoint{}, errors.New("no current-context set in kubeconfig; pass --context")
	}
	kCtx, ok := rawCfg.Contexts[ctxName]
	if !ok || kCtx == nil {
		return ClusterEndpoint{}, fmt.Errorf("context %q not found in kubeconfig", ctxName)
	}
	clusterName := strings.TrimSpace(kCtx.Cluster)
	cluster, ok := rawCfg.Clusters[clusterName]
	if !ok || cluster == nil {
		return ClusterEndpoint{}, fmt.Errorf("cluster %q referenced by context %q not found in kubeconfig", clusterName, ctxName)
	}
	if strings.TrimSpace(cluster.Server) == "" {
		return ClusterEndpoint{}, fmt.Errorf("cluster %q has empty server URL", clusterName)
	}
	caData := append([]byte(nil), cluster.CertificateAuthorityData...)
	if len(caData) == 0 && strings.TrimSpace(cluster.CertificateAuthority) != "" {
		caPath := cluster.CertificateAuthority
		if !filepath.IsAbs(caPath) && cluster.LocationOfOrigin != "" {
			caPath = filepath.Join(filepath.Dir(cluster.LocationOfOrigin), caPath)
		}
		b, err := os.ReadFile(caPath)
		if err != nil {
			return ClusterEndpoint{}, fmt.Errorf("read certificate-authority %q: %w", caPath, err)
		}
		caData = b
	}
	return ClusterEndpoint{
		ClusterName:           clusterName,
		Server:                cluster.Server,
		CAData:                caData,
		InsecureSkipTLSVerify: cluster.InsecureSkipTLSVerify,
	}, nil
}

// RenderKubeconfig builds a minimal, standalone kubeconfig locked to endpoint, namespace, and token.
func RenderKubeconfig(endpoint ClusterEndpoint, userName, namespace, token string) ([]byte, error) {
	if strings.TrimSpace(endpoint.Server) == "" {
		return nil, errors.New("cluster endpoint server is empty")
	}
	if strings.TrimSpace(token) == "" {
		return nil, errors.New("token is empty")
	}
	clusterName := endpoint.ClusterName
	if clusterName == "" {
		clusterName = "workspace"
	}
	cfg := clientcmdapi.NewConfig()
	cfg.Clusters[clusterName] = &clientcmdapi.Cluster{
		Server:                   endpoint.Server,
		CertificateAuthorityData: append([]byte(nil), endpoint.CAData...),
		InsecureSkipTLSVerify:    endpoint.InsecureSkipTLSVerify,
	}
	cfg.AuthInfos[userName] = &clientcmdapi.AuthInfo{
		Token: token,
	}
	cfg.Contexts[userName] = &clientcmdapi.Context{
		Cluster:   clusterName,
		AuthInfo:  userName,
		Namespace: namespace,
	}
	cfg.CurrentContext = userName
	return clientcmd.Write(*cfg)
}

// WriteKubeconfigFile atomically writes kubeconfig bytes with strict 0600 permissions.
// Writing to a same-directory temporary file created with 0600 permissions before
// renaming closes TOCTOU permission windows and prevents symlink-following attacks.
func WriteKubeconfigFile(path string, data []byte) error {
	dir := filepath.Dir(path)
	if dir == "" {
		dir = "."
	}
	if dir != "." {
		if err := os.MkdirAll(dir, 0o700); err != nil {
			return fmt.Errorf("create output directory %q: %w", dir, err)
		}
	}
	tmp, err := os.CreateTemp(dir, ".kubeconfig-*")
	if err != nil {
		return fmt.Errorf("create temporary kubeconfig in %q: %w", dir, err)
	}
	tmpPath := tmp.Name()
	renamed := false
	defer func() {
		if !renamed {
			_ = os.Remove(tmpPath)
		}
	}()

	if err := tmp.Chmod(0o600); err != nil {
		_ = tmp.Close()
		return fmt.Errorf("chmod temporary kubeconfig %q: %w", tmpPath, err)
	}
	if _, err := tmp.Write(data); err != nil {
		_ = tmp.Close()
		return fmt.Errorf("write temporary kubeconfig %q: %w", tmpPath, err)
	}
	if err := tmp.Sync(); err != nil {
		_ = tmp.Close()
		return fmt.Errorf("sync temporary kubeconfig %q: %w", tmpPath, err)
	}
	if err := tmp.Close(); err != nil {
		return fmt.Errorf("close temporary kubeconfig %q: %w", tmpPath, err)
	}
	if err := os.Rename(tmpPath, path); err != nil {
		return fmt.Errorf("rename kubeconfig %q -> %q: %w", tmpPath, path, err)
	}
	renamed = true
	return nil
}
