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
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/serializer"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/discovery/cached/memory"
	"k8s.io/client-go/dynamic"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/restmapper"
	"k8s.io/client-go/tools/clientcmd"
	clientcmdapi "k8s.io/client-go/tools/clientcmd/api"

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

// ResourceClient provides typed CRUD and Patch operations for a cluster-scoped
// workspace.scclabs.dev/v1alpha1 CRD using pure client-go REST.
type ResourceClient[T any, L any] interface {
	Get(ctx context.Context, name string) (*T, error)
	List(ctx context.Context) (*L, error)
	Create(ctx context.Context, obj *T) (*T, error)
	Update(ctx context.Context, obj *T) (*T, error)
	Patch(ctx context.Context, name string, pt types.PatchType, data []byte) (*T, error)
	Delete(ctx context.Context, name string) error
}

// CoreClient exposes typed pure client-go access to the 4 Core workspace CRDs.
type CoreClient interface {
	Workspaces() ResourceClient[v1.Workspace, v1.WorkspaceList]
	ResourcePools() ResourceClient[v1.ResourcePool, v1.ResourcePoolList]
	InstanceTypes() ResourceClient[v1.InstanceType, v1.InstanceTypeList]
	WorkspaceTemplates() ResourceClient[v1.WorkspaceTemplate, v1.WorkspaceTemplateList]
}

// Clients bundles pure client-go Kubernetes clients and selected cluster endpoint metadata.
type Clients struct {
	Kube        kubernetes.Interface
	Dynamic     dynamic.Interface
	Mapper      meta.RESTMapper
	Core        CoreClient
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

type restCoreClient struct {
	restClient rest.Interface
}

// NewRESTCoreClient constructs a pure client-go REST client for the 4 workspace.scclabs.dev/v1alpha1 CRDs.
func NewRESTCoreClient(cfg *rest.Config) (CoreClient, error) {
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
	return &restCoreClient{restClient: rc}, nil
}

func (c *restCoreClient) Workspaces() ResourceClient[v1.Workspace, v1.WorkspaceList] {
	return restResourceClient[v1.Workspace, v1.WorkspaceList]{restClient: c.restClient, resource: "workspaces"}
}

func (c *restCoreClient) ResourcePools() ResourceClient[v1.ResourcePool, v1.ResourcePoolList] {
	return restResourceClient[v1.ResourcePool, v1.ResourcePoolList]{restClient: c.restClient, resource: "resourcepools"}
}

func (c *restCoreClient) InstanceTypes() ResourceClient[v1.InstanceType, v1.InstanceTypeList] {
	return restResourceClient[v1.InstanceType, v1.InstanceTypeList]{restClient: c.restClient, resource: "instancetypes"}
}

func (c *restCoreClient) WorkspaceTemplates() ResourceClient[v1.WorkspaceTemplate, v1.WorkspaceTemplateList] {
	return restResourceClient[v1.WorkspaceTemplate, v1.WorkspaceTemplateList]{restClient: c.restClient, resource: "workspacetemplates"}
}

type restResourceClient[T any, L any] struct {
	restClient rest.Interface
	resource   string
}

func (c restResourceClient[T, L]) Get(ctx context.Context, name string) (*T, error) {
	raw, err := c.restClient.Get().Resource(c.resource).Name(name).DoRaw(ctx)
	if err != nil {
		return nil, err
	}
	var out T
	if err := json.Unmarshal(raw, &out); err != nil {
		return nil, fmt.Errorf("decode %s/%s: %w", c.resource, name, err)
	}
	return &out, nil
}

func (c restResourceClient[T, L]) List(ctx context.Context) (*L, error) {
	raw, err := c.restClient.Get().Resource(c.resource).DoRaw(ctx)
	if err != nil {
		return nil, err
	}
	var out L
	if err := json.Unmarshal(raw, &out); err != nil {
		return nil, fmt.Errorf("decode %s list: %w", c.resource, err)
	}
	return &out, nil
}

func (c restResourceClient[T, L]) Create(ctx context.Context, obj *T) (*T, error) {
	body, err := json.Marshal(obj)
	if err != nil {
		return nil, fmt.Errorf("encode %s: %w", c.resource, err)
	}
	raw, err := c.restClient.Post().Resource(c.resource).
		SetHeader("Content-Type", runtime.ContentTypeJSON).
		Body(body).
		DoRaw(ctx)
	if err != nil {
		return nil, err
	}
	var out T
	if err := json.Unmarshal(raw, &out); err != nil {
		return nil, fmt.Errorf("decode created %s: %w", c.resource, err)
	}
	return &out, nil
}

func (c restResourceClient[T, L]) Update(ctx context.Context, obj *T) (*T, error) {
	metaObj, ok := any(obj).(metav1.Object)
	if !ok || strings.TrimSpace(metaObj.GetName()) == "" {
		return nil, fmt.Errorf("%s update requires metadata.name", c.resource)
	}
	body, err := json.Marshal(obj)
	if err != nil {
		return nil, fmt.Errorf("encode %s/%s: %w", c.resource, metaObj.GetName(), err)
	}
	raw, err := c.restClient.Put().Resource(c.resource).Name(metaObj.GetName()).
		SetHeader("Content-Type", runtime.ContentTypeJSON).
		Body(body).
		DoRaw(ctx)
	if err != nil {
		return nil, err
	}
	var out T
	if err := json.Unmarshal(raw, &out); err != nil {
		return nil, fmt.Errorf("decode updated %s/%s: %w", c.resource, metaObj.GetName(), err)
	}
	return &out, nil
}

func (c restResourceClient[T, L]) Patch(ctx context.Context, name string, pt types.PatchType, data []byte) (*T, error) {
	raw, err := c.restClient.Patch(pt).Resource(c.resource).Name(name).Body(data).DoRaw(ctx)
	if err != nil {
		return nil, err
	}
	var out T
	if err := json.Unmarshal(raw, &out); err != nil {
		return nil, fmt.Errorf("decode patched %s/%s: %w", c.resource, name, err)
	}
	return &out, nil
}

func (c restResourceClient[T, L]) Delete(ctx context.Context, name string) error {
	return c.restClient.Delete().Resource(c.resource).Name(name).Do(ctx).Error()
}

// LoadClients loads pure client-go clients and extracts the active context's exact cluster server and CA.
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
	dynClient, err := dynamic.NewForConfig(restCfg)
	if err != nil {
		return nil, fmt.Errorf("build dynamic client: %w", err)
	}
	coreClient, err := NewRESTCoreClient(restCfg)
	if err != nil {
		return nil, fmt.Errorf("build workspace core client: %w", err)
	}
	mapper := restmapper.NewDeferredDiscoveryRESTMapper(memory.NewMemCacheClient(kubeClient.Discovery()))
	return &Clients{
		Kube:        kubeClient,
		Dynamic:     dynClient,
		Mapper:      mapper,
		Core:        coreClient,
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
