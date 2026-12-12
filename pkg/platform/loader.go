package platform

import (
	"context"
	"fmt"
	"os"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes"
)

// Namespace returns the platform namespace from WORKSPACE_NAMESPACE or the default.
func Namespace() string {
	if ns := os.Getenv("WORKSPACE_NAMESPACE"); ns != "" {
		return ns
	}
	return DefaultNamespace
}

// LoadFromKube reads the platform ConfigMap using pure client-go kubernetes.Interface,
// returning default Parse(nil) config if the ConfigMap is absent.
func LoadFromKube(ctx context.Context, kube kubernetes.Interface, namespace string) (*Config, error) {
	cm, err := kube.CoreV1().ConfigMaps(namespace).Get(ctx, ConfigMapName, metav1.GetOptions{})
	if err != nil {
		if apierrors.IsNotFound(err) {
			return Parse(nil)
		}
		return nil, fmt.Errorf("get platform config %s/%s: %w", namespace, ConfigMapName, err)
	}
	return Parse([]byte(cm.Data[ConfigKey]))
}
