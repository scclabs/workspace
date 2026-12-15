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

package access

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"

	authv1 "k8s.io/api/authentication/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/scclabs/workspace/pkg/naming"
)

// CreateToken mints a short-lived bound JWT for saName in accountsNS via the Kubernetes TokenRequest API.
func (c *Client) CreateToken(
	ctx context.Context, saName string, duration time.Duration,
) (token string, expiresAt time.Time, err error) {
	if duration <= 0 {
		return "", time.Time{}, fmt.Errorf("token duration must be positive, got %s", duration)
	}
	if duration < 10*time.Minute {
		return "", time.Time{}, fmt.Errorf(
			"token duration %s is below minimum Kubernetes TokenRequest lifetime of 10m", duration,
		)
	}
	maxTTL := c.maxTokenTTL()
	if duration > maxTTL {
		return "", time.Time{}, fmt.Errorf("token duration %s exceeds maximum allowed %s", duration, maxTTL)
	}
	sa, err := c.Kube.CoreV1().ServiceAccounts(c.accountsNS()).Get(ctx, saName, metav1.GetOptions{})
	if err != nil {
		return "", time.Time{}, fmt.Errorf("get ServiceAccount %s/%s: %w", c.accountsNS(), saName, err)
	}
	if !isManagedTenantSA(sa) {
		return "", time.Time{}, fmt.Errorf(
			"ServiceAccount %s/%s is not a managed %s tenant account",
			c.accountsNS(), saName, naming.ManagedBy,
		)
	}
	if sa.Annotations[naming.AnnotationSuspended] == valueTrue {
		return "", time.Time{}, fmt.Errorf("ServiceAccount %s/%s is suspended", c.accountsNS(), saName)
	}
	if sa.Annotations[naming.AnnotationAccessFrozen] == valueTrue {
		return "", time.Time{}, fmt.Errorf(
			"ServiceAccount %s/%s is frozen due to workspace expiration", c.accountsNS(), saName,
		)
	}
	effectiveDuration := duration
	if expRaw := strings.TrimSpace(sa.Annotations[naming.AnnotationExpiresAt]); expRaw != "" {
		exp, parseErr := time.Parse(time.RFC3339, expRaw)
		if parseErr != nil {
			return "", time.Time{}, fmt.Errorf("ServiceAccount %s/%s has invalid %s annotation %q: %w",
				c.accountsNS(), saName, naming.AnnotationExpiresAt, expRaw, parseErr)
		}
		remaining := exp.UTC().Sub(c.now())
		if remaining <= 0 {
			return "", time.Time{}, fmt.Errorf("ServiceAccount %s/%s expired at %s", c.accountsNS(), saName, expRaw)
		}
		if remaining < 600*time.Second {
			return "", time.Time{}, fmt.Errorf(
				"ServiceAccount %s/%s expires in %s (less than minimum 10m Kubernetes TokenRequest lifetime)",
				c.accountsNS(), saName, remaining.Truncate(time.Second),
			)
		}
		if remaining < effectiveDuration {
			effectiveDuration = remaining
		}
	}
	secs := max(int64(effectiveDuration.Seconds()), 600)
	req := &authv1.TokenRequest{
		Spec: authv1.TokenRequestSpec{
			ExpirationSeconds: &secs,
		},
	}
	resp, err := c.Kube.CoreV1().ServiceAccounts(c.accountsNS()).CreateToken(ctx, saName, req, metav1.CreateOptions{})
	if err != nil {
		return "", time.Time{}, fmt.Errorf("create token for %s/%s: %w", c.accountsNS(), saName, err)
	}
	return resp.Status.Token, resp.Status.ExpirationTimestamp.Time, nil
}

// WriteKubeconfigFile atomically writes kubeconfig bytes with 0600 permissions.
func WriteKubeconfigFile(path string, data []byte) error {
	dir := filepath.Dir(path)
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return fmt.Errorf("create parent directory %q: %w", dir, err)
	}
	tmp, err := os.CreateTemp(dir, ".kubeconfig-*")
	if err != nil {
		return fmt.Errorf("create temporary kubeconfig file: %w", err)
	}
	tmpPath := tmp.Name()
	cleanup := true
	defer func() {
		if cleanup {
			_ = os.Remove(tmpPath)
		}
	}()
	if err := tmp.Chmod(0o600); err != nil {
		_ = tmp.Close()
		return fmt.Errorf("chmod temporary kubeconfig: %w", err)
	}
	if _, err := tmp.Write(data); err != nil {
		_ = tmp.Close()
		return fmt.Errorf("write temporary kubeconfig: %w", err)
	}
	if err := tmp.Sync(); err != nil {
		_ = tmp.Close()
		return fmt.Errorf("sync temporary kubeconfig: %w", err)
	}
	if err := tmp.Close(); err != nil {
		return fmt.Errorf("close temporary kubeconfig: %w", err)
	}
	if err := os.Rename(tmpPath, path); err != nil {
		return fmt.Errorf("rename temporary kubeconfig to %q: %w", path, err)
	}
	cleanup = false
	return nil
}
