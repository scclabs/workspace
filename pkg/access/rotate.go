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

// Package access provides a reusable Kubernetes-native client SDK for managing
// Tier 2 tenant ServiceAccounts, RoleBindings (ServiceAccount, OIDC User, Group),
// short-lived TokenRequest issuance, and immediate JWT revocation via UID rotation.
package access

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"strconv"
	"strings"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes"

	"github.com/scclabs/workspace/pkg/naming"
)

const (
	defaultRotateMaxRetries = 3
	defaultPollInterval     = 150 * time.Millisecond
	defaultConvergeTimeout  = 5 * time.Second
)

// ErrRotationConflict indicates another caller already deleted and recreated the
// ServiceAccount with a new UID while this rotation was waiting for deletion.
var ErrRotationConflict = errors.New("serviceaccount was concurrently rotated")

// ServiceAccountStore abstracts ServiceAccount CRUD for both client-go and controller-runtime callers.
type ServiceAccountStore interface {
	Get(ctx context.Context, ns, name string) (*corev1.ServiceAccount, error)
	Create(ctx context.Context, sa *corev1.ServiceAccount) (*corev1.ServiceAccount, error)
	Delete(ctx context.Context, ns, name string, uid types.UID, resourceVersion string) error
}

// RotateOptions tunes ServiceAccount UID rotation polling and retry behavior.
type RotateOptions struct {
	MaxRetries   int
	PollInterval time.Duration
	Timeout      time.Duration
}

// ParseGeneration parses a non-negative integer revocation generation annotation.
func ParseGeneration(raw string) int64 {
	n, err := strconv.ParseInt(strings.TrimSpace(raw), 10, 64)
	if err != nil || n < 0 {
		return 0
	}
	return n
}

// RotateServiceAccountUID deletes and recreates a ServiceAccount so Kubernetes assigns
// a brand-new UID, immediately invalidating every JWT previously minted for the old UID.
func RotateServiceAccountUID(
	ctx context.Context,
	store ServiceAccountStore,
	ns, saName string,
	opts RotateOptions,
) (*corev1.ServiceAccount, types.UID, error) {
	maxRetries := opts.MaxRetries
	if maxRetries <= 0 {
		maxRetries = defaultRotateMaxRetries
	}
	pollInterval := opts.PollInterval
	if pollInterval <= 0 {
		pollInterval = defaultPollInterval
	}
	timeout := opts.Timeout
	if timeout <= 0 {
		timeout = defaultConvergeTimeout
	}

	var lastErr error
	for attempt := range maxRetries {
		orig, err := store.Get(ctx, ns, saName)
		if err != nil {
			return nil, "", fmt.Errorf("get ServiceAccount %s/%s: %w", ns, saName, err)
		}
		if orig.Name == defaultSAName || orig.Labels[naming.LabelManagedBy] != naming.ManagedBy {
			return nil, "", fmt.Errorf("ServiceAccount %s/%s is not managed by %s", ns, saName, naming.ManagedBy)
		}
		origUID := orig.UID

		gen := ParseGeneration(orig.Annotations[naming.AnnotationRevocationGeneration]) + 1
		newLabels := maps.Clone(orig.Labels)
		newAnns := map[string]string{}
		for _, k := range []string{
			naming.AnnotationSubject,
			naming.AnnotationDescription,
			naming.AnnotationSuspended,
			naming.AnnotationAccessFrozen,
			naming.AnnotationExpiresAt,
			// Audit trail of the credentials being revoked: which subject last received a
			// token, when, from whom, and how long it was allowed to live. Revocation must not
			// erase the evidence an operator uses to bound a leak.
			naming.AnnotationLastIssuedAt,
			naming.AnnotationLastIssuedBy,
			naming.AnnotationLastExpiresAt,
			// Preserve Helm ownership metadata when rotating Helm-managed SAs.
			"meta.helm.sh/release-name",
			"meta.helm.sh/release-namespace",
		} {
			if v, ok := orig.Annotations[k]; ok {
				newAnns[k] = v
			}
		}
		newAnns[naming.AnnotationRevocationGeneration] = strconv.FormatInt(gen, 10)

		if err := store.Delete(ctx, ns, saName, origUID, orig.ResourceVersion); err != nil {
			if apierrors.IsConflict(err) || apierrors.IsNotFound(err) {
				if cur, getErr := store.Get(ctx, ns, saName); getErr == nil && origUID != "" && cur.UID != origUID {
					return nil, origUID, fmt.Errorf(
						"ServiceAccount %s/%s was concurrently rotated (UID changed %s -> %s): %w",
						ns, saName, origUID, cur.UID, ErrRotationConflict,
					)
				}
				lastErr = err
				if attempt < maxRetries-1 {
					select {
					case <-ctx.Done():
						return nil, origUID, ctx.Err()
					case <-time.After(pollInterval):
					}
					continue
				}
			}
			return nil, origUID, fmt.Errorf("delete ServiceAccount %s/%s: %w", ns, saName, err)
		}

		if err := waitServiceAccountGone(
			ctx, store, ns, saName, origUID, pollInterval, timeout,
		); err != nil {
			return nil, origUID, err
		}

		automount := false
		desired := &corev1.ServiceAccount{
			ObjectMeta: metav1.ObjectMeta{
				Name:        saName,
				Namespace:   ns,
				Labels:      newLabels,
				Annotations: newAnns,
			},
			AutomountServiceAccountToken: &automount,
		}
		created, retryOuter, err := recreateServiceAccountWithRetry(
			ctx, store, desired, ns, saName, origUID,
			max(maxRetries, defaultRotateMaxRetries), attempt < maxRetries-1, pollInterval,
		)
		if retryOuter {
			lastErr = err
			continue
		}
		if err != nil {
			return nil, origUID, err
		}
		if origUID != "" && created.UID == origUID {
			return nil, origUID, fmt.Errorf(
				"recreated ServiceAccount %s/%s retained old UID %s; old tokens may still be valid",
				ns, saName, origUID,
			)
		}
		return created, origUID, nil
	}
	return nil, "", fmt.Errorf("rotate ServiceAccount %s/%s failed after %d attempts: %w", ns, saName, maxRetries, lastErr)
}

func recreateServiceAccountWithRetry(
	ctx context.Context,
	store ServiceAccountStore,
	desired *corev1.ServiceAccount,
	ns, saName string,
	origUID types.UID,
	createRetries int,
	canRetryOuter bool,
	pollInterval time.Duration,
) (*corev1.ServiceAccount, bool, error) {
	var err error
	for createAttempt := range createRetries {
		var created *corev1.ServiceAccount
		created, err = store.Create(ctx, desired)
		if err == nil {
			return created, false, nil
		}
		if apierrors.IsAlreadyExists(err) {
			// BUG-22: If another caller already recreated the SA with a new UID,
			// do NOT double-rotate and revoke their freshly minted tokens.
			if cur, getErr := store.Get(ctx, ns, saName); getErr == nil && origUID != "" && cur.UID != origUID {
				return nil, false, fmt.Errorf(
					"%w: ServiceAccount %s/%s was recreated with UID %s (expected old UID %s)",
					ErrRotationConflict, ns, saName, cur.UID, origUID,
				)
			}
			return nil, canRetryOuter, fmt.Errorf("recreate ServiceAccount %s/%s: %w", ns, saName, err)
		}
		if ctx.Err() != nil || apierrors.IsInvalid(err) || apierrors.IsForbidden(err) || apierrors.IsUnauthorized(err) {
			break
		}
		if createAttempt < createRetries-1 {
			select {
			case <-ctx.Done():
				err = ctx.Err()
				return nil, false, fmt.Errorf("recreate ServiceAccount %s/%s: %w", ns, saName, err)
			case <-time.After(pollInterval):
				continue
			}
		}
	}
	return nil, false, fmt.Errorf("recreate ServiceAccount %s/%s: %w", ns, saName, err)
}

func waitServiceAccountGone(
	ctx context.Context,
	store ServiceAccountStore,
	ns, saName string,
	origUID types.UID,
	pollInterval, timeout time.Duration,
) error {
	deadline := time.Now().Add(timeout)
	for {
		cur, err := store.Get(ctx, ns, saName)
		if apierrors.IsNotFound(err) {
			return nil
		}
		if err != nil {
			return fmt.Errorf("wait for ServiceAccount %s/%s deletion: %w", ns, saName, err)
		}
		if origUID != "" && cur.UID != origUID {
			return fmt.Errorf(
				"%w: ServiceAccount %s/%s now has UID %s (expected old UID %s)",
				ErrRotationConflict, ns, saName, cur.UID, origUID,
			)
		}
		if time.Now().After(deadline) {
			return fmt.Errorf("timed out waiting for ServiceAccount %s/%s (UID %s) deletion", ns, saName, origUID)
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(pollInterval):
		}
	}
}

type kubeSAStore struct {
	kube kubernetes.Interface
}

// NewKubeSAStore adapts a client-go kubernetes.Interface to ServiceAccountStore.
func NewKubeSAStore(kube kubernetes.Interface) ServiceAccountStore {
	return kubeSAStore{kube: kube}
}

func (s kubeSAStore) Get(ctx context.Context, ns, name string) (*corev1.ServiceAccount, error) {
	return s.kube.CoreV1().ServiceAccounts(ns).Get(ctx, name, metav1.GetOptions{})
}

func (s kubeSAStore) Create(ctx context.Context, sa *corev1.ServiceAccount) (*corev1.ServiceAccount, error) {
	return s.kube.CoreV1().ServiceAccounts(sa.Namespace).Create(ctx, sa, metav1.CreateOptions{})
}

func (s kubeSAStore) Delete(ctx context.Context, ns, name string, uid types.UID, resourceVersion string) error {
	opts := metav1.DeleteOptions{}
	if uid != "" || resourceVersion != "" {
		pre := &metav1.Preconditions{}
		if uid != "" {
			pre.UID = &uid
		}
		if resourceVersion != "" {
			pre.ResourceVersion = &resourceVersion
		}
		opts.Preconditions = pre
	}
	return s.kube.CoreV1().ServiceAccounts(ns).Delete(ctx, name, opts)
}
