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

// Package identity provides shared ServiceAccount identity lifecycle helpers
// (UID rotation for immediate JWT revocation) used by both controllers and CLI.
package identity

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
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/scclabs/workspace/pkg/naming"
)

const (
	defaultRotateMaxRetries = 3
	defaultPollInterval     = 150 * time.Millisecond
	defaultConvergeTimeout  = 5 * time.Second

	// AnnotationObservedRevokeNonce tracks the last NamespaceAccess spec.subjects[].revokeNonce
	// reconciled onto a managed ServiceAccount, decoupled from CLI-driven revocation-generation.
	AnnotationObservedRevokeNonce = "workspace.scclabs.dev/observed-revoke-nonce"
)

// ErrRotationPending indicates that the old ServiceAccount deletion has been issued
// but has not yet completed; non-blocking controller callers should requeue shortly
// instead of sleeping inside a worker goroutine.
var ErrRotationPending = errors.New("serviceaccount deletion still in progress")

// ServiceAccountStore abstracts ServiceAccount CRUD for both client-go and controller-runtime callers.
type ServiceAccountStore interface {
	Get(ctx context.Context, ns, name string) (*corev1.ServiceAccount, error)
	Create(ctx context.Context, sa *corev1.ServiceAccount) (*corev1.ServiceAccount, error)
	Delete(ctx context.Context, ns, name string, uid types.UID) error
}

// RotateOptions tunes ServiceAccount UID rotation polling and retry behavior.
type RotateOptions struct {
	MaxRetries   int
	PollInterval time.Duration
	Timeout      time.Duration
	// NonBlocking avoids synchronous sleep loops when waiting for ServiceAccount
	// deletion to converge, returning ErrRotationPending after a single check so
	// controller workers can requeue cleanly.
	NonBlocking bool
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
		origUID := orig.UID
		if opts.NonBlocking && !orig.DeletionTimestamp.IsZero() {
			return nil, origUID, fmt.Errorf(
				"%w: ServiceAccount %s/%s (UID %s) is terminating",
				ErrRotationPending, ns, saName, origUID,
			)
		}

		gen := ParseGeneration(orig.Annotations[naming.AnnotationRevocationGeneration]) + 1
		newLabels := maps.Clone(orig.Labels)
		newAnns := map[string]string{}
		for _, k := range []string{
			naming.AnnotationSubject,
			naming.AnnotationDescription,
			naming.AnnotationSuspended,
			AnnotationObservedRevokeNonce,
		} {
			if v, ok := orig.Annotations[k]; ok {
				newAnns[k] = v
			}
		}
		newAnns[naming.AnnotationRevocationGeneration] = strconv.FormatInt(gen, 10)

		if err := store.Delete(ctx, ns, saName, origUID); err != nil {
			if apierrors.IsConflict(err) || apierrors.IsNotFound(err) {
				lastErr = err
				if attempt < maxRetries-1 {
					continue
				}
			}
			return nil, origUID, fmt.Errorf("delete ServiceAccount %s/%s: %w", ns, saName, err)
		}

		if err := waitServiceAccountGone(ctx, store, ns, saName, origUID, pollInterval, timeout, opts.NonBlocking); err != nil {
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
		created, err := store.Create(ctx, desired)
		if err != nil {
			if apierrors.IsAlreadyExists(err) {
				if opts.NonBlocking {
					if cur, getErr := store.Get(ctx, ns, saName); getErr == nil &&
						(cur.UID == origUID || !cur.DeletionTimestamp.IsZero()) {
						return nil, origUID, fmt.Errorf(
							"%w: ServiceAccount %s/%s (UID %s) still exists before recreate",
							ErrRotationPending, ns, saName, origUID,
						)
					}
				}
				lastErr = err
				if attempt < maxRetries-1 {
					continue
				}
			}
			return nil, origUID, fmt.Errorf("recreate ServiceAccount %s/%s: %w", ns, saName, err)
		}
		if origUID != "" && created.UID == origUID {
			return nil, origUID, fmt.Errorf("recreated ServiceAccount %s/%s retained old UID %s; old tokens may still be valid", ns, saName, origUID)
		}
		return created, origUID, nil
	}
	return nil, "", fmt.Errorf("rotate ServiceAccount %s/%s failed after %d attempts: %w", ns, saName, maxRetries, lastErr)
}

func waitServiceAccountGone(
	ctx context.Context,
	store ServiceAccountStore,
	ns, saName string,
	origUID types.UID,
	pollInterval, timeout time.Duration,
	nonBlocking bool,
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
			return nil
		}
		if nonBlocking {
			return fmt.Errorf("%w: ServiceAccount %s/%s (UID %s)", ErrRotationPending, ns, saName, origUID)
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

func (s kubeSAStore) Delete(ctx context.Context, ns, name string, uid types.UID) error {
	opts := metav1.DeleteOptions{}
	if uid != "" {
		opts.Preconditions = &metav1.Preconditions{UID: &uid}
	}
	return s.kube.CoreV1().ServiceAccounts(ns).Delete(ctx, name, opts)
}

type ctrlSAStore struct {
	client client.Client
	reader client.Reader
}

// NewClientSAStore adapts a controller-runtime Client/APIReader pair to ServiceAccountStore.
func NewClientSAStore(c client.Client, r client.Reader) ServiceAccountStore {
	if r == nil {
		r = c
	}
	return ctrlSAStore{client: c, reader: r}
}

func (s ctrlSAStore) Get(ctx context.Context, ns, name string) (*corev1.ServiceAccount, error) {
	sa := &corev1.ServiceAccount{}
	if err := s.reader.Get(ctx, types.NamespacedName{Namespace: ns, Name: name}, sa); err != nil {
		return nil, err
	}
	return sa, nil
}

func (s ctrlSAStore) Create(ctx context.Context, sa *corev1.ServiceAccount) (*corev1.ServiceAccount, error) {
	if err := s.client.Create(ctx, sa); err != nil {
		return nil, err
	}
	return sa, nil
}

func (s ctrlSAStore) Delete(ctx context.Context, ns, name string, uid types.UID) error {
	sa := &corev1.ServiceAccount{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: ns}}
	var opts []client.DeleteOption
	if uid != "" {
		opts = append(opts, client.Preconditions{UID: &uid})
	}
	return s.client.Delete(ctx, sa, opts...)
}
