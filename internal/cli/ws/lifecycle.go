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
	"errors"
	"fmt"
	"strings"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	ctrlclient "sigs.k8s.io/controller-runtime/pkg/client"

	v1 "github.com/scclabs/workspace/api/v1alpha1"
	"github.com/scclabs/workspace/pkg/naming"
)

// SuspendOptions configures `kubectl ws suspend`.
type SuspendOptions struct {
	Workspace string
	Namespace string
	Drain     bool
}

// ResumeOptions configures `kubectl ws resume`.
type ResumeOptions struct {
	Workspace string
	Namespace string
}

func ownerWorkspaceName(obj metav1.Object) string {
	ref := metav1.GetControllerOf(obj)
	if ref != nil && ref.Kind == naming.OwnerKindWorkspace {
		return ref.Name
	}
	return ""
}

// Suspend pauses workloads on a Workspace or standalone Namespace (NamespaceQueue + NamespaceQuota).
func (s *Service) Suspend(ctx context.Context, opts SuspendOptions) error {
	wsName := strings.TrimSpace(opts.Workspace)
	nsName := strings.TrimSpace(opts.Namespace)
	if wsName != "" && nsName != "" {
		return errors.New("specify either a workspace name or --namespace, not both")
	}
	if wsName == "" && nsName == "" {
		return errors.New("either a workspace name or --namespace is required")
	}
	if nsName != "" {
		return s.setStandaloneNamespaceSuspend(ctx, nsName, true, opts.Drain)
	}
	return s.setWorkspaceSuspend(ctx, wsName, true, opts.Drain)
}

// Resume unpauses workloads on a Workspace or standalone Namespace (NamespaceQueue + NamespaceQuota).
func (s *Service) Resume(ctx context.Context, opts ResumeOptions) error {
	wsName := strings.TrimSpace(opts.Workspace)
	nsName := strings.TrimSpace(opts.Namespace)
	if wsName != "" && nsName != "" {
		return errors.New("specify either a workspace name or --namespace, not both")
	}
	if wsName == "" && nsName == "" {
		return errors.New("either a workspace name or --namespace is required")
	}
	if nsName != "" {
		return s.setStandaloneNamespaceSuspend(ctx, nsName, false, false)
	}
	return s.setWorkspaceSuspend(ctx, wsName, false, false)
}

func (s *Service) setWorkspaceSuspend(ctx context.Context, wsName string, suspend, drain bool) error {
	ctrlClient, err := s.requireCtrlClient()
	if err != nil {
		return err
	}
	ws := &v1.Workspace{}
	if err := ctrlClient.Get(ctx, types.NamespacedName{Name: wsName}, ws); err != nil {
		return fmt.Errorf("get Workspace %q: %w", wsName, err)
	}
	orig := ws.DeepCopy()
	ws.Spec.Suspend = suspend
	if suspend && drain {
		ws.Spec.SuspendPolicy = v1.SuspendPolicyHoldAndDrain
	}
	if err := ctrlClient.Patch(ctx, ws, ctrlclient.MergeFrom(orig)); err != nil {
		return fmt.Errorf("patch Workspace %q: %w", wsName, err)
	}
	if suspend {
		_, _ = fmt.Fprintf(s.out(), "Workspace %q suspended (suspend=true, suspendPolicy=%s)\n",
			wsName, effectiveSuspendPolicy(ws.Spec.SuspendPolicy))
		return nil
	}
	_, _ = fmt.Fprintf(s.out(), "Workspace %q resumed (suspend=false)\n", wsName)
	return nil
}

func (s *Service) setStandaloneNamespaceSuspend(ctx context.Context, ns string, suspend, drain bool) error {
	if naming.IsReservedNamespace(ns, s.platformNS(), s.AccountsNS, s.ManagersNS) {
		return fmt.Errorf("namespace %q is reserved by the platform", ns)
	}
	ctrlClient, err := s.requireCtrlClient()
	if err != nil {
		return err
	}

	var (
		updatedResources []string
		foundQueue       bool
		foundQuota       bool
		effectivePolicy  = v1.SuspendPolicyHold
	)

	nq := &v1.NamespaceQueue{}
	if err := ctrlClient.Get(ctx, types.NamespacedName{Name: ns}, nq); err == nil {
		foundQueue = true
		if owner := ownerWorkspaceName(nq); owner != "" {
			action := "resume"
			if suspend {
				action = "suspend"
			}
			return fmt.Errorf("NamespaceQueue %q is owned by Workspace %q; run `kubectl ws %s %s` instead", ns, owner, action, owner)
		}
		orig := nq.DeepCopy()
		nq.Spec.Suspend = suspend
		if suspend && drain {
			nq.Spec.SuspendPolicy = v1.SuspendPolicyHoldAndDrain
		}
		effectivePolicy = effectiveSuspendPolicy(nq.Spec.SuspendPolicy)
		if err := ctrlClient.Patch(ctx, nq, ctrlclient.MergeFrom(orig)); err != nil {
			return fmt.Errorf("patch NamespaceQueue %q: %w", ns, err)
		}
		updatedResources = append(updatedResources, "NamespaceQueue/"+ns)
	} else if !apierrors.IsNotFound(err) && !meta.IsNoMatchError(err) {
		return fmt.Errorf("get NamespaceQueue %q: %w", ns, err)
	}

	nquota := &v1.NamespaceQuota{}
	if err := ctrlClient.Get(ctx, types.NamespacedName{Name: ns}, nquota); err == nil {
		foundQuota = true
		if owner := ownerWorkspaceName(nquota); owner != "" {
			action := "resume"
			if suspend {
				action = "suspend"
			}
			return fmt.Errorf("NamespaceQuota %q is owned by Workspace %q; run `kubectl ws %s %s` instead", ns, owner, action, owner)
		}
		orig := nquota.DeepCopy()
		nquota.Spec.Suspend = suspend
		if err := ctrlClient.Patch(ctx, nquota, ctrlclient.MergeFrom(orig)); err != nil {
			return fmt.Errorf("patch NamespaceQuota %q: %w", ns, err)
		}
		updatedResources = append(updatedResources, "NamespaceQuota/"+ns)
	} else if !apierrors.IsNotFound(err) && !meta.IsNoMatchError(err) {
		return fmt.Errorf("get NamespaceQuota %q: %w", ns, err)
	}

	if !foundQueue && !foundQuota {
		return fmt.Errorf("neither NamespaceQueue nor NamespaceQuota found for namespace %q", ns)
	}
	if suspend {
		if foundQueue {
			_, _ = fmt.Fprintf(s.out(), "Suspended %s (suspend=true, suspendPolicy=%s)\n",
				strings.Join(updatedResources, ", "), effectivePolicy)
		} else {
			_, _ = fmt.Fprintf(s.out(), "Suspended %s (suspend=true)\n", strings.Join(updatedResources, ", "))
		}
		return nil
	}
	_, _ = fmt.Fprintf(s.out(), "Resumed %s (suspend=false)\n", strings.Join(updatedResources, ", "))
	return nil
}
