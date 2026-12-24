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
	"strings"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"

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

// Suspend pauses workloads on a Workspace (identified by name or managed Namespace).
func (s *Service) Suspend(ctx context.Context, opts SuspendOptions) error {
	wsName, err := s.resolveWorkspaceNameForLifecycle(ctx, opts.Workspace, opts.Namespace)
	if err != nil {
		return err
	}
	return s.setWorkspaceSuspend(ctx, wsName, true, opts.Drain)
}

// Resume unpauses workloads on a Workspace (identified by name or managed Namespace).
func (s *Service) Resume(ctx context.Context, opts ResumeOptions) error {
	wsName, err := s.resolveWorkspaceNameForLifecycle(ctx, opts.Workspace, opts.Namespace)
	if err != nil {
		return err
	}
	return s.setWorkspaceSuspend(ctx, wsName, false, false)
}

func (s *Service) resolveWorkspaceNameForLifecycle(ctx context.Context, workspace, namespace string) (string, error) {
	wsName := strings.TrimSpace(workspace)
	nsName := strings.TrimSpace(namespace)
	if wsName != "" && nsName != "" {
		return "", errors.New("specify either a workspace name or --namespace, not both")
	}
	if wsName == "" && nsName == "" {
		return "", errors.New("either a workspace name or --namespace is required")
	}
	if wsName != "" {
		return wsName, nil
	}
	if naming.IsReservedNamespace(nsName, s.platformNS(), s.AccountsNS, s.ManagersNS) {
		return "", fmt.Errorf("namespace %q is reserved by the platform", nsName)
	}
	nsObj, err := s.Clients.Kube.CoreV1().Namespaces().Get(ctx, nsName, metav1.GetOptions{})
	if err != nil {
		return "", fmt.Errorf("get Namespace %q: %w", nsName, err)
	}
	ownerWS := strings.TrimSpace(nsObj.Labels[naming.LabelWorkspace])
	if ownerWS == "" {
		return "", fmt.Errorf("namespace %q is not managed by any Workspace (missing label %s)", nsName, naming.LabelWorkspace)
	}
	return ownerWS, nil
}

func (s *Service) setWorkspaceSuspend(ctx context.Context, wsName string, suspend, drain bool) error {
	core, err := s.requireCoreClient()
	if err != nil {
		return err
	}
	specPatch := map[string]any{
		"suspend": suspend,
	}
	if suspend {
		if drain {
			specPatch["suspendPolicy"] = v1.SuspendPolicyHoldAndDrain
		} else {
			specPatch["suspendPolicy"] = v1.SuspendPolicyHold
		}
	}
	patchBytes, err := json.Marshal(map[string]any{"spec": specPatch})
	if err != nil {
		return fmt.Errorf("encode Workspace patch: %w", err)
	}
	ws, err := core.Workspaces().Patch(ctx, wsName, types.MergePatchType, patchBytes)
	if err != nil {
		return fmt.Errorf("patch Workspace %q: %w", wsName, err)
	}
	if suspend {
		_, _ = fmt.Fprintf(s.out(), "Workspace %q suspended (suspend=true, suspendPolicy=%s)\n",
			wsName, effectiveSuspendPolicy(ws.Spec.SuspendPolicy))
		return nil
	}
	_, _ = fmt.Fprintf(s.out(), "Workspace %q resumed (suspend=false)\n", wsName)
	if isWorkspaceExpired(ws, s.now()) {
		_, _ = fmt.Fprintf(s.errOut(), "Note: Workspace %q is still expired (spec.expiresAt passed); workloads remain suspended until spec.expiresAt is extended or cleared\n", wsName)
	}
	return nil
}
