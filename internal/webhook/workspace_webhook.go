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

package webhook

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"strconv"
	"strings"

	admissionv1 "k8s.io/api/admission/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/webhook/admission"

	v1 "github.com/scclabs/workspace/api/v1alpha1"
	"github.com/scclabs/workspace/internal/platformloader"
	"github.com/scclabs/workspace/pkg/naming"
	"github.com/scclabs/workspace/pkg/template"
)

// WorkspaceMutator materializes WorkspaceTemplate defaults directly into
// Workspace.spec on CREATE, applies platform lifecycle.defaultDeletionProtection,
// and stamps the deterministic shard label when sharding is enabled.
type WorkspaceMutator struct {
	Client     client.Client
	Config     *platformloader.Loader
	ShardCount int
}

// Handle processes Workspace admission mutation requests.
func (m *WorkspaceMutator) Handle(ctx context.Context, req admission.Request) admission.Response {
	resp, reason := m.handle(ctx, req)
	observeAdmission(webhookNameWorkspace, resp, reason)
	return resp
}

func (m *WorkspaceMutator) handle(ctx context.Context, req admission.Request) (admission.Response, string) {
	if req.Operation != admissionv1.Create {
		return admission.Allowed("workspace mutation only applies on create"), reasonOK
	}

	ws := &v1.Workspace{}
	if err := json.Unmarshal(req.Object.Raw, ws); err != nil {
		return admission.Errored(http.StatusBadRequest, err), reasonInvalidRequest
	}

	cfg, err := loadPlatformConfig(ctx, m.Config)
	if err != nil {
		return admission.Errored(http.StatusInternalServerError, err), reasonInternalError
	}

	mutated := false
	if ws.Spec.TemplateRef != nil &&
		strings.TrimSpace(ws.Spec.TemplateRef.Name) != "" &&
		ws.Annotations[naming.AnnotationTemplateApplied] == "" &&
		m.Client != nil {
		tplName := strings.TrimSpace(ws.Spec.TemplateRef.Name)
		tpl := &v1.WorkspaceTemplate{}
		if getErr := m.Client.Get(ctx, types.NamespacedName{Name: tplName}, tpl); getErr != nil {
			if apierrors.IsNotFound(getErr) {
				// Allow through without AnnotationTemplateApplied so GitOps out-of-order
				// apply still succeeds and WorkspaceReconciler retries when the template lands.
				log.FromContext(ctx).Info(
					"WorkspaceTemplate not found during Workspace admission; deferring materialization to controller",
					"workspace", ws.Name,
					"workspaceTemplate", tplName,
				)
			} else {
				return admission.Errored(http.StatusInternalServerError, fmt.Errorf("read WorkspaceTemplate %q: %w", tplName, getErr)), reasonInternalError
			}
		} else {
			ws.Spec = template.Merge(ws.Spec, &tpl.Spec.Defaults)
			if ws.Annotations == nil {
				ws.Annotations = map[string]string{}
			}
			ws.Annotations[naming.AnnotationTemplateApplied] = fmt.Sprintf("%s@%d", tpl.Name, tpl.Generation)
			mutated = true
		}
	}

	if ws.Spec.DeletionProtection == nil && cfg != nil && cfg.Lifecycle.DefaultDeletionProtection {
		ws.Spec.DeletionProtection = new(true)
		mutated = true
	}

	if m.ShardCount > 1 && ws.Name != "" {
		shardID := workspaceShardFNV32a(ws.Name) % uint32(m.ShardCount)
		shardStr := strconv.Itoa(int(shardID))
		if ws.Labels[naming.LabelShard] != shardStr {
			if ws.Labels == nil {
				ws.Labels = map[string]string{}
			}
			ws.Labels[naming.LabelShard] = shardStr
			mutated = true
		}
	}

	if !mutated {
		return admission.Allowed("workspace requires no mutation"), reasonOK
	}
	marshaled, err := json.Marshal(ws)
	if err != nil {
		return admission.Errored(http.StatusInternalServerError, err), reasonInternalError
	}
	return admission.PatchResponseFromRaw(req.Object.Raw, marshaled), reasonOK
}

// workspaceShardFNV32a matches internal/controller fnv32a bit-for-bit so
// admission shard stamping agrees with controller shard predicates.
func workspaceShardFNV32a(s string) uint32 {
	const (
		offset32 = 2166136261
		prime32  = 16777619
	)
	h := uint32(offset32)
	for i := 0; i < len(s); i++ {
		h ^= uint32(s[i])
		h *= prime32
	}
	return h
}
