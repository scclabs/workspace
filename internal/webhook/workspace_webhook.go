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
	"hash/fnv"
	"net/http"
	"strconv"
	"strings"

	"gomodules.xyz/jsonpatch/v2"
	admissionv1 "k8s.io/api/admission/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/webhook/admission"

	v1 "github.com/scclabs/workspace/api/v1alpha1"
	"github.com/scclabs/workspace/internal/platformloader"
	"github.com/scclabs/workspace/internal/template"
	"github.com/scclabs/workspace/pkg/naming"
)

const legacyAppliedTemplateDefaultsAnn = "workspace.scclabs.dev/applied-template-defaults"

// WorkspaceMutator materializes WorkspaceTemplate defaults directly into
// Workspace.spec on CREATE, strips spoofed controller-internal template annotations (SEC-08),
// applies platform lifecycle.defaultDeletionProtection, and stamps the deterministic
// shard label when sharding is enabled.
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

	// SEC-08: Strip user-supplied controller-internal template annotations on CREATE so
	// callers cannot bypass WorkspaceTemplate materialization or defaultDeletionProtection.
	strippedInternalAnn := false
	if ws.Annotations != nil {
		if _, ok := ws.Annotations[naming.AnnotationTemplateApplied]; ok {
			delete(ws.Annotations, naming.AnnotationTemplateApplied)
			strippedInternalAnn = true
		}
		if _, ok := ws.Annotations[legacyAppliedTemplateDefaultsAnn]; ok {
			delete(ws.Annotations, legacyAppliedTemplateDefaultsAnn)
			strippedInternalAnn = true
		}
	}

	mergedTemplate, denyResp, denyReason := m.mergeWorkspaceTemplateOnCreate(ctx, ws)
	if denyReason != "" {
		return denyResp, denyReason
	}

	setDelProt := false
	if ws.Spec.DeletionProtection == nil && cfg != nil && cfg.Lifecycle.DefaultDeletionProtection {
		ws.Spec.DeletionProtection = new(true)
		setDelProt = true
	}

	wantShard := ""
	setShard := false
	stripShard := false
	if m.ShardCount > 1 && ws.Name != "" {
		shardID := workspaceShardFNV32a(ws.Name) % uint32(m.ShardCount)
		wantShard = strconv.Itoa(int(shardID))
		if ws.Labels[naming.LabelShard] != wantShard {
			setShard = true
		}
	} else if _, hasShard := ws.Labels[naming.LabelShard]; hasShard {
		delete(ws.Labels, naming.LabelShard)
		stripShard = true
	}

	if !strippedInternalAnn && !mergedTemplate && !setDelProt && !setShard && !stripShard {
		return admission.Allowed("workspace requires no mutation"), reasonOK
	}

	// PERF-05: Fast direct JSONPatch when only setting shard label / deletionProtection.
	// BUG-16: Verify raw JSON contains a top-level "spec" object before emitting
	// /spec/deletionProtection so a spec-less Workspace never triggers a 500 JSONPatch error.
	if !mergedTemplate && !strippedInternalAnn && !stripShard {
		ops := buildWorkspaceFastPatchOps(req.Object.Raw, ws.Labels, setDelProt, setShard, wantShard)
		if len(ops) == 0 {
			return admission.Allowed("workspace requires no mutation"), reasonOK
		}
		return admission.Patched("workspace mutated", ops...), reasonOK
	}

	if setShard {
		if ws.Labels == nil {
			ws.Labels = map[string]string{}
		}
		ws.Labels[naming.LabelShard] = wantShard
	}
	marshaled, err := json.Marshal(ws)
	if err != nil {
		return admission.Errored(http.StatusInternalServerError, err), reasonInternalError
	}
	return admission.PatchResponseFromRaw(req.Object.Raw, marshaled), reasonOK
}

func (m *WorkspaceMutator) mergeWorkspaceTemplateOnCreate(
	ctx context.Context, ws *v1.Workspace,
) (bool, admission.Response, string) {
	if ws.Spec.TemplateRef == nil || strings.TrimSpace(ws.Spec.TemplateRef.Name) == "" || m.Client == nil {
		return false, admission.Response{}, ""
	}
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
			return false, admission.Response{}, ""
		}
		return false, admission.Errored(http.StatusInternalServerError, fmt.Errorf("read WorkspaceTemplate %q: %w", tplName, getErr)), reasonInternalError
	}
	// BUG-02: Materialize template defaults directly into spec without stamping
	// workspace.scclabs.dev/template-applied at admission time; adopt-scope-policy
	// runs after MutatingWebhooks and forbids template-applied, registry.allowAdopt=true,
	// and registry.deletionPolicy=Delete on non-admin CREATE. Defer admin-only registry
	// defaults to WorkspaceReconciler (running as manager SA on first reconcile) unless
	// the caller already set them explicitly.
	safeDefaults := sanitizeTemplateDefaultsForAdmission(ws.Spec.Registry, &tpl.Spec.Defaults)
	ws.Spec = template.Merge(ws.Spec, &safeDefaults)
	if err := validateMergedWorkspaceCompute(ws.Spec.Compute); err != nil {
		return false, admission.Denied(err.Error()), reasonQueuePolicy
	}
	return true, admission.Response{}, ""
}

func sanitizeTemplateDefaultsForAdmission(
	incoming *v1.WorkspaceRegistrySpec, defaults *v1.WorkspaceTemplateDefaults,
) v1.WorkspaceTemplateDefaults {
	safeDefaults := *defaults.DeepCopy()
	if safeDefaults.Registry == nil {
		return safeDefaults
	}
	hadAllowAdopt := incoming != nil && incoming.AllowAdopt != nil && *incoming.AllowAdopt
	hadDelPolicy := incoming != nil && incoming.DeletionPolicy == "Delete"
	if !hadAllowAdopt && safeDefaults.Registry.AllowAdopt != nil && *safeDefaults.Registry.AllowAdopt {
		safeDefaults.Registry.AllowAdopt = nil
	}
	if !hadDelPolicy && safeDefaults.Registry.DeletionPolicy == "Delete" {
		safeDefaults.Registry.DeletionPolicy = ""
	}
	return safeDefaults
}

// workspaceShardFNV32a uses stdlib FNV-1a 32-bit matching internal/controller shard partitioning.
func workspaceShardFNV32a(s string) uint32 {
	h := fnv.New32a()
	_, _ = h.Write([]byte(s))
	return h.Sum32()
}

func validateMergedWorkspaceCompute(c *v1.WorkspaceComputeSpec) error {
	if c == nil {
		return nil
	}
	reservedEnabled := false
	if c.Reserved != nil {
		if c.Reserved.Enabled != nil {
			reservedEnabled = *c.Reserved.Enabled
		} else {
			reservedEnabled = len(c.Reserved.Quotas) > 0
		}
	}
	if c.DefaultQueue == "reserved" && !reservedEnabled {
		return fmt.Errorf("defaultQueue 'reserved' requires an enabled reserved queue")
	}
	ondemandDisabled := c.OnDemand != nil && c.OnDemand.Enabled != nil && !*c.OnDemand.Enabled
	spotDisabled := c.Spot != nil && c.Spot.Enabled != nil && !*c.Spot.Enabled
	if !reservedEnabled && ondemandDisabled && spotDisabled {
		return fmt.Errorf("at least one of reserved, ondemand, or spot queue must be enabled")
	}
	return nil
}

func buildWorkspaceFastPatchOps(rawObj []byte, existingLabels map[string]string, setDelProt, setShard bool, wantShard string) []jsonpatch.Operation {
	var ops []jsonpatch.Operation
	if setDelProt {
		var top map[string]json.RawMessage
		if json.Unmarshal(rawObj, &top) == nil {
			if rawSpec, ok := top["spec"]; ok && len(rawSpec) > 0 && string(rawSpec) != "null" {
				ops = append(ops, jsonpatch.NewOperation("add", "/spec/deletionProtection", true))
			} else {
				ops = append(ops, jsonpatch.NewOperation("add", "/spec", map[string]any{"deletionProtection": true}))
			}
		}
	}
	if setShard {
		if existingLabels == nil {
			ops = append(ops, jsonpatch.NewOperation("add", "/metadata/labels", map[string]string{
				naming.LabelShard: wantShard,
			}))
		} else {
			escaped := strings.ReplaceAll(strings.ReplaceAll(naming.LabelShard, "~", "~0"), "/", "~1")
			ops = append(ops, jsonpatch.NewOperation("add", "/metadata/labels/"+escaped, wantShard))
		}
	}
	return ops
}
