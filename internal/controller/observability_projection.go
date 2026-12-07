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

package controller

import (
	"context"
	"strings"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	v1 "github.com/scclabs/workspace/api/v1alpha1"
	"github.com/scclabs/workspace/pkg/platform"
)

var metricsTenantGVK = schema.GroupVersionKind{
	Group:   "obs.scclabs.dev",
	Version: "v1alpha1",
	Kind:    "MetricsTenant",
}

func isObservabilityCRDUnavailable(err error) bool {
	if err == nil {
		return false
	}
	if apierrors.IsNotFound(err) || meta.IsNoMatchError(err) {
		return true
	}
	msg := err.Error()
	return strings.Contains(msg, "no matches for kind") || strings.Contains(msg, "the server could not find the requested resource")
}

// ensureMetricsTenantForObservability forwards NamespaceObservability spec settings
// to MetricsTenant/default via Server-Side Apply when obs.scclabs.dev is installed.
func ensureMetricsTenantForObservability(ctx context.Context, c client.Client, no *v1.NamespaceObservability) error {
	u := &unstructured.Unstructured{}
	u.SetGroupVersionKind(metricsTenantGVK)
	u.SetNamespace(no.Namespace)
	u.SetName(singletonCRName)

	spec := map[string]any{}
	if no.Spec.RotateID != "" {
		spec["rotateID"] = no.Spec.RotateID
	}
	if no.Spec.GrafanaRole != "" {
		spec["grafana"] = map[string]any{
			"defaultRole": no.Spec.GrafanaRole,
		}
	}
	if len(spec) > 0 {
		u.Object["spec"] = spec
	}

	err := c.Apply(ctx, client.ApplyConfigurationFromUnstructured(u), fieldOwner, client.ForceOwnership)
	if isObservabilityCRDUnavailable(err) {
		return nil
	}
	return err
}

// projectObservabilityStatus merges static platform URLs with dynamic connection and
// Secret names projected from MetricsTenant/default when obs.scclabs.dev is installed.
// The bool return indicates whether MetricsTenant exists but has not yet populated its status.
func projectObservabilityStatus(
	ctx context.Context, reader client.Reader, cfg *platform.Config, ns string,
) (*v1.WorkspaceObservabilityStatus, bool, error) {
	base := observabilityStatus(cfg, ns)

	u := &unstructured.Unstructured{}
	u.SetGroupVersionKind(metricsTenantGVK)
	err := reader.Get(ctx, types.NamespacedName{Namespace: ns, Name: singletonCRName}, u)
	if err != nil {
		if isObservabilityCRDUnavailable(err) {
			return base, false, nil
		}
		return base, false, err
	}

	st := &v1.WorkspaceObservabilityStatus{}
	if base != nil {
		*st = *base
	}

	phase, _, _ := unstructured.NestedString(u.Object, "status", "phase")
	if mURL, ok, _ := unstructured.NestedString(u.Object, "status", "metricsURL"); ok && mURL != "" {
		st.MetricsURL = mURL
	}
	if lURL, ok, _ := unstructured.NestedString(u.Object, "status", "logsURL"); ok && lURL != "" {
		st.LogsURL = lURL
	}
	if credSec, ok, _ := unstructured.NestedString(u.Object, "status", "credentialsSecret"); ok && credSec != "" {
		st.CredentialsSecret = credSec
	}
	if gURL, ok, _ := unstructured.NestedString(u.Object, "status", "grafana", "url"); ok && gURL != "" {
		st.GrafanaURL = gURL
	}
	if orgID, ok, _ := unstructured.NestedInt64(u.Object, "status", "grafana", "orgID"); ok && orgID > 1 {
		st.GrafanaOrgID = orgID
	}
	if loginSec, ok, _ := unstructured.NestedString(u.Object, "status", "grafana", "loginSecret"); ok && loginSec != "" {
		st.GrafanaLoginSecret = loginSec
	}

	pending := phase == "" || phase == "Provisioning"
	if st.MetricsURL == "" && st.LogsURL == "" && st.CredentialsSecret == "" && st.GrafanaURL == "" && st.GrafanaOrgID == 0 {
		return nil, pending, nil
	}
	return st, pending, nil
}
