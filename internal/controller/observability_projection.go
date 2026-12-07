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
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/predicate"

	v1 "github.com/scclabs/workspace/api/v1alpha1"
	"github.com/scclabs/workspace/pkg/platform"
)

var metricsTenantGVK = schema.GroupVersionKind{
	Group:   "obs.scclabs.dev",
	Version: "v1alpha1",
	Kind:    "MetricsTenant",
}

func metricsTenantObject() *unstructured.Unstructured {
	u := &unstructured.Unstructured{}
	u.SetGroupVersionKind(metricsTenantGVK)
	return u
}

func metricsTenantInstalled(mapper meta.RESTMapper) bool {
	if mapper == nil {
		return false
	}
	_, err := mapper.RESTMapping(metricsTenantGVK.GroupKind(), metricsTenantGVK.Version)
	return err == nil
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

func metricsTenantManagedSpecMatches(no *v1.NamespaceObservability, existing *unstructured.Unstructured) bool {
	if existing == nil {
		return false
	}
	curRotateID, _, _ := unstructured.NestedString(existing.Object, "spec", "rotateID")
	if curRotateID != no.Spec.RotateID {
		return false
	}
	curRole, _, _ := unstructured.NestedString(existing.Object, "spec", "grafana", "defaultRole")
	return curRole == no.Spec.GrafanaRole
}

func metricsTenantStatusSnapshot(u *unstructured.Unstructured) [6]string {
	if u == nil {
		return [6]string{}
	}
	phase, _, _ := unstructured.NestedString(u.Object, "status", "phase")
	mURL, _, _ := unstructured.NestedString(u.Object, "status", "metricsURL")
	lURL, _, _ := unstructured.NestedString(u.Object, "status", "logsURL")
	credSec, _, _ := unstructured.NestedString(u.Object, "status", "credentialsSecret")
	gURL, _, _ := unstructured.NestedString(u.Object, "status", "grafana", "url")
	loginSec, _, _ := unstructured.NestedString(u.Object, "status", "grafana", "loginSecret")
	return [6]string{phase, mURL, lURL, credSec, gURL, loginSec}
}

func metricsTenantStatusChanged(oldObj, newObj client.Object) bool {
	oldU, okOld := oldObj.(*unstructured.Unstructured)
	newU, okNew := newObj.(*unstructured.Unstructured)
	if !okOld || !okNew {
		return true
	}
	if metricsTenantStatusSnapshot(oldU) != metricsTenantStatusSnapshot(newU) {
		return true
	}
	oldOrg, _, _ := unstructured.NestedInt64(oldU.Object, "status", "grafana", "orgID")
	newOrg, _, _ := unstructured.NestedInt64(newU.Object, "status", "grafana", "orgID")
	return oldOrg != newOrg
}

func metricsTenantPredicate(includeSpec bool) predicate.Predicate {
	isSingleton := func(o client.Object) bool {
		return o != nil && o.GetName() == singletonCRName && o.GetNamespace() != ""
	}
	return predicate.Funcs{
		CreateFunc:  func(e event.CreateEvent) bool { return isSingleton(e.Object) },
		DeleteFunc:  func(e event.DeleteEvent) bool { return isSingleton(e.Object) },
		GenericFunc: func(event.GenericEvent) bool { return false },
		UpdateFunc: func(e event.UpdateEvent) bool {
			if !isSingleton(e.ObjectNew) {
				return false
			}
			if includeSpec && e.ObjectOld != nil && e.ObjectOld.GetGeneration() != e.ObjectNew.GetGeneration() {
				return true
			}
			return metricsTenantStatusChanged(e.ObjectOld, e.ObjectNew)
		},
	}
}

// ensureMetricsTenantForObservability forwards NamespaceObservability spec settings
// to MetricsTenant/default via Server-Side Apply only when cfg.Integrations.MetricsTenant
// is enabled and the obs.scclabs.dev/v1alpha1 MetricsTenant CRD is installed.
func ensureMetricsTenantForObservability(
	ctx context.Context, c client.Client, reader client.Reader, mapper meta.RESTMapper, cfg *platform.Config, no *v1.NamespaceObservability,
) error {
	if cfg == nil || !cfg.Integrations.MetricsTenant || !metricsTenantInstalled(mapper) {
		return nil
	}
	if reader == nil {
		reader = c
	}

	existing := metricsTenantObject()
	err := reader.Get(ctx, types.NamespacedName{Namespace: no.Namespace, Name: singletonCRName}, existing)
	if err == nil {
		if metricsTenantManagedSpecMatches(no, existing) {
			return nil
		}
	} else if !apierrors.IsNotFound(err) {
		if isObservabilityCRDUnavailable(err) {
			return nil
		}
		return err
	}

	u := metricsTenantObject()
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

	err = apply(ctx, c, u)
	if isObservabilityCRDUnavailable(err) {
		return nil
	}
	return err
}

// projectObservabilityStatus merges static platform URLs with dynamic connection and
// Secret names projected from MetricsTenant/default when cfg.Integrations.MetricsTenant
// is enabled and obs.scclabs.dev is installed.
// The bool return indicates whether MetricsTenant exists but has not yet populated its status.
func projectObservabilityStatus(
	ctx context.Context, reader client.Reader, mapper meta.RESTMapper, cfg *platform.Config, ns string,
) (*v1.WorkspaceObservabilityStatus, bool, error) {
	base := observabilityStatus(cfg, ns)
	if cfg == nil || !cfg.Integrations.MetricsTenant || !metricsTenantInstalled(mapper) {
		return base, false, nil
	}

	u := metricsTenantObject()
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
	if st.MetricsURL == "" && st.LogsURL == "" && st.CredentialsSecret == "" &&
		st.GrafanaURL == "" && st.GrafanaOrgID == 0 && st.GrafanaLoginSecret == "" {
		return nil, pending, nil
	}
	return st, pending, nil
}
