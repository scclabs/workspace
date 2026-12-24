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

package platformloader

import (
	"context"
	"testing"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/scclabs/workspace/pkg/platform"
)

type errSwitchReader struct {
	client.Reader
	err error
	cm  *corev1.ConfigMap
}

func (r *errSwitchReader) Get(_ context.Context, _ client.ObjectKey, obj client.Object, _ ...client.GetOption) error {
	if r.err != nil {
		return r.err
	}
	if dst, ok := obj.(*corev1.ConfigMap); ok && r.cm != nil {
		r.cm.DeepCopyInto(dst)
	}
	return nil
}

func TestAuditFixes_NotFoundSeedsLKGForSubsequentParseErrors(t *testing.T) {
	ctx := context.Background()
	rdr := &errSwitchReader{
		err: apierrors.NewNotFound(schema.GroupResource{Resource: "configmaps"}, platform.ConfigMapName),
	}
	l := &Loader{Reader: rdr, Namespace: "workspace-system"}

	// Initial NotFound loads default config and seeds l.lkg.
	cfg, err := l.Get(ctx)
	if err != nil || cfg == nil {
		t.Fatalf("expected default config on NotFound, got cfg=%v err=%v", cfg, err)
	}

	// Simulate an operator creating a malformed ConfigMap after Invalidate() clears l.cache:
	// l.lkg seeded by NotFound must serve the last-known-good default config instead of failing.
	rdr.err = nil
	rdr.cm = &corev1.ConfigMap{
		Data: map[string]string{platform.ConfigKey: "podSecurity:\n  enforce: [invalid\n"},
	}
	l.Invalidate()
	cfg2, err := l.Get(ctx)
	if err != nil || cfg2 == nil {
		t.Fatalf("expected LKG fallback after initial NotFound + malformed ConfigMap, got cfg=%v err=%v", cfg2, err)
	}
	if cfg2.PodSecurity.Enforce != "baseline" {
		t.Fatalf("unexpected fallback config: %+v", cfg2.PodSecurity)
	}
}
