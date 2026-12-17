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
	"testing"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	v1 "github.com/scclabs/workspace/api/v1alpha1"
	"github.com/scclabs/workspace/pkg/naming"
	"github.com/scclabs/workspace/pkg/platform"
)

// The mutating webhook's Optional branch is what hands a native Pod free-form
// container resources, so an unknown platform config must fail closed. It used
// to fail open to Optional, which matched the old platform default and left the
// InstanceType catalog unenforced.
func TestIsOptionalInstanceTypeFailsClosedWithoutPlatformConfig(t *testing.T) {
	emptyCfg, err := platform.Parse(nil)
	if err != nil {
		t.Fatalf("Parse(nil) failed: %v", err)
	}
	optionalCfg, err := platform.Parse([]byte("instanceTypes:\n  defaultPolicy: Optional\n"))
	if err != nil {
		t.Fatalf("Parse(Optional) failed: %v", err)
	}
	nsWithPolicy := func(policy v1.InstanceTypePolicy) *corev1.Namespace {
		return &corev1.Namespace{
			ObjectMeta: metav1.ObjectMeta{
				Name:   "ws-ns",
				Labels: map[string]string{naming.LabelInstanceTypePolicy: string(policy)},
			},
		}
	}

	cases := []struct {
		name string
		info *admissionNamespaceInfo
		cfg  *platform.Config
		want bool
	}{
		{name: "nil config and nil namespace info fail closed", info: nil, cfg: nil, want: false},
		{name: "empty platform config is Strict", info: nil, cfg: emptyCfg, want: false},
		{name: "workspace policy Strict wins", info: &admissionNamespaceInfo{instanceTypePolicy: string(v1.InstanceTypePolicyStrict)}, cfg: emptyCfg, want: false},
		{name: "workspace policy Optional opts out", info: &admissionNamespaceInfo{instanceTypePolicy: string(v1.InstanceTypePolicyOptional)}, cfg: emptyCfg, want: true},
		{name: "namespace label Optional opts out", info: &admissionNamespaceInfo{ns: nsWithPolicy(v1.InstanceTypePolicyOptional)}, cfg: emptyCfg, want: true},
		{name: "namespace label Strict wins", info: &admissionNamespaceInfo{ns: nsWithPolicy(v1.InstanceTypePolicyStrict)}, cfg: optionalCfg, want: false},
		{name: "platform Optional applies without a namespace label", info: &admissionNamespaceInfo{}, cfg: optionalCfg, want: true},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := isOptionalInstanceType(tc.info, tc.cfg); got != tc.want {
				t.Fatalf("isOptionalInstanceType() = %v, want %v", got, tc.want)
			}
		})
	}
}
