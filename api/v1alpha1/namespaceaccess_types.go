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

package v1alpha1

import (
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
)

// NamespaceAccessSubject declares one Tier 2 tenant account scoped to a Namespace.
// +kubebuilder:validation:XValidation:rule="(!has(self.revokeNonce) ? 0 : self.revokeNonce) >= (!has(oldSelf.revokeNonce) ? 0 : oldSelf.revokeNonce)",message="revokeNonce must be monotonically non-decreasing"
type NamespaceAccessSubject struct {
	// name is the logical subject identifier (e.g. "alice" or "ci-bot").
	// +required
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=63
	// +kubebuilder:validation:Pattern="^[a-z0-9]([-a-z0-9._]*[a-z0-9])?$"
	Name string `json:"name"`
	// role selects the tenant ClusterRole bound in the target Namespace: runner (default), admin, or view.
	// +kubebuilder:validation:Enum=runner;admin;view
	// +kubebuilder:default=runner
	// +optional
	Role string `json:"role,omitempty"`
	// suspended removes the target Namespace RoleBinding (immediate 403) without deleting the ServiceAccount.
	// +optional
	Suspended bool `json:"suspended,omitempty"`
	// revokeNonce triggers ServiceAccount UID rotation (invalidating all previously issued JWTs)
	// whenever incremented above status.accounts[].observedRevokeNonce.
	// +kubebuilder:validation:Minimum=0
	// +optional
	RevokeNonce int64 `json:"revokeNonce,omitempty"`
}

// NamespaceAccessSpec declares Tier 2 tenant accounts and optional delegated token issuance
// for a single Kubernetes Namespace (1:1 mapped by metadata.name).
type NamespaceAccessSpec struct {
	// subjects declares the Tier 2 tenant ServiceAccounts and RoleBindings managed for this Namespace.
	// +optional
	// +listType=map
	// +listMapKey=name
	// +kubebuilder:validation:MaxItems=128
	Subjects []NamespaceAccessSubject `json:"subjects,omitempty"`
	// delegateIssuance, when true, grants active role=admin accounts in this Namespace permission
	// to create TokenRequests in accountsNamespace strictly for this Namespace's wsn-* ServiceAccounts.
	// +optional
	DelegateIssuance bool `json:"delegateIssuance,omitempty"`
}

// NamespaceAccessAccountStatus reports the reconciled identity state of one subject.
type NamespaceAccessAccountStatus struct {
	// name is the logical subject name from spec.subjects.
	Name string `json:"name"`
	// serviceAccount is the managed ServiceAccount name in the accounts namespace (wsn-<ns>-<subject>).
	ServiceAccount string `json:"serviceAccount"`
	// role is the active bound tenant role (runner | admin | view).
	Role string `json:"role"`
	// state is Active or Suspended.
	State string `json:"state"`
	// observedRevokeNonce records the highest revokeNonce applied via UID rotation.
	// +optional
	ObservedRevokeNonce int64 `json:"observedRevokeNonce,omitempty"`
}

// NamespaceAccessStatus defines the observed state of NamespaceAccess.
type NamespaceAccessStatus struct {
	// +optional
	ObservedGeneration int64 `json:"observedGeneration,omitempty"`
	// accounts reports each reconciled Tier 2 account and its ServiceAccount name.
	// +listType=map
	// +listMapKey=name
	// +optional
	Accounts []NamespaceAccessAccountStatus `json:"accounts,omitempty"`
	// +listType=map
	// +listMapKey=type
	// +optional
	Conditions []metav1.Condition `json:"conditions,omitempty"`
}

// +kubebuilder:object:root=true
// +kubebuilder:subresource:status
// +kubebuilder:resource:scope=Cluster,shortName=nsacc,categories=workspace
// +kubebuilder:printcolumn:name="Ready",type=string,JSONPath=`.status.conditions[?(@.type=="Ready")].status`
// +kubebuilder:printcolumn:name="Reason",type=string,JSONPath=`.status.conditions[?(@.type=="Ready")].reason`
// +kubebuilder:printcolumn:name="Age",type=date,JSONPath=`.metadata.creationTimestamp`
// +kubebuilder:validation:XValidation:rule="self.metadata.name.matches('^[a-z0-9]([-a-z0-9]*[a-z0-9])?$') && size(self.metadata.name) <= 63",message="NamespaceAccess name must be a DNS-1123 label matching the target Namespace"

// NamespaceAccess declaratively manages Tier 2 tenant ServiceAccounts and RoleBindings
// for an opted-in Namespace (workspace.scclabs.dev/access-enabled=true or Workspace-managed).
type NamespaceAccess struct {
	metav1.TypeMeta `json:",inline"`

	// +optional
	metav1.ObjectMeta `json:"metadata,omitzero"`

	// +optional
	Spec NamespaceAccessSpec `json:"spec"`

	// +optional
	Status NamespaceAccessStatus `json:"status,omitzero"`
}

// +kubebuilder:object:root=true

// NamespaceAccessList contains a list of NamespaceAccess.
type NamespaceAccessList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitzero"`
	Items           []NamespaceAccess `json:"items"`
}

func init() {
	SchemeBuilder.Register(func(s *runtime.Scheme) error {
		s.AddKnownTypes(SchemeGroupVersion, &NamespaceAccess{}, &NamespaceAccessList{})
		return nil
	})
}
