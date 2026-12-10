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

// IdleReaperAction selects what the idle GPU reaper does once a workload has stayed
// below gpuUtilizationThreshold for idleDuration plus gracePeriod.
// +kubebuilder:validation:Enum=Warn;Evict
type IdleReaperAction string

const (
	// IdleReaperWarn only emits warnings; workloads are never interrupted (default).
	IdleReaperWarn IdleReaperAction = "Warn"
	// IdleReaperEvict evicts idle GPU Pods through the Eviction API (honors PDBs).
	IdleReaperEvict IdleReaperAction = "Evict"
)

// IdleReaperPolicy configures the optional idle GPU reaper for one namespace.
// The reaper is only active when the idleReaper integration is enabled on the manager;
// the policy alone never starts metric queries.
// +kubebuilder:validation:XValidation:rule="!(has(self.idleDuration)) || duration(self.idleDuration) >= duration('30m')",message="idleDuration must be at least 30m"
// +kubebuilder:validation:XValidation:rule="!(has(self.gracePeriod)) || duration(self.gracePeriod) >= duration('1s')",message="gracePeriod must be a positive duration"
// +kubebuilder:validation:XValidation:rule="!(has(self.gracePeriod)) || duration(self.gracePeriod) <= duration('24h')",message="gracePeriod must not exceed 24h"
type IdleReaperPolicy struct {
	// enabled turns idle reaping on for this namespace (defaults to true when idlePolicy is set).
	// +kubebuilder:default=true
	// +optional
	Enabled *bool `json:"enabled,omitempty"`
	// gpuUtilizationThreshold is the GPU utilization percentage at or below which a
	// workload counts as idle (defaults to 5).
	// +kubebuilder:default=5
	// +kubebuilder:validation:Minimum=0
	// +kubebuilder:validation:Maximum=100
	// +optional
	GPUUtilizationThreshold *int32 `json:"gpuUtilizationThreshold,omitempty"`
	// idleDuration is how long a workload must stay under the threshold before it is
	// flagged (minimum 30m, defaults to 4h).
	// +optional
	IdleDuration *metav1.Duration `json:"idleDuration,omitempty"`
	// gracePeriod is the additional warning window after idleDuration before action applies
	// (defaults to 30m).
	// +optional
	GracePeriod *metav1.Duration `json:"gracePeriod,omitempty"`
	// action selects Warn (default) or Evict once idleDuration plus gracePeriod elapsed.
	// +kubebuilder:default=Warn
	// +optional
	Action IdleReaperAction `json:"action,omitempty"`
	// exemptLabelSelector skips matching Pods (e.g. production online inference).
	// +kubebuilder:validation:MaxLength=1024
	// +optional
	ExemptLabelSelector string `json:"exemptLabelSelector,omitempty"`
}

// QuotaScheduleWindow declares one cron-based tidal quota window. While the window is
// active its guarantees overlay the baseline spec.guarantees by (gpuModel, rdma) family;
// outside the window the baseline guarantees apply again.
// +kubebuilder:validation:XValidation:rule="self.cron.split(' ').filter(f, size(f) > 0).size() == 5",message="cron must be a standard 5-field expression (minute hour day-of-month month day-of-week)"
// +kubebuilder:validation:XValidation:rule="duration(self.duration) > duration('0s')",message="duration must be a positive duration"
// +kubebuilder:validation:XValidation:rule="duration(self.duration) <= duration('168h')",message="duration must not exceed 168h"
// +kubebuilder:validation:XValidation:rule="self.guarantees.all(g, g.guaranteedGPUs >= 0)",message="schedule guarantees must be non-negative"
type QuotaScheduleWindow struct {
	// name uniquely identifies this window within spec.schedules.
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=63
	// +kubebuilder:validation:Pattern="^[a-z0-9]([-a-z0-9]*[a-z0-9])?$"
	// +optional
	Name string `json:"name"`
	// cron is the standard 5-field schedule (minute hour day-of-month month day-of-week)
	// evaluated in timezone, e.g. "0 9 * * 1-5".
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=128
	// +optional
	Cron string `json:"cron"`
	// duration is how long each firing stays active (maximum 168h).
	// +optional
	Duration metav1.Duration `json:"duration"`
	// timezone is the IANA time zone the cron is evaluated in (defaults to UTC).
	// +kubebuilder:validation:MaxLength=64
	// +optional
	Timezone string `json:"timezone,omitempty"`
	// guarantees overrides baseline guaranteed GPUs while the window is active.
	// +optional
	// +listType=atomic
	// +kubebuilder:validation:MaxItems=32
	Guarantees []WorkspaceComputeQuota `json:"guarantees,omitempty"`
}

// NamespaceQueueSpec configures Kueue queues, hardware pool access, and default
// admission queue/instance-type metadata for a Kubernetes Namespace (1:1 mapped by metadata.name).
// +kubebuilder:validation:XValidation:rule="!has(self.schedules) || self.schedules.all(s, self.schedules.filter(x, x.name == s.name).size() == 1)",message="schedule names must be unique"
// +kubebuilder:validation:XValidation:rule="!has(self.schedules) || size(self.schedules) <= 16",message="at most 16 quota schedule windows are supported"
// +kubebuilder:validation:XValidation:rule="!has(self.admissionChecks) || self.admissionChecks.all(a, a.matches('^[a-z0-9]([-a-z0-9]*[a-z0-9])?(\\\\.[a-z0-9]([-a-z0-9]*[a-z0-9])?)*$'))",message="admissionChecks entries must be DNS-1123 subdomain AdmissionCheck names"
// +kubebuilder:validation:XValidation:rule="!has(self.admissionChecks) || self.admissionChecks.all(a, self.admissionChecks.filter(x, x == a).size() == 1)",message="admissionChecks must be unique"
type NamespaceQueueSpec struct {
	// suspend freezes compute queues by setting stopPolicy on every managed ClusterQueue.
	// +optional
	Suspend bool `json:"suspend,omitempty"`
	// suspendPolicy selects the Kueue ClusterQueue stopPolicy when suspend is true:
	// Hold (default, blocks new admissions) or HoldAndDrain (also evicts running workloads).
	// +kubebuilder:default=Hold
	// +optional
	SuspendPolicy SuspendPolicy `json:"suspendPolicy,omitempty"`
	// resourcePools lists physical ResourcePool names this namespace may target
	// (empty allows all pools).
	// +optional
	ResourcePools []string `json:"resourcePools,omitempty"`
	// defaultJobTTLSecondsAfterFinished is projected to the Namespace label
	// workspace.scclabs.dev/default-job-ttl so the mutating webhook can default
	// batch/v1 Job spec.ttlSecondsAfterFinished without CRD lookups (minimum 60).
	// +kubebuilder:validation:Minimum=60
	// +kubebuilder:validation:Maximum=2592000
	// +optional
	DefaultJobTTLSecondsAfterFinished *int32 `json:"defaultJobTTLSecondsAfterFinished,omitempty"`
	// idlePolicy configures optional idle GPU detection and reaping for this namespace.
	// +optional
	IdlePolicy *IdleReaperPolicy `json:"idlePolicy,omitempty"`
	// schedules declares cron-based tidal quota windows. The active window's guarantees
	// replace the baseline guarantees in the projected ClusterQueue and cohort accounting.
	// +optional
	// +listType=atomic
	// +kubebuilder:validation:MaxItems=16
	Schedules []QuotaScheduleWindow `json:"schedules,omitempty"`
	// admissionChecks is projected verbatim to ClusterQueue.spec.admissionChecks
	// (for example Kueue ProvisioningRequest checks from Cluster Autoscaler).
	// +optional
	// +listType=set
	// +kubebuilder:validation:MaxItems=8
	// +kubebuilder:validation:items:MaxLength=253
	// +kubebuilder:validation:items:Pattern="^[a-z0-9]([-a-z0-9]*[a-z0-9])?(\\.[a-z0-9]([-a-z0-9]*[a-z0-9])?)*$"
	AdmissionChecks []string `json:"admissionChecks,omitempty"`
	// WorkspaceComputeSpec embeds queue enablement, default queue/instance-type,
	// instanceTypePolicy, fair-sharing weight, cohort, execution time limit,
	// guarantees, and opportunistic spot caps.
	WorkspaceComputeSpec `json:",inline"`
}

// NamespaceQueueStatus defines the observed Kueue queue state of a NamespaceQueue.
type NamespaceQueueStatus struct {
	// +optional
	ObservedGeneration int64 `json:"observedGeneration,omitempty"`
	// clusterQueue is the default Kueue ClusterQueue (e.g. "<ns>-ondemand" or "<ns>-spot").
	// +optional
	ClusterQueue string `json:"clusterQueue,omitempty"`
	// localQueue is the effective default LocalQueue ("ondemand" or "spot").
	// +optional
	LocalQueue string `json:"localQueue,omitempty"`
	// queues lists all Kueue LocalQueues provisioned for this namespace.
	// +optional
	// +listType=map
	// +listMapKey=name
	Queues []QueueStatus `json:"queues,omitempty"`
	// allocatedGPUs tracks active OnDemand GPU allocations per hardware family key.
	// +optional
	AllocatedGPUs map[string]int32 `json:"allocatedGPUs,omitempty"`
	// activeSchedule names the QuotaSchedule window currently projected, or empty
	// when the baseline guarantees apply.
	// +kubebuilder:validation:MaxLength=63
	// +optional
	ActiveSchedule string `json:"activeSchedule,omitempty"`
	// +listType=map
	// +listMapKey=type
	// +optional
	Conditions []metav1.Condition `json:"conditions,omitempty"`
}

// +kubebuilder:object:root=true
// +kubebuilder:subresource:status
// +kubebuilder:resource:scope=Cluster,shortName=nsqueue,categories=workspace
// +kubebuilder:printcolumn:name="DefaultQueue",type=string,JSONPath=`.status.localQueue`
// +kubebuilder:printcolumn:name="Suspended",type=boolean,JSONPath=`.spec.suspend`
// +kubebuilder:printcolumn:name="Ready",type=string,JSONPath=`.status.conditions[?(@.type=="Ready")].status`
// +kubebuilder:printcolumn:name="Reason",type=string,JSONPath=`.status.conditions[?(@.type=="Ready")].reason`
// +kubebuilder:printcolumn:name="Age",type=date,JSONPath=`.metadata.creationTimestamp`
// +kubebuilder:validation:XValidation:rule="self.metadata.name.matches('^[a-z0-9]([-a-z0-9]*[a-z0-9])?$') && size(self.metadata.name) <= 63",message="NamespaceQueue name must be a DNS-1123 label matching the target Namespace"

// NamespaceQueue attaches Kueue ClusterQueues/LocalQueues, ResourcePool allowlists,
// and default queue/instance-type labels to a Kubernetes Namespace matching metadata.name.
type NamespaceQueue struct {
	metav1.TypeMeta `json:",inline"`

	// +optional
	metav1.ObjectMeta `json:"metadata,omitzero"`

	// +optional
	Spec NamespaceQueueSpec `json:"spec"`

	// +optional
	Status NamespaceQueueStatus `json:"status,omitzero"`
}

// +kubebuilder:object:root=true

// NamespaceQueueList contains a list of NamespaceQueue.
type NamespaceQueueList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitzero"`
	Items           []NamespaceQueue `json:"items"`
}

func init() {
	SchemeBuilder.Register(func(s *runtime.Scheme) error {
		s.AddKnownTypes(SchemeGroupVersion, &NamespaceQueue{}, &NamespaceQueueList{})
		return nil
	})
}
