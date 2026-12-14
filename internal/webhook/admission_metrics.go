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
	"errors"
	"fmt"
	"net/http"
	"strconv"
	"strings"

	"sigs.k8s.io/controller-runtime/pkg/webhook/admission"

	v1 "github.com/scclabs/workspace/api/v1alpha1"
	"github.com/scclabs/workspace/internal/metrics"
	"github.com/scclabs/workspace/pkg/instancetype"
	"github.com/scclabs/workspace/pkg/naming"
	"github.com/scclabs/workspace/pkg/platform"
)

// Low-cardinality Prometheus label values for workspace_webhook_admissions_total.
const (
	webhookNamePod       = "pod"
	webhookNameWorkload  = "workload"
	webhookNameWorkspace = "workspace"

	metricResultAllowed = "allowed"
	metricResultMutated = "mutated"
	metricResultDenied  = "denied"
	metricResultErrored = "errored"

	reasonOK                   = "ok"
	reasonExempt               = "exempt"
	reasonNotManaged           = "not_managed"
	reasonInstanceTypeMissing  = "instance_type_missing"
	reasonInstanceTypeNotFound = "instance_type_not_found"
	reasonRDMAPolicy           = "rdma_policy"
	reasonSecurityGuard        = "security_guard"
	reasonOptionalGuardrail    = "optional_guardrail"
	reasonKueueTamper          = "kueue_tamper"
	reasonQueuePolicy          = "queue_policy"
	reasonMaxExecTime          = "max_exec_time"
	reasonMIGForbidden         = "mig_forbidden"
	reasonInvalidRequest       = "invalid_request"
	reasonInternalError        = "internal_error"
)

type admissionError struct {
	reason string
	msg    string
}

func (e *admissionError) Error() string { return e.msg }

func denyErr(reason, format string, args ...any) error {
	return &admissionError{reason: reason, msg: fmt.Sprintf(format, args...)}
}

func denyReason(err error, fallback string) string {
	var ae *admissionError
	if errors.As(err, &ae) && ae.reason != "" {
		return ae.reason
	}
	return fallback
}

// observeAdmission records one low-cardinality webhook decision in Prometheus.
func observeAdmission(webhook string, resp admission.Response, reason string) {
	if resp.Allowed {
		if reason == "" {
			reason = reasonOK
		}
		if len(resp.Patches) > 0 {
			metrics.ObserveWebhookAdmission(webhook, metricResultMutated, reason)
			return
		}
		metrics.ObserveWebhookAdmission(webhook, metricResultAllowed, reason)
		return
	}
	if resp.Result != nil && resp.Result.Code != http.StatusForbidden {
		if reason == "" || reason == reasonOK {
			reason = reasonInternalError
		}
		metrics.ObserveWebhookAdmission(webhook, metricResultErrored, reason)
		return
	}
	if reason == "" || reason == reasonOK {
		reason = reasonSecurityGuard
	}
	metrics.ObserveWebhookAdmission(webhook, metricResultDenied, reason)
}

// parsePositiveSeconds parses a canonical positive 32-bit decimal integer number
// of seconds (matching Kueue's int32 maximumExecutionTimeSeconds).
func parsePositiveSeconds(raw string) (int64, bool) {
	if raw == "" {
		return 0, false
	}
	for i := range len(raw) {
		if raw[i] < '0' || raw[i] > '9' {
			return 0, false
		}
	}
	secs, err := strconv.ParseInt(raw, 10, 32)
	if err != nil || secs <= 0 {
		return 0, false
	}
	return secs, true
}

func validateMaxExecTimeValue(raw string, ceilingSecs int64) error {
	secs, ok := parsePositiveSeconds(raw)
	if !ok {
		return denyErr(
			reasonMaxExecTime,
			"invalid %s %q: must be a positive integer number of seconds",
			naming.LabelKueueMaxExecTimeSeconds, raw,
		)
	}
	if ceilingSecs > 0 && secs > ceilingSecs {
		return denyErr(
			reasonMaxExecTime,
			"%s (%ds) exceeds namespace queue limit (%ds)",
			naming.LabelKueueMaxExecTimeSeconds, secs, ceilingSecs,
		)
	}
	return nil
}

func (info *admissionNamespaceInfo) maxExecTimeForQueue(queue string) (int64, string) {
	if info == nil {
		return 0, ""
	}
	var raw string
	switch queue {
	case naming.ReservedQueueName:
		raw = info.maxExecTimeReserved
	case naming.OndemandQueueName:
		raw = info.maxExecTimeOnDemand
	case naming.SpotQueueName:
		raw = info.maxExecTimeSpot
	default:
		return 0, ""
	}
	secs, ok := parsePositiveSeconds(strings.TrimSpace(raw))
	if !ok {
		return 0, ""
	}
	return secs, raw
}

func gpuExtraResources(cfg *platform.Config) []string {
	if cfg == nil {
		return nil
	}
	return cfg.GPU.ResourceNames
}

func isMIGInstanceType(it *v1.InstanceType) bool {
	if it == nil || it.Spec.GPU <= 0 {
		return false
	}
	return instancetype.IsMIGResourceName(instancetype.GPUResourceName(it.Spec.GPUModel))
}

func validateInstanceTypeMIGPolicy(it *v1.InstanceType, cfg *platform.Config) error {
	if !isMIGInstanceType(it) {
		return nil
	}
	if cfg != nil && cfg.GPU.AllowMIGInstanceTypes {
		return nil
	}
	return denyErr(
		reasonMIGForbidden,
		"instance type %q requests MIG resource %q, which is disabled by platform config gpu.allowMIGInstanceTypes",
		it.Name, instancetype.GPUResourceName(it.Spec.GPUModel),
	)
}
