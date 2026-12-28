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

// Package harbor provides a minimal, hardened Harbor v2 REST client for
// provisioning per-Workspace projects, project governance policies, and
// dual-slot rotating read-only pull robot accounts.
package harbor

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"reflect"
	"time"
)

// RedactedValue replaces credential material in String and GoString output so
// fmt verbs (%v, %+v, %#v, %s) never leak secrets into logs, Events, or status.
const RedactedValue = "[REDACTED]"

func redacted(value string) string {
	if value == "" {
		return ""
	}
	return RedactedValue
}

// Sentinel errors returned by Client methods.
var (
	// ErrProjectConflict is returned when an existing Harbor project is not owned
	// by the requesting namespace and adoption is not explicitly allowed.
	ErrProjectConflict = errors.New("harbor project ownership conflict")
	// ErrProjectNotEmpty is returned when Harbor refuses to delete a project that
	// still holds repositories or artifacts.
	ErrProjectNotEmpty = errors.New("harbor project is not empty")
	// ErrRedirectDisallowed is returned when an upstream Harbor endpoint replies
	// with an HTTP redirect, preventing BasicAuth credential leaks or downgrades.
	ErrRedirectDisallowed = errors.New("harbor client refuses HTTP redirects")
	// ErrResponseTooLarge is returned when an upstream Harbor response exceeds
	// the bounded maximum response size.
	ErrResponseTooLarge = errors.New("harbor response body exceeds limit")
	// ErrCircuitOpen is returned when the Harbor circuit breaker is open after
	// consecutive upstream failures.
	ErrCircuitOpen = errors.New("harbor circuit breaker open")
)

// Config configures Harbor project and pull-robot orchestration.
type Config struct {
	URL                 string
	Username            string
	Password            string
	CAFile              string
	Insecure            bool
	AllowInsecureHTTP   bool
	ClusterName         string
	ProjectPrefix       string
	PublicProject       string
	PullSecretName      string
	AdoptLegacySecret   bool
	StorageQuotaBytes   int64
	RobotTTL            time.Duration
	RotationGracePeriod time.Duration
	RotationThreshold   float64
	RateLimitQPS        float64
	RateLimitBurst      int
	OperationTimeout    time.Duration
	HTTPClient          *http.Client
}

// String renders Config for logs with the Password field redacted.
func (c Config) String() string {
	return fmt.Sprintf(
		"harbor.Config{URL:%q Username:%q Password:%q CAFile:%q Insecure:%t "+
			"AllowInsecureHTTP:%t ClusterName:%q ProjectPrefix:%q PublicProject:%q "+
			"StorageQuotaBytes:%d RobotTTL:%s RotationGracePeriod:%s RotationThreshold:%v}",
		c.URL, c.Username, redacted(c.Password), c.CAFile, c.Insecure,
		c.AllowInsecureHTTP, c.ClusterName, c.ProjectPrefix, c.PublicProject,
		c.StorageQuotaBytes, c.RobotTTL, c.RotationGracePeriod, c.RotationThreshold,
	)
}

// GoString renders Config for %#v with the Password field redacted.
func (c Config) GoString() string {
	return fmt.Sprintf(
		"harbor.Config{URL:%q, Username:%q, Password:%q, CAFile:%q, Insecure:%t, "+
			"AllowInsecureHTTP:%t, ClusterName:%q, ProjectPrefix:%q, PublicProject:%q, "+
			"StorageQuotaBytes:%d, RobotTTL:%d, RotationGracePeriod:%d, RotationThreshold:%v}",
		c.URL, c.Username, redacted(c.Password), c.CAFile, c.Insecure,
		c.AllowInsecureHTTP, c.ClusterName, c.ProjectPrefix, c.PublicProject,
		c.StorageQuotaBytes, int64(c.RobotTTL), int64(c.RotationGracePeriod), c.RotationThreshold,
	)
}

// Project describes a reconciled Harbor project.
type Project struct {
	ProjectID        int64
	Name             string
	Owner            string
	Created          bool
	StorageUsedBytes *int64
	AutoScan         *bool
	RetentionID      int64
	HasMetadata      bool
}

// RobotAccount represents a provisioned Harbor robot credential.
type RobotAccount struct {
	ID           int64             `json:"id"`
	Name         string            `json:"name"`
	Level        string            `json:"level,omitempty"`
	Secret       string            `json:"secret,omitempty"`
	Duration     int64             `json:"duration,omitempty"`
	CreationTime time.Time         `json:"-"`
	ExpiresAt    time.Time         `json:"-"`
	Permissions  []RobotPermission `json:"permissions,omitempty"`
}

// String renders RobotAccount for logs with the Secret redacted.
func (r RobotAccount) String() string {
	return fmt.Sprintf("harbor.RobotAccount{ID:%d Name:%q Secret:%q ExpiresAt:%s}",
		r.ID, r.Name, redacted(r.Secret), r.ExpiresAt.UTC().Format(time.RFC3339))
}

// GoString renders RobotAccount for %#v with the Secret redacted.
func (r RobotAccount) GoString() string {
	return fmt.Sprintf("harbor.RobotAccount{ID:%d, Name:%q, Secret:%q, ExpiresAt:%d}",
		r.ID, r.Name, redacted(r.Secret), r.ExpiresAt.Unix())
}

// RobotAccess describes one Harbor permission action on a resource.
type RobotAccess struct {
	Resource string `json:"resource"`
	Action   string `json:"action"`
}

// RobotPermission scopes a set of RobotAccess rules to one Harbor project namespace.
type RobotPermission struct {
	Kind      string        `json:"kind"`
	Namespace string        `json:"namespace"`
	Access    []RobotAccess `json:"access"`
}

// CreateRobotRequest describes a system-level robot scoped to specific projects.
type CreateRobotRequest struct {
	Name        string            `json:"name"`
	Description string            `json:"description,omitempty"`
	Level       string            `json:"level"`
	Duration    int64             `json:"duration"`
	Permissions []RobotPermission `json:"permissions"`
}

// EnsureProjectRequest configures Harbor project creation, ownership checks, and quota sync.
type EnsureProjectRequest struct {
	Name              string
	StorageQuotaBytes int64
	// Owner is the ownership marker stamped on projects this caller creates.
	Owner string
	// AllowAdopt permits claiming an existing unlabeled project.
	AllowAdopt bool
	// KnownProjectID is the project ID this caller previously reconciled. An
	// unlabeled project with this ID is re-labeled instead of reported as a conflict.
	KnownProjectID int64
	// ClaimUnlabeled permits claiming an unlabeled project provably used by this caller.
	ClaimUnlabeled bool
}

// TagRetentionPolicy configures Harbor project tag retention cleanup rules.
type TagRetentionPolicy struct {
	KeepLastCount     *int32
	KeepDays          *int32
	ExcludeTagPattern string
	Schedule          string
}

// ProjectPolicies describes optional declarative governance policies for a Harbor project.
type ProjectPolicies struct {
	AutoScan *bool
	// ClearAutoScan resets project auto_scan metadata to false when AutoScan is nil.
	ClearAutoScan        bool
	ImmutableTagPatterns []string
	// ClearImmutableTags removes operator-managed immutable tag rules when ImmutableTagPatterns is nil.
	ClearImmutableTags bool
	TagRetention       *TagRetentionPolicy
	// ClearTagRetention removes an existing Harbor retention policy when TagRetention is nil.
	ClearTagRetention bool
	// CurrentAutoScan and CurrentRetentionID optionally carry metadata already fetched
	// by EnsureProject so SyncProjectPolicies avoids redundant GET /projects/{name} calls.
	CurrentAutoScan    *bool
	CurrentRetentionID *int64
}

// Provider is the minimal Harbor registry interface consumed by WorkspaceRegistryReconciler.
type Provider interface {
	Config() Config
	RegistryHost() string
	ProjectName(namespace string) string
	OCIPrefix(project string) string
	PublicOCIPrefix() string
	ConsoleURL(projectID int64) string
	EnsureProject(ctx context.Context, req EnsureProjectRequest) (*Project, error)
	ProjectOwner(ctx context.Context, name string) (owner string, found bool, err error)
	SyncProjectPolicies(ctx context.Context, projectID int64, projectName string, policies ProjectPolicies) error
	DeleteProject(ctx context.Context, name string) error
	GetRobot(ctx context.Context, id int64) (*RobotAccount, bool, error)
	CreateRobot(ctx context.Context, req CreateRobotRequest) (*RobotAccount, error)
	DeleteRobot(ctx context.Context, id int64) error
}

// IsNil reports whether p is nil or a typed-nil interface value (e.g. (*Client)(nil)).
func IsNil(p Provider) bool {
	if p == nil {
		return true
	}
	v := reflect.ValueOf(p)
	switch v.Kind() {
	case reflect.Pointer, reflect.Interface, reflect.Map, reflect.Slice, reflect.Func, reflect.Chan:
		return v.IsNil()
	default:
		return false
	}
}

// DockerConfigJSON builds a kubernetes.io/dockerconfigjson payload for a single registry host.
func DockerConfigJSON(host, username, secret string) ([]byte, error) {
	auth := base64.StdEncoding.EncodeToString([]byte(username + ":" + secret))
	doc := map[string]any{
		"auths": map[string]any{
			host: map[string]string{
				"username": username,
				"password": secret,
				"auth":     auth,
			},
		},
	}
	return json.Marshal(doc)
}
