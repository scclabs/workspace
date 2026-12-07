// Package registry defines the minimal OCI registry Provider interface used by
// workspace and NamespaceRegistry controllers, allowing Harbor and alternative
// registry backends or in-memory test doubles to be plugged in interchangeably.
package registry

import (
	"context"

	"github.com/scclabs/workspace/pkg/harbor"
)

// Type aliases expose registry DTOs directly from pkg/registry so *harbor.Client
// implements Provider without adapter boilerplate or circular imports.
type (
	Config               = harbor.Config
	Robot                = harbor.Robot
	Access               = harbor.Access
	Permission           = harbor.Permission
	CreateRobotRequest   = harbor.CreateRobotRequest
	EnsureProjectRequest = harbor.EnsureProjectRequest
	ProjectInfo          = harbor.ProjectInfo
)

// Sentinel errors returned by Provider implementations.
var (
	ErrProjectConflict = harbor.ErrProjectConflict
	ErrProjectNotEmpty = harbor.ErrProjectNotEmpty
)

// DockerConfigJSON builds a kubernetes.io/dockerconfigjson payload for a single registry host.
func DockerConfigJSON(host, username, secret string) ([]byte, error) {
	return harbor.DockerConfigJSON(host, username, secret)
}

// Provider is the minimal container-registry backend interface required by
// WorkspaceReconciler and NamespaceRegistryReconciler.
type Provider interface {
	Config() Config
	RegistryHost() string
	ProjectName(namespace string) string
	OCIPrefix(project string) string
	PublicOCIPrefix() string
	ConsoleURL(projectID int64) string
	ProjectAPIURL(project string) string
	EnsureProject(ctx context.Context, req EnsureProjectRequest) (*ProjectInfo, error)
	ProjectOwner(ctx context.Context, name string) (owner string, found bool, err error)
	EnsureOIDCGroupMember(ctx context.Context, projectName, groupName string) error
	DeleteProject(ctx context.Context, name string) error
	CreateRobot(ctx context.Context, req CreateRobotRequest) (*Robot, error)
	DeleteRobot(ctx context.Context, id int64) error
}
