// Package registry factory wiring: ProviderConfig + NewProvider select a
// concrete registry backend without coupling callers to its package.
package registry

import (
	"context"
	"fmt"
	"strings"
	"sync"
)

// ProviderKind is the registry backend selector used by ProviderConfig.Kind.
type ProviderKind string

const (
	// ProviderHarbor is the default Harbor v2 backend.
	ProviderHarbor ProviderKind = "harbor"
	// ProviderGeneric distributes static / externally-managed pull credentials
	// for backends without a project API (managed ACR / ECR / GAR).
	ProviderGeneric ProviderKind = "generic"
	// ProviderZot targets lightweight Zot / Distribution registries.
	ProviderZot ProviderKind = "zot"
)

// ProviderConfig is the backend-agnostic factory input. Config carries the
// shared URL/credential/quota settings; the backend-specific option blocks are
// ignored by other kinds.
type ProviderConfig struct {
	Kind    ProviderKind
	Config  Config
	Generic GenericOptions
	Zot     ZotOptions
}

// Prober is implemented by providers that can verify backend reachability.
// The Harbor client has no such probe, so callers must type-assert.
type Prober interface {
	Probe(ctx context.Context) error
}

// ProviderConstructor builds a Provider for one kind.
type ProviderConstructor func(ProviderConfig) (Provider, error)

var (
	constructorsMu sync.RWMutex
	constructors   = map[ProviderKind]ProviderConstructor{}
)

// RegisterProvider registers a backend constructor. It is intended for the
// backend package's init function (pkg/harbor registers itself), which keeps
// this package free of an import cycle on pkg/harbor.
func RegisterProvider(kind ProviderKind, ctor ProviderConstructor) {
	kind = normalizeProviderKind(kind)
	if kind == "" || ctor == nil {
		return
	}
	constructorsMu.Lock()
	defer constructorsMu.Unlock()
	if _, exists := constructors[kind]; exists {
		return
	}
	constructors[kind] = ctor
}

// RegisteredProviders lists the backend kinds whose packages are linked into
// the current binary, sorted for deterministic output.
func RegisteredProviders() []ProviderKind {
	constructorsMu.RLock()
	defer constructorsMu.RUnlock()
	kinds := make([]ProviderKind, 0, len(constructors)+2)
	for kind := range constructors {
		kinds = append(kinds, kind)
	}
	// generic and zot are always available; harbor may be unlinked.
	for _, kind := range []ProviderKind{ProviderGeneric, ProviderZot} {
		if _, ok := constructors[kind]; !ok {
			kinds = append(kinds, kind)
		}
	}
	sortProviderKinds(kinds)
	return kinds
}

// NewProvider builds the Provider selected by cfg.Kind. An empty kind defaults
// to Harbor, matching pre-factory behavior.
func NewProvider(cfg ProviderConfig) (Provider, error) {
	kind := normalizeProviderKind(cfg.Kind)
	if kind == "" || kind == ProviderHarbor {
		constructorsMu.RLock()
		ctor, ok := constructors[ProviderHarbor]
		constructorsMu.RUnlock()
		if !ok {
			return nil, fmt.Errorf(
				"registry provider %q is not linked into this binary: "+
					"import github.com/scclabs/workspace/pkg/harbor or select %q/%q",
				ProviderHarbor, ProviderGeneric, ProviderZot)
		}
		return ctor(cfg)
	}
	switch kind {
	case ProviderGeneric:
		return NewGenericProvider(cfg.Config, cfg.Generic)
	case ProviderZot:
		return NewZotProvider(cfg.Config, cfg.Zot)
	default:
		return nil, fmt.Errorf("unsupported registry provider %q: expected %q, %q, or %q",
			cfg.Kind, ProviderHarbor, ProviderGeneric, ProviderZot)
	}
}

// normalizeProviderKind lowercases and validates a backend selector.
func normalizeProviderKind(kind ProviderKind) ProviderKind {
	return ProviderKind(strings.ToLower(strings.TrimSpace(string(kind))))
}

// sortProviderKinds orders kinds lexicographically without importing sort.
func sortProviderKinds(kinds []ProviderKind) {
	for i := 1; i < len(kinds); i++ {
		for j := i; j > 0 && kinds[j-1] > kinds[j]; j-- {
			kinds[j-1], kinds[j] = kinds[j], kinds[j-1]
		}
	}
}
