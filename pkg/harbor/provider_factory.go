package harbor

import (
	"github.com/scclabs/workspace/pkg/registry"
)

// init registers the Harbor backend with the registry factory so callers can
// select it through registry.NewProvider without this package being imported by
// pkg/registry (which would create an import cycle: harbor already imports it).
func init() {
	registry.RegisterProvider(registry.ProviderHarbor, func(cfg registry.ProviderConfig) (registry.Provider, error) {
		return NewClientWithOptions(cfg.Config, Options{AllowInsecureHTTP: cfg.Config.AllowInsecureHTTP})
	})
}
