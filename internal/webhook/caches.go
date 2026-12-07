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
	"strings"
	"sync"
	"time"

	"k8s.io/apimachinery/pkg/types"

	"github.com/scclabs/workspace/pkg/platform"
)

const (
	defaultWebhookCacheMaxEntries = 4096
	defaultRDMAOwnerCacheTTL      = 2 * time.Second
)

type pvcMaskCacheKey struct {
	namespace string
	claimName string
	rulesKey  string
}

type pvcMaskCacheEntry struct {
	matched bool
	rule    platform.CSIConfigMaskRule
}

// pvcMaskCache is a bounded, concurrency-safe cache mapping immutable bound PVCs
// to their matched CSI config masking rule (or negative match).
type pvcMaskCache struct {
	mu         sync.RWMutex
	maxEntries int
	entries    map[pvcMaskCacheKey]pvcMaskCacheEntry
}

func (c *pvcMaskCache) capLimit() int {
	if c.maxEntries > 0 {
		return c.maxEntries
	}
	return defaultWebhookCacheMaxEntries
}

func (c *pvcMaskCache) get(key pvcMaskCacheKey) (pvcMaskCacheEntry, bool) {
	c.mu.RLock()
	entry, ok := c.entries[key]
	c.mu.RUnlock()
	return entry, ok
}

func (c *pvcMaskCache) set(key pvcMaskCacheKey, entry pvcMaskCacheEntry) {
	limit := c.capLimit()
	c.mu.Lock()
	if c.entries == nil {
		c.entries = make(map[pvcMaskCacheKey]pvcMaskCacheEntry, 64)
	}
	if _, exists := c.entries[key]; !exists && len(c.entries) >= limit {
		clear(c.entries)
	}
	c.entries[key] = entry
	c.mu.Unlock()
}

func csiRulesFingerprint(rules []platform.CSIConfigMaskRule) string {
	if len(rules) == 1 {
		r := rules[0]
		return r.Provisioner + "\x00" + r.StorageClassPrefix + "\x00" + r.ConfigMapName + "\x00" + r.MountSubPath + "\x00" + r.MaskFileName
	}
	var b strings.Builder
	for i, r := range rules {
		if i > 0 {
			b.WriteByte('\x01')
		}
		b.WriteString(r.Provisioner)
		b.WriteByte('\x00')
		b.WriteString(r.StorageClassPrefix)
		b.WriteByte('\x00')
		b.WriteString(r.ConfigMapName)
		b.WriteByte('\x00')
		b.WriteString(r.MountSubPath)
		b.WriteByte('\x00')
		b.WriteString(r.MaskFileName)
	}
	return b.String()
}

type rdmaOwnerCacheKey struct {
	namespace  string
	apiVersion string
	kind       string
	name       string
	uid        types.UID
}

// rdmaOwnerCache is a bounded, short-TTL concurrency-safe cache of verified
// multi-node RDMA controller owner chains so large JobSet/LWS fan-outs avoid
// repeating synchronous owner-chain API GETs for every Pod.
type rdmaOwnerCache struct {
	mu         sync.RWMutex
	maxEntries int
	ttl        time.Duration
	now        func() time.Time
	entries    map[rdmaOwnerCacheKey]time.Time
}

func (c *rdmaOwnerCache) capLimit() int {
	if c.maxEntries > 0 {
		return c.maxEntries
	}
	return defaultWebhookCacheMaxEntries
}

func (c *rdmaOwnerCache) entryTTL() time.Duration {
	if c.ttl > 0 {
		return c.ttl
	}
	return defaultRDMAOwnerCacheTTL
}

func (c *rdmaOwnerCache) currentTime() time.Time {
	if c.now != nil {
		return c.now()
	}
	return time.Now()
}

func (c *rdmaOwnerCache) hasVerified(key rdmaOwnerCacheKey) bool {
	now := c.currentTime()
	c.mu.RLock()
	exp, ok := c.entries[key]
	c.mu.RUnlock()
	return ok && now.Before(exp)
}

func (c *rdmaOwnerCache) markVerified(key rdmaOwnerCacheKey) {
	now := c.currentTime()
	limit := c.capLimit()
	exp := now.Add(c.entryTTL())
	c.mu.Lock()
	if c.entries == nil {
		c.entries = make(map[rdmaOwnerCacheKey]time.Time, 64)
	}
	if _, exists := c.entries[key]; !exists && len(c.entries) >= limit {
		for k, v := range c.entries {
			if !now.Before(v) {
				delete(c.entries, k)
			}
		}
		if len(c.entries) >= limit {
			clear(c.entries)
		}
	}
	c.entries[key] = exp
	c.mu.Unlock()
}
