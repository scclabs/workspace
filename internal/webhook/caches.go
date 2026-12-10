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

	// cacheShardCount spreads both webhook caches across independent RWMutex shards.
	// Admission traffic is dominated by concurrent reads on a small hot key set, so
	// sharding removes the single-lock convoy that formed under Burst fan-out.
	cacheShardCount = 16
)

// webhookShardHasher is an allocation-free FNV-1a accumulator used to pick a cache
// shard. Keys are hashed field by field so no concatenated key string is allocated.
type webhookShardHasher uint32

func newWebhookShardHasher() webhookShardHasher {
	return webhookShardHasher(2166136261)
}

func (h *webhookShardHasher) write(s string) {
	v := uint32(*h)
	for i := 0; i < len(s); i++ {
		v ^= uint32(s[i])
		v *= 16777619
	}
	*h = webhookShardHasher(v)
}

func (h webhookShardHasher) shard() int {
	return int(uint32(h) % cacheShardCount)
}

type pvcMaskCacheKey struct {
	namespace string
	claimName string
	rulesKey  string
}

func (k pvcMaskCacheKey) shard() int {
	h := newWebhookShardHasher()
	h.write(k.namespace)
	h.write(k.claimName)
	h.write(k.rulesKey)
	return h.shard()
}

type pvcMaskCacheEntry struct {
	matched bool
	rule    platform.CSIConfigMaskRule
}

type pvcMaskCacheShard struct {
	mu      sync.RWMutex
	entries map[pvcMaskCacheKey]pvcMaskCacheEntry
}

// pvcMaskCache is a bounded, concurrency-safe cache mapping immutable bound PVCs
// to their matched CSI config masking rule (or negative match). Reads take a
// per-shard RLock and return value copies, so hot gets never contend with other
// shards or allocate.
type pvcMaskCache struct {
	maxEntries int
	shards     [cacheShardCount]pvcMaskCacheShard
}

func (c *pvcMaskCache) capLimit() int {
	if c.maxEntries > 0 {
		return c.maxEntries
	}
	return defaultWebhookCacheMaxEntries
}

func (c *pvcMaskCache) shardLimit() int {
	limit := c.capLimit()
	return (limit + cacheShardCount - 1) / cacheShardCount
}

func (c *pvcMaskCache) get(key pvcMaskCacheKey) (pvcMaskCacheEntry, bool) {
	shard := &c.shards[key.shard()]
	shard.mu.RLock()
	entry, ok := shard.entries[key]
	shard.mu.RUnlock()
	return entry, ok
}

func (c *pvcMaskCache) set(key pvcMaskCacheKey, entry pvcMaskCacheEntry) {
	shard := &c.shards[key.shard()]
	limit := c.shardLimit()
	shard.mu.Lock()
	if shard.entries == nil {
		shard.entries = make(map[pvcMaskCacheKey]pvcMaskCacheEntry, 16)
	}
	if _, exists := shard.entries[key]; !exists && len(shard.entries) >= limit {
		clear(shard.entries)
	}
	shard.entries[key] = entry
	shard.mu.Unlock()
}

// entryCount reports the bounded number of cached entries across all shards.
func (c *pvcMaskCache) entryCount() int {
	var n int
	for i := range c.shards {
		c.shards[i].mu.RLock()
		n += len(c.shards[i].entries)
		c.shards[i].mu.RUnlock()
	}
	return n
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

func (k rdmaOwnerCacheKey) shard() int {
	h := newWebhookShardHasher()
	h.write(k.namespace)
	h.write(k.apiVersion)
	h.write(k.kind)
	h.write(k.name)
	h.write(string(k.uid))
	return h.shard()
}

type rdmaOwnerCacheShard struct {
	mu      sync.RWMutex
	entries map[rdmaOwnerCacheKey]time.Time
}

// rdmaOwnerCache is a bounded, short-TTL concurrency-safe cache of verified
// multi-node RDMA controller owner chains so large JobSet/LWS fan-outs avoid
// repeating synchronous owner-chain API GETs for every Pod.
type rdmaOwnerCache struct {
	maxEntries int
	ttl        time.Duration
	now        func() time.Time
	shards     [cacheShardCount]rdmaOwnerCacheShard
}

func (c *rdmaOwnerCache) capLimit() int {
	if c.maxEntries > 0 {
		return c.maxEntries
	}
	return defaultWebhookCacheMaxEntries
}

func (c *rdmaOwnerCache) shardLimit() int {
	limit := c.capLimit()
	return (limit + cacheShardCount - 1) / cacheShardCount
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
	shard := &c.shards[key.shard()]
	shard.mu.RLock()
	exp, ok := shard.entries[key]
	shard.mu.RUnlock()
	return ok && now.Before(exp)
}

func (c *rdmaOwnerCache) markVerified(key rdmaOwnerCacheKey) {
	now := c.currentTime()
	limit := c.shardLimit()
	exp := now.Add(c.entryTTL())
	shard := &c.shards[key.shard()]
	shard.mu.Lock()
	if shard.entries == nil {
		shard.entries = make(map[rdmaOwnerCacheKey]time.Time, 16)
	}
	if _, exists := shard.entries[key]; !exists && len(shard.entries) >= limit {
		for k, v := range shard.entries {
			if !now.Before(v) {
				delete(shard.entries, k)
			}
		}
		if len(shard.entries) >= limit {
			clear(shard.entries)
		}
	}
	shard.entries[key] = exp
	shard.mu.Unlock()
}

// entryCount reports the bounded number of cached entries across all shards.
func (c *rdmaOwnerCache) entryCount() int {
	var n int
	for i := range c.shards {
		c.shards[i].mu.RLock()
		n += len(c.shards[i].entries)
		c.shards[i].mu.RUnlock()
	}
	return n
}
