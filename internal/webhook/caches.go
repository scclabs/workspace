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
	"sync"
	"time"

	"k8s.io/apimachinery/pkg/types"

	"github.com/scclabs/workspace/pkg/platform"
)

const (
	defaultWebhookCacheMaxEntries = 4096
	defaultRDMAOwnerCacheTTL      = 2 * time.Second
	defaultOwnerVerifyCacheTTL    = 30 * time.Second
	defaultPVCMaskPositiveTTL     = 60 * time.Second
	defaultPVCMaskNegativeTTL     = 5 * time.Second

	// cacheShardCount spreads webhook caches across independent Mutex shards.
	// Admission traffic is dominated by concurrent accesses on hot key sets, so
	// sharding avoids a single-lock convoy under burst fan-out.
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

type shardKey interface {
	comparable
	shard() int
}

type lruNode[K shardKey, V any] struct {
	key       K
	val       V
	expiresAt time.Time
	prev      *lruNode[K, V]
	next      *lruNode[K, V]
}

type lruShard[K shardKey, V any] struct {
	mu      sync.Mutex
	entries map[K]*lruNode[K, V]
	head    *lruNode[K, V] // most recently used
	tail    *lruNode[K, V] // least recently used
}

func (s *lruShard[K, V]) moveToFront(n *lruNode[K, V]) {
	if s.head == n {
		return
	}
	s.unlink(n)
	s.pushFront(n)
}

func (s *lruShard[K, V]) pushFront(n *lruNode[K, V]) {
	n.prev = nil
	n.next = s.head
	if s.head != nil {
		s.head.prev = n
	} else {
		s.tail = n
	}
	s.head = n
}

func (s *lruShard[K, V]) unlink(n *lruNode[K, V]) {
	if n.prev != nil {
		n.prev.next = n.next
	} else {
		s.head = n.next
	}
	if n.next != nil {
		n.next.prev = n.prev
	} else {
		s.tail = n.prev
	}
	n.prev = nil
	n.next = nil
}

// shardedLRUCache is a zero-value-usable bounded Sharded LRU cache with per-entry TTL.
type shardedLRUCache[K shardKey, V any] struct {
	shards [cacheShardCount]lruShard[K, V]
}

func shardLimitFor(maxEntries int) int {
	if maxEntries <= 0 {
		maxEntries = defaultWebhookCacheMaxEntries
	}
	return (maxEntries + cacheShardCount - 1) / cacheShardCount
}

func (c *shardedLRUCache[K, V]) get(key K, now time.Time) (V, bool) {
	var zero V
	shard := &c.shards[key.shard()]
	shard.mu.Lock()
	n, ok := shard.entries[key]
	if !ok {
		shard.mu.Unlock()
		return zero, false
	}
	if !now.Before(n.expiresAt) {
		shard.unlink(n)
		delete(shard.entries, key)
		shard.mu.Unlock()
		return zero, false
	}
	shard.moveToFront(n)
	val := n.val
	shard.mu.Unlock()
	return val, true
}

func (c *shardedLRUCache[K, V]) set(key K, val V, now time.Time, ttl time.Duration, maxEntries int) {
	limit := shardLimitFor(maxEntries)
	exp := now.Add(ttl)
	shard := &c.shards[key.shard()]
	shard.mu.Lock()
	if shard.entries == nil {
		shard.entries = make(map[K]*lruNode[K, V], 16)
	}
	if n, exists := shard.entries[key]; exists {
		n.val = val
		n.expiresAt = exp
		shard.moveToFront(n)
		shard.mu.Unlock()
		return
	}
	// Evict least-recently-used tail entries until below limit.
	for len(shard.entries) >= limit && shard.tail != nil {
		victim := shard.tail
		shard.unlink(victim)
		delete(shard.entries, victim.key)
	}
	n := &lruNode[K, V]{
		key:       key,
		val:       val,
		expiresAt: exp,
	}
	shard.pushFront(n)
	shard.entries[key] = n
	shard.mu.Unlock()
}

func (c *shardedLRUCache[K, V]) entryCount() int {
	var n int
	for i := range c.shards {
		c.shards[i].mu.Lock()
		n += len(c.shards[i].entries)
		c.shards[i].mu.Unlock()
	}
	return n
}

type pvcMaskCacheKey struct {
	namespace string
	claimName string
	uid       types.UID
	rulesKey  string
}

func (k pvcMaskCacheKey) shard() int {
	h := newWebhookShardHasher()
	h.write(k.namespace)
	h.write(k.claimName)
	h.write(string(k.uid))
	h.write(k.rulesKey)
	return h.shard()
}

type pvcMaskCacheEntry struct {
	matched bool
	rule    platform.CSIConfigMaskRule
}

// pvcMaskCache is a bounded, TTL-aware Sharded LRU cache mapping bound PVCs
// to their matched CSI config masking rule (or negative match). Negative entries
// use a short TTL (default 5s) so PVC delete+recreate cannot bypass CSI masking
// indefinitely, while positive entries use a longer TTL (default 60s).
type pvcMaskCache struct {
	maxEntries  int
	positiveTTL time.Duration
	negativeTTL time.Duration
	now         func() time.Time
	lru         shardedLRUCache[pvcMaskCacheKey, pvcMaskCacheEntry]
}

func (c *pvcMaskCache) currentTime() time.Time {
	if c.now != nil {
		return c.now()
	}
	return time.Now()
}

func (c *pvcMaskCache) entryTTL(matched bool) time.Duration {
	if matched {
		if c.positiveTTL > 0 {
			return c.positiveTTL
		}
		return defaultPVCMaskPositiveTTL
	}
	if c.negativeTTL > 0 {
		return c.negativeTTL
	}
	return defaultPVCMaskNegativeTTL
}

func (c *pvcMaskCache) get(key pvcMaskCacheKey) (pvcMaskCacheEntry, bool) {
	return c.lru.get(key, c.currentTime())
}

func (c *pvcMaskCache) set(key pvcMaskCacheKey, entry pvcMaskCacheEntry) {
	c.lru.set(key, entry, c.currentTime(), c.entryTTL(entry.matched), c.maxEntries)
}

// entryCount reports the bounded number of cached entries across all shards.
func (c *pvcMaskCache) entryCount() int {
	return c.lru.entryCount()
}

func csiRulesFingerprint(rules []platform.CSIConfigMaskRule) string {
	return platform.CSIRulesFingerprint(rules)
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

// rdmaOwnerCache is a bounded, short-TTL Sharded LRU cache of verified
// multi-node RDMA controller owner chains so large JobSet/LWS fan-outs avoid
// repeating synchronous owner-chain API GETs for every Pod.
type rdmaOwnerCache struct {
	maxEntries int
	ttl        time.Duration
	now        func() time.Time
	lru        shardedLRUCache[rdmaOwnerCacheKey, struct{}]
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
	_, ok := c.lru.get(key, c.currentTime())
	return ok
}

func (c *rdmaOwnerCache) markVerified(key rdmaOwnerCacheKey) {
	c.lru.set(key, struct{}{}, c.currentTime(), c.entryTTL(), c.maxEntries)
}

// entryCount reports the bounded number of cached entries across all shards.
func (c *rdmaOwnerCache) entryCount() int {
	return c.lru.entryCount()
}

// ownerVerifyCache is a bounded, short-TTL (default 30s) Sharded LRU cache for
// verified Pod controller owners and trusted ReplicaSet parent Deployments,
// avoiding 1000 synchronous APIServer GETs during large rollouts.
type ownerVerifyCache struct {
	maxEntries int
	ttl        time.Duration
	now        func() time.Time
	lru        shardedLRUCache[rdmaOwnerCacheKey, struct{}]
}

func (c *ownerVerifyCache) entryTTL() time.Duration {
	if c.ttl > 0 {
		return c.ttl
	}
	return defaultOwnerVerifyCacheTTL
}

func (c *ownerVerifyCache) currentTime() time.Time {
	if c.now != nil {
		return c.now()
	}
	return time.Now()
}

func (c *ownerVerifyCache) hasVerified(key rdmaOwnerCacheKey) bool {
	_, ok := c.lru.get(key, c.currentTime())
	return ok
}

func (c *ownerVerifyCache) markVerified(key rdmaOwnerCacheKey) {
	c.lru.set(key, struct{}{}, c.currentTime(), c.entryTTL(), c.maxEntries)
}
