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
	"hash/fnv"
	"sync"
	"sync/atomic"
	"time"

	"golang.org/x/sync/singleflight"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/types"

	"github.com/scclabs/workspace/pkg/platform"
)

const (
	defaultWebhookCacheMaxEntries = 65536
	defaultRDMAOwnerCacheTTL      = 15 * time.Second
	defaultOwnerVerifyCacheTTL    = 1 * time.Second
	defaultKueueWorkloadCacheTTL  = 5 * time.Second
	defaultResourceFlavorCacheTTL = 15 * time.Second
	defaultPVCMaskPositiveTTL     = 60 * time.Second
	defaultPVCMaskNegativeTTL     = 5 * time.Second

	// cacheShardCount spreads webhook caches across independent RWMutex shards.
	// Combined with SIEVE lazy promotion (atomic accessed bit under RLock), hot-key
	// admission bursts run with zero exclusive write-lock serialization (PERF-05).
	cacheShardCount = 16
)

func hashShardStrings(parts ...string) int {
	h := fnv.New32a()
	for i, s := range parts {
		if i > 0 {
			_, _ = h.Write([]byte{0})
		}
		_, _ = h.Write([]byte(s))
	}
	return int(h.Sum32() % cacheShardCount)
}

type shardKey interface {
	comparable
	shard() int
}

type sieveNode[K shardKey, V any] struct {
	key       K
	val       V
	expiresAt time.Time
	accessed  atomic.Bool
	prev      *sieveNode[K, V]
	next      *sieveNode[K, V]
}

type lruShard[K shardKey, V any] struct {
	mu      sync.RWMutex
	entries map[K]*sieveNode[K, V]
	head    *sieveNode[K, V] // newest insertion
	tail    *sieveNode[K, V] // oldest insertion
	hand    *sieveNode[K, V] // SIEVE eviction hand
}

func (s *lruShard[K, V]) pushFront(n *sieveNode[K, V]) {
	n.prev = nil
	n.next = s.head
	if s.head != nil {
		s.head.prev = n
	} else {
		s.tail = n
	}
	s.head = n
}

func (s *lruShard[K, V]) unlink(n *sieveNode[K, V]) {
	if s.hand == n {
		s.hand = n.prev
	}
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

// evictOne implements SIEVE clock eviction: scans from hand toward head, clearing
// accessed bits on hot nodes and evicting the first cold (or expired) node in O(1) amortized.
func (s *lruShard[K, V]) evictOne(now time.Time) {
	curr := s.hand
	if curr == nil {
		curr = s.tail
	}
	for curr != nil {
		if !now.Before(curr.expiresAt) || !curr.accessed.Swap(false) {
			s.hand = curr.prev
			s.unlink(curr)
			delete(s.entries, curr.key)
			return
		}
		curr = curr.prev
		if curr == nil {
			curr = s.tail
		}
	}
}

// shardedLRUCache is a zero-value-usable bounded Sharded SIEVE cache with per-entry TTL.
// Reads run concurrently under RLock with zero write-lock contention (PERF-05).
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
	shard.mu.RLock()
	n, ok := shard.entries[key]
	if !ok {
		shard.mu.RUnlock()
		return zero, false
	}
	if !now.Before(n.expiresAt) {
		shard.mu.RUnlock()
		// Lazy cleanup of expired entry under write lock.
		shard.mu.Lock()
		if cur, still := shard.entries[key]; still && !now.Before(cur.expiresAt) {
			shard.unlink(cur)
			delete(shard.entries, key)
		}
		shard.mu.Unlock()
		return zero, false
	}
	if !n.accessed.Load() {
		n.accessed.Store(true)
	}
	val := n.val
	shard.mu.RUnlock()
	return val, true
}

func (c *shardedLRUCache[K, V]) set(key K, val V, now time.Time, ttl time.Duration, maxEntries int) {
	limit := shardLimitFor(maxEntries)
	exp := now.Add(ttl)
	shard := &c.shards[key.shard()]
	shard.mu.Lock()
	if shard.entries == nil {
		shard.entries = make(map[K]*sieveNode[K, V], 16)
	}
	if n, exists := shard.entries[key]; exists {
		n.val = val
		n.expiresAt = exp
		n.accessed.Store(true)
		shard.mu.Unlock()
		return
	}
	for len(shard.entries) >= limit && shard.tail != nil {
		shard.evictOne(now)
	}
	n := &sieveNode[K, V]{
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
		c.shards[i].mu.RLock()
		n += len(c.shards[i].entries)
		c.shards[i].mu.RUnlock()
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
	return hashShardStrings(k.namespace, k.claimName, string(k.uid), k.rulesKey)
}

type pvcMaskCacheEntry struct {
	matched bool
	rule    platform.CSIConfigMaskRule
}

// pvcMaskCache is a bounded, TTL-aware Sharded SIEVE cache mapping PVCs to their
// matched CSI config masking rule (or UID-scoped negative match).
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

func (c *pvcMaskCache) entryCount() int {
	return c.lru.entryCount()
}

type rdmaOwnerCacheKey struct {
	namespace  string
	apiVersion string
	kind       string
	name       string
	uid        types.UID
}

func (k rdmaOwnerCacheKey) shard() int {
	return hashShardStrings(k.namespace, k.apiVersion, k.kind, k.name, string(k.uid))
}

func (k rdmaOwnerCacheKey) flightKey() string {
	return k.namespace + "\x00" + k.apiVersion + "\x00" + k.kind + "\x00" + k.name + "\x00" + string(k.uid)
}

// boolTTLCache is a unified bounded sharded TTL cache supporting both positive
// and negative boolean entries plus singleflight deduplication (PERF-05, Wave 3).
type boolTTLCache struct {
	maxEntries int
	ttl        time.Duration
	now        func() time.Time
	lru        shardedLRUCache[rdmaOwnerCacheKey, bool]
	flight     singleflight.Group
}

func (c *boolTTLCache) currentTime() time.Time {
	if c.now != nil {
		return c.now()
	}
	return time.Now()
}

func (c *boolTTLCache) get(key rdmaOwnerCacheKey) (bool, bool) {
	return c.lru.get(key, c.currentTime())
}

func (c *boolTTLCache) hasVerified(key rdmaOwnerCacheKey) bool {
	v, ok := c.get(key)
	return ok && v
}

func (c *boolTTLCache) entryCount() int {
	return c.lru.entryCount()
}

// rdmaOwnerCache caches verified multi-node RDMA controller owner chains.
type rdmaOwnerCache struct {
	boolTTLCache
}

func (c *rdmaOwnerCache) entryTTL() time.Duration {
	if c.ttl > 0 {
		return c.ttl
	}
	return defaultRDMAOwnerCacheTTL
}

func (c *rdmaOwnerCache) markVerified(key rdmaOwnerCacheKey) {
	c.lru.set(key, true, c.currentTime(), c.entryTTL(), c.maxEntries)
}

// ownerVerifyCache caches Pod controller owner checks and trusted ReplicaSet parent Deployments
// (both positive and negative results) to avoid 100% miss rate on tenant Deployments (PERF-05).
type ownerVerifyCache struct {
	boolTTLCache
}

func (c *ownerVerifyCache) entryTTL() time.Duration {
	if c.ttl > 0 {
		return c.ttl
	}
	return defaultOwnerVerifyCacheTTL
}

func (c *ownerVerifyCache) set(key rdmaOwnerCacheKey, val bool) {
	c.lru.set(key, val, c.currentTime(), c.entryTTL(), c.maxEntries)
}

func (c *ownerVerifyCache) markVerified(key rdmaOwnerCacheKey) {
	c.set(key, true)
}

type kueueWorkloadCacheKey struct {
	namespace    string
	workloadName string
	ownerName    string
	ownerUID     types.UID
	podSet       string
}

func (k kueueWorkloadCacheKey) shard() int {
	return hashShardStrings(k.namespace, k.workloadName, k.ownerName, string(k.ownerUID), k.podSet)
}

func (k kueueWorkloadCacheKey) flightKey() string {
	return k.namespace + "\x00" + k.workloadName + "\x00" + k.ownerName + "\x00" + string(k.ownerUID) + "\x00" + k.podSet
}

type kueueAdmittedWorkloadInfo struct {
	workloadName    string
	queueName       string
	poolTolerations []corev1.Toleration
}

// kueueWorkloadCache caches verified admitted Kueue Workloads and their
// assigned ResourceFlavor pool tolerations for PodMutator so large distributed
// job fan-outs avoid redundant APIServer GET/LIST calls.
type kueueWorkloadCache struct {
	maxEntries int
	ttl        time.Duration
	now        func() time.Time
	lru        shardedLRUCache[kueueWorkloadCacheKey, kueueAdmittedWorkloadInfo]
	flight     singleflight.Group
}

func (c *kueueWorkloadCache) currentTime() time.Time {
	if c.now != nil {
		return c.now()
	}
	return time.Now()
}

func (c *kueueWorkloadCache) entryTTL() time.Duration {
	if c.ttl > 0 {
		return c.ttl
	}
	return defaultKueueWorkloadCacheTTL
}

func (c *kueueWorkloadCache) get(key kueueWorkloadCacheKey) (kueueAdmittedWorkloadInfo, bool) {
	return c.lru.get(key, c.currentTime())
}

func (c *kueueWorkloadCache) set(key kueueWorkloadCacheKey, info kueueAdmittedWorkloadInfo) {
	c.lru.set(key, info, c.currentTime(), c.entryTTL(), c.maxEntries)
}

type flavorCacheKey struct {
	name string
}

func (k flavorCacheKey) shard() int {
	return hashShardStrings(k.name)
}

// resourceFlavorCache caches Kueue ResourceFlavor pool tolerations for a short TTL.
type resourceFlavorCache struct {
	maxEntries int
	ttl        time.Duration
	now        func() time.Time
	lru        shardedLRUCache[flavorCacheKey, []corev1.Toleration]
	flight     singleflight.Group
}

func (c *resourceFlavorCache) currentTime() time.Time {
	if c.now != nil {
		return c.now()
	}
	return time.Now()
}

func (c *resourceFlavorCache) entryTTL() time.Duration {
	if c.ttl > 0 {
		return c.ttl
	}
	return defaultResourceFlavorCacheTTL
}

func (c *resourceFlavorCache) get(name string) ([]corev1.Toleration, bool) {
	return c.lru.get(flavorCacheKey{name: name}, c.currentTime())
}

func (c *resourceFlavorCache) set(name string, tols []corev1.Toleration) {
	c.lru.set(flavorCacheKey{name: name}, tols, c.currentTime(), c.entryTTL(), c.maxEntries)
}
