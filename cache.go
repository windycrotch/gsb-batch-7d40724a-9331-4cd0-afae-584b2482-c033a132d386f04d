/*
File:    cache.go
Version: 2.63.0 (Split)
Last Updated: 02-Dec-2026
Description:
  Sharded, non-blocking DNS cache core, maphash shard selector, sampled
  eviction, and background sweeper for sdproxy.

Changes:
  2.63.0 - [SECURITY/FIX] Partitioned cache entries by resolved `ClientGroup`
           and tagged synthetic interception answers with a `PolicyEpoch`, so
           the same domain can never cross-hit between client groups and stale
           blocks become unreachable as soon as a rule or override changes.
  2.62.0 - [PERF/FIX] Replaced `prefetched` bool with `revalAfter` atomic timestamp
           (packing `cacheItem` into a single 64B cache line and enabling retry
           cooldowns), added `hasTTLBoundsConfig`, and guarded nil shards.
  2.61.0 - [OPTIMIZE/DEDUP] Wired shared `startTicker` for both shard sweeping
           and periodic cache persistence; compacted flag declarations.
  2.60.0 - [PERF/SECURITY] 2-tier sampled eviction policy and `routeLocalTag`
           distinction from synthetic policy entries.
  2.59.0 - [FIX] Ceiling division for `cacheMaxPerShard`.
  2.58.0 - [CLEANUP] Removed unused second parameter from `InitCache`.
  2.57.0 - [FIX] Emitted `InitCache` summary and interval warnings when
           `logSystem` or `logCaching` is active.
  2.56.0 - [SECURITY/FIX] Kept sweeper active under `serveStaleInfinite` for
           expired synthetic entries.
  2.55.0 - [SECURITY/FIX] Added `BypassPolicies` and `BypassLocal` to `DNSCacheKey`.
  2.54.0 - [SECURITY/FIX] Added `RecursionDesired` to cache partitioning.
  2.53.0 - [PERF] Reused `toDelete` slice across sweeper cycles.
*/

package main

import (
	"hash/maphash"
	"log"
	"sync"
	"sync/atomic"
	"time"
)

const (
	routeLocalTag      = "\x00local"
	revalRetryCooldown = int64(3 * time.Second)
	shardCount         = 32
	evictionSampleSize = 8
	hitBonusStepNano   = int64(5 * time.Second)
	hitBonusMaxCount   = 64
)

func isSyntheticRoute(routeName string) bool {
	return routeName == "" || routeName == routeLocalTag
}

func isEntryDead(v *cacheItem, now int64) bool {
	return now >= v.staleNano && (!serveStaleInfinite || isSyntheticRoute(v.routeName))
}

func hasTTLBoundsConfig() bool {
	return cfg.Cache.RcodeTTL > 0 || cfg.Cache.RcodeMinTTL > 0 || cfg.Cache.RcodeMaxTTL > 0 ||
		cfg.Cache.NegativeTTL > 0 || cfg.Cache.MinTTL > 0 || cfg.Cache.MaxTTL > 0
}

type DNSCacheKey struct {
	Name             string
	ClientName       string
	ClientGroup      string
	ECS              string
	Qtype            uint16
	Qclass           uint16
	RouteIdx         uint16
	DoBit            bool
	CdBit            bool
	BypassGlobal     bool
	BypassPolicies   bool
	BypassLocal      bool
	RecursionDesired bool
	// PolicyEpoch partitions synthetic interception answers (custom-rule and
	// parental blocks). It is zero for ordinary upstream/local entries and set
	// to the active policy generation on synthetic blocks, so advancing the
	// epoch after a rule change makes every stale block unreachable in one
	// step without touching normal cached answers.
	PolicyEpoch uint64
}

// 64-byte single-cache-line layout on 64-bit targets.
type cacheItem struct {
	packed       atomic.Pointer[[]byte]
	revalAfter   atomic.Int64
	expireNano   int64
	staleNano    int64
	cachedAtNano int64
	routeName    string
	hits         atomic.Uint32
	rotation     atomic.Uint32
}

type cacheShard struct {
	sync.RWMutex
	items map[DNSCacheKey]*cacheItem
}

var (
	shards           [shardCount]*cacheShard
	cacheMaxPerShard int
	cacheHashSeed    maphash.Seed

	hasPrefetch        bool
	staleEnabled       bool
	cacheUpstreamNeg   bool
	cacheRotateAnswers bool
	serveStaleInfinite bool
	cacheSynthFlag     bool
	cacheLocalIdentity bool
)

func InitCache(maxSize int) {
	if !cfg.Cache.Enabled {
		return
	}

	cacheHashSeed = maphash.MakeSeed()
	for i := range shards {
		shards[i] = &cacheShard{items: make(map[DNSCacheKey]*cacheItem)}
	}
	cacheMaxPerShard = max((maxSize+shardCount-1)/shardCount, 1)

	hasPrefetch = cfg.Cache.PrefetchBefore > 0 && cfg.Cache.PrefetchMinHits > 0
	staleEnabled = cfg.Cache.StaleTTL > 0
	cacheUpstreamNeg = cfg.Cache.CacheUpstreamNegative
	cacheSynthFlag = cfg.Cache.CacheSynthetic
	cacheLocalIdentity = cfg.Cache.CacheLocalIdentity
	serveStaleInfinite = cfg.Cache.ServeStaleInfinite
	cacheRotateAnswers = cfg.Cache.AnswerSort == "round-robin"

	sweepInterval := 60 * time.Second
	if cfg.Cache.SweepIntervalS > 0 {
		sweepInterval = time.Duration(cfg.Cache.SweepIntervalS) * time.Second
	}

	if logCaching || logSystem {
		log.Printf("[CACHE] Initialised: size=%d shards=%d sweep=%s stale=%ds prefetch=%ds/%dhits synth=%v localid=%v upneg=%v sort=%s inf_stale=%v persist=%v",
			maxSize, shardCount, sweepInterval,
			cfg.Cache.StaleTTL, cfg.Cache.PrefetchBefore, cfg.Cache.PrefetchMinHits,
			cacheSynthFlag, cacheLocalIdentity, cacheUpstreamNeg, cfg.Cache.AnswerSort, serveStaleInfinite, cfg.Cache.Persist)
	}

	toDelete := make([]DNSCacheKey, 0, max(cacheMaxPerShard/4, 16))
	startTicker(sweepInterval, func() { sweepShards(&toDelete) })

	if cfg.Cache.Persist {
		LoadCache()
		if s := cfg.Cache.PersistSaveInterval; s != "" && s != "0" && s != "0s" {
			if interval, err := time.ParseDuration(s); err == nil && interval > 0 {
				startTicker(interval, SaveCache)
			} else if logCaching || logSystem {
				log.Printf("[CACHE] WARNING: Invalid persist_save_interval %q: %v", s, err)
			}
		}
	}
}

func sweepShards(toDelete *[]DNSCacheKey) {
	now := time.Now().UnixNano()
	buf := *toDelete

	for _, shard := range shards {
		if shard == nil {
			continue
		}
		buf = buf[:0]
		shard.RLock()
		for k, v := range shard.items {
			if isEntryDead(v, now) {
				buf = append(buf, k)
			}
		}
		shard.RUnlock()

		if len(buf) == 0 {
			continue
		}
		shard.Lock()
		for _, k := range buf {
			if v, ok := shard.items[k]; ok && isEntryDead(v, now) {
				delete(shard.items, k)
			}
		}
		shard.Unlock()
	}
	*toDelete = buf
}

func getShard(key DNSCacheKey) *cacheShard {
	h := maphash.String(cacheHashSeed, key.Name)
	if key.ClientName != "" {
		h ^= maphash.String(cacheHashSeed, key.ClientName) * 0x5bd1e9955bd1e995
	}
	if key.ClientGroup != "" {
		h ^= maphash.String(cacheHashSeed, key.ClientGroup) * 0x27d4eb2f165667c5
	}
	if key.ECS != "" {
		h ^= maphash.String(cacheHashSeed, key.ECS) * 0x9e3779b97f4a7c15
	}

	mix := uint64(key.Qtype)<<32 | uint64(key.Qclass)<<16 | uint64(key.RouteIdx)
	if key.DoBit {
		mix |= 1 << 48
	}
	if key.CdBit {
		mix |= 1 << 49
	}
	if key.BypassGlobal {
		mix |= 1 << 50
	}
	if key.RecursionDesired {
		mix |= 1 << 51
	}
	if key.BypassPolicies {
		mix |= 1 << 52
	}
	if key.BypassLocal {
		mix |= 1 << 53
	}
	if key.PolicyEpoch != 0 {
		// Fold the policy generation into the shard selection as well so
		// stale interception entries cannot collide with fresh ones.
		h ^= key.PolicyEpoch*0x9e3779b185ebca87 + 0xc2b2ae3d27d4eb4f
	}

	h ^= mix
	h ^= h >> 32
	h ^= h >> 16
	h ^= h >> 8
	h ^= h >> 4
	return shards[h&(shardCount-1)]
}

func storeItem(key DNSCacheKey, item *cacheItem) {
	shard := getShard(key)
	if shard == nil {
		return
	}
	now := item.cachedAtNano
	if now <= 0 {
		now = time.Now().UnixNano()
	}

	shard.Lock()
	defer shard.Unlock()

	if _, exists := shard.items[key]; !exists && len(shard.items) >= cacheMaxPerShard {
		var (
			victim        DNSCacheKey
			victimScore   int64
			victimExpired bool
			sampled       int
		)
		for k, v := range shard.items {
			if isEntryDead(v, now) {
				victim = k
				sampled = 1
				break
			}
			expired := now >= v.expireNano
			score := v.staleNano
			if !expired {
				score += min(int64(v.hits.Load()), hitBonusMaxCount) * hitBonusStepNano
			}
			if sampled == 0 || (expired && !victimExpired) || (expired == victimExpired && score < victimScore) {
				victim, victimScore, victimExpired = k, score, expired
			}
			if sampled++; sampled >= evictionSampleSize {
				break
			}
		}
		if sampled > 0 {
			delete(shard.items, victim)
		}
	}

	shard.items[key] = item
}
