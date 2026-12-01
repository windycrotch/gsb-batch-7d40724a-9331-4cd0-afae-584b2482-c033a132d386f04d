/*
File:    ratelimit.go
Version: 1.23.0
Last Updated: 30-Nov-2026 14:46 CET
Description:
  Sharded token-bucket rate limiter, fast-path penalty box (`fastBanTable`),
  and subnet prefix grouper (`groupIPByPrefix`).

Changes:
  1.23.0 - [OPTIMIZE/DEDUP] Wired shared `startTicker` for `sweepRateLimiter`
           and standardized shard range loops.
  1.22.0 - [OPTIMIZE/DEDUP] Extracted reusable `fastBanTable` and `groupIPByPrefix`.
  1.21.0 - [SECURITY/FIX] Re-verified `nowNanos >= cur.expires.Load()` under
           write lock and used ceiling division for `rlMaxPerShard`.
  1.20.0 - [FIX] Guarded `[RATELIMIT]` log lines with `if logSystem`.
  1.19.0 - [CLEANUP] Streamlined `groupIPFast`.
  1.18.0 - [PERF] Replaced `fastPenaltyBox` `sync.Map` with 256-shard `RWMutex`.
  1.17.0 - [SECURITY/PERF] 2-tier sampled shard eviction policy.
*/

package main

import (
	"hash/maphash"
	"log"
	"net/netip"
	"sync"
	"sync/atomic"
	"time"
)

const (
	rlShardCount      = 256
	rlEvictSampleSize = 32
)

type fastBanEntry struct {
	expires atomic.Int64
	lastLog atomic.Int64
}

type fastBanShard struct {
	sync.RWMutex
	bans map[netip.Addr]*fastBanEntry
}

type fastBanTable struct {
	seed   maphash.Seed
	shards [rlShardCount]*fastBanShard
	count  atomic.Int32
}

func (t *fastBanTable) init(seed maphash.Seed) {
	t.seed = seed
	t.count.Store(0)
	for i := range t.shards {
		t.shards[i] = &fastBanShard{bans: make(map[netip.Addr]*fastBanEntry)}
	}
}

func (t *fastBanTable) shard(key netip.Addr) *fastBanShard {
	b := key.As16()
	return t.shards[maphash.Bytes(t.seed, b[:])&(rlShardCount-1)]
}

func (t *fastBanTable) isBanned(key netip.Addr, logFmt string) bool {
	fShard := t.shard(key)
	fShard.RLock()
	entry, ok := fShard.bans[key]
	fShard.RUnlock()
	if !ok {
		return false
	}

	nowNanos := time.Now().UnixNano()
	if nowNanos < entry.expires.Load() {
		last := entry.lastLog.Load()
		if nowNanos-last > int64(10*time.Second) && entry.lastLog.CompareAndSwap(last, nowNanos) && logSystem {
			log.Printf(logFmt, key.String())
		}
		return true
	}

	fShard.Lock()
	if cur, loaded := fShard.bans[key]; loaded && nowNanos >= cur.expires.Load() {
		delete(fShard.bans, key)
		t.count.Add(-1)
	}
	fShard.Unlock()
	return false
}

func (t *fastBanTable) admit(key netip.Addr, banUntil, now int64, maxCount int) {
	fShard := t.shard(key)
	fShard.RLock()
	existing, ok := fShard.bans[key]
	fShard.RUnlock()
	if ok {
		existing.expires.Store(banUntil)
		return
	}
	if t.count.Load() >= int32(maxCount) {
		return
	}
	fShard.Lock()
	if existing, stillOk := fShard.bans[key]; stillOk {
		existing.expires.Store(banUntil)
	} else {
		e := &fastBanEntry{}
		e.expires.Store(banUntil)
		e.lastLog.Store(now)
		fShard.bans[key] = e
		t.count.Add(1)
	}
	fShard.Unlock()
}

func (t *fastBanTable) sweep(now int64) {
	for _, fShard := range t.shards {
		fShard.Lock()
		for key, val := range fShard.bans {
			if now > val.expires.Load() {
				delete(fShard.bans, key)
				t.count.Add(-1)
			}
		}
		fShard.Unlock()
	}
}

func groupIPByPrefix(addr netip.Addr, v4Bits, v6Bits int) netip.Addr {
	if !addr.IsValid() {
		return addr
	}
	if addr.Is4() {
		if v4Bits <= 0 || v4Bits >= 32 {
			return addr
		}
		p, _ := addr.Prefix(v4Bits)
		return p.Masked().Addr()
	}
	if addr.Is6() {
		if v6Bits <= 0 || v6Bits >= 128 {
			return addr
		}
		p, _ := addr.Prefix(v6Bits)
		return p.Masked().Addr()
	}
	return addr
}

type rlBucket struct {
	tokens      float64
	lastRefill  int64
	lastLog     int64
	strikes     int
	bannedUntil int64
}

type rlShard struct {
	sync.Mutex
	buckets map[netip.Addr]*rlBucket
}

var (
	rlShards   [rlShardCount]*rlShard
	rlFastBans fastBanTable

	rlQPS         float64
	rlBurst       float64
	rlV4Bits      int
	rlV6Bits      int
	rlMaxPerShard int

	rlExempt []netip.Prefix

	rlPenaltyEnabled   bool
	rlStrikeThreshold  int
	rlBanDurationNanos int64

	rlHashSeed maphash.Seed
)

func InitRateLimiter() {
	if !cfg.Server.RateLimit.Enabled {
		return
	}

	rlHashSeed = maphash.MakeSeed()
	rlQPS = cfg.Server.RateLimit.QPS
	if rlQPS <= 0 {
		rlQPS = 20
	}
	rlBurst = cfg.Server.RateLimit.Burst
	if rlBurst <= 0 {
		rlBurst = 100
	}

	rlV4Bits = cfg.Server.RateLimit.IPv4PrefixLength
	if rlV4Bits <= 0 || rlV4Bits > 32 {
		rlV4Bits = 32
	}
	rlV6Bits = cfg.Server.RateLimit.IPv6PrefixLength
	if rlV6Bits <= 0 || rlV6Bits > 128 {
		rlV6Bits = 128
	}

	maxIPs := cfg.Server.RateLimit.MaxTrackedIPs
	if maxIPs <= 0 {
		maxIPs = 1000
	}
	cfg.Server.RateLimit.MaxTrackedIPs = maxIPs
	rlMaxPerShard = max((maxIPs+rlShardCount-1)/rlShardCount, 1)

	rlExempt = parseACL(cfg.Server.RateLimit.Exempt)
	rlPenaltyEnabled = cfg.Server.RateLimit.PenaltyBox.Enabled
	rlStrikeThreshold = cfg.Server.RateLimit.PenaltyBox.StrikeThreshold
	if rlStrikeThreshold <= 0 {
		rlStrikeThreshold = 100
	}

	banMins := cfg.Server.RateLimit.PenaltyBox.BanDurationMin
	if banMins <= 0 {
		banMins = 15
	}
	rlBanDurationNanos = int64(banMins) * 60 * 1e9

	rlFastBans.init(rlHashSeed)
	for i := range rlShards {
		rlShards[i] = &rlShard{buckets: make(map[netip.Addr]*rlBucket)}
	}

	if logSystem {
		log.Printf("[RATELIMIT] Active: %.1f QPS (Burst: %.0f) | Grouping: IPv4 /%d, IPv6 /%d | Max Tracked IPs: %d",
			rlQPS, rlBurst, rlV4Bits, rlV6Bits, maxIPs)
		if rlPenaltyEnabled {
			log.Printf("[RATELIMIT] Penalty Box Enabled: Blackholing offenders for %d mins after %d strikes.", banMins, rlStrikeThreshold)
		}
		if len(rlExempt) > 0 {
			log.Printf("[RATELIMIT] Exemption List: %d IP/Subnet rule(s) configured for unlimited access.", len(rlExempt))
		}
	}

	idleHorizonNanos := time.Duration(rlBurst/rlQPS+60).Nanoseconds() * int64(time.Second)
	startTicker(2*time.Minute, func() { sweepRateLimiter(idleHorizonNanos) })
}

func getRLShard(key netip.Addr) *rlShard {
	b := key.As16()
	return rlShards[maphash.Bytes(rlHashSeed, b[:])&(rlShardCount-1)]
}

func evictOneLocked(shard *rlShard, now int64) {
	var (
		bestKey      netip.Addr
		bestRefill   int64
		bestFound    bool
		bestUnpunish bool
		scanned      int
	)
	for k, b := range shard.buckets {
		unpunished := b.strikes == 0 && b.bannedUntil <= now
		if !bestFound || (unpunished && !bestUnpunish) || (unpunished == bestUnpunish && b.lastRefill < bestRefill) {
			bestKey, bestRefill, bestUnpunish, bestFound = k, b.lastRefill, unpunished, true
		}
		if scanned++; scanned >= rlEvictSampleSize {
			break
		}
	}
	if bestFound {
		delete(shard.buckets, bestKey)
	}
}

func AllowClient(_ string, addr netip.Addr) (allowed bool, isBanned bool) {
	if !addr.IsValid() {
		return false, false
	}

	key := groupIPByPrefix(addr, rlV4Bits, rlV6Bits)
	if rlFastBans.isBanned(key, "[RATELIMIT] SECURITY: Silently dropping traffic from %s (IP is blackholed/in Penalty Box - Fast Path)") {
		return false, true
	}
	if inPrefixes(addr, rlExempt) {
		return true, false
	}

	shard := getRLShard(key)
	now := time.Now().UnixNano()

	shard.Lock()
	defer shard.Unlock()

	bucket, exists := shard.buckets[key]
	if !exists {
		if len(shard.buckets) >= rlMaxPerShard {
			evictOneLocked(shard, now)
		}
		shard.buckets[key] = &rlBucket{tokens: rlBurst - 1.0, lastRefill: now}
		return true, false
	}

	if rlPenaltyEnabled && bucket.bannedUntil > 0 {
		if bucket.bannedUntil > now {
			if now-bucket.lastLog > int64(10*time.Second) {
				bucket.lastLog = now
				if logSystem {
					log.Printf("[RATELIMIT] SECURITY: Silently dropping traffic from %s (IP is blackholed/in Penalty Box)", key.String())
				}
			}
			return false, true
		}
		bucket.bannedUntil, bucket.strikes = 0, 0
		if logSystem {
			log.Printf("[RATELIMIT] SECURITY: Client/Subnet %s Penalty Box ban expired. Access restored.", key.String())
		}
	}

	if deltaNanos := now - bucket.lastRefill; deltaNanos > 0 {
		bucket.tokens = min(bucket.tokens+float64(deltaNanos)*rlQPS/1e9, rlBurst)
		bucket.lastRefill = now
	} else if deltaNanos < 0 {
		bucket.lastRefill = now
	}

	if bucket.tokens >= rlBurst && bucket.strikes > 0 {
		bucket.strikes = 0
	}
	if bucket.tokens >= 1.0 {
		bucket.tokens -= 1.0
		return true, false
	}

	if rlPenaltyEnabled {
		bucket.strikes++
		if bucket.strikes >= rlStrikeThreshold {
			banUntil := now + rlBanDurationNanos
			bucket.bannedUntil, bucket.lastLog = banUntil, now
			rlFastBans.admit(key, banUntil, now, cfg.Server.RateLimit.MaxTrackedIPs)
			if logSystem {
				log.Printf("[RATELIMIT] SECURITY: Client/Subnet %s instantly blackholed for %d mins (Strike threshold reached)",
					key.String(), cfg.Server.RateLimit.PenaltyBox.BanDurationMin)
			}
			return false, true
		}
	}

	if now-bucket.lastLog > int64(10*time.Second) {
		bucket.lastLog = now
		if logSystem {
			log.Printf("[RATELIMIT] SECURITY: Client/Subnet %s exceeded limit of %.1f QPS (Burst: %.0f). Queries dropped.", key.String(), rlQPS, rlBurst)
		}
	}
	return false, false
}

func PenalizeClient(_ string, addr netip.Addr, severity int) {
	if !cfg.Server.RateLimit.Enabled || !rlPenaltyEnabled || !addr.IsValid() || inPrefixes(addr, rlExempt) {
		return
	}

	key := groupIPByPrefix(addr, rlV4Bits, rlV6Bits)
	shard := getRLShard(key)
	now := time.Now().UnixNano()

	shard.Lock()
	defer shard.Unlock()

	bucket, exists := shard.buckets[key]
	if !exists {
		if len(shard.buckets) >= rlMaxPerShard {
			evictOneLocked(shard, now)
		}
		bucket = &rlBucket{tokens: rlBurst, lastRefill: now}
		shard.buckets[key] = bucket
	}
	if bucket.bannedUntil > now {
		return
	}

	if severity == -1 {
		bucket.strikes = rlStrikeThreshold
	} else {
		bucket.strikes += severity
	}

	if bucket.strikes >= rlStrikeThreshold {
		banUntil := now + rlBanDurationNanos
		bucket.bannedUntil, bucket.lastLog = banUntil, now
		rlFastBans.admit(key, banUntil, now, cfg.Server.RateLimit.MaxTrackedIPs)
		if logSystem {
			log.Printf("[RATELIMIT] SECURITY: Client/Subnet %s instantly blackholed for %d mins (Severe Infraction/Malformed Traffic)",
				key.String(), cfg.Server.RateLimit.PenaltyBox.BanDurationMin)
		}
	}
}

func sweepRateLimiter(idleHorizonNanos int64) {
	now := time.Now().UnixNano()
	horizonNanos := now - idleHorizonNanos
	rlFastBans.sweep(now)

	for _, shard := range rlShards {
		shard.Lock()
		for k, bucket := range shard.buckets {
			if bucket.lastRefill < horizonNanos && bucket.bannedUntil < now {
				delete(shard.buckets, k)
			}
		}
		shard.Unlock()
	}
}
