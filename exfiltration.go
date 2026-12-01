/*
File:    exfiltration.go
Version: 1.26.0
Last Updated: 30-Nov-2026 14:46 CET
Description:
  Volumetric baseline profiling for DNS tunneling and covert exfiltration detection.

Changes:
  1.26.0 - [OPTIMIZE/DEDUP] Wired shared `startTicker` for `sweepExfil` and
           cleaned up range loops.
  1.25.0 - [OPTIMIZE/DEDUP] Reused shared `fastBanTable`, `groupIPByPrefix`,
           and `inPrefixes`.
  1.24.0 - [SECURITY/FIX] 2-tier unpunished-first sampled eviction, TOCTOU guard
           on fast-ban expiry, and ceiling division for `exfilMaxPerShard`.
  1.23.1 - [SECURITY/FIX] Scaled micro-burst multiplier relative to time window.
  1.23.0 - [SECURITY/FIX] Added `lastStrike` rate-limiting to strike accrual.
  1.22.0 - [SECURITY/FIX] Removed premature `recentBytes` and `lastUpdate` resets.
  1.21.0 - [CLEANUP] Standardized ceiling evaluations.
  1.20.0 - [CLEANUP] Removed unused `clientIP` parameter.
  1.19.0 - [SECURITY/FIX] Excluded anomalous spikes from EMA baseline updates.
  1.18.0 - [CLEANUP] Streamlined `groupExfilIP`.
*/

package main

import (
	"hash/maphash"
	"log"
	"net/netip"
	"sync"
	"time"
)

const (
	exfilShardCount      = 256
	exfilEvictSampleSize = 32
)

type exfilBucket struct {
	emaBps      float64
	recentBytes int
	lastUpdate  int64
	lastLog     int64
	lastStrike  int64
	strikes     int
	bannedUntil int64
}

type exfilShard struct {
	sync.Mutex
	buckets map[netip.Addr]*exfilBucket
}

var (
	exfilShards      [exfilShardCount]*exfilShard
	exfilFastBans    fastBanTable
	exfilHashSeed    maphash.Seed
	exfilExempt      []netip.Prefix
	exfilMaxPerShard int
)

func InitExfiltration() {
	if !cfg.Server.Exfiltration.Enabled {
		return
	}

	hasExfiltration = true
	exfilHashSeed = maphash.MakeSeed()
	exfilExempt = parseACL(cfg.Server.Exfiltration.Exempt)

	maxIPs := cfg.Server.Exfiltration.MaxTrackedIPs
	if maxIPs <= 0 {
		maxIPs = 50000
	}
	cfg.Server.Exfiltration.MaxTrackedIPs = maxIPs
	exfilMaxPerShard = max((maxIPs+exfilShardCount-1)/exfilShardCount, 1)

	exfilFastBans.init(exfilHashSeed)
	for i := range exfilShards {
		exfilShards[i] = &exfilShard{buckets: make(map[netip.Addr]*exfilBucket)}
	}

	if logSystem {
		log.Printf("[EXFILTRATION] Active: Threshold %.0f BPS | Multiplier %.1fx | Action: %s",
			cfg.Server.Exfiltration.MinThresholdBPS, cfg.Server.Exfiltration.AnomalyMultiplier, cfg.Server.Exfiltration.Action)
		if cfg.Server.Exfiltration.PenaltyBox.Enabled {
			log.Printf("[EXFILTRATION] Penalty Box Enabled: Blackholing offenders for %d mins after %d strikes.",
				cfg.Server.Exfiltration.PenaltyBox.BanDurationMin, cfg.Server.Exfiltration.PenaltyBox.StrikeThreshold)
		}
	}

	startTicker(2*time.Minute, sweepExfil)
}

func getExfilShard(key netip.Addr) *exfilShard {
	b := key.As16()
	return exfilShards[maphash.Bytes(exfilHashSeed, b[:])&(exfilShardCount-1)]
}

func evictExfilOneLocked(shard *exfilShard, now int64) {
	var (
		bestKey      netip.Addr
		bestTS       int64
		bestFound    bool
		bestUnpunish bool
		sampled      int
	)
	for k, b := range shard.buckets {
		unpunished := b.strikes == 0 && b.bannedUntil <= now
		if !bestFound || (unpunished && !bestUnpunish) || (unpunished == bestUnpunish && b.lastUpdate < bestTS) {
			bestKey, bestTS, bestUnpunish, bestFound = k, b.lastUpdate, unpunished, true
		}
		if sampled++; sampled >= exfilEvictSampleSize {
			break
		}
	}
	if bestFound {
		delete(shard.buckets, bestKey)
	}
}

func AnalyzeExfiltration(addr netip.Addr, reqSize int) (allowed bool, isBanned bool, bps float64) {
	if !addr.IsValid() {
		return true, false, 0
	}

	key := groupIPByPrefix(addr, cfg.Server.Exfiltration.IPv4PrefixLength, cfg.Server.Exfiltration.IPv6PrefixLength)
	if exfilFastBans.isBanned(key, "[EXFILTRATION] SECURITY: Silently dropping traffic from %s (IP is blackholed - Fast Path)") {
		return false, true, 0
	}
	if inPrefixes(addr, exfilExempt) {
		return true, false, 0
	}

	shard := getExfilShard(key)
	now := time.Now().UnixNano()

	shard.Lock()
	defer shard.Unlock()

	b, exists := shard.buckets[key]
	if !exists {
		if len(shard.buckets) >= exfilMaxPerShard {
			evictExfilOneLocked(shard, now)
		}
		shard.buckets[key] = &exfilBucket{lastUpdate: now, recentBytes: reqSize}
		return true, false, 0
	}

	if cfg.Server.Exfiltration.PenaltyBox.Enabled && b.bannedUntil > 0 {
		if b.bannedUntil > now {
			if now-b.lastLog > int64(10*time.Second) {
				b.lastLog = now
				if logSystem {
					log.Printf("[EXFILTRATION] SECURITY: Silently dropping traffic from %s (IP is blackholed)", key.String())
				}
			}
			return false, true, 0
		}
		b.bannedUntil, b.strikes = 0, 0
		if logSystem {
			log.Printf("[EXFILTRATION] SECURITY: Client/Subnet %s Penalty Box ban expired. Access restored.", key.String())
		}
	}

	b.recentBytes += reqSize
	deltaNanos := now - b.lastUpdate
	if deltaNanos < 0 {
		b.lastUpdate, deltaNanos = now, 0
	}

	var currentBPS float64
	var anomalous bool
	threshold := cfg.Server.Exfiltration.MinThresholdBPS
	multiplier := cfg.Server.Exfiltration.AnomalyMultiplier
	evalBaseline := b.emaBps
	if evalBaseline == 0 {
		evalBaseline = threshold
	}

	if deltaNanos >= 1e9 {
		currentBPS = float64(b.recentBytes) / (float64(deltaNanos) / 1e9)
		if currentBPS > threshold && currentBPS > evalBaseline*multiplier {
			anomalous = true
		} else {
			if b.strikes > 0 {
				b.strikes--
			}
			if b.emaBps == 0 {
				b.emaBps = threshold
			} else {
				b.emaBps = (0.2 * currentBPS) + (0.8 * b.emaBps)
			}
		}
		b.recentBytes, b.lastUpdate = 0, now
	} else {
		deltaSecs := max(float64(deltaNanos)/1e9, 0.001)
		currentBPS = float64(b.recentBytes) / deltaSecs
		if b.recentBytes >= 32768 {
			effMult := multiplier
			if deltaSecs < 0.25 {
				effMult *= 2.0
			} else if deltaSecs < 0.5 {
				effMult *= 1.5
			}
			if currentBPS > threshold && currentBPS > evalBaseline*effMult {
				anomalous = true
			}
		}
	}

	if !anomalous {
		return true, false, currentBPS
	}
	if now-b.lastStrike < 1e9 {
		return false, false, currentBPS
	}
	b.strikes++
	b.lastStrike = now

	if cfg.Server.Exfiltration.PenaltyBox.Enabled && b.strikes >= cfg.Server.Exfiltration.PenaltyBox.StrikeThreshold {
		banMins := cfg.Server.Exfiltration.PenaltyBox.BanDurationMin
		if banMins <= 0 {
			banMins = 15
		}
		banUntil := now + int64(banMins)*60*1e9
		b.bannedUntil, b.lastLog = banUntil, now
		exfilFastBans.admit(key, banUntil, now, cfg.Server.Exfiltration.MaxTrackedIPs)

		if logSystem {
			log.Printf("[EXFILTRATION] SECURITY: Client/Subnet %s instantly blackholed for %d mins (Exfiltration Detected)", key.String(), banMins)
		}
		return false, true, currentBPS
	}

	return false, false, currentBPS
}

func sweepExfil() {
	now := time.Now().UnixNano()
	horizonNanos := now - int64(5*time.Minute)
	exfilFastBans.sweep(now)

	for _, shard := range exfilShards {
		shard.Lock()
		for k, bucket := range shard.buckets {
			if bucket.lastUpdate < horizonNanos && bucket.bannedUntil < now {
				delete(shard.buckets, k)
			}
		}
		shard.Unlock()
	}
}
