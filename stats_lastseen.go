/*
File:    stats_lastseen.go
Version: 1.3.0
Last Updated: 30-Nov-2026 15:06 CET
Description:
  Sharded per-client last-seen timestamp tracker for the Web UI client table.

Changes:
  1.3.0 - [OPTIMIZE/CLEANUP] Replaced map re-allocations in `Clear()` with
          `clear(sh.seen)`, standardized shard range loops, and trimmed verbose
          prose comments.
  1.2.0 - [PERF/FIX] Bounded 32-sample oldest-first shard eviction.
  1.1.0 - [DOC] Exported package-level `itoa64` helper.
*/

package main

import (
	"hash/maphash"
	"math"
	"sync"
	"sync/atomic"
	"time"
)

const (
	clientSeenShardCount  = 32
	clientSeenMaxEntries  = 8192
	clientSeenPerShardMax = clientSeenMaxEntries / clientSeenShardCount
	clientSeenMaxAge      = 30 * 24 * time.Hour
)

type clientSeenShard struct {
	mu   sync.RWMutex
	seen map[string]*atomic.Int64
}

type clientSeenTracker struct {
	seed   maphash.Seed
	shards [clientSeenShardCount]*clientSeenShard
}

func newClientSeenTracker() *clientSeenTracker {
	t := &clientSeenTracker{seed: maphash.MakeSeed()}
	for i := range t.shards {
		t.shards[i] = &clientSeenShard{
			seen: make(map[string]*atomic.Int64, clientSeenPerShardMax),
		}
	}
	return t
}

func (t *clientSeenTracker) getShard(key string) *clientSeenShard {
	return t.shards[maphash.String(t.seed, key)&(clientSeenShardCount-1)]
}

var statClientSeen = newClientSeenTracker()

func (t *clientSeenTracker) Touch(key string, unixSec int64) {
	if key == "" {
		return
	}
	sh := t.getShard(key)

	sh.mu.RLock()
	cell, ok := sh.seen[key]
	sh.mu.RUnlock()
	if ok {
		cell.Store(unixSec)
		return
	}

	sh.mu.Lock()
	if cell, ok := sh.seen[key]; ok {
		sh.mu.Unlock()
		cell.Store(unixSec)
		return
	}

	if len(sh.seen) >= clientSeenPerShardMax {
		var oldestKey string
		oldestTS := int64(math.MaxInt64)
		sampled := 0
		for k, v := range sh.seen {
			if ts := v.Load(); ts < oldestTS {
				oldestTS, oldestKey = ts, k
			}
			if sampled++; sampled >= 32 {
				break
			}
		}
		delete(sh.seen, oldestKey)
	}

	fresh := &atomic.Int64{}
	fresh.Store(unixSec)
	sh.seen[key] = fresh
	sh.mu.Unlock()
}

func TouchClientSeen(ip, mac string) {
	if !cfg.WebUI.Enabled {
		return
	}
	now := time.Now().Unix()
	if ip != "" {
		statClientSeen.Touch(ip, now)
	}
	if mac != "" {
		statClientSeen.Touch(mac, now)
	}
}

func (t *clientSeenTracker) Get(key string) int64 {
	if key == "" {
		return 0
	}
	sh := t.getShard(key)
	sh.mu.RLock()
	cell, ok := sh.seen[key]
	sh.mu.RUnlock()
	if !ok {
		return 0
	}
	return cell.Load()
}

func (t *clientSeenTracker) Snapshot() map[string]int64 {
	out := make(map[string]int64, clientSeenMaxEntries/4)
	for _, sh := range t.shards {
		sh.mu.RLock()
		for k, v := range sh.seen {
			out[k] = v.Load()
		}
		sh.mu.RUnlock()
	}
	return out
}

func (t *clientSeenTracker) Export() map[string]int64 { return t.Snapshot() }

func (t *clientSeenTracker) Import(data map[string]int64) {
	if len(data) == 0 {
		return
	}
	cutoff := time.Now().Add(-clientSeenMaxAge).Unix()
	for k, ts := range data {
		if k != "" && ts >= cutoff {
			t.Touch(k, ts)
		}
	}
}

func (t *clientSeenTracker) Prune(maxAge time.Duration) {
	cutoff := time.Now().Add(-maxAge).Unix()
	for _, sh := range t.shards {
		sh.mu.Lock()
		for k, v := range sh.seen {
			if v.Load() < cutoff {
				delete(sh.seen, k)
			}
		}
		sh.mu.Unlock()
	}
}

func (t *clientSeenTracker) Clear() {
	for _, sh := range t.shards {
		sh.mu.Lock()
		clear(sh.seen)
		sh.mu.Unlock()
	}
}

func fmtLastSeenAgo(ts int64) string {
	if ts <= 0 {
		return "never"
	}
	delta := max(time.Now().Unix()-ts, 0)
	switch {
	case delta < 60:
		return "just now"
	case delta < 3600:
		return fmtSeconds((delta/60)*60) + " ago"
	case delta < 86400:
		return fmtSeconds((delta/3600)*3600) + " ago"
	default:
		days := delta / 86400
		if days == 1 {
			return "1 day ago"
		}
		return itoa64(days) + " days ago"
	}
}

func itoa64(v int64) string {
	if v == 0 {
		return "0"
	}
	var buf [20]byte
	i := len(buf)
	for v > 0 {
		i--
		buf[i] = byte('0' + v%10)
		v /= 10
	}
	return string(buf[i:])
}
