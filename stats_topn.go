/*
File:    stats_topn.go
Version: 1.10.0
Last Updated: 30-Nov-2026 15:06 CET
Description:
  Sharded hourly Top-N frequency trackers and telemetry helpers for sdproxy.

Changes:
  1.10.0 - [OPTIMIZE/CLEANUP] Switched `TopN` sorting to `slices.SortFunc`,
           replaced map re-allocations in `Clear()` with `clear()`, replaced
           `strings.SplitN` with zero-slice `strings.Cut` in `Import()`, and
           trimmed verbose comments.
  1.9.0  - [PERF] Hoisted `time.Now().Unix()` outside shard mutex locks.
  1.8.0  - [PERF] Skipped `recordRecentBlock` when `searchDomainLeakPrevention` is off.
  1.7.0  - [REFACTOR] Standardized RCODE formatting via `RcodeStr`.
  1.6.0  - [REFACTOR] Added `RecordBlockEvent` combining Top-N and leak tracking.
  1.5.0  - [PERF/FIX] Raised `topMaxSize` ceiling to 50000.
*/

package main

import (
	"cmp"
	"hash/maphash"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"
)

const (
	topMaxSize    = 50000
	topShardCount = 32
)

type TopEntry struct {
	Name  string `json:"name"`
	Count int64  `json:"count"`
	Hint  string `json:"hint,omitempty"`
}

type trackKey struct {
	id   string
	hint string
}

type topTrackerShard struct {
	mu         sync.Mutex
	hourlyHits map[int64]map[trackKey]int64
}

type topTracker struct {
	seed   maphash.Seed
	shards [topShardCount]*topTrackerShard
}

func newTopTracker() *topTracker {
	t := &topTracker{seed: maphash.MakeSeed()}
	for i := range t.shards {
		t.shards[i] = &topTrackerShard{
			hourlyHits: make(map[int64]map[trackKey]int64),
		}
	}
	return t
}

func (t *topTracker) getShard(id string) *topTrackerShard {
	return t.shards[maphash.String(t.seed, id)&(topShardCount-1)]
}

func (t *topTracker) Add(id, hint string) {
	ep := time.Now().Unix() / 3600

	shard := t.getShard(id)
	shard.mu.Lock()
	defer shard.mu.Unlock()

	bucket, ok := shard.hourlyHits[ep]
	if !ok {
		bucket = make(map[trackKey]int64)
		shard.hourlyHits[ep] = bucket
	}

	k := trackKey{id: id, hint: hint}
	if _, exists := bucket[k]; !exists && len(bucket) >= (topMaxSize/topShardCount) {
		return
	}
	bucket[k]++
}

func (t *topTracker) TopN(n int) []TopEntry {
	minHour := (time.Now().Unix() / 3600) - int64(retentionHours()) + 1
	totals := make(map[trackKey]int64)

	for _, shard := range t.shards {
		shard.mu.Lock()
		for ep, bucket := range shard.hourlyHits {
			if ep >= minHour {
				for k, v := range bucket {
					totals[k] += v
				}
			}
		}
		shard.mu.Unlock()
	}

	out := make([]TopEntry, 0, len(totals))
	for k, v := range totals {
		out = append(out, TopEntry{Name: k.id, Count: v, Hint: k.hint})
	}
	slices.SortFunc(out, func(a, b TopEntry) int { return cmp.Compare(b.Count, a.Count) })
	return out[:min(n, len(out))]
}

func (t *topTracker) Prune(rh int) {
	minHour := (time.Now().Unix() / 3600) - int64(rh) + 1
	for _, shard := range t.shards {
		shard.mu.Lock()
		for ep := range shard.hourlyHits {
			if ep < minHour {
				delete(shard.hourlyHits, ep)
			}
		}
		shard.mu.Unlock()
	}
}

func (t *topTracker) Clear() {
	for _, shard := range t.shards {
		shard.mu.Lock()
		clear(shard.hourlyHits)
		shard.mu.Unlock()
	}
}

func (t *topTracker) Export() map[string]map[string]int64 {
	res := make(map[string]map[string]int64)
	for _, shard := range t.shards {
		shard.mu.Lock()
		for ep, bucket := range shard.hourlyHits {
			strEp := strconv.FormatInt(ep, 10)
			b := res[strEp]
			if b == nil {
				b = make(map[string]int64, len(bucket))
				res[strEp] = b
			}
			for k, v := range bucket {
				b[k.id+"\x00"+k.hint] = v
			}
		}
		shard.mu.Unlock()
	}
	return res
}

func (t *topTracker) Import(data map[string]map[string]int64) {
	t.Clear()
	for strEp, bucket := range data {
		ep, err := strconv.ParseInt(strEp, 10, 64)
		if err != nil {
			continue
		}
		for strKey, v := range bucket {
			delim := "\x00"
			if !strings.Contains(strKey, "\x00") && strings.Contains(strKey, "|") {
				delim = "|"
			}
			id, hint, _ := strings.Cut(strKey, delim)

			shard := t.getShard(id)
			shard.mu.Lock()
			b, ok := shard.hourlyHits[ep]
			if !ok {
				b = make(map[trackKey]int64)
				shard.hourlyHits[ep] = b
			}
			b[trackKey{id: id, hint: hint}] += v
			shard.mu.Unlock()
		}
	}
}

var (
	statTopDomains       = newTopTracker()
	statTopBlocked       = newTopTracker()
	statTopTalkers       = newTopTracker()
	statTopFilteredIPs   = newTopTracker()
	statTopCategories    = newTopTracker()
	statTopTLDs          = newTopTracker()
	statTopVendors       = newTopTracker()
	statTopGroups        = newTopTracker()
	statTopBlockReasons  = newTopTracker()
	statTopUpstreams     = newTopTracker()
	statTopUpstreamHosts = newTopTracker()
	statTopReturnCodes   = newTopTracker()
	statTopNXDomain      = newTopTracker()
)

func IncrDomain(domain string) {
	if !cfg.WebUI.Enabled || domain == "" {
		return
	}
	statTopDomains.Add(domain, "")

	eTLDPlusOne, eTLD := extractETLDPlusOne(domain)
	tld := eTLD
	if idx := strings.LastIndexByte(eTLD, '.'); idx >= 0 {
		tld = eTLD[idx+1:]
	}
	displayTLD := eTLD
	if !strings.HasPrefix(displayTLD, ".") {
		displayTLD = "." + displayTLD
	}
	statTopTLDs.Add(displayTLD, getTLDHint(tld))

	if vendor := getVendor(eTLDPlusOne); vendor != "" {
		statTopVendors.Add(vendor, "")
	}
}

func IncrBlockedDomain(domain, reason string) {
	if !cfg.WebUI.Enabled {
		return
	}
	statTopBlocked.Add(domain, reason)
	if reason != "" {
		statTopBlockReasons.Add(reason, "")
	}
}

func RecordBlockEvent(clientIP, domain, reason string) {
	IncrBlockedDomain(domain, reason)
	if searchDomainLeakPrevention {
		recordRecentBlock(clientIP, domain, reason)
	}
}

func IncrTalker(ip, name string) {
	if cfg.WebUI.Enabled && ip != "" {
		statTopTalkers.Add(ip, name)
	}
}

func IncrFilteredIP(ip, reason string) {
	if cfg.WebUI.Enabled {
		statTopFilteredIPs.Add(ip, reason)
	}
}

func IncrCategory(cat string) {
	if !cfg.WebUI.Enabled {
		return
	}
	if cat == "" {
		cat = "unknown"
	}
	statTopCategories.Add(cat, "")
}

func IncrGroup(group string) {
	if cfg.WebUI.Enabled && group != "" {
		statTopGroups.Add(group, "")
	}
}

func IncrUpstream(upstream string) {
	if cfg.WebUI.Enabled && upstream != "" {
		statTopUpstreams.Add(upstream, "")
	}
}

func IncrUpstreamHost(host string) {
	if cfg.WebUI.Enabled && host != "" {
		statTopUpstreamHosts.Add(host, "")
	}
}

func IncrReturnCode(rcode int, isNullIP bool) {
	if !cfg.WebUI.Enabled {
		return
	}
	if isNullIP {
		statTopReturnCodes.Add("NULL-IP", "")
		return
	}
	statTopReturnCodes.Add(RcodeStr(rcode), "")
}

func IncrNXDomain(domain string) {
	if cfg.WebUI.Enabled && domain != "" {
		statTopNXDomain.Add(domain, "")
	}
}
