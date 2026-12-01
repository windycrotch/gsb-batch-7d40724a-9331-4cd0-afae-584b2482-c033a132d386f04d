/*
File:    process_leak.go
Version: 1.10.0
Last Updated: 30-Nov-2026 14:46 CET
Description:
  Search-domain leak prevention (recent-blocks ring per client IP) for sdproxy.

Changes:
  1.10.0 - [OPTIMIZE/DEDUP] Extracted `(c *clientRecentBlocks) newestTS()` and
           wired shared `startTicker` in `InitRecentBlocks`.
  1.9.0  - [SECURITY/FIX] Guarded against backward NTP wall-clock jumps and
           enforced `rbMaxPerShard` fallback eviction under lock contention.
  1.8.0  - [SECURITY/FIX] Replaced `math.MaxInt64` with relative timestamp horizon.
  1.7.2  - [SECURITY/FIX] Sampled temporal eviction in `recordRecentBlock`.
  1.7.1  - [FIX] Adjusted `TryLock` evaluation loops.
*/

package main

import (
	"hash/maphash"
	"log"
	"net/netip"
	"strings"
	"sync"
	"time"
)

const (
	rbShardCount  = 32
	rbMaxPerShard = 512
)

var (
	rbShards   [rbShardCount]*rbShard
	rbHashSeed maphash.Seed
)

func init() {
	rbHashSeed = maphash.MakeSeed()
	for i := range rbShards {
		rbShards[i] = &rbShard{clients: make(map[netip.Addr]*clientRecentBlocks)}
	}
}

func InitRecentBlocks() {
	if !searchDomainLeakPrevention {
		if logSystem {
			log.Println("[LEAK] Search-domain leak prevention disabled — recent-blocks tracker inactive.")
		}
		return
	}
	if logSystem {
		log.Printf("[LEAK] Search-domain leak prevention active (tracker bound: %d shards × %d clients).",
			rbShardCount, rbMaxPerShard)
	}
	startTicker(10*time.Minute, pruneRecentBlocks)
}

type rbShard struct {
	sync.RWMutex
	clients map[netip.Addr]*clientRecentBlocks
}

type recentBlock struct {
	domain string
	reason string
	ts     int64
}

type clientRecentBlocks struct {
	sync.Mutex
	blocks [4]recentBlock
	idx    int
}

func (c *clientRecentBlocks) newestTS() int64 {
	var newest int64
	for _, b := range c.blocks {
		newest = max(newest, b.ts)
	}
	return newest
}

func getRBShard(key netip.Addr) *rbShard {
	b := key.As16()
	return rbShards[maphash.Bytes(rbHashSeed, b[:])&(rbShardCount-1)]
}

func recordRecentBlock(ipStr, domain, reason string) {
	if ipStr == "" || domain == "" {
		return
	}
	addr, err := netip.ParseAddr(ipStr)
	if err != nil {
		return
	}
	addr = addr.Unmap()

	shard := getRBShard(addr)
	shard.RLock()
	c, exists := shard.clients[addr]
	shard.RUnlock()

	if !exists {
		shard.Lock()
		c, exists = shard.clients[addr]
		if !exists {
			if len(shard.clients) >= rbMaxPerShard {
				var (
					oldestKey, fallbackKey netip.Addr
					hasOldest, hasFallback bool
					sampled                int
				)
				oldestTS := time.Now().UnixNano() + int64(365*24*time.Hour)

				for k, cRef := range shard.clients {
					if !hasFallback {
						fallbackKey, hasFallback = k, true
					}
					if cRef.TryLock() {
						newest := cRef.newestTS()
						cRef.Unlock()
						if !hasOldest || newest < oldestTS {
							oldestTS, oldestKey, hasOldest = newest, k, true
						}
						if sampled++; sampled >= 32 {
							break
						}
					}
				}
				if hasOldest && oldestKey.IsValid() {
					delete(shard.clients, oldestKey)
				} else if hasFallback {
					delete(shard.clients, fallbackKey)
				}
			}

			c = &clientRecentBlocks{}
			shard.clients[addr] = c
		}
		shard.Unlock()
	}

	c.Lock()
	c.blocks[c.idx] = recentBlock{domain: domain, reason: reason, ts: time.Now().UnixNano()}
	c.idx = (c.idx + 1) % 4
	c.Unlock()
}

func checkRecentBlockAppend(addr netip.Addr, qname string) (string, string) {
	if !addr.IsValid() || qname == "" {
		return "", ""
	}
	shard := getRBShard(addr)
	shard.RLock()
	c, exists := shard.clients[addr]
	shard.RUnlock()
	if !exists {
		return "", ""
	}

	now := time.Now().UnixNano()
	c.Lock()
	defer c.Unlock()

	for _, b := range c.blocks {
		if b.ts == 0 || now < b.ts || now-b.ts > 2e9 {
			continue
		}
		if len(qname) > len(b.domain)+1 && strings.HasPrefix(qname, b.domain+".") {
			return b.domain, b.reason
		}
	}
	return "", ""
}

func pruneRecentBlocks() {
	const staleAfter = int64(10 * time.Minute)
	now := time.Now().UnixNano()

	for _, shard := range rbShards {
		shard.Lock()
		for ip, c := range shard.clients {
			c.Lock()
			newest := c.newestTS()
			c.Unlock()
			if newest == 0 || now < newest || now-newest > staleAfter {
				delete(shard.clients, ip)
			}
		}
		shard.Unlock()
	}
}
