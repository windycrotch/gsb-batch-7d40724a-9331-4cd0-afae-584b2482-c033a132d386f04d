/*
File:    cache_ui.go
Version: 1.4.0 (Split)
Last Updated: 01-Dec-2026 13:06 CET
Description:
  Web UI API structures and introspection routines for the sdproxy cache.

Changes:
  1.4.0 - [PERF/CLEANUP] Pre-allocated `dumps` slice, reused a single
          `strings.Builder` for answer formatting instead of per-entry `[]string`
          allocations, removed dead `"passed-ecs"` branch, and guarded nil shards.
  1.3.0 - [FEAT/FIX] Rendered `routeLocalTag` as `"local"`, used `fullMsgRcode`
          for Extended RCODEs, and appended `[DO]`, `[CD]`, and `[RD=0]` flags.
  1.2.0 - [FIX] Included infinite-stale upstream entries in `DumpCache()` and
          replaced `dns.TypeToString` with `qtypeName`.
  1.1.0 - [PERF] Removed unnecessary deep-copies of immutable cache byte slices.
  1.0.0 - Initial extraction mapping structural introspection arrays.
*/

package main

import (
	"fmt"
	"strings"
	"time"

	"github.com/miekg/dns"
)

func CacheEntryCount() int {
	if !cfg.Cache.Enabled {
		return 0
	}
	n := 0
	for _, s := range shards {
		if s == nil {
			continue
		}
		s.RLock()
		n += len(s.items)
		s.RUnlock()
	}
	return n
}

type CacheEntryDump struct {
	QName    string `json:"qname"`
	QType    string `json:"qtype"`
	Route    string `json:"upstream_group"`
	Response string `json:"response"`
	Hits     uint32 `json:"hits"`
	CachedAt string `json:"timestamp"`
	TimeLeft string `json:"time_left"`
}

func DumpCache() []CacheEntryDump {
	if !cfg.Cache.Enabled {
		return nil
	}

	now := time.Now().UnixNano()

	type snapshot struct {
		Key    DNSCacheKey
		Item   *cacheItem
		Packed []byte
		Hits   uint32
	}
	var snaps []snapshot

	for _, shard := range shards {
		if shard == nil {
			continue
		}
		shard.RLock()
		for k, v := range shard.items {
			if isEntryDead(v, now) {
				continue
			}
			if p := v.packed.Load(); p != nil {
				snaps = append(snaps, snapshot{
					Key:    k,
					Item:   v,
					Packed: *p,
					Hits:   v.hits.Load(),
				})
			}
		}
		shard.RUnlock()
	}

	dumps := make([]CacheEntryDump, 0, len(snaps))
	msg := new(dns.Msg)
	var ansBuf strings.Builder

	for _, s := range snaps {
		*msg = dns.Msg{}
		if err := msg.Unpack(s.Packed); err != nil {
			continue
		}

		var textValue string
		if len(msg.Answer) > 0 {
			ansBuf.Reset()
			for i, rr := range msg.Answer {
				if i > 0 {
					ansBuf.WriteByte('\n')
				}
				ansBuf.WriteString(strings.ReplaceAll(rr.String(), "\t", " "))
			}
			textValue = ansBuf.String()
		} else if effRcode := fullMsgRcode(msg); effRcode != dns.RcodeSuccess {
			textValue = RcodeStr(effRcode)
		} else {
			textValue = "NODATA"
		}

		timeLeftSec := (s.Item.expireNano - now) / int64(time.Second)
		timeLeft := fmt.Sprintf("%ds", timeLeftSec)
		if timeLeftSec < 0 {
			timeLeft = fmt.Sprintf("Expired (%ds)", timeLeftSec)
		}

		var route string
		switch s.Item.routeName {
		case "":
			route = "synthetic"
		case routeLocalTag:
			route = "local"
		default:
			route = s.Item.routeName
		}

		if s.Key.ClientName != "" {
			route += " [" + s.Key.ClientName + "]"
		}
		if s.Key.ECS != "" {
			route += " [ECS: " + s.Key.ECS + "]"
		}
		if s.Key.DoBit {
			route += " [DO]"
		}
		if s.Key.CdBit {
			route += " [CD]"
		}
		if !s.Key.RecursionDesired {
			route += " [RD=0]"
		}

		dumps = append(dumps, CacheEntryDump{
			QName:    s.Key.Name,
			QType:    qtypeName(s.Key.Qtype),
			Route:    route,
			Response: textValue,
			Hits:     s.Hits,
			CachedAt: time.Unix(0, s.Item.cachedAtNano).Format("2006-01-02 15:04:05"),
			TimeLeft: timeLeft,
		})
	}

	return dumps
}
