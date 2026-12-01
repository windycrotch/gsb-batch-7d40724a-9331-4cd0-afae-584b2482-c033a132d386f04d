/*
File:    init_upstreams.go
Version: 1.10.0
Last Updated: 01-Dec-2026 13:35 CET
Description:
  Parses upstream definitions and builds group strategies for sdproxy.
  Handles bootstrap resolution and ECH/ALPN discovery for outbound encrypted DNS.

Changes:
  1.10.0 - [OPTIMIZE/DEDUP] Replaced manual pointer-override branches with
           `boolOr` and `max`, and pre-sized endpoint slices/maps.
  1.9.0  - [FEAT] Propagated `DoH3FallbackThreshold` into `Upstream` and `UpstreamGroup`.
  1.8.0  - [SECURITY/FEAT] Propagated `DNS0x20`, `DNSCookies`, and `RequireDNSSECAD`.
  1.7.0  - [PERF/SECURITY] Bounded concurrent upstream bootstrap/DDR goroutines
           with `upstreamInitSem`.
  1.6.0  - [FEAT] Propagated `cfg.Server.MaxSecureUpstreams` into `UpstreamGroup`.
  1.5.0  - [CLEANUP] Pruned obsolete `hasClientNameUpstream` assignment.
  1.4.0  - [PERF] Parallelized upstream parsing and DDR execution via `sync.WaitGroup`.
  1.3.0  - [SECURITY/FIX] Asserted `HasClientName` bounds during group instantiation.
*/

package main

import (
	"log"
	"net"
	"strings"
	"sync"
)

const maxConcurrentUpstreamInit = 16

func initUpstreams() {
	routeUpstreams = make(map[string]*UpstreamGroup, len(cfg.Upstreams))

	globalStrategy := cfg.Server.UpstreamSelection
	if globalStrategy == "" {
		globalStrategy = "stagger"
	}
	maxSecureUpstreams := cfg.Server.MaxSecureUpstreams
	if maxSecureUpstreams <= 0 {
		maxSecureUpstreams = 5
	}

	upstreamInitSem := make(chan struct{}, maxConcurrentUpstreamInit)

	var wg sync.WaitGroup
	var mu sync.Mutex

	for groupName, ugc := range cfg.Upstreams {
		wg.Add(1)
		go func(gName string, gConf UpstreamGroupConfig) {
			defer wg.Done()

			grpECSAction := strings.ToLower(gConf.ECS.Action)
			if grpECSAction == "" {
				grpECSAction = cfg.Server.ECS.Action
			}
			grpECSV4 := gConf.ECS.IPv4Mask
			if grpECSV4 <= 0 || grpECSV4 > 32 {
				grpECSV4 = cfg.Server.ECS.IPv4Mask
			}
			grpECSV6 := gConf.ECS.IPv6Mask
			if grpECSV6 <= 0 || grpECSV6 > 128 {
				grpECSV6 = cfg.Server.ECS.IPv6Mask
			}

			grpDNS0x20 := boolOr(gConf.DNS0x20, cfg.Server.DNS0x20)
			grpDNSCookies := boolOr(gConf.DNSCookies, cfg.Server.DNSCookies)
			grpRequireAD := boolOr(gConf.RequireDNSSECAD, cfg.Server.RequireDNSSECAD)
			grpDoH3Thresh := cfg.Server.DoH3FallbackThreshold
			if gConf.DoH3FallbackThreshold != nil {
				grpDoH3Thresh = *gConf.DoH3FallbackThreshold
			}
			grpDoH3Thresh = max(grpDoH3Thresh, 0)

			var serverWg sync.WaitGroup
			parsedServers := make([]*Upstream, len(gConf.Servers))

			for i, rawURL := range gConf.Servers {
				serverWg.Add(1)
				go func(idx int, url string) {
					defer serverWg.Done()

					upstreamInitSem <- struct{}{}
					defer func() { <-upstreamInitSem }()

					u, err := ParseUpstream(url, globalBootstrapServers)
					if err != nil {
						if logSystem {
							log.Printf("[WARN] Failed to parse upstream %q in group %q: %v", url, gName, err)
						}
						return
					}
					u.ECSAction, u.ECSV4Mask, u.ECSV6Mask = grpECSAction, grpECSV4, grpECSV6
					u.DNS0x20 = grpDNS0x20
					u.DNSCookies = grpDNSCookies
					u.RequireDNSSECAD = grpRequireAD
					u.DoH3FallbackThreshold = int32(grpDoH3Thresh)
					parsedServers[idx] = u
				}(i, rawURL)
			}
			serverWg.Wait()

			ups := make([]*Upstream, 0, len(parsedServers))
			uniqueEndpoints := make(map[string]struct{}, len(parsedServers))
			hasGrpClientName := false

			for i, u := range parsedServers {
				if u == nil {
					continue
				}
				ups = append(ups, u)
				if strings.Contains(gConf.Servers[i], "{client-name}") {
					hasGrpClientName = true
				}
				for _, ip := range u.BootstrapIPs {
					uniqueEndpoints[ip] = struct{}{}
				}
				for _, dialAddr := range u.dialAddrs {
					if host, _, err := net.SplitHostPort(dialAddr); err == nil {
						uniqueEndpoints[host] = struct{}{}
					} else {
						uniqueEndpoints[dialAddr] = struct{}{}
					}
				}
			}

			strategy := strings.ToLower(gConf.Strategy)
			if strategy == "" {
				strategy = globalStrategy
			}
			if len(uniqueEndpoints) <= 1 && strategy != "stagger" {
				strategy = "stagger"
			}
			pref := strings.ToLower(gConf.Preference)
			if pref == "" {
				pref = "fastest"
			}
			mode := strings.ToLower(gConf.Mode)
			if mode == "" {
				mode = "loose"
			}

			mu.Lock()
			routeUpstreams[gName] = &UpstreamGroup{
				Name:                  gName,
				Strategy:              strategy,
				Preference:            pref,
				Mode:                  mode,
				IgnoreQnameLabels:     gConf.IgnoreQnameLabels,
				DNS0x20:               grpDNS0x20,
				DNSCookies:            grpDNSCookies,
				RequireDNSSECAD:       grpRequireAD,
				DoH3FallbackThreshold: grpDoH3Thresh,
				ECSAction:             grpECSAction,
				ECSV4Mask:             grpECSV4,
				ECSV6Mask:             grpECSV6,
				HasClientName:         hasGrpClientName,
				MaxSecureUpstreams:    maxSecureUpstreams,
				Servers:               ups,
			}
			if logSystem {
				log.Printf("[INIT] Upstream group %q: %d server(s), strategy: %s (pref: %s, mode: %s, ignore_labels: %v, ecs: %s, isolated_cache: %v, max_secure_upstreams: %d, 0x20: %v, cookies: %v, require_ad: %v, doh3_fallback_threshold: %d)",
					gName, len(ups), strategy, pref, mode, gConf.IgnoreQnameLabels, grpECSAction, hasGrpClientName, maxSecureUpstreams, grpDNS0x20, grpDNSCookies, grpRequireAD, grpDoH3Thresh)
			}
			mu.Unlock()
		}(groupName, ugc)
	}

	wg.Wait()
}
