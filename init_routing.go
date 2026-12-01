/*
File:    init_routing.go
Version: 1.15.0
Last Updated: 01-Dec-2026 14:20 CET
Description:
  Parses client-based and domain-based routing rules into runtime lookup tables.

Changes:
  1.15.0 - [CRITICAL/FIX] Computed `domainRoutesMinLabels` and `domainRoutesMaxLabels`
           directly inside `initDomainRoutes` instead of `init_policy.go` to
           eliminate a boot-time data race during parallel `bootWg` initialization.
  1.14.0 - [OPTIMIZE/DEDUP] Wired `splitValidRouteKeys` and `parsePolicyActionCode`
           in `initClientRoutes`.
  1.13.0 - [OPTIMIZE/DEDUP] Replaced 14-way route insertion switch with unified
           `clientRoutes` (`clientRouteTable`).
  1.12.0 - [FIX] Enabled `[WARN]` logs when `logSystem` or `logRouting` is active.
  1.11.0 - [FEAT] Added `rkEDNSMAC` and `rkEDNSMACGlob` initialization bindings.
  1.10.0 - [FIX] Handled `rkInvalid` and normalized `path:` keys.
  1.9.0  - [FEAT] Added `rkECSIP` and `rkECSCIDR` initialization bindings.
  1.8.0  - [FIX] Case-insensitive `sni:` and `path:` prefix stripping.
  1.7.1  - [FIX] Removed duplicate definitions.
  1.7.0  - [FEAT] Added `port:` identifier initialization.
*/

package main

import (
	"log"
	"strings"
)

func initClientRoutes() {
	clientRoutes.reset()
	clientNameRoutes = make(map[string]ParsedRoute)

	processRoute := func(rawKey string, route RouteConfig) {
		pr := ParsedRoute{
			Upstream:     route.Upstream,
			ClientName:   route.ClientName,
			BypassLocal:  route.BypassLocal,
			BypassGlobal: route.BypassGlobal,
			Force:        route.Force,
			ForceAnd:     route.ForceAnd,
		}

		targetStr := route.Upstream
		if route.Rcode != "" {
			if code, ok := parsePolicyActionCode(route.Rcode); ok {
				pr.HasRcode, pr.Rcode = true, code
				targetStr = "RCODE:" + strings.ToUpper(strings.TrimSpace(route.Rcode))
			} else if logRouting || logSystem {
				log.Printf("[WARN] routes: unknown RCODE %q for %q — ignored", route.Rcode, rawKey)
			}
		}

		if pr.Upstream == "" && route.Group != "" && !pr.HasRcode {
			if grp, ok := cfg.Groups[route.Group]; ok {
				if grp.Upstream != "" {
					pr.Upstream = grp.Upstream
					targetStr = pr.Upstream
				}
				if !pr.BypassLocal {
					pr.BypassLocal = grp.BypassLocal
				}
			}
		}
		if targetStr == "" && !pr.HasRcode {
			targetStr = "default"
		}

		var propStr string
		if logRouting {
			var props []string
			if pr.BypassLocal {
				props = append(props, "bypass_local=true")
			}
			if pr.BypassGlobal {
				props = append(props, "bypass_global=true")
			}
			if pr.Force {
				props = append(props, "force=true")
			}
			if pr.ForceAnd {
				props = append(props, "force-and=true")
			}
			if len(props) > 0 {
				propStr = " (" + strings.Join(props, ", ") + ")"
			}
		}

		validKeys, ok := splitValidRouteKeys(rawKey, pr.ForceAnd, func(bad string) {
			if logRouting || logSystem {
				log.Printf("[WARN] routes: invalid route key %q — skipped", bad)
			}
		})
		if !ok {
			return
		}

		item := clientRouteItem{route: pr, force: pr.Force}
		if pr.ForceAnd && len(validKeys) > 1 {
			clientRoutes.addCompound(validKeys, item)
			if logRouting {
				log.Printf("[INIT] Compound Route (AND): %s -> %s%s", strings.Join(validKeys, " + "), targetStr, propStr)
			}
			return
		}

		for _, key := range validKeys {
			if kind, canon, added := clientRoutes.addKey(key, item); added {
				if kind == rkClientName {
					clientNameRoutes[strings.ToLower(key)] = pr
				}
				if logRouting {
					log.Printf("[INIT] %s Route: %s -> %s%s", routeKindLabel(kind), canon, targetStr, propStr)
				}
			}
		}
	}

	for rawKey, route := range cfg.Routes {
		processRoute(rawKey, route)
	}
	for filePath, route := range cfg.RoutesFiles {
		lines, err := readConfigListFile(filePath)
		if err != nil {
			if logRouting || logSystem {
				log.Printf("[WARN] routes_files: cannot read %q: %v", filePath, err)
			}
			continue
		}
		if logRouting {
			log.Printf("[INIT] Loaded %d route(s) from file: %s", len(lines), filePath)
		}
		for _, line := range lines {
			processRoute(line, route)
		}
	}

	clientRoutes.finalize()
	hasMACRoutes = len(clientRoutes.mac) > 0
	hasMACWildRoutes = len(clientRoutes.macWild) > 0
	hasClientNameRoutes = len(clientNameRoutes) > 0
}

func initDomainRoutes() {
	domainRoutes = make(map[string]domainRouteEntry, len(cfg.DomainRoutes))
	minR, maxR := 128, 1

	processDomainRoute := func(rawDomain string, dr DomainRouteConfig) {
		if dr.Upstream == "" {
			if logRouting || logSystem {
				log.Printf("[WARN] domain_routes: entry %q has no upstream — skipped", rawDomain)
			}
			return
		}
		for _, domain := range strings.Split(rawDomain, ",") {
			clean := lowerTrimDot(strings.TrimSpace(domain))
			if clean == "" {
				continue
			}
			domainRoutes[clean] = domainRouteEntry{upstream: dr.Upstream, bypassLocal: dr.BypassLocal}
			n := countDomainLabels(clean)
			minR, maxR = min(minR, n), max(maxR, n)
			if logRouting {
				suffix := ""
				if dr.BypassLocal {
					suffix = " (bypass_local=true)"
				}
				log.Printf("[INIT] Domain Route: *.%s -> %s%s", clean, dr.Upstream, suffix)
			}
		}
	}

	for rawDomain, dr := range cfg.DomainRoutes {
		processDomainRoute(rawDomain, dr)
	}
	for filePath, dr := range cfg.DomainRoutesFiles {
		lines, err := readConfigListFile(filePath)
		if err != nil {
			if logRouting || logSystem {
				log.Printf("[WARN] domain_routes_files: cannot read %q: %v", filePath, err)
			}
			continue
		}
		if logRouting {
			log.Printf("[INIT] Loaded %d domain route(s) from file: %s", len(lines), filePath)
		}
		for _, line := range lines {
			processDomainRoute(line, dr)
		}
	}

	storeLabelBounds(len(domainRoutes) == 0, minR, maxR, &domainRoutesMinLabels, &domainRoutesMaxLabels)
	hasDomainRoutes = len(domainRoutes) > 0
}
