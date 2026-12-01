/*
File:    parental_categories.go
Version: 3.5.0 (Split)
Last Updated: 01-Dec-2026 13:55 CET
Description:
  Category data management and hot-path lookups for the sdproxy parental
  subsystem.

Changes:
  3.5.0  - [FIX/PERF] Moved `minLabels` and `maxLabels` into `categoryData` so
           walk bounds swap atomically with `catMap.Store` (fixing a race window
           where concurrent queries used stale label bounds during reloads),
           replaced `catMapHolder` `atomic.Value` wrapper with typed
           `atomic.Pointer[categoryData]`, and extracted `storeCategoryData`.
  3.4.0  - [OPTIMIZE/DEDUP] Deduplicated IP/CIDR lookup inside `categoryOf`,
           wired `addrMatchesIPVersion`, and simplified `loadCatCache`.
  3.3.0  - [SECURITY/FIX] Enforced `cfg.Server.FilterIPs` and `ipVersionSupport`
           when restoring `data.IPs` and `data.CIDRs` in `loadCatCache`.
  3.2.0  - [FIX] Enabled cache warning and parse error logs when `logSystem` or
           `logParental` is active.
  3.1.0  - [FIX] Switched `loadCatCache` to `loadGobInto` and `catMapHolder`.
  3.0.0  - [TIER 2] Binary cache load/save moved onto shared gob helpers.
  2.12.0 - [LOGGING/FIX] `.bin` decode errors bound to `logParental`.
  2.11.0 - [PERF] Persistent cache migrated from JSON to gob.
*/

package main

import (
	"cmp"
	"encoding/json"
	"log"
	"maps"
	"net/netip"
	"os"
	"path/filepath"
	"slices"
	"sort"
	"strings"
	"sync/atomic"
)

type wildcardCatEntry struct {
	Pattern string `json:"pattern"`
	Cat     string `json:"cat"`
}

type compiledWildcard struct {
	pattern    string
	cat        string
	minLen     int
	literalLen int
	prefix     string
	suffix     string
}

type cidrCatEntry struct {
	prefix netip.Prefix
	cat    string
}

type categoryData struct {
	apex             map[string]string
	compiledPatterns []compiledWildcard
	ips              map[netip.Addr]string
	cidrs            []cidrCatEntry
	minLabels        int
	maxLabels        int
}

var catMap atomic.Pointer[categoryData]

func isWildcard(s string) bool {
	return strings.ContainsAny(s, "*?")
}

func matchGlob(p, s string) bool {
	starP, starS := -1, 0
	pi, si := 0, 0
	for si < len(s) {
		switch {
		case pi < len(p) && p[pi] == '*':
			starP, starS = pi, si
			pi++
		case pi < len(p) && (p[pi] == '?' || p[pi] == s[si]):
			pi++
			si++
		case starP >= 0:
			starS++
			si = starS
			pi = starP + 1
		default:
			return false
		}
	}
	for pi < len(p) && p[pi] == '*' {
		pi++
	}
	return pi == len(p)
}

func CompileWildcards(raw []wildcardCatEntry) []compiledWildcard {
	compiled := make([]compiledWildcard, len(raw))
	for i, r := range raw {
		stars := strings.Count(r.Pattern, "*")
		qs := strings.Count(r.Pattern, "?")

		cw := compiledWildcard{
			pattern:    r.Pattern,
			cat:        r.Cat,
			minLen:     len(r.Pattern) - stars,
			literalLen: len(r.Pattern) - stars - qs,
		}

		if firstWild := strings.IndexAny(r.Pattern, "*?"); firstWild < 0 {
			cw.prefix, cw.suffix = r.Pattern, r.Pattern
		} else {
			cw.prefix = r.Pattern[:firstWild]
			cw.suffix = r.Pattern[strings.LastIndexAny(r.Pattern, "*?")+1:]
		}
		compiled[i] = cw
	}

	slices.SortFunc(compiled, func(a, b compiledWildcard) int {
		if c := cmp.Compare(b.literalLen, a.literalLen); c != 0 {
			return c
		}
		return strings.Compare(a.pattern, b.pattern)
	})
	return compiled
}

func storeCategoryData(apex map[string]string, patterns []wildcardCatEntry, ips map[netip.Addr]string, cidrs []cidrCatEntry) {
	if len(cidrs) > 1 {
		sort.SliceStable(cidrs, func(i, j int) bool {
			return cidrs[i].prefix.Bits() > cidrs[j].prefix.Bits()
		})
	}

	minL, maxL := 1, 128
	if len(apex) > 0 {
		minL, maxL = 128, 1
		for k := range apex {
			n := countDomainLabels(k)
			minL, maxL = min(minL, n), max(maxL, n)
		}
	}

	catMap.Store(&categoryData{
		apex:             apex,
		compiledPatterns: CompileWildcards(patterns),
		ips:              ips,
		cidrs:            cidrs,
		minLabels:        minL,
		maxLabels:        maxL,
	})
	catMapInitialized.Store(true)

	if len(apex) > 0 && logParental {
		log.Printf("[PARENTAL] Category walk bounds: [%d..%d] labels (%d apex entries)",
			minL, maxL, len(apex))
	}
}

func categoryOf(qname string, targetAddr netip.Addr) (string, string) {
	data := catMap.Load()
	if data == nil {
		return "", ""
	}

	lookupIP := func(ip netip.Addr) (string, string) {
		ip = ip.Unmap()
		if cat, ok := data.ips[ip]; ok {
			return cat, ip.String()
		}
		for _, c := range data.cidrs {
			if c.prefix.Contains(ip) {
				return c.cat, c.prefix.String()
			}
		}
		return "", ""
	}

	if targetAddr.IsValid() {
		if cat, match := lookupIP(targetAddr); cat != "" {
			return cat, match
		}
	}
	if qname == "" {
		return "", ""
	}

	if (qname[0] >= '0' && qname[0] <= '9') || qname[0] == ':' {
		if ip, err := netip.ParseAddr(qname); err == nil {
			return lookupIP(ip)
		}
	}

	for _, e := range data.compiledPatterns {
		if len(qname) < e.minLen || !strings.HasPrefix(qname, e.prefix) || !strings.HasSuffix(qname, e.suffix) {
			continue
		}
		if matchGlob(e.pattern, qname) {
			return e.cat, e.pattern
		}
	}

	if len(data.apex) == 0 {
		return "", ""
	}

	labels := countDomainLabels(qname)
	ceiling := min(data.maxLabels, labels)
	search := qname
	for labels > ceiling {
		idx := strings.IndexByte(search, '.')
		if idx < 0 {
			break
		}
		search = search[idx+1:]
		labels--
	}
	floor := data.minLabels
	for {
		if cat, ok := data.apex[search]; ok {
			return cat, search
		}
		idx := strings.IndexByte(search, '.')
		if idx < 0 || labels <= floor {
			break
		}
		search = search[idx+1:]
		labels--
	}
	return "", ""
}

type catCacheData struct {
	Apex     map[string]string  `json:"apex"`
	Patterns []wildcardCatEntry `json:"patterns"`
	IPs      map[string]string  `json:"ips"`
	CIDRs    []cidrCatEntryStr  `json:"cidrs"`
}

type cidrCatEntryStr struct {
	Prefix string `json:"prefix"`
	Cat    string `json:"cat"`
}

func catBinPath() string {
	return filepath.Join(snapshotDir(), "parental-catcache.bin")
}

func loadCatCache() {
	var data catCacheData
	loadedBin := false

	if err := loadGobInto(catBinPath(), &data); err == nil {
		loadedBin = true
	} else if (logParental || logSystem) && !os.IsNotExist(err) {
		log.Printf("[PARENTAL] WARNING: binary cache unusable: %v — may be corrupt or from an older version", err)
	}

	if !loadedBin {
		b, err := os.ReadFile(filepath.Join(snapshotDir(), catCacheFile))
		if err != nil {
			return
		}
		if err := json.Unmarshal(b, &data); err != nil {
			var apex map[string]string
			if err := json.Unmarshal(b, &apex); err != nil {
				if logParental || logSystem {
					log.Printf("[PARENTAL] WARNING: Cat-cache parse error: %v", err)
				}
				return
			}
			data.Apex = apex
		}
	}

	patterns := data.Patterns
	if len(patterns) == 0 {
		for _, cat := range slices.Sorted(maps.Keys(cfg.Parental.Categories)) {
			for _, d := range cfg.Parental.Categories[cat].Add {
				if d = lowerTrimDot(d); isWildcard(d) {
					patterns = append(patterns, wildcardCatEntry{Pattern: d, Cat: cat})
				}
			}
		}
	}

	ips := make(map[netip.Addr]string)
	var cidrs []cidrCatEntry
	if cfg.Server.FilterIPs {
		for k, v := range data.IPs {
			if ip, err := netip.ParseAddr(k); err == nil && addrMatchesIPVersion(ip) {
				ips[ip.Unmap()] = v
			}
		}
		for _, c := range data.CIDRs {
			if prefix, err := ParsePrefixUnmapped(c.Prefix); err == nil && addrMatchesIPVersion(prefix.Addr()) {
				cidrs = append(cidrs, cidrCatEntry{prefix: prefix, cat: c.Cat})
			}
		}
	}

	storeCategoryData(data.Apex, patterns, ips, cidrs)

	if logParental {
		src := "JSON"
		if loadedBin {
			src = "Binary"
		}
		log.Printf("[PARENTAL] %s category cache loaded: %d apex, %d patterns, %d IPs, %d CIDRs",
			src, len(data.Apex), len(patterns), len(ips), len(cidrs))
	}
}

func saveCatCache(apex map[string]string, patterns []wildcardCatEntry, ips map[netip.Addr]string, cidrs []cidrCatEntry) {
	data := catCacheData{
		Apex:     apex,
		Patterns: patterns,
		IPs:      make(map[string]string, len(ips)),
		CIDRs:    make([]cidrCatEntryStr, len(cidrs)),
	}
	for k, v := range ips {
		data.IPs[k.String()] = v
	}
	for i, c := range cidrs {
		data.CIDRs[i] = cidrCatEntryStr{Prefix: c.prefix.String(), Cat: c.cat}
	}

	if err := saveGob(catBinPath(), data); err != nil {
		if logParental || logSystem {
			log.Printf("[PARENTAL] WARNING: failed to write category cache: %v", err)
		}
		return
	}
	_ = os.Remove(filepath.Join(snapshotDir(), catCacheFile))
}
