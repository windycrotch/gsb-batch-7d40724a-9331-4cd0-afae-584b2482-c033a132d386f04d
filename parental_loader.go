/*
File:    parental_loader.go
Version: 2.7.0 (Split)
Last Updated: 01-Dec-2026 13:55 CET
Description:
  Data orchestration, HTTP loading, and caching for parental categories.

Changes:
  2.7.0  - [FIX/OPTIMIZE] serialized `loadAllCategoryLists` with `catLoadMu`,
           included active `catNames` and `cfg.Server.FilterIPs` in
           `computeConfigHash` (fixing missed rebuilds when group budget
           categories or `filter_ips` change across restarts), extracted
           `useCachedURL`, wired `boolOr` and `storeCategoryData`, and halved
           dedup-logging map allocations.
  2.6.0  - [OPTIMIZE/DEDUP] Wired `loadJSONFile`, `saveJSONAtomic`,
           `sha256ShortHex`, `newCondGetRequest`, `writeLinesAtomic`, and
           `addrMatchesIPVersion`.
  2.5.0  - [CLEANUP] Moved `isSourceURL` here from `parental_parser.go`.
  2.4.0  - [FIX] Enabled error and warning logs when `logSystem` or `logParental`
           is active.
  2.3.0  - [SECURITY/FIX] Checked `sc.Err()` in `loadURLCache` and removed dead
           `cidrsCount` helper.
  2.2.0  - [SECURITY/FIX] Saved `parental-catmeta.json` on `304 Not Modified`
           and cleared stale `HTTPMeta` entries when local cache is missing.
  2.1.0  - [SECURITY/FIX] Aborted saving partial blocklists when `scanErr != nil`.
  2.0.0  - [TIER 2] Meta and URL cache writes moved onto shared atomic helpers.
*/

package main

import (
	"bufio"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"net/netip"
	"os"
	"path/filepath"
	"slices"
	"sort"
	"strings"
	"sync"
	"time"
)

const (
	catCacheFile = "parental-catcache.json"
	catMetaFile  = "parental-catmeta.json"

	catMaxListBytes = 50 * 1024 * 1024
	catFreshnessTTL = 3 * 3600
)

type catListHeaders struct {
	LastModified string `json:"last_modified"`
	ETag         string `json:"etag"`
	LastFetch    int64  `json:"last_fetch"`
}

type catMetaState struct {
	ConfigHash string                    `json:"config_hash"`
	HTTPMeta   map[string]catListHeaders `json:"http_meta"`
	FileMeta   map[string]int64          `json:"file_meta"`
}

var catLoadMu sync.Mutex

func isSourceURL(s string) bool {
	return strings.HasPrefix(s, "http://") || strings.HasPrefix(s, "https://")
}

func loadCategoryMeta() catMetaState {
	var meta catMetaState
	_ = loadJSONFile(filepath.Join(snapshotDir(), catMetaFile), &meta)
	if meta.HTTPMeta == nil {
		meta.HTTPMeta = make(map[string]catListHeaders)
	}
	if meta.FileMeta == nil {
		meta.FileMeta = make(map[string]int64)
	}
	return meta
}

func saveCategoryMeta(meta catMetaState) {
	path := filepath.Join(snapshotDir(), catMetaFile)
	if err := saveJSONAtomic(path, meta); err != nil && (logParental || logSystem) {
		log.Printf("[PARENTAL] WARNING: failed to persist category meta: %v", err)
	}
}

func computeConfigHash(activeCats []string) string {
	b, _ := json.Marshal(struct {
		ActiveCats   []string
		Categories   map[string]CategoryConfig
		Consol       *bool
		SynthParents *bool
		RemoveSub    *bool
		StripLabels  *bool
		ParentThresh int
		HomogPct     int
		FilterIPs    bool
		IPVersion    string
	}{
		ActiveCats:   activeCats,
		Categories:   cfg.Parental.Categories,
		Consol:       cfg.Parental.Consolidation,
		SynthParents: cfg.Parental.SynthesiseParents,
		RemoveSub:    cfg.Parental.RemoveRedundantSubdomains,
		StripLabels:  cfg.Parental.StripServiceLabels,
		ParentThresh: cfg.Parental.ParentConsolidationThreshold,
		HomogPct:     cfg.Parental.ConsolidationHomogeneityPct,
		FilterIPs:    cfg.Server.FilterIPs,
		IPVersion:    ipVersionSupport,
	})
	h := sha256.Sum256(b)
	return hex.EncodeToString(h[:])
}

func getURLCachePath(url string) string {
	return filepath.Join(snapshotDir(), "src-"+sha256ShortHex(url)+".txt")
}

func loadURLCache(path string) []string {
	f, err := os.Open(path)
	if err != nil {
		return nil
	}
	defer f.Close()

	var lines []string
	sc := bufio.NewScanner(f)
	sc.Buffer(make([]byte, 64*1024), 2*1024*1024)

	for sc.Scan() {
		if txt := strings.TrimSpace(sc.Text()); txt != "" {
			lines = append(lines, txt)
		}
	}
	if err := sc.Err(); err != nil {
		if logParental || logSystem {
			log.Printf("[PARENTAL] WARNING: error reading local URL cache %s: %v", filepath.Base(path), err)
		}
		return nil
	}
	return lines
}

func saveURLCache(path string, lines []string) {
	if err := writeLinesAtomic(path, lines); err != nil && (logParental || logSystem) {
		log.Printf("[PARENTAL] WARNING: failed to write list cache %s: %v", filepath.Base(path), err)
	}
}

var catHTTPClient = &http.Client{
	Timeout: 30 * time.Second,
	Transport: &http.Transport{
		DialContext: (&net.Dialer{
			Timeout:   10 * time.Second,
			KeepAlive: 30 * time.Second,
		}).DialContext,
		ForceAttemptHTTP2:     true,
		MaxIdleConns:          100,
		IdleConnTimeout:       90 * time.Second,
		TLSHandshakeTimeout:   10 * time.Second,
		ExpectContinueTimeout: 1 * time.Second,
		TLSClientConfig:       getHardenedTLSConfig(),
	},
}

func loadAllCategoryLists(force bool) {
	catLoadMu.Lock()
	defer catLoadMu.Unlock()

	needed := make(map[string]bool)
	for _, grp := range cfg.Groups {
		for key := range grp.Budget {
			if key != "total" {
				needed[key] = true
			}
		}
	}

	catNames := make([]string, 0, len(needed))
	for cat := range cfg.Parental.Categories {
		if needed[cat] {
			catNames = append(catNames, cat)
		}
	}
	sort.Strings(catNames)

	meta := loadCategoryMeta()
	needsRebuild, metaDirty := false, false

	if force {
		if logParental {
			log.Printf("[PARENTAL] Force-refresh enabled. Bypassing metadata caches.")
		}
		needsRebuild, metaDirty = true, true
		meta.HTTPMeta = make(map[string]catListHeaders)
		meta.FileMeta = make(map[string]int64)
	}

	if currentHash := computeConfigHash(catNames); meta.ConfigHash != currentHash {
		needsRebuild, metaDirty = true, true
		meta.ConfigHash = currentHash
		if !force && logParental {
			log.Printf("[PARENTAL] Category configuration changed, full rebuild triggered")
		}
	}

	if data := catMap.Load(); data == nil || (len(catNames) > 0 && len(data.apex) == 0 && len(data.compiledPatterns) == 0 && len(data.ips) == 0 && len(data.cidrs) == 0) {
		needsRebuild = true
		if !force && logParental {
			log.Printf("[PARENTAL] In-memory category cache missing, full rebuild triggered")
		}
	}

	activeURLs := make(map[string]bool)
	urlData := make(map[string][]string)
	currentFileMeta := make(map[string]int64)

	for _, cat := range catNames {
		for _, src := range cfg.Parental.Categories[cat].ListURLs {
			if !isSourceURL(src) {
				if info, err := os.Stat(src); err == nil {
					mtime := info.ModTime().UnixNano()
					currentFileMeta[src] = mtime
					if meta.FileMeta[src] != mtime {
						needsRebuild = true
					}
				} else if _, ok := meta.FileMeta[src]; ok {
					needsRebuild = true
				}
			}
		}
	}

	var delayedCacheLoad []string
	flushDelayedCache := func() {
		for _, delayedSrc := range delayedCacheLoad {
			cPath := getURLCachePath(delayedSrc)
			urlData[delayedSrc] = loadURLCache(cPath)
			if logParental {
				log.Printf("[PARENTAL] Delayed load: fetched %d entries from local cache (%s) for %s",
					len(urlData[delayedSrc]), filepath.Base(cPath), delayedSrc)
			}
		}
		delayedCacheLoad = nil
	}

	useCachedURL := func(src, cachePath string) int {
		if needsRebuild {
			lines := loadURLCache(cachePath)
			urlData[src] = lines
			return len(lines)
		}
		delayedCacheLoad = append(delayedCacheLoad, src)
		return 0
	}

	fallbackToCache := func(cat, src, cachePath string, hasCacheFile bool, detail, noCacheLevel string) {
		if !hasCacheFile {
			if logParental || logSystem {
				log.Printf("[PARENTAL] Category %q: %s — %s", cat, noCacheLevel, detail)
			}
			return
		}
		cacheFile := filepath.Base(cachePath)
		useCachedURL(src, cachePath)
		if logParental || logSystem {
			action := "queued local cache"
			if needsRebuild {
				action = "loaded from local cache"
			}
			log.Printf("[PARENTAL] Category %q: WARNING — %s — %s (%s)", cat, detail, action, cacheFile)
		}
	}

	nowUnix := time.Now().Unix()

	for _, cat := range catNames {
		for _, src := range cfg.Parental.Categories[cat].ListURLs {
			if !isSourceURL(src) || activeURLs[src] {
				continue
			}
			activeURLs[src] = true

			cachePath := getURLCachePath(src)
			_, statErr := os.Stat(cachePath)
			hasCacheFile := statErr == nil

			var m catListHeaders
			var hasMeta bool
			if !force {
				m, hasMeta = meta.HTTPMeta[src]
				if hasMeta && !hasCacheFile {
					delete(meta.HTTPMeta, src)
					hasMeta = false
					needsRebuild, metaDirty = true, true
				}
			}

			if !force && hasCacheFile && hasMeta && (nowUnix-m.LastFetch) < catFreshnessTTL {
				n := useCachedURL(src, cachePath)
				if logParental {
					cacheFile := filepath.Base(cachePath)
					if needsRebuild {
						log.Printf("[PARENTAL] Category %q: fresh in cache (<3h) — loaded %d entries from local cache (%s) for %s", cat, n, cacheFile, src)
					} else {
						log.Printf("[PARENTAL] Category %q: fresh in cache (<3h) — queued local cache (%s) for %s", cat, cacheFile, src)
					}
				}
				continue
			}

			if logParental {
				log.Printf("[PARENTAL] Category %q: Checking/Fetching remote source: %s", cat, src)
			}

			if !hasCacheFile {
				needsRebuild = true
			}
			req, err := newCondGetRequest(src, hasCacheFile, hasMeta, force, m)
			if err != nil {
				if logParental || logSystem {
					log.Printf("[PARENTAL] Category %q: ERROR — request build error %s: %v", cat, src, err)
				}
				continue
			}

			resp, err := catHTTPClient.Do(req)
			if err != nil {
				fallbackToCache(cat, src, cachePath, hasCacheFile, fmt.Sprintf("list fetch error %s: %v", src, err), "ERROR")
				continue
			}

			switch resp.StatusCode {
			case http.StatusNotModified:
				_ = resp.Body.Close()
				m.LastFetch = nowUnix
				meta.HTTPMeta[src] = m
				metaDirty = true

				if hasCacheFile {
					n := useCachedURL(src, cachePath)
					if logParental {
						cacheFile := filepath.Base(cachePath)
						if needsRebuild {
							log.Printf("[PARENTAL] Category %q: not modified (304) — loaded %d entries from local cache (%s) for %s", cat, n, cacheFile, src)
						} else {
							log.Printf("[PARENTAL] Category %q: not modified (304) for %s — queued local cache (%s)", cat, src, cacheFile)
						}
					}
				}

			case http.StatusOK:
				limitReader := io.LimitReader(resp.Body, catMaxListBytes+1).(*io.LimitedReader)
				lines, eTLDs, scanErr := parseSourceBody(limitReader)
				if scanErr == nil && limitReader.N == 0 {
					scanErr = fmt.Errorf("payload exceeded %dMB safety limit", catMaxListBytes/(1024*1024))
				}
				_ = resp.Body.Close()

				if scanErr != nil {
					fallbackToCache(cat, src, cachePath, hasCacheFile, fmt.Sprintf("aborting update from %s: %v", src, scanErr), "ERROR")
					continue
				}

				if !needsRebuild {
					needsRebuild = true
					flushDelayedCache()
				}

				saveURLCache(cachePath, lines)
				urlData[src] = lines
				meta.HTTPMeta[src] = catListHeaders{
					LastModified: resp.Header.Get("Last-Modified"),
					ETag:         resp.Header.Get("ETag"),
					LastFetch:    nowUnix,
				}
				metaDirty = true
				if eTLDs > 0 && (logParental || logSystem) {
					log.Printf("[PARENTAL] Category %q: WARNING — loaded %d eTLD/bare-TLD entries from %s", cat, eTLDs, src)
				}
				if logParental {
					log.Printf("[PARENTAL] Category %q: fetched %d entries from %s — saved to cache (%s)",
						cat, len(lines), src, filepath.Base(cachePath))
				}

			default:
				status := resp.StatusCode
				_ = resp.Body.Close()
				fallbackToCache(cat, src, cachePath, hasCacheFile, fmt.Sprintf("HTTP %d for %s", status, src), "WARNING")
			}
		}
	}

	for url := range meta.HTTPMeta {
		if !activeURLs[url] {
			delete(meta.HTTPMeta, url)
			_ = os.Remove(getURLCachePath(url))
			needsRebuild, metaDirty = true, true
			if logParental {
				log.Printf("[PARENTAL] Garbage collected stale cache for removed URL: %s", url)
			}
		}
	}
	for file := range meta.FileMeta {
		if _, exists := currentFileMeta[file]; !exists {
			delete(meta.FileMeta, file)
			needsRebuild, metaDirty = true, true
		}
	}

	if needsRebuild && len(delayedCacheLoad) > 0 {
		flushDelayedCache()
	}

	if !needsRebuild {
		if metaDirty {
			saveCategoryMeta(meta)
		}
		if logParental {
			log.Printf("[PARENTAL] All lists and configs up to date. Processing skipped.")
		}
		catMapInitialized.Store(true)
		return
	}

	meta.FileMeta = currentFileMeta
	saveCategoryMeta(meta)

	newApex := make(map[string]string, 4096)
	var newPatterns []wildcardCatEntry
	newIPs := make(map[netip.Addr]string)
	var newCIDRs []cidrCatEntry

	doStrip := boolOr(cfg.Parental.StripServiceLabels, false)
	localFileData := make(map[string][]string)

	for _, cat := range catNames {
		cc := cfg.Parental.Categories[cat]
		discardedIPs := 0

		ingestIPOrCIDR := func(d string, overwrite bool) bool {
			if ip, err := netip.ParseAddr(d); err == nil {
				if !cfg.Server.FilterIPs {
					discardedIPs++
					return true
				}
				unmapped := ip.Unmap()
				if addrMatchesIPVersion(unmapped) {
					if overwrite {
						newIPs[unmapped] = cat
					} else if _, exists := newIPs[unmapped]; !exists {
						newIPs[unmapped] = cat
					}
				}
				return true
			}
			if prefix, err := ParsePrefixUnmapped(d); err == nil {
				if !cfg.Server.FilterIPs {
					discardedIPs++
					return true
				}
				if addrMatchesIPVersion(prefix.Addr()) {
					newCIDRs = append(newCIDRs, cidrCatEntry{prefix: prefix.Masked(), cat: cat})
				}
				return true
			}
			return false
		}

		for i, d := range cc.Add {
			if (i+1)%5000 == 0 {
				time.Sleep(time.Millisecond)
			}
			d = lowerTrimDot(d)
			if d == "" || ingestIPOrCIDR(d, true) {
				continue
			}
			if isWildcard(d) {
				newPatterns = append(newPatterns, wildcardCatEntry{Pattern: d, Cat: cat})
				continue
			}
			if isPublicSuffix(d) && (logParental || logSystem) {
				log.Printf("[PARENTAL] Category %q: WARNING — manual 'add:' entry includes eTLD/bare-TLD %q", cat, d)
			}
			if doStrip {
				if stripped, ok := stripServiceLabel(d); ok {
					if logParental {
						log.Printf("[PARENTAL] Category %q: stripped service label %q → %q (add: entry)", cat, d, stripped)
					}
					d = stripped
				}
			}
			newApex[d] = cat
		}

		for _, src := range cc.ListURLs {
			var lines []string
			if isSourceURL(src) {
				lines = urlData[src]
			} else if cachedLines, ok := localFileData[src]; ok {
				lines = cachedLines
			} else {
				if logParental {
					log.Printf("[PARENTAL] Category %q: Loading local file source: %s", cat, src)
				}
				fLines, eTLDs, err := parseLocalFile(src)
				if err != nil && len(fLines) == 0 {
					if logParental || logSystem {
						log.Printf("[PARENTAL] Category %q: ERROR — Failed to parse local file %s: %v", cat, src, err)
					}
					continue
				}
				if err != nil && (logParental || logSystem) {
					log.Printf("[PARENTAL] Category %q: WARNING — partial scanner error reading local file %s: %v", cat, src, err)
				}
				if eTLDs > 0 && (logParental || logSystem) {
					log.Printf("[PARENTAL] Category %q: WARNING — loaded %d eTLD/bare-TLD entries from %s (override with 'remove:' if unintended)", cat, eTLDs, src)
				}
				lines = fLines
				localFileData[src] = lines
				if logParental {
					log.Printf("[PARENTAL] Category %q: Fetched %d entries from local file: %s", cat, len(lines), src)
				}
			}

			for i, d := range lines {
				if (i+1)%5000 == 0 {
					time.Sleep(time.Millisecond)
				}
				if ingestIPOrCIDR(d, false) {
					continue
				}
				if doStrip {
					if stripped, ok := stripServiceLabel(d); ok {
						if logParental {
							log.Printf("[PARENTAL] Category %q: stripped service label %q → %q", cat, d, stripped)
						}
						d = stripped
					}
				}
				if _, exists := newApex[d]; !exists {
					newApex[d] = cat
				}
			}
		}

		for i, d := range cc.Remove {
			if (i+1)%5000 == 0 {
				time.Sleep(time.Millisecond)
			}
			d = lowerTrimDot(d)
			if d == "" {
				continue
			}
			if ip, err := netip.ParseAddr(d); err == nil {
				unmapped := ip.Unmap()
				if newIPs[unmapped] == cat {
					delete(newIPs, unmapped)
				}
				continue
			}
			if prefix, err := ParsePrefixUnmapped(d); err == nil {
				masked := prefix.Masked()
				newCIDRs = slices.DeleteFunc(newCIDRs, func(c cidrCatEntry) bool {
					return c.cat == cat && c.prefix == masked
				})
				continue
			}
			if isWildcard(d) {
				for k, c := range newApex {
					if c == cat && matchGlob(d, k) {
						delete(newApex, k)
					}
				}
				newPatterns = slices.DeleteFunc(newPatterns, func(p wildcardCatEntry) bool {
					return p.Cat == cat && p.Pattern == d
				})
			} else if newApex[d] == cat {
				delete(newApex, d)
			}
		}

		if discardedIPs > 0 && logParental {
			log.Printf("[PARENTAL] Category %q: Discarded %d IP/CIDR entries (server.filter_ips is false)", cat, discardedIPs)
		}
	}

	if boolOr(cfg.Parental.Consolidation, true) {
		if boolOr(cfg.Parental.SynthesiseParents, false) {
			threshold := cfg.Parental.ParentConsolidationThreshold
			if threshold <= 0 {
				threshold = 10
			}
			homogPct := cfg.Parental.ConsolidationHomogeneityPct
			if homogPct <= 0 || homogPct > 100 {
				homogPct = 90
			}
			if n := consolidateParentDomains(newApex, threshold, homogPct); n > 0 && logParental {
				log.Printf("[PARENTAL] Synthesised %d parent domain(s) via consolidation", n)
			}
		}

		if boolOr(cfg.Parental.RemoveRedundantSubdomains, true) {
			var catCounts map[string]int
			if logParental {
				catCounts = make(map[string]int, len(catNames))
				for _, cat := range newApex {
					catCounts[cat]++
				}
			}

			if n := dedupeApex(newApex); n > 0 && logParental {
				afterCounts := make(map[string]int, len(catCounts))
				for _, cat := range newApex {
					afterCounts[cat]++
				}
				for _, cat := range catNames {
					if removed := catCounts[cat] - afterCounts[cat]; removed > 0 {
						log.Printf("[PARENTAL] Category %q: dedupped from %d to %d (removed %d redundant sub-domain apex entries)",
							cat, catCounts[cat], afterCounts[cat], removed)
					}
				}
			}
		}
	}

	storeCategoryData(newApex, newPatterns, newIPs, newCIDRs)
	saveCatCache(newApex, newPatterns, newIPs, newCIDRs)

	if logParental {
		log.Printf("[PARENTAL] Category maps ready: %d apex entries, %d wildcard pattern(s), %d IPs, %d CIDRs",
			len(newApex), len(newPatterns), len(newIPs), len(newCIDRs))
	}
}
