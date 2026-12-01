/*
File:    parental_consolidation.go
Version: 1.2.0
Last Updated: 01-Dec-2026 13:55 CET
Description:
  Parent-domain synthesis and redundant subdomain deduplication for parental
  category maps.

Changes:
  1.2.0 - [PERF/MEM] Filtered bare TLDs (`strings.IndexByte(parent, '.') < 0`)
          before allocating `votes` sub-maps in `consolidateParentDomains`, and
          performed redundant-subdomain deletion in-place in `dedupeApex` to
          eliminate the large intermediate `remove` slice allocation on routers.
  1.1.0 - [CLEANUP/OPTIMIZE] Used `clear(votes)` for map reuse across passes
          and trimmed verbose header narration.
  1.0.0 - Initial baseline with periodic CPU yielding.
*/

package main

import (
	"strings"
	"time"
)

func consolidateParentDomains(apex map[string]string, threshold, homogeneityPct int) int {
	if threshold <= 0 {
		return 0
	}
	if homogeneityPct <= 0 || homogeneityPct > 100 {
		homogeneityPct = 90
	}

	total := 0
	votes := make(map[string]map[string]int)

	for {
		clear(votes)
		yieldCounter := 0
		for d, cat := range apex {
			if yieldCounter++; yieldCounter%10000 == 0 {
				time.Sleep(time.Millisecond)
			}
			_, parent, ok := strings.Cut(d, ".")
			if !ok || strings.IndexByte(parent, '.') < 0 {
				continue
			}
			if _, exists := apex[parent]; exists {
				continue
			}
			m := votes[parent]
			if m == nil {
				m = make(map[string]int)
				votes[parent] = m
			}
			m[cat]++
		}

		added := 0
		for parent, catCounts := range votes {
			if isPublicSuffix(parent) || isSharedHostingDomain(parent) {
				continue
			}
			childCount, winCat, winCount := 0, "", 0
			for cat, n := range catCounts {
				childCount += n
				if n > winCount {
					winCat, winCount = cat, n
				}
			}
			if childCount >= threshold && winCount*100/childCount >= homogeneityPct {
				apex[parent] = winCat
				added++
			}
		}
		if added == 0 {
			break
		}
		total += added
	}
	return total
}

func dedupeApex(apex map[string]string) int {
	removed, yieldCounter := 0, 0

	for k, cat := range apex {
		if yieldCounter++; yieldCounter%10000 == 0 {
			time.Sleep(time.Millisecond)
		}
		for search := k; ; {
			_, rest, ok := strings.Cut(search, ".")
			if !ok {
				break
			}
			search = rest
			if parentCat, parentExists := apex[search]; parentExists {
				if parentCat == cat {
					delete(apex, k)
					removed++
				}
				break
			}
		}
	}
	return removed
}
