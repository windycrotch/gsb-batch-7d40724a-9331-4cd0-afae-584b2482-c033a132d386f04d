/*
File:    rules.go
Version: 2.6.0
Last Updated: 01-Dec-2026 14:20 CET
Description:
  Custom Rules engine for sdproxy. Provides lock-free hot-path evaluation and
  dynamic allowlisting/blocklisting per-group or globally via the Web UI.

Changes:
  2.6.0 - [PERF/FIX] Replaced hot-path `sync.RWMutex` locking in `CheckRules`
          with a wait-free `atomic.Pointer[rulesSnapshot]` bundling `byGroup`
          and label bounds, and indexed only `Enabled` rules so disabled
          duplicate rules cannot shadow active rules.
  2.5.0 - [OPTIMIZE/DEDUP] Switched `LoadRules` and `SaveRules` onto shared
          `loadJSONFile` and `saveJSONAtomic`.
  2.4.0 - [FIX] Enabled startup load summary and persistence warnings when
          `logSystem` or `logRouting` is active.
  2.3.0 - [SECURITY/FIX] Added `customRulesMinLabels` floor bound and
          normalized `r.Action` to uppercase.
  2.2.0 - [CLEANUP] Condensed string formatting inside `normalizeDomain`.
  2.1.0 - [PERF/FIX] Replaced localized string counting with `countDomainLabels`.
*/

package main

import (
	"log"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
)

type CustomRule struct {
	Domain  string `json:"domain"`
	Action  string `json:"action"`
	Group   string `json:"group"`
	Enabled bool   `json:"enabled"`
}

type rulesSnapshot struct {
	byGroup   map[string]map[string]string
	minLabels int
	maxLabels int
}

var (
	customRulesMu sync.RWMutex
	customRules   []CustomRule
	rulesSnap     atomic.Pointer[rulesSnapshot]
)

func normalizeDomain(d string) string {
	return strings.Trim(strings.ToLower(strings.TrimSpace(d)), ".")
}

func rulesPath() string {
	dir := historyDir()
	if dir == "" {
		return ""
	}
	return filepath.Join(dir, "custom-rules.json")
}

func InitRules() {
	customRulesMu.Lock()
	customRules = nil
	rulesSnap.Store(nil)
	customRulesMu.Unlock()
	LoadRules()
}

func rebuildRulesIndexLocked() int {
	byGroup := make(map[string]map[string]string)
	activeCount := 0
	minL, maxL := 128, 0

	for i := range customRules {
		r := &customRules[i]
		if r.Group == "" {
			r.Group = "global"
		}
		r.Group = strings.ToLower(strings.TrimSpace(r.Group))
		r.Domain = normalizeDomain(r.Domain)
		r.Action = strings.ToUpper(strings.TrimSpace(r.Action))

		if !r.Enabled || r.Domain == "" || (r.Action != "ALLOW" && r.Action != "BLOCK") {
			continue
		}

		gm := byGroup[r.Group]
		if gm == nil {
			gm = make(map[string]string)
			byGroup[r.Group] = gm
		}
		gm[r.Domain] = r.Action
		activeCount++

		n := countDomainLabels(r.Domain)
		minL, maxL = min(minL, n), max(maxL, n)
	}

	if activeCount == 0 {
		rulesSnap.Store(nil)
		return 0
	}

	rulesSnap.Store(&rulesSnapshot{
		byGroup:   byGroup,
		minLabels: minL,
		maxLabels: maxL,
	})
	return activeCount
}

func LoadRules() {
	path := rulesPath()
	if path == "" {
		return
	}
	var rules []CustomRule
	if err := loadJSONFile(path, &rules); err != nil {
		if !os.IsNotExist(err) && (logRouting || logSystem) {
			log.Printf("[RULES] WARNING: Failed to parse custom-rules.json: %v", err)
		}
		return
	}

	customRulesMu.Lock()
	customRules = rules
	activeCount := rebuildRulesIndexLocked()
	customRulesMu.Unlock()

	if logRouting || logSystem {
		log.Printf("[RULES] Loaded %d custom rules (%d active)", len(rules), activeCount)
	}
}

func SaveRules() {
	path := rulesPath()
	if path == "" {
		return
	}

	customRulesMu.RLock()
	snapshot := slices.Clone(customRules)
	customRulesMu.RUnlock()

	if err := saveJSONAtomic(path, snapshot); err != nil && (logRouting || logSystem) {
		log.Printf("[RULES] WARNING: failed to persist custom rules: %v", err)
	}
}

func CheckRules(domain, group string) (action, match string) {
	if domain == "" {
		return "", ""
	}
	snap := rulesSnap.Load()
	if snap == nil {
		return "", ""
	}

	var groupRules map[string]string
	if group != "" && !strings.EqualFold(group, "global") {
		groupRules = snap.byGroup[strings.ToLower(group)]
	}
	globalRules := snap.byGroup["global"]
	if groupRules == nil && globalRules == nil {
		return "", ""
	}

	search := domain
	labels := countDomainLabels(domain)
	for labels > snap.maxLabels {
		idx := strings.IndexByte(search, '.')
		if idx < 0 {
			break
		}
		search = search[idx+1:]
		labels--
	}

	for {
		if groupRules != nil {
			if act, ok := groupRules[search]; ok {
				return act, search
			}
		}
		if globalRules != nil {
			if act, ok := globalRules[search]; ok {
				return act, search
			}
		}
		idx := strings.IndexByte(search, '.')
		if idx < 0 || labels <= snap.minLabels {
			break
		}
		search = search[idx+1:]
		labels--
	}
	return "", ""
}

func GetRules() []CustomRule {
	customRulesMu.RLock()
	defer customRulesMu.RUnlock()
	return slices.Clone(customRules)
}

func SetRules(rules []CustomRule) {
	customRulesMu.Lock()
	defer customRulesMu.Unlock()
	customRules = slices.Clone(rules)
	rebuildRulesIndexLocked()
	// Invalidate cached synthetic blocks produced under the old rule set.
	bumpPolicyEpoch()
}
