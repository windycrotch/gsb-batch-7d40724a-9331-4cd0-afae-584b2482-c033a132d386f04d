/*
File:    parental.go
Version: 3.58.0 (Split)
Last Updated: 01-Dec-2026 13:48 CET
Description:
  Parental control hot-path runtime and state initialization for sdproxy.

Changes:
  3.58.0 - [PERF/FIX] Eliminated hot-path `fmt.Sprintf` and `buildClientID`
           allocations on rate-limited/suppressed block logs via `allowBlockLog`,
           replaced zero-time `lastSeen["total"]` eviction bias with monotonic
           `lastTouch` LRU tracking, updated `lastClientIP`/`lastClientName`
           before `BLOCK` override returns, deduplicated `applyConfiguredBudgets`
           and `UNTRIGGER`/`effKey` branches, and guarded empty `devID` keys.
  3.57.0 - [OPTIMIZE/DEDUP] Wired `splitValidRouteKeys` and `startDebitTicker`
           in `InitParental`.
  3.56.0 - [OPTIMIZE/DEDUP] Unified parental route tables onto `clientRouteTable`
           and `fallbackParentalDeviceID`.
  3.55.0 - [SECURITY/HYGIENE] Protected group-wide states from dynamic device
           eviction and invoked `pruneOldSnapshots()` in `InitParental`.
  3.54.0 - [FIX] Normalized fallback `path` `deviceID` using `cleanPath`.
  3.53.0 - [FIX] Honored `force: true` rules across wildcards and CIDRs.
  3.52.0 - [FIX] Enabled configuration and startup warnings when `logSystem` or
           `logParental` is active.
  3.51.0 - [FIX] Preserved `matchedDeviceID` and `force` priority tier.
  3.50.0 - [FIX] Preserved matched route origin when constructing `deviceID`.
  3.49.0 - [FEAT] Added `ednsMACToStateKey` and `ednsMACWildToGroup`.
*/

package main

import (
	"fmt"
	"log"
	"math"
	"net/netip"
	"strings"
	"sync"
	"time"
)

var budgetWarnThresholds = []int64{1800, 900, 300, 60}

const blockLogRateLimit = 60 * time.Second

type groupState struct {
	mu sync.Mutex

	lastSeen           map[string]time.Time
	lastDeductibleSeen map[string]time.Time
	remaining          map[string]int64
	warnedThresholds   map[string]bool
	lastBlockLog       map[string]time.Time
	sessionActive      map[string]bool
	lastProgressLog    map[string]time.Time

	hardBlocked   map[string]bool
	hardAllowed   map[string]bool
	hardFree      map[string]bool
	hardLog       map[string]bool
	hardUntrigger map[string]time.Duration

	untriggerUntil time.Time
	lastTouch      int64
	lastClientIP   string
	lastClientName string
}

var (
	parentalRoutes       clientRouteTable
	stateToGroup         map[string]string
	groupStates          map[string]*groupState
	parentalStateMu      sync.RWMutex
	ParentalGroupClients map[string]int
	hasParental          bool
)

func makeStateKey(groupName, clientID, mode string) string {
	if mode == "device" {
		if clientID == "" {
			clientID = "unknown"
		}
		return groupName + "/" + clientID
	}
	return groupName
}

func applyConfiguredBudgets(gs *groupState, grp GroupConfig, initFlags bool) {
	for key, val := range grp.Budget {
		trimmed := strings.TrimSpace(val)
		upperVal := strings.ToUpper(trimmed)
		switch {
		case upperVal == "ALLOW":
			if initFlags {
				gs.hardAllowed[key] = true
			}
		case upperVal == "BLOCK":
			if initFlags {
				gs.hardBlocked[key] = true
			}
		case upperVal == "FREE":
			if initFlags {
				gs.hardFree[key] = true
			}
		case upperVal == "LOG":
			if initFlags {
				gs.hardLog[key] = true
			}
		case upperVal == "UNLIMITED":
		case strings.HasPrefix(upperVal, "UNTRIGGER"):
			if !initFlags {
				continue
			}
			var durStr string
			if len(trimmed) > 9 {
				durStr = strings.TrimSpace(trimmed[9:])
			}
			if durStr == "" {
				gs.hardUntrigger[key] = 5 * time.Minute
			} else if d, err := time.ParseDuration(durStr); err == nil && d > 0 {
				gs.hardUntrigger[key] = d
			} else {
				if logParental || logSystem {
					log.Printf("[PARENTAL] WARNING: Invalid UNTRIGGER duration %q for key %q, defaulting to 5m", durStr, key)
				}
				gs.hardUntrigger[key] = 5 * time.Minute
			}
		default:
			d, err := time.ParseDuration(trimmed)
			if err != nil {
				if initFlags && (logParental || logSystem) {
					log.Printf("[PARENTAL] WARNING: Invalid budget value %q for key %q: %v", val, key, err)
				}
				continue
			}
			gs.remaining[key] = int64(d.Seconds())
		}
	}
}

func newGroupState(grp GroupConfig) *groupState {
	gs := &groupState{
		lastSeen:           make(map[string]time.Time),
		lastDeductibleSeen: make(map[string]time.Time),
		remaining:          make(map[string]int64),
		hardBlocked:        make(map[string]bool),
		hardAllowed:        make(map[string]bool),
		hardFree:           make(map[string]bool),
		hardLog:            make(map[string]bool),
		hardUntrigger:      make(map[string]time.Duration),
		warnedThresholds:   make(map[string]bool),
		lastBlockLog:       make(map[string]time.Time),
		sessionActive:      make(map[string]bool),
		lastProgressLog:    make(map[string]time.Time),
		lastTouch:          time.Now().UnixNano(),
	}
	applyConfiguredBudgets(gs, grp, true)
	return gs
}

func InitParental() {
	if len(cfg.Groups) == 0 {
		return
	}

	parentalRoutes.reset()
	ParentalGroupClients = make(map[string]int, len(cfg.Groups))
	stateToGroup = make(map[string]string, len(cfg.Groups))
	groupStates = make(map[string]*groupState, len(cfg.Groups))

	ensureState := func(sk, groupName string, grp GroupConfig) {
		if _, exists := groupStates[sk]; exists {
			return
		}
		gs := newGroupState(grp)
		gs.mu.Lock()
		loadSnapshot(sk, gs)
		gs.mu.Unlock()
		stateToGroup[sk] = groupName
		groupStates[sk] = gs
	}

	for name, grp := range cfg.Groups {
		if strings.ToLower(grp.BudgetTracking) != "device" {
			ensureState(name, name, grp)
		}
	}

	processParentalRoute := func(rawKey string, route RouteConfig) {
		if route.Group == "" {
			return
		}
		grp, ok := cfg.Groups[route.Group]
		if !ok {
			return
		}

		validKeys, valid := splitValidRouteKeys(rawKey, route.ForceAnd, func(bad string) {
			if logParental || logSystem {
				log.Printf("[WARN] parental: invalid route key %q for group %q — skipped", bad, route.Group)
			}
		})
		if !valid {
			return
		}

		mode := strings.ToLower(grp.BudgetTracking)
		if route.ForceAnd && len(validKeys) > 1 {
			ParentalGroupClients[route.Group]++
			sk := ""
			if mode != "device" {
				sk = route.Group
			}
			parentalRoutes.addCompound(validKeys, clientRouteItem{sk: sk, group: route.Group, force: route.Force})
			return
		}

		for _, key := range validKeys {
			ParentalGroupClients[route.Group]++
			sk := ""
			if mode == "device" {
				if devID := staticDeviceID(key); devID != "" {
					sk = makeStateKey(route.Group, devID, "device")
				}
			} else {
				sk = route.Group
			}
			if _, _, added := parentalRoutes.addKey(key, clientRouteItem{sk: sk, group: route.Group, force: route.Force}); added && sk != "" {
				ensureState(sk, route.Group, grp)
			}
		}
	}

	for key, route := range cfg.Routes {
		processParentalRoute(key, route)
	}
	for filePath, route := range cfg.RoutesFiles {
		lines, err := readConfigListFile(filePath)
		if err != nil {
			if logParental || logSystem {
				log.Printf("[WARN] parental: cannot read routes file %q: %v", filePath, err)
			}
			continue
		}
		for _, line := range lines {
			processParentalRoute(line, route)
		}
	}

	parentalRoutes.finalize()

	if logParental {
		for name, grp := range cfg.Groups {
			mode := strings.ToLower(grp.BudgetTracking)
			if mode == "" {
				mode = "group"
			}
			log.Printf("[PARENTAL] Group %q: %s tracking — %d client rule(s)", name, mode, ParentalGroupClients[name])
		}
	}

	hasParental = true

	pruneOldSnapshots()
	loadCatCache()

	go loadAllCategoryLists(forceRefreshStartup)
	startDebitTicker()
	go runWeeklyListRefresh()
	go runMidnightReset()

	if logParental || logSystem {
		log.Printf("[PARENTAL] Initialised: %d group(s), %d state(s)", len(cfg.Groups), len(groupStates))
	}
}

func ResolveStateKeyAndGroup(clientMAC, ednsMAC, clientIP string, clientAddr, ecsAddr netip.Addr, ecsPrefix netip.Prefix, clientName, clientNameLower, _, sniLower, _, pathLower, portStr string) (string, string) {
	parentalStateMu.RLock()
	defer parentalStateMu.RUnlock()

	q := newClientMatchQuery(clientMAC, ednsMAC, clientIP, clientAddr, ecsAddr, ecsPrefix, clientName, clientNameLower, sniLower, pathLower, portStr)
	it, _, matchedDevID, matched := parentalRoutes.match(q)
	if !matched {
		return "", ""
	}

	sk, groupName := it.sk, it.group
	if sk != "" && groupName == "" {
		groupName = stateToGroup[sk]
		if groupName == "" {
			groupName, _, _ = strings.Cut(sk, "/")
		}
	}

	if sk == "" && groupName != "" {
		if grpCfg, ok := cfg.Groups[groupName]; ok {
			if strings.ToLower(grpCfg.BudgetTracking) == "device" {
				devID := matchedDevID
				if devID == "" {
					devID = fallbackParentalDeviceID(q)
				}
				sk = makeStateKey(groupName, devID, "device")
			} else {
				sk = groupName
			}
		}
	}

	return sk, groupName
}

func CheckParental(sk, groupName, clientMAC, ednsMAC, clientIP string, clientAddr, ecsAddr netip.Addr, clientName, clientNameLower, _, sniLower, _, pathLower, portStr, domain string, targetAddr netip.Addr, silentStats bool, bypassPolicies bool) (blocked bool, blockTTL, forcedTTL uint32, reason string, category string, matchedApex string) {
	if bypassPolicies {
		return false, 0, 0, "ALLOW", "", ""
	}
	if sk == "" && groupName == "" {
		if !silentStats {
			IncrGroup("default")
		}
		return false, 0, 0, "", "", ""
	}

	targetType := "domain"
	if targetAddr.IsValid() {
		targetType = "IP"
	} else if a, err := netip.ParseAddr(domain); err == nil {
		targetType = "IP"
		targetAddr = a.Unmap()
	}

	if groupName != "" {
		parentalStateMu.RLock()
		_, stateExists := groupStates[sk]
		parentalStateMu.RUnlock()

		if !stateExists {
			grpCfg, ok := cfg.Groups[groupName]
			if !ok {
				return false, 0, 0, "", "", ""
			}
			if sk == "" {
				if strings.ToLower(grpCfg.BudgetTracking) == "device" {
					q := newClientMatchQuery(clientMAC, ednsMAC, clientIP, clientAddr, ecsAddr, netip.Prefix{}, clientName, clientNameLower, sniLower, pathLower, portStr)
					devID := fallbackParentalDeviceID(q)
					if devID == "" {
						devID = clientIP
					}
					sk = makeStateKey(groupName, devID, "device")
				} else {
					sk = groupName
				}
			}

			var needsLoad bool
			var newGs *groupState

			parentalStateMu.Lock()
			if _, existsNow := groupStates[sk]; !existsNow {
				if len(groupStates) >= 50000 {
					var (
						oldestKey string
						oldestTS  int64 = math.MaxInt64
						sampled   int
						found     bool
					)
					for evictKey, evictState := range groupStates {
						if strings.IndexByte(evictKey, '/') < 0 {
							continue
						}
						if evictState.mu.TryLock() {
							ts := evictState.lastTouch
							evictState.mu.Unlock()
							if !found || ts < oldestTS {
								oldestTS, oldestKey, found = ts, evictKey, true
							}
							if sampled++; sampled >= 64 {
								break
							}
						}
					}
					if found && oldestKey != "" {
						delete(groupStates, oldestKey)
						delete(stateToGroup, oldestKey)
					}
				}

				gs := newGroupState(grpCfg)
				gs.mu.Lock()
				newGs, needsLoad = gs, true
				stateToGroup[sk] = groupName
				groupStates[sk] = gs
			}
			parentalStateMu.Unlock()

			if needsLoad {
				loadSnapshot(sk, newGs)
				newGs.mu.Unlock()
			}
		}
	}

	parentalStateMu.RLock()
	groupName = stateToGroup[sk]
	gs := groupStates[sk]
	parentalStateMu.RUnlock()

	if !silentStats {
		if groupName != "" {
			IncrGroup(groupName)
		} else {
			IncrGroup("default")
		}
	}

	grpCfg, ok := cfg.Groups[groupName]
	if !ok || gs == nil {
		return false, 0, 0, "", "", ""
	}

	cat, matchedApex := categoryOf(domain, targetAddr)
	if !silentStats {
		IncrCategory(cat)
	}

	btl := uint32(effectiveBlockTTL(grpCfg.BlockTTL))
	ftl := uint32(cfg.Parental.ForcedTTL)
	if ftl == 0 {
		ftl = 60
	}

	ov := GetGroupOverride(groupName)

	gs.mu.Lock()
	defer gs.mu.Unlock()

	now := time.Now()
	gs.lastTouch = now.UnixNano()
	gs.lastClientIP = clientIP
	gs.lastClientName = clientName

	if ov == "BLOCK" {
		return true, btl, 0, "Manual Override (" + groupName + ")", cat, matchedApex
	}

	catConfigured := false
	if cat != "" {
		_, catConfigured = grpCfg.Budget[cat]
	}
	effKey := "total"
	if catConfigured {
		effKey = cat
	}

	domainStr := domain
	if domainStr == "" && targetAddr.IsValid() {
		domainStr = targetAddr.String()
	}

	var (
		isUntriggered      bool
		untriggerRemaining uint32
		newlyActivated     bool
		isUntriggerSource  bool
	)

	if uDur := gs.hardUntrigger[effKey]; uDur > 0 {
		isUntriggerSource = true
		if gs.untriggerUntil.IsZero() || now.After(gs.untriggerUntil) {
			newlyActivated = true
			gs.untriggerUntil = now.Add(uDur)
			if logParental {
				if catConfigured {
					log.Printf("[PARENTAL] [%s] UNTRIGGER activated by category %q. Unblocking strict 'BLOCK' domains for %s", sk, cat, uDur)
				} else {
					log.Printf("[PARENTAL] [%s] UNTRIGGER activated by 'total'. Unblocking strict 'BLOCK' domains for %s", sk, uDur)
				}
			}
		}
	}

	if !gs.untriggerUntil.IsZero() && now.Before(gs.untriggerUntil) {
		isUntriggered = true
		untriggerRemaining = uint32(gs.untriggerUntil.Sub(now).Seconds())
	}

	catAnnotation := func() string {
		if cat != "" {
			return " (Category: " + cat + ", match: " + matchedApex + ")"
		}
		return ""
	}

	bypassReason := ""
	switch {
	case ov == "LOG" || gs.hardLog[effKey]:
		bypassReason = "LOG"
	case ov == "FREE" || gs.hardFree[effKey]:
		bypassReason = "FREE"
	case ov == "ALLOW" || gs.hardAllowed[effKey]:
		bypassReason = "ALLOW"
	case isUntriggerSource:
		if newlyActivated {
			bypassReason = "ACTIVATING_UNTRIGGER"
		} else {
			bypassReason = "UNTRIGGER_SOURCE"
		}
	case isUntriggered:
		bypassReason = "UNTRIGGER"
		if logParental {
			log.Printf("[PARENTAL] [%s] UNTRIGGER actively bypassing blocks%s | client: %s | %s: %s",
				sk, catAnnotation(), buildClientID(clientIP, clientName, clientAddr), targetType, domainStr)
		}
	}

	logBlocked := func(key, detail string) {
		if allowBlockLog(gs, key) {
			log.Printf("[PARENTAL] [%s] Blocked: %s | client: %s | %s: %s",
				sk, detail, buildClientID(clientIP, clientName, clientAddr), targetType, domainStr)
		}
	}

	if bypassReason == "" {
		if gs.hardBlocked[effKey] {
			if catConfigured {
				if allowBlockLog(gs, cat) {
					log.Printf("[PARENTAL] [%s] Blocked: %q is BLOCK (match: %s) | client: %s | %s: %s",
						sk, cat, matchedApex, buildClientID(clientIP, clientName, clientAddr), targetType, domainStr)
				}
				return true, btl, 0, "Blocked: " + cat + " (" + groupName + ")", cat, matchedApex
			}
			logBlocked("total", "total is BLOCK"+catAnnotation())
			return true, btl, 0, "Blocked: total (" + groupName + ")", cat, matchedApex
		}

		if len(grpCfg.Schedule) > 0 && !inAnyScheduleWindow(grpCfg.Schedule) {
			logBlocked("schedule", "outside schedule"+catAnnotation())
			return true, btl, 0, "Schedule (" + groupName + ")", cat, matchedApex
		}

		if cat != "" {
			if rem, limited := gs.remaining[cat]; limited && rem <= 0 {
				if allowBlockLog(gs, cat) {
					log.Printf("[PARENTAL] [%s] Blocked: %q budget exhausted (match: %s) | client: %s | %s: %s",
						sk, cat, matchedApex, buildClientID(clientIP, clientName, clientAddr), targetType, domainStr)
				}
				return true, btl, 0, "Budget: " + cat + " (" + groupName + ")", cat, matchedApex
			}
		}

		if rem, limited := gs.remaining["total"]; limited && rem <= 0 {
			logBlocked("total", "total budget exhausted"+catAnnotation())
			return true, btl, 0, "Budget: total (" + groupName + ")", cat, matchedApex
		}
	}

	touchSession := func(key, startMsg string) {
		gs.lastSeen[key] = now
		if bypassReason == "" {
			gs.lastDeductibleSeen[key] = now
		}
		if !gs.sessionActive[key] {
			gs.sessionActive[key] = true
			gs.lastProgressLog[key] = now
			if logParental {
				log.Printf("[PARENTAL] [%s] %s | client: %s | remaining: %s",
					sk, startMsg, buildClientID(clientIP, clientName, clientAddr), remainingStr(gs, key))
			}
		}
		if bypassReason == "" {
			checkBudgetWarning(gs, sk, key)
		}
	}

	touchSession("total", "Total screen-time session started")
	if cat != "" {
		touchSession(cat, fmt.Sprintf("Category %q session started", cat))
	}

	if bypassReason == "LOG" && cat != "" && logParental {
		log.Printf("[PARENTAL] [%s] PARENTAL LOG: %q (match: %s) | client: %s | %s: %s",
			sk, cat, matchedApex, buildClientID(clientIP, clientName, clientAddr), targetType, domainStr)
	}

	forcedReturn := ftl
	switch bypassReason {
	case "ALLOW":
		forcedReturn = 0
	case "UNTRIGGER", "ACTIVATING_UNTRIGGER", "UNTRIGGER_SOURCE":
		if untriggerRemaining < forcedReturn || forcedReturn == 0 {
			forcedReturn = max(untriggerRemaining, 1)
		}
	}

	return false, 0, forcedReturn, bypassReason, cat, matchedApex
}
