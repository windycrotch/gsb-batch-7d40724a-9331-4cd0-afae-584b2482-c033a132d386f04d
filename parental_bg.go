/*
File:    parental_bg.go
Version: 1.18.0
Last Updated: 01-Dec-2026 13:48 CET
Description:
  Background debit, weekly refresh, and midnight reset goroutines for the
  parental control subsystem.

Changes:
  1.18.0 - [OPTIMIZE/DEDUP] Collapsed `debitActiveSessions` into a single pass
           without temporary slice buffers, shared `applyConfiguredBudgets` and
           `parentalNow()` in `runWeeklyListRefresh` and `runMidnightReset`, and
           skipped empty snapshot writes on non-budgeted groups at midnight.
  1.17.0 - [OPTIMIZE/DEDUP] Extracted `snapshotStateKeys` and `sleepUntil`
           helpers, and wired `startTicker` in `startDebitTicker`.
  1.16.0 - [HYGIENE/FIX] Invoked `pruneOldSnapshots()` after `runMidnightReset`.
  1.15.0 - [PERF/FIX] Clamped decremented `gs.remaining[cat]` at `0` in debit loop.
  1.14.0 - [SECURITY/FIX] Cleared `gs.untriggerUntil` and persisted reset budgets.
  1.13.0 - [PERF/FIX] Localized `dirty` flag in debit loop.
  1.12.0 - [SECURITY/FIX] Bounded background loops to `shutdownCh`.
  1.11.0 - [BUG/FIX] Added `strings` import.
*/

package main

import (
	"log"
	"maps"
	"net/netip"
	"slices"
	"time"
)

func snapshotStateKeys() []string {
	parentalStateMu.RLock()
	sks := slices.Collect(maps.Keys(groupStates))
	parentalStateMu.RUnlock()
	return sks
}

func (gs *groupState) clientLogID() string {
	addr, _ := netip.ParseAddr(gs.lastClientIP)
	return buildClientID(gs.lastClientIP, gs.lastClientName, addr.Unmap())
}

func sleepUntil(target, now time.Time) bool {
	timer := time.NewTimer(max(target.Sub(now), time.Second))
	select {
	case <-timer.C:
		return true
	case <-shutdownCh:
		timer.Stop()
		return false
	}
}

func startDebitTicker() {
	interval := cfg.Parental.TickerInterval
	if interval <= 0 {
		interval = 10
	}
	startTicker(time.Duration(interval)*time.Second, func() {
		debitActiveSessions(int64(interval))
	})
}

func debitActiveSessions(intervalSec int64) {
	now := time.Now()
	for _, sk := range snapshotStateKeys() {
		parentalStateMu.RLock()
		gs, ok := groupStates[sk]
		groupName := stateToGroup[sk]
		parentalStateMu.RUnlock()
		if !ok || gs == nil {
			continue
		}
		grpCfg, ok := cfg.Groups[groupName]
		if !ok {
			continue
		}

		gs.mu.Lock()
		dirty := false
		for cat, ls := range gs.lastSeen {
			idleWin := effectiveIdlePause(grpCfg, cat)
			if now.Sub(ls) < idleWin {
				if lds, ok := gs.lastDeductibleSeen[cat]; ok && now.Sub(lds) < idleWin {
					if rem, ok := gs.remaining[cat]; ok && rem > 0 {
						gs.remaining[cat] = max(rem-intervalSec, 0)
						dirty = true
					}
				}
				if now.Sub(gs.lastProgressLog[cat]) >= 5*time.Minute {
					gs.lastProgressLog[cat] = now
					if logParental {
						log.Printf("[PARENTAL] [%s] Session %q progress | client: %s | remaining: %s",
							sk, cat, gs.clientLogID(), remainingStr(gs, cat))
					}
				}
			} else if gs.sessionActive[cat] {
				if logParental {
					log.Printf("[PARENTAL] [%s] Session %q timer paused | client: %s | remaining: %s",
						sk, cat, gs.clientLogID(), remainingStr(gs, cat))
				}
				gs.sessionActive[cat] = false
			}
		}
		gs.mu.Unlock()

		if dirty {
			saveSnapshot(sk, gs)
		}
	}
}

func runWeeklyListRefresh() {
	for {
		now := parentalNow()
		daysUntilSunday := (7 - int(now.Weekday())) % 7
		if daysUntilSunday == 0 && now.Hour() >= 3 {
			daysUntilSunday = 7
		}
		next := time.Date(now.Year(), now.Month(), now.Day()+daysUntilSunday, 3, 0, 0, 0, now.Location())
		if !sleepUntil(next, now) {
			return
		}
		if logParental {
			log.Printf("[PARENTAL] Weekly category list refresh starting")
		}
		loadAllCategoryLists(false)
	}
}

func runMidnightReset() {
	for {
		now := parentalNow()
		next := time.Date(now.Year(), now.Month(), now.Day()+1, 0, 0, 1, 0, now.Location())
		if !sleepUntil(next, now) {
			return
		}
		if logParental {
			log.Printf("[PARENTAL] Midnight reset — resetting all budgets")
		}

		for _, sk := range snapshotStateKeys() {
			parentalStateMu.RLock()
			gs, ok := groupStates[sk]
			groupName := stateToGroup[sk]
			parentalStateMu.RUnlock()
			if !ok || gs == nil {
				continue
			}
			grpCfg, ok := cfg.Groups[groupName]
			if !ok {
				continue
			}

			gs.mu.Lock()
			clear(gs.remaining)
			applyConfiguredBudgets(gs, grpCfg, false)
			hasBudgets := len(gs.remaining) > 0
			gs.untriggerUntil = time.Time{}
			clear(gs.warnedThresholds)
			clear(gs.lastSeen)
			clear(gs.lastDeductibleSeen)
			clear(gs.sessionActive)
			clear(gs.lastProgressLog)
			gs.mu.Unlock()

			if hasBudgets {
				saveSnapshot(sk, gs)
			}
		}

		pruneOldSnapshots()
	}
}
