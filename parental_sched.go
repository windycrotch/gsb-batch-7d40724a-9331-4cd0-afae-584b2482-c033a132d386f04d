/*
File:    parental_sched.go
Version: 1.7.0
Last Updated: 01-Dec-2026 13:48 CET
Description:
  Schedule validation, duration evaluation, and budget accounting formatting.

Changes:
  1.7.0 - [PERF/OPTIMIZE] Eliminated 4-8 per-query string allocations in
          `checkBudgetWarning` by fast-returning when `rem > budgetWarnThresholds[0]`
          and checking `rem <= thresh` before building map keys; replaced
          `logBlockRateLimited` with zero-allocation `allowBlockLog`; extracted
          shared `parentalNow()` time helper.
  1.6.0 - [OPTIMIZE/DEDUP] Collapsed `effectiveIdlePause` fallback cascade and
          simplified day/time range splitting with `strings.Cut`.
  1.5.0 - [FIX] Guarded `checkBudgetWarning` log output with `if logParental`.
  1.4.0 - [FEAT] Guarded `logBlockRateLimited` with `!logSimple && logParental`.
  1.3.0 - [FEAT] Incorporated `cfg.Parental.TimeOffsetHours` into schedules.
  1.2.0 - [SECURITY/FIX] Explicit `.Local()` evaluation in `inAnyScheduleWindow`.
  1.1.0 - [FIX] Supported `weekdays` and `weekend` schedule macros.
*/

package main

import (
	"fmt"
	"log"
	"strconv"
	"strings"
	"time"
)

func parentalNow() time.Time {
	return time.Now().Local().Add(time.Duration(cfg.Parental.TimeOffsetHours) * time.Hour)
}

func effectiveBlockTTL(groupTTL int) int {
	if groupTTL > 0 {
		return groupTTL
	}
	if cfg.Parental.BlockTTL > 0 {
		return cfg.Parental.BlockTTL
	}
	return 20
}

func effectiveIdlePause(_ GroupConfig, cat string) time.Duration {
	cc := cfg.Parental.Categories[cat]
	for _, raw := range [4]string{cc.IdlePause, cc.SessionWindow, cfg.Parental.DefaultIdlePause, cfg.Parental.DefaultSessionWindow} {
		if raw != "" {
			if d, err := time.ParseDuration(raw); err == nil {
				return d
			}
		}
	}
	return 2 * time.Minute
}

func allowBlockLog(gs *groupState, key string) bool {
	if logSimple || !logParental {
		return false
	}
	now := time.Now()
	if last, ok := gs.lastBlockLog[key]; ok && now.Sub(last) < blockLogRateLimit {
		return false
	}
	gs.lastBlockLog[key] = now
	return true
}

func checkBudgetWarning(gs *groupState, sk, key string) {
	rem, limited := gs.remaining[key]
	if !limited || rem <= 0 || rem > budgetWarnThresholds[0] {
		return
	}
	for _, thresh := range budgetWarnThresholds {
		if rem > thresh {
			continue
		}
		wk := key + ":" + itoa64(thresh)
		if !gs.warnedThresholds[wk] {
			gs.warnedThresholds[wk] = true
			if logParental {
				log.Printf("[PARENTAL] [%s] Budget warning: %q has %s left", sk, key, fmtSeconds(rem))
			}
		}
	}
}

func remainingStr(gs *groupState, key string) string {
	rem, limited := gs.remaining[key]
	if !limited {
		return "unlimited"
	}
	if rem <= 0 {
		return "exhausted"
	}
	return fmtSeconds(rem)
}

func fmtSeconds(sec int64) string {
	if sec <= 0 {
		return "0s"
	}
	h, m, s := sec/3600, (sec%3600)/60, sec%60
	switch {
	case h > 0 && m > 0:
		return fmt.Sprintf("%dh%dm", h, m)
	case h > 0:
		return fmt.Sprintf("%dh", h)
	case m > 0 && s > 0:
		return fmt.Sprintf("%dm%ds", m, s)
	case m > 0:
		return fmt.Sprintf("%dm", m)
	default:
		return fmt.Sprintf("%ds", s)
	}
}

func inAnyScheduleWindow(schedule []string) bool {
	now := parentalNow()
	for _, entry := range schedule {
		if inScheduleEntry(now, entry) {
			return true
		}
	}
	return false
}

func inScheduleEntry(t time.Time, entry string) bool {
	parts := strings.Fields(strings.TrimSpace(entry))
	switch len(parts) {
	case 0:
		return false
	case 1:
		return inTimeRange(t, parts[0])
	default:
		return parseScheduleDays(parts[0], t.Weekday()) && inTimeRange(t, parts[1])
	}
}

func parseScheduleDays(spec string, wd time.Weekday) bool {
	spec = strings.ReplaceAll(strings.ReplaceAll(strings.ToLower(spec), "weekdays", "mon-fri"), "weekend", "sat,sun")

	for _, part := range strings.Split(spec, ",") {
		part = strings.TrimSpace(part)
		if d1, d2, hasRange := strings.Cut(part, "-"); hasRange && d1 != "" {
			start, ok1 := dayNamesMap[d1]
			end, ok2 := dayNamesMap[d2]
			if !ok1 || !ok2 {
				continue
			}
			if (start <= end && wd >= start && wd <= end) || (start > end && (wd >= start || wd <= end)) {
				return true
			}
		} else if d, ok := dayNamesMap[part]; ok && d == wd {
			return true
		}
	}
	return false
}

func inTimeRange(t time.Time, rangeStr string) bool {
	s1, s2, ok := strings.Cut(rangeStr, "-")
	if !ok {
		return false
	}
	startH, startM, ok1 := parseHHMM(s1)
	endH, endM, ok2 := parseHHMM(s2)
	if !ok1 || !ok2 {
		return false
	}
	cur := t.Hour()*60 + t.Minute()
	start := startH*60 + startM
	end := endH*60 + endM
	if end == 1439 {
		end = 1440
	}
	if start <= end {
		return cur >= start && cur < end
	}
	return cur >= start || cur < end
}

func parseHHMM(s string) (int, int, bool) {
	hStr, mStr, ok := strings.Cut(strings.TrimSpace(s), ":")
	if !ok {
		return 0, 0, false
	}
	h, err1 := strconv.Atoi(hStr)
	m, err2 := strconv.Atoi(mStr)
	if err1 != nil || err2 != nil || h < 0 || h > 23 || m < 0 || m > 59 {
		return 0, 0, false
	}
	return h, m, true
}

var dayNamesMap = map[string]time.Weekday{
	"sun": time.Sunday, "sunday": time.Sunday,
	"mon": time.Monday, "monday": time.Monday,
	"tue": time.Tuesday, "tuesday": time.Tuesday,
	"wed": time.Wednesday, "wednesday": time.Wednesday,
	"thu": time.Thursday, "thursday": time.Thursday,
	"fri": time.Friday, "friday": time.Friday,
	"sat": time.Saturday, "saturday": time.Saturday,
}
