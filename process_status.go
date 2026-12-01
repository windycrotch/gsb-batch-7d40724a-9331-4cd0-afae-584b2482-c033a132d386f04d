/*
File:    process_status.go
Version: 1.4.0
Last Updated: 30-Nov-2026 14:46 CET
Description:
  Shared query-log status annotations (parental, spoofed alias, and ECS) and
  untrigger window expiry scheduling.

Changes:
  1.4.0 - [OPTIMIZE/CLEANUP] Table-compacted `annotateParental` and simplified
          `annotateECS` string assembly.
  1.3.0 - [FEAT] Guarded `PARENTAL UNTRIGGER WINDOW ENDED` timer log with
          `!logSimple || logParental`.
  1.2.0 - [FIX] Case-insensitive `untriggerBudgetPrefix` check.
  1.1.0 - [FIX] Timer-lifecycle locking and nil `qc.group` guard in `annotateECS`.
  1.0.0 - [REFACTOR] Extracted from `process.go`.
*/

package main

import (
	"fmt"
	"log"
	"strings"
	"sync"
	"time"
)

var untriggerTimerMu sync.Mutex

var parentalReasonLabels = map[string]string{
	"FREE":                 "PARENTAL FREE",
	"ALLOW":                "PARENTAL ALLOW",
	"LOG":                  "PARENTAL LOG",
	"UNTRIGGER":            "UNTRIGGERED BYPASS",
	"ACTIVATING_UNTRIGGER": "ACTIVATING UNTRIGGER WINDOW",
	"UNTRIGGER_SOURCE":     "UNTRIGGER SOURCE",
}

func (qc *queryCtx) annotateParental(status string) string {
	if qc.parentalReason == "ACTIVATING_UNTRIGGER" {
		qc.scheduleUntriggerExpiry()
	}
	if label, ok := parentalReasonLabels[qc.parentalReason]; ok {
		return status + parentalSuffix(label, qc.parentalCategory, qc.parentalMatchedApex)
	}
	if qc.parentalCategory != "" {
		return status + fmt.Sprintf(" (CATEGORY: %s, apex: %s)", qc.parentalCategory, qc.parentalMatchedApex)
	}
	return status
}

func parentalSuffix(label, category, apex string) string {
	if category == "" {
		return " (" + label + ")"
	}
	return fmt.Sprintf(" (%s: %s, apex: %s)", label, category, apex)
}

const untriggerBudgetPrefix = "untrigger "

func (qc *queryCtx) scheduleUntriggerExpiry() {
	dur := 5 * time.Minute
	if qc.clientGroup != "" {
		if grp, ok := cfg.Groups[qc.clientGroup]; ok {
			val := grp.Budget[qc.parentalCategory]
			if val == "" {
				val = grp.Budget["total"]
			}
			if len(val) >= len(untriggerBudgetPrefix) && strings.EqualFold(val[:len(untriggerBudgetPrefix)], untriggerBudgetPrefix) {
				if d, err := time.ParseDuration(strings.TrimSpace(val[len(untriggerBudgetPrefix):])); err == nil && d > 0 {
					dur = d
				}
			}
		}
	}

	timerKey := qc.clientID + "|" + qc.parentalCategory
	logProtocol, logClientID := qc.protocol, qc.clientID

	untriggerTimerMu.Lock()
	defer untriggerTimerMu.Unlock()

	if existing, ok := untriggerLogTimers.Load(timerKey); ok {
		existing.(*time.Timer).Stop()
	}

	var self *time.Timer
	self = time.AfterFunc(dur, func() {
		if !logSimple || logParental {
			log.Printf("[DNS] [%s] %s | PARENTAL UNTRIGGER WINDOW ENDED | Normal strict BLOCK policies resumed.",
				logProtocol, logClientID)
		}
		untriggerTimerMu.Lock()
		if cur, ok := untriggerLogTimers.Load(timerKey); ok && cur.(*time.Timer) == self {
			untriggerLogTimers.Delete(timerKey)
		}
		untriggerTimerMu.Unlock()
	})
	untriggerLogTimers.Store(timerKey, self)
}

func (qc *queryCtx) annotateAlias(status string) string {
	if qc.spoofedAlias == "" {
		return status
	}
	return "SPOOFED ALIAS (" + qc.spoofedAlias + ") | " + status
}

func (qc *queryCtx) annotateECS(status string) string {
	switch {
	case qc.cacheKey.ECS == "":
		return status
	case qc.cacheKey.ECS == "passed-ecs":
		return status + " [ECS: PASS]"
	case qc.group == nil:
		return status + " [ECS: " + qc.cacheKey.ECS + "]"
	case qc.group.ECSAction == "add":
		return status + " [ECS: ADD " + qc.cacheKey.ECS + "]"
	default:
		return status + " [ECS: PASS]"
	}
}
