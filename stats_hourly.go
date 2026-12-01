/*
File:    stats_hourly.go
Version: 1.12.0
Last Updated: 30-Nov-2026 15:06 CET
Description:
  Hourly retention ring-buffer tracking for the sdproxy Web UI activity graph.

Changes:
  1.12.0 - [OPTIMIZE/DEDUP] Reused shared `sleepUntil` and `startTicker` in
           `runHourlyTicker`.
  1.11.0 - [OPTIMIZE/DEDUP] Reused `totalBlockedCount()`, `allTopTrackers`
           pruning loop, `maps.Clone`, and `max(..., 0)` clamping.
  1.10.0 - [FIX] Clamped hourly ring deltas at `>= 0` in `recordHourSlot`.
  1.9.0  - [FEAT] Included `statIDNHomographBlocks` in hourly blocked counters.
  1.8.0  - [SECURITY] Integrated `statSubdomainBlocks` into hourly blocked counters.
*/

package main

import (
	"maps"
	"sync"
	"time"
)

type HourlyPoint struct {
	Label   string `json:"label"`
	Total   int64  `json:"total"`
	Blocked int64  `json:"blocked"`
	Fwd     int64  `json:"fwd"`
}

type hourSlot struct {
	EpochHour int64 `json:"epoch_hour"`
	Total     int64 `json:"total"`
	Blocked   int64 `json:"blocked"`
	Fwd       int64 `json:"fwd"`
}

var (
	hourlyRing = make(map[int64]hourSlot)
	hourlyMu   sync.Mutex

	prevTotal   int64
	prevBlocked int64
	prevFwd     int64
)

func runHourlyTicker() {
	now := time.Now()
	if !sleepUntil(now.Truncate(time.Hour).Add(time.Hour), now) {
		return
	}
	recordHourSlot()
	startTicker(time.Hour, recordHourSlot)
}

func recordHourSlot() {
	total := thr.queriesTotal.Load()
	blocked := totalBlockedCount()
	fwd := thr.upstreamCalls.Load()
	rh := retentionHours()

	hourlyMu.Lock()
	ep := time.Now().Add(-time.Minute).Unix() / 3600
	hourlyRing[ep] = hourSlot{
		EpochHour: ep,
		Total:     max(total-prevTotal, 0),
		Blocked:   max(blocked-prevBlocked, 0),
		Fwd:       max(fwd-prevFwd, 0),
	}
	prevTotal, prevBlocked, prevFwd = total, blocked, fwd

	minHour := ep - int64(rh) + 1
	for k := range hourlyRing {
		if k < minHour {
			delete(hourlyRing, k)
		}
	}
	hourlyMu.Unlock()

	for _, tr := range allTopTrackers {
		tr.Prune(rh)
	}
	statClientSeen.Prune(clientSeenMaxAge)
}

func getHourlyStats() []HourlyPoint {
	now := time.Now()
	curEpoch := now.Unix() / 3600
	retHours := retentionHours()

	hourlyMu.Lock()
	ringCopy := maps.Clone(hourlyRing)
	pTot, pBlk, pFwd := prevTotal, prevBlocked, prevFwd
	hourlyMu.Unlock()

	pts := make([]HourlyPoint, retHours)
	for i := 0; i < retHours-1; i++ {
		ep := curEpoch - int64(retHours-1-i)
		pt := HourlyPoint{Label: time.Unix(ep*3600, 0).Local().Format("15:04")}
		if s, ok := ringCopy[ep]; ok {
			pt.Total, pt.Blocked, pt.Fwd = s.Total, s.Blocked, s.Fwd
		}
		pts[i] = pt
	}

	pts[retHours-1] = HourlyPoint{
		Label:   now.Format("15:04") + "…",
		Total:   max(thr.queriesTotal.Load()-pTot, 0),
		Blocked: max(totalBlockedCount()-pBlk, 0),
		Fwd:     max(thr.upstreamCalls.Load()-pFwd, 0),
	}
	return pts
}
