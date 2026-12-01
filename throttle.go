/*
File:    throttle.go
Version: 2.8.0
Last Updated: 30-Nov-2026 13:21 CET
Description:
  Adaptive AIMD admission control monitoring heap pressure and upstream fan-out.

Changes:
  2.8.0 - [OPTIMIZE/CLEANUP] Simplified pressure clamping with `min`/`max` and
          removed redundant prose comments.
  2.7.0 - [CRITICAL/FIX] Added `WithBypassUpstreamThrottle` context marker for
          internal sub-probes and background revalidations.
  2.6.0 - [CRITICAL/FIX] Expanded `initUpstreamLimit` to `max(workers*16, 128)`.
  2.5.0 - [DEAD-CODE/BLOAT] Removed trailing unused `atomic.Int64` guard.
  2.4.0 - [SECURITY/FIX] Bound `monitorLoop` to `shutdownCh`.
  2.3.0 - [LOGGING] Guarded pressure logs with `logSystem`.
  2.2.0 - [FIX] Resolved memory pressure throttling calculation.
  2.1.0 - [PERF] Wait-free `AcquireQuery` and `AcquireUpstream` gates.
*/

package main

import (
	"context"
	"fmt"
	"log"
	"runtime/metrics"
	"sync/atomic"
	"time"
)

type bypassThrottleKey struct{}

func WithBypassUpstreamThrottle(ctx context.Context) context.Context {
	return context.WithValue(ctx, bypassThrottleKey{}, true)
}

func IsBypassUpstreamThrottle(ctx context.Context) bool {
	if ctx == nil {
		return false
	}
	v, _ := ctx.Value(bypassThrottleKey{}).(bool)
	return v
}

type throttler struct {
	activeQueries     atomic.Int32
	activeUpstream    atomic.Int32
	queryLimit        atomic.Int32
	upstreamLimit     atomic.Int32
	queriesTotal      atomic.Int64
	upstreamCalls     atomic.Int64
	pressureScore     atomic.Int32
	droppedQueries    atomic.Int64
	droppedUpstream   atomic.Int64
	initQueryLimit    int32
	initUpstreamLimit int32
}

var thr throttler

func InitThrottle() {
	workers := max(int32(cfg.Server.UDPWorkers), 10)
	if cfg.Server.UDPWorkers > 0 {
		workers = int32(cfg.Server.UDPWorkers)
	}

	thr.initQueryLimit = max(workers*25, 128)
	thr.initUpstreamLimit = max(workers*16, 128)
	thr.queryLimit.Store(thr.initQueryLimit)
	thr.upstreamLimit.Store(thr.initUpstreamLimit)

	if logSystem {
		log.Printf("[THROTTLE] Adaptive admission control ready — query=%d upstream=%d (AIMD, heap+fanout signals)",
			thr.initQueryLimit, thr.initUpstreamLimit)
	}
	go thr.monitorLoop()
}

func IncrQueryTotal()   { thr.queriesTotal.Add(1) }
func IncrUpstreamCall() { thr.upstreamCalls.Add(1) }
func ReleaseQuery()     { thr.activeQueries.Add(-1) }
func ReleaseUpstream()  { thr.activeUpstream.Add(-1) }

func AcquireQuery() bool {
	if thr.activeQueries.Add(1) > thr.queryLimit.Load() {
		thr.activeQueries.Add(-1)
		thr.droppedQueries.Add(1)
		return false
	}
	return true
}

func AcquireUpstream() bool {
	if thr.activeUpstream.Add(1) > thr.upstreamLimit.Load() {
		thr.activeUpstream.Add(-1)
		thr.droppedUpstream.Add(1)
		return false
	}
	return true
}

func metricUint64(v metrics.Value) uint64 {
	switch v.Kind() {
	case metrics.KindUint64:
		return v.Uint64()
	case metrics.KindFloat64:
		return uint64(max(v.Float64(), 0))
	default:
		return 0
	}
}

func (t *throttler) monitorLoop() {
	const (
		sampleInterval = 500 * time.Millisecond
		highWater      = 70
		criticalMark   = 90
		lowWater       = 30
		logCooldown    = 10 * time.Second
	)

	workers := int32(cfg.Server.UDPWorkers)
	if workers <= 0 {
		workers = 10
	}
	minLim := max(workers*4, 32)
	qCeil, upCeil := t.initQueryLimit*4, t.initUpstreamLimit*4

	ticker := time.NewTicker(sampleInterval)
	defer ticker.Stop()

	var lastLog time.Time
	metricSamples := []metrics.Sample{{Name: "/memory/classes/heap/inuse:bytes"}}

	for {
		select {
		case <-ticker.C:
			metrics.Read(metricSamples)
			heapInuse := metricUint64(metricSamples[0].Value)

			score := t.computePressure(heapInuse, t.activeQueries.Load(), t.activeUpstream.Load())
			t.pressureScore.Store(int32(score))

			prevQ, prevUp := t.queryLimit.Load(), t.upstreamLimit.Load()
			newQ, newUp := prevQ, prevUp

			switch {
			case score >= criticalMark:
				newQ, newUp = max(prevQ/2, minLim), max(prevUp/2, minLim)
			case score >= highWater:
				newQ = max(int32(float32(prevQ)*0.85), minLim)
				newUp = max(int32(float32(prevUp)*0.85), minLim)
			case score <= lowWater:
				newQ, newUp = min(prevQ+5, qCeil), min(prevUp+5, upCeil)
			}

			t.queryLimit.Store(newQ)
			t.upstreamLimit.Store(newUp)

			if score >= highWater && time.Since(lastLog) >= logCooldown {
				if logSystem {
					log.Printf("[THROTTLE] pressure=%d/100 heap=%s | query: limit=%d active=%d dropped=%d | upstream: limit=%d active=%d dropped=%d",
						score, fmtBytes(heapInuse),
						newQ, t.activeQueries.Load(), t.droppedQueries.Load(),
						newUp, t.activeUpstream.Load(), t.droppedUpstream.Load())
				}
				lastLog = time.Now()
			}
		case <-shutdownCh:
			return
		}
	}
}

func (t *throttler) computePressure(heapInuse uint64, activeQ, activeUp int32) int {
	var memP, fanP float64
	if cfg.Server.MemoryLimitMB > 0 {
		memP = min(float64(heapInuse)/(float64(cfg.Server.MemoryLimitMB)*1024*1024*0.80), 1.0)
	}
	if activeQ > 0 {
		fanP = min(float64(activeUp)/float64(activeQ)/2.0, 1.0)
	}
	return int((0.85*memP + 0.15*fanP) * 100)
}

func fmtBytes(b uint64) string {
	switch {
	case b >= 1<<20:
		return fmt.Sprintf("%dMB", b>>20)
	case b >= 1<<10:
		return fmt.Sprintf("%dKB", b>>10)
	default:
		return fmt.Sprintf("%dB", b)
	}
}
