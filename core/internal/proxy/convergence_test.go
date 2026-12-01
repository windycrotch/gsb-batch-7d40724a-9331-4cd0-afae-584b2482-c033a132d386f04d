package proxy

import (
	"context"
	"testing"
	"time"

	"github.com/alpkeskin/rota/core/internal/database"
)

// isAvailable is a test helper exposing the locked membership check.
func (ps *PoolSelector) isAvailable(proxyID int) bool {
	ps.mu.Lock()
	defer ps.mu.Unlock()
	return ps.isAvailableLocked(proxyID)
}

// failProxyOnce drives one current-epoch failure for the given proxy through
// the chain. It marks every OTHER pool member temporarily unavailable first so
// the round-robin selector deterministically returns the target, then restores
// them — isolating the target's failure accounting.
func failProxyOnce(t *testing.T, chain *PoolChain, selIdx int, sel *PoolSelector, proxyID int) {
	t.Helper()

	sel.mu.Lock()
	var others []int
	for _, p := range sel.members {
		if p.ID != proxyID {
			others = append(others, p.ID)
		}
	}
	sel.mu.Unlock()
	for _, id := range others {
		sel.MarkUnavailable(id)
	}
	t.Cleanup(func() {
		for _, id := range others {
			sel.MarkAvailable(id)
		}
	})

	p, epoch, err := sel.SelectWithEpoch(context.Background())
	if err != nil {
		t.Fatalf("select proxy %d: %v", proxyID, err)
	}
	if p.ID != proxyID {
		t.Fatalf("selected %d, wanted %d", p.ID, proxyID)
	}
	chain.markFailed(selIdx, pickedProxy{proxy: p, selIdx: selIdx, epoch: epoch})
}

// waitFor polls condition until true or the deadline elapses.
func waitFor(t *testing.T, timeout time.Duration, condition func() bool) bool {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if condition() {
			return true
		}
		time.Sleep(20 * time.Millisecond)
	}
	return condition()
}

// TestConvergence_HealthCheckReopensAndFencesStaleFailure is the end-to-end
// target-3 convergence test through the real UsageTracker -> registry ->
// selector path:
//
//  1. request-path failures evict a proxy (epoch advances);
//  2. a health check succeeds: RecordHealthCheck flips the DB row to active and
//     the registry re-inserts the proxy (epoch advances again);
//  3. a failure belonging to the OLD attempt then lands — the chain fence must
//     discard it, leaving the recovered proxy selectable;
//  4. current-epoch failures still evict normally.
func TestConvergence_HealthCheckReopensAndFencesStaleFailure(t *testing.T) {
	db := openPoolTestDB(t)
	poolID, ids := seedPool(t, db, "roundrobin",
		[]string{"10.40.0.1:8080", "10.40.0.2:8080"},
		[]string{"active", "active"},
	)
	recoveringID := ids[0]

	// The tracker fans transitions out through the process-wide default
	// registry, so the selector under test must register there too. It is
	// unregistered on cleanup to keep the test hermetic.
	sel := &PoolSelector{
		db:          &database.DB{Pool: db.Pool},
		poolID:      poolID,
		method:      "roundrobin",
		registry:    DefaultAvailabilityRegistry,
		unavailable: make(map[int]struct{}),
		epochs:      make(map[int]uint64),
	}
	if err := sel.Refresh(context.Background()); err != nil {
		t.Fatalf("refresh: %v", err)
	}
	DefaultAvailabilityRegistry.Register(sel)
	t.Cleanup(sel.Close)
	chain := newTestChain(t, 5, sel)

	// Capture an epoch-0 pick representing an in-flight attempt.
	stalePick, err := chain.pickProxy(context.Background(), map[int]bool{})
	if err != nil {
		t.Fatalf("initial pick: %v", err)
	}

	// 1. Drive the recovering proxy to the eviction threshold. After the first
	//    eviction it is unavailable, so stop once it leaves rotation.
	for i := 0; i < chainFailureThreshold && sel.isAvailable(recoveringID); i++ {
		failProxyOnce(t, chain, 0, sel, recoveringID)
	}
	if sel.isAvailable(recoveringID) {
		t.Fatal("proxy should be evicted after threshold failures")
	}
	// The stale pick's epoch must now be older than the current one.
	sel.mu.Lock()
	epochAfterEviction := sel.epochs[recoveringID]
	sel.mu.Unlock()
	if stalePick.epoch >= epochAfterEviction {
		t.Fatalf("stale epoch %d should predate post-eviction epoch %d",
			stalePick.epoch, epochAfterEviction)
	}

	// 2. Health check succeeds through the real tracker, which notifies the
	//    registry, which re-inserts the proxy.
	if err := db.Tracker.RecordHealthCheck(context.Background(), recoveringID, true, 12, ""); err != nil {
		t.Fatalf("RecordHealthCheck(success): %v", err)
	}
	if !waitFor(t, time.Second, func() bool { return sel.isAvailable(recoveringID) }) {
		t.Fatal("recovered proxy did not re-enter rotation after health check")
	}
	var row proxyRow
	row = readProxyRow(t, db.Pool, recoveringID)
	if row.Status != "active" {
		t.Fatalf("DB status = %q, want active", row.Status)
	}

	// 3. The old attempt's failure lands late: it must be fenced off.
	chain.markFailed(0, stalePick)
	if !sel.isAvailable(recoveringID) {
		t.Fatal("stale failure re-evicted a recovered proxy (epoch fence failed)")
	}
	chain.mu.Lock()
	_, residual := chain.failCounts[recoveringID]
	chain.mu.Unlock()
	if residual {
		t.Fatal("stale failure left a residual consecutive-failure count")
	}

	// 4. Fresh, current-epoch failures still evict the proxy as before.
	for i := 0; i < chainFailureThreshold && sel.isAvailable(recoveringID); i++ {
		failProxyOnce(t, chain, 0, sel, recoveringID)
	}
	if sel.isAvailable(recoveringID) {
		t.Fatal("current-epoch failures must still evict the proxy")
	}
}

// TestConvergence_HealthCheckFailureMirrorsToSelector verifies the other
// direction: a health-check failure that flips the DB to 'failed' also evicts
// the proxy in-memory immediately (no request is dispatched to it before the
// next periodic Refresh).
func TestConvergence_HealthCheckFailureMirrorsToSelector(t *testing.T) {
	db := openPoolTestDB(t)
	poolID, ids := seedPool(t, db, "roundrobin",
		[]string{"10.50.0.1:8080", "10.50.0.2:8080"},
		[]string{"active", "active"},
	)
	deadID := ids[0]

	sel := &PoolSelector{
		db:          &database.DB{Pool: db.Pool},
		poolID:      poolID,
		method:      "roundrobin",
		registry:    DefaultAvailabilityRegistry,
		unavailable: make(map[int]struct{}),
		epochs:      make(map[int]uint64),
	}
	if err := sel.Refresh(context.Background()); err != nil {
		t.Fatalf("refresh: %v", err)
	}
	DefaultAvailabilityRegistry.Register(sel)
	t.Cleanup(sel.Close)

	if !sel.isAvailable(deadID) {
		t.Fatal("proxy should start available")
	}

	// Two periodic failures keep status active (threshold is 3), so no
	// availability transition is fanned out and the proxy stays selectable.
	for i := 0; i < 2; i++ {
		if err := db.Tracker.RecordHealthCheck(context.Background(), deadID, false, 0, "down"); err != nil {
			t.Fatalf("RecordHealthCheck(fail %d): %v", i, err)
		}
	}
	row := readProxyRow(t, db.Pool, deadID)
	if row.Status != "active" {
		t.Fatalf("after 2 periodic failures status = %q, want active", row.Status)
	}
	if !sel.isAvailable(deadID) {
		t.Fatal("sub-threshold health failures must not evict the proxy")
	}

	// Third failure flips the DB row to 'failed'; the tracker then fans the
	// transition out through the registry and the selector must evict at once.
	if err := db.Tracker.RecordHealthCheck(context.Background(), deadID, false, 0, "down"); err != nil {
		t.Fatalf("RecordHealthCheck(fail 3): %v", err)
	}
	if !waitFor(t, time.Second, func() bool { return !sel.isAvailable(deadID) }) {
		t.Fatal("threshold health-check failure did not evict the proxy in-memory")
	}
	row = readProxyRow(t, db.Pool, deadID)
	if row.Status != "failed" {
		t.Fatalf("DB status = %q, want failed", row.Status)
	}

	// An explicit registry-level failure notification (e.g. from the pool
	// service) also evicts immediately even without a DB counter change.
	DefaultAvailabilityRegistry.MarkAvailable(deadID) // restore first
	if !waitFor(t, time.Second, func() bool { return sel.isAvailable(deadID) }) {
		t.Fatal("proxy did not recover after MarkAvailable")
	}
	DefaultAvailabilityRegistry.MarkUnavailable(deadID)
	if sel.isAvailable(deadID) {
		t.Fatal("registry MarkUnavailable did not evict the proxy immediately")
	}
}
