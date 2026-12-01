package proxy

import (
	"context"
	"fmt"
	"sync"
	"testing"

	"github.com/alpkeskin/rota/core/internal/models"
)

// testProxy builds a minimal pool member.
func testProxy(id int) *models.Proxy {
	return &models.Proxy{ID: id, Address: fmt.Sprintf("10.0.0.%d:8080", id), Protocol: "http", Status: "active"}
}

// newTestPoolSelector builds a selector backed by an isolated registry and the
// given members, bypassing the database (same-package test access).
func newTestPoolSelector(t *testing.T, poolID int, method string, stick int, proxies ...*models.Proxy) *PoolSelector {
	t.Helper()
	reg := NewAvailabilityRegistry()
	ps := &PoolSelector{
		poolID:      poolID,
		method:      method,
		stick:       stick,
		registry:    reg,
		unavailable: make(map[int]struct{}),
		epochs:      make(map[int]uint64),
		members:     proxies,
	}
	ps.reconcileLocked()
	reg.Register(ps)
	t.Cleanup(ps.Close)
	return ps
}

// TestPoolSelector_RoundRobinCyclesAndBounds verifies basic round-robin over a
// consistent snapshot: every pick is a current member, each is served equally,
// and no index ever goes out of bounds.
func TestPoolSelector_RoundRobinCyclesAndBounds(t *testing.T) {
	ps := newTestPoolSelector(t, 1, "roundrobin", 0, testProxy(1), testProxy(2), testProxy(3))

	seen := make(map[int]int)
	for i := 0; i < 9; i++ {
		p, err := ps.Select(context.Background())
		if err != nil {
			t.Fatalf("select %d: %v", i, err)
		}
		if p.ID < 1 || p.ID > 3 {
			t.Fatalf("selected proxy %d outside membership", p.ID)
		}
		seen[p.ID]++
	}
	for id := 1; id <= 3; id++ {
		if seen[id] != 3 {
			t.Fatalf("proxy %d served %d times, want 3", id, seen[id])
		}
	}
}

// TestPoolSelector_RefreshShrinkGrowNoOutOfBounds is the target-2 cursor
// regression: a refresh that removes the cursor's proxy, then re-adds members,
// must never panic, skip a healthy proxy, or index out of bounds.
func TestPoolSelector_RefreshShrinkGrowNoOutOfBounds(t *testing.T) {
	ps := newTestPoolSelector(t, 1, "roundrobin", 0, testProxy(1), testProxy(2), testProxy(3))

	// Advance the cursor onto proxy 2.
	first, _ := ps.Select(context.Background())
	second, _ := ps.Select(context.Background())
	if first.ID != 1 || second.ID != 2 {
		t.Fatalf("unexpected initial order: %d, %d", first.ID, second.ID)
	}

	// Refresh down to one member that is NOT the cursor's proxy.
	ps.mu.Lock()
	ps.members = []*models.Proxy{testProxy(3)}
	ps.reconcileLocked()
	ps.mu.Unlock()

	for i := 0; i < 5; i++ {
		p, err := ps.Select(context.Background())
		if err != nil {
			t.Fatalf("select after shrink: %v", err)
		}
		if p.ID != 3 {
			t.Fatalf("only proxy 3 should be selectable, got %d", p.ID)
		}
	}

	// Refresh back to three members: cursor must re-resolve and rotate normally.
	ps.mu.Lock()
	ps.members = []*models.Proxy{testProxy(1), testProxy(2), testProxy(3)}
	ps.reconcileLocked()
	ps.mu.Unlock()

	got := make(map[int]bool)
	for i := 0; i < 6; i++ {
		p, err := ps.Select(context.Background())
		if err != nil {
			t.Fatalf("select after grow: %v", err)
		}
		got[p.ID] = true
	}
	if len(got) != 3 {
		t.Fatalf("expected all 3 proxies reachable after grow, got %v", got)
	}
}

// TestPoolSelector_EvictionExcludesProxy covers target 1: once a proxy is
// removed it is never selected, and the surviving proxies still rotate.
func TestPoolSelector_EvictionExcludesProxy(t *testing.T) {
	ps := newTestPoolSelector(t, 1, "roundrobin", 0, testProxy(1), testProxy(2), testProxy(3))

	ps.RemoveProxy(2)
	avail, members := ps.Snapshot()
	if len(avail) != 2 || len(members) != 3 {
		t.Fatalf("after eviction: available=%v members=%v", avail, members)
	}
	for _, id := range avail {
		if id == 2 {
			t.Fatal("evicted proxy 2 still selectable")
		}
	}

	for i := 0; i < 10; i++ {
		p, err := ps.Select(context.Background())
		if err != nil {
			t.Fatalf("select: %v", err)
		}
		if p.ID == 2 {
			t.Fatal("selected evicted proxy 2")
		}
	}
}

// TestPoolSelector_RecoveryReentersRotation covers target 1's recovery half:
// a health-check MarkAvailable puts the proxy back and it is selected again,
// with the cursor never landing out of bounds in between.
func TestPoolSelector_RecoveryReentersRotation(t *testing.T) {
	ps := newTestPoolSelector(t, 1, "roundrobin", 0, testProxy(1), testProxy(2))

	ps.MarkUnavailable(1)
	if ps.HasActive() == false {
		t.Fatal("proxy 2 should keep the pool active")
	}
	for i := 0; i < 5; i++ {
		p, _ := ps.Select(context.Background())
		if p.ID == 1 {
			t.Fatal("evicted proxy 1 must not be selected")
		}
	}

	// Health check recovers proxy 1.
	ps.MarkAvailable(1)
	avail, _ := ps.Snapshot()
	if len(avail) != 2 {
		t.Fatalf("after recovery expected 2 available, got %v", avail)
	}
	hit := false
	for i := 0; i < 6; i++ {
		p, _ := ps.Select(context.Background())
		if p.ID == 1 {
			hit = true
		}
	}
	if !hit {
		t.Fatal("recovered proxy 1 was never selected again")
	}
}

// TestPoolSelector_StickHonorsCountAndReconciles verifies stick mode serves the
// stick count on one proxy then advances, and that eviction/refresh cannot
// corrupt the stick cursor or over-serve a proxy.
func TestPoolSelector_StickHonorsCountAndReconciles(t *testing.T) {
	const stick = 3
	ps := newTestPoolSelector(t, 1, "stick", stick, testProxy(1), testProxy(2), testProxy(3))

	first, _ := ps.Select(context.Background())
	for i := 0; i < stick-1; i++ {
		p, err := ps.Select(context.Background())
		if err != nil {
			t.Fatalf("stick select: %v", err)
		}
		if p.ID != first.ID {
			t.Fatalf("stick proxy changed before serving %d requests", stick)
		}
	}
	// Next pick must advance to a different proxy.
	next, err := ps.Select(context.Background())
	if err != nil {
		t.Fatalf("advance select: %v", err)
	}
	if next.ID == first.ID {
		t.Fatal("stick cursor did not advance after stick count")
	}

	// Evict the current stick proxy while it is active: cursor must re-resolve
	// to a surviving proxy and stickServed reset, with no out-of-bounds access.
	ps.MarkUnavailable(next.ID)
	for i := 0; i < stick*2; i++ {
		p, err := ps.Select(context.Background())
		if err != nil {
			t.Fatalf("post-eviction stick select: %v", err)
		}
		if p.ID == next.ID {
			t.Fatal("selected evicted stick proxy")
		}
	}
}

// TestPoolSelector_RandomNeverPicksEvicted covers the random strategy.
func TestPoolSelector_RandomNeverPicksEvicted(t *testing.T) {
	ps := newTestPoolSelector(t, 1, "random", 0, testProxy(1), testProxy(2), testProxy(3), testProxy(4))
	ps.MarkUnavailable(2)
	ps.MarkUnavailable(4)

	for i := 0; i < 50; i++ {
		p, err := ps.Select(context.Background())
		if err != nil {
			t.Fatalf("random select: %v", err)
		}
		if p.ID == 2 || p.ID == 4 {
			t.Fatalf("random selected evicted proxy %d", p.ID)
		}
	}
}

// TestPoolSelector_RefreshDropsStaleEviction verifies that a proxy which left
// the pool has its eviction/epoch bookkeeping removed, and a proxy still
// evicted stays excluded after a refresh that re-loads it as a member.
func TestPoolSelector_RefreshDropsStaleEviction(t *testing.T) {
	ps := newTestPoolSelector(t, 1, "roundrobin", 0, testProxy(1), testProxy(2), testProxy(3))
	ps.MarkUnavailable(2)

	// Proxy 2 leaves the pool entirely.
	ps.mu.Lock()
	ps.members = []*models.Proxy{testProxy(1), testProxy(3)}
	ps.reconcileLocked()
	ps.mu.Unlock()

	ps.mu.Lock()
	_, stillTracked := ps.unavailable[2]
	_, epochTracked := ps.epochs[2]
	ps.mu.Unlock()
	if stillTracked || epochTracked {
		t.Fatal("bookkeeping for removed member 2 was not cleaned up")
	}

	// Proxy 2 rejoins the pool: it starts clean (selectable), not stuck evicted.
	ps.mu.Lock()
	ps.members = []*models.Proxy{testProxy(1), testProxy(2), testProxy(3)}
	ps.reconcileLocked()
	ps.mu.Unlock()
	avail, _ := ps.Snapshot()
	found := false
	for _, id := range avail {
		if id == 2 {
			found = true
		}
	}
	if !found {
		t.Fatal("re-joined proxy 2 should be selectable after refresh")
	}
}

// TestPoolSelector_EpochBumpsOnTransitions confirms every availability
// transition bumps the epoch, which the chain uses to fence stale failures.
func TestPoolSelector_EpochBumpsOnTransitions(t *testing.T) {
	ps := newTestPoolSelector(t, 1, "roundrobin", 0, testProxy(1))
	_, e0, err := ps.SelectWithEpoch(context.Background())
	if err != nil {
		t.Fatalf("initial select: %v", err)
	}

	ps.MarkUnavailable(1)
	ps.mu.Lock()
	e1 := ps.epochs[1]
	ps.mu.Unlock()
	if e1 <= e0 {
		t.Fatalf("epoch did not bump on eviction: %d -> %d", e0, e1)
	}

	ps.MarkAvailable(1)
	ps.mu.Lock()
	e2 := ps.epochs[1]
	ps.mu.Unlock()
	if e2 <= e1 {
		t.Fatalf("epoch did not bump on recovery: %d -> %d", e1, e2)
	}
}

// TestPoolSelector_ConcurrentSelectAndRefresh is the target-2 stress test:
// many goroutines selecting while membership refreshes and availability flips.
// It must never panic, return a nil/non-member proxy, or go out of bounds.
func TestPoolSelector_ConcurrentSelectAndRefresh(t *testing.T) {
	ps := newTestPoolSelector(t, 7, "roundrobin", 0, testProxy(1), testProxy(2), testProxy(3), testProxy(4))

	var selectorWg, workerWg sync.WaitGroup
	stop := make(chan struct{})

	// Selectors run until stop is closed.
	for g := 0; g < 8; g++ {
		selectorWg.Add(1)
		go func() {
			defer selectorWg.Done()
			for {
				select {
				case <-stop:
					return
				default:
				}
				p, err := ps.Select(context.Background())
				if err != nil {
					continue // pool momentarily empty is a valid outcome
				}
				if p == nil || p.ID < 1 || p.ID > 4 {
					t.Errorf("invalid selection: %+v", p)
					return
				}
			}
		}()
	}

	// Refreshers swapping snapshots of varying sizes (including empty).
	for g := 0; g < 4; g++ {
		workerWg.Add(1)
		go func() {
			defer workerWg.Done()
			for i := 0; i < 200; i++ {
				ps.mu.Lock()
				switch i % 4 {
				case 0:
					ps.members = []*models.Proxy{testProxy(1), testProxy(2), testProxy(3), testProxy(4)}
				case 1:
					ps.members = []*models.Proxy{testProxy(2)}
				case 2:
					ps.members = nil
				case 3:
					ps.members = []*models.Proxy{testProxy(1), testProxy(3)}
				}
				ps.reconcileLocked()
				ps.mu.Unlock()
			}
		}()
	}

	// Availability flippers.
	for g := 0; g < 4; g++ {
		workerWg.Add(1)
		go func(g int) {
			defer workerWg.Done()
			id := (g % 4) + 1
			for i := 0; i < 200; i++ {
				if i%2 == 0 {
					ps.MarkUnavailable(id)
				} else {
					ps.MarkAvailable(id)
				}
			}
		}(g)
	}

	// Once all bounded workers finish, tell selectors to stop, then join them.
	workerWg.Wait()
	close(stop)
	selectorWg.Wait()
}

// TestPoolSelector_EmptyPoolReturnsError ensures an empty pool reports an
// error rather than panicking (acceptance: never an empty/nil selection).
func TestPoolSelector_EmptyPoolReturnsError(t *testing.T) {
	ps := newTestPoolSelector(t, 1, "roundrobin", 0)
	if ps.HasActive() {
		t.Fatal("fresh empty selector should have no active proxies")
	}
	if _, err := ps.Select(context.Background()); err == nil {
		t.Fatal("expected error selecting from empty pool")
	}
}
