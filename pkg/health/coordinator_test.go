package health

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"
)

// newTestStore starts an isolated miniredis and returns a store plus the
// underlying server (so tests can simulate outages and fast-forward TTLs)
// and a client closer.
func newTestStore(t *testing.T, now func() time.Time, opts ...StoreOption) (*Store, *miniredis.Miniredis) {
	t.Helper()
	mr := miniredis.RunT(t)
	rdb := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	t.Cleanup(func() { _ = rdb.Close() })
	all := append([]StoreOption{WithClock(now)}, opts...)
	return NewStore(rdb, all...), mr
}

// TestAcquireLeaseIsExclusive proves only one replica holds the slot at a
// time and that takeover after TTL expiry hands out a higher fence token.
func TestAcquireLeaseIsExclusive(t *testing.T) {
	base := time.Unix(1_700_000_000, 0)
	clock := &atomic.Value{}
	clock.Store(base)
	store, mr := newTestStore(t, func() time.Time { return clock.Load().(time.Time) },
		WithLeaseTTL(70*time.Second))
	ctx := context.Background()

	l1, err := store.AcquireLease(ctx, "r1", "nodeA")
	if err != nil {
		t.Fatalf("first acquire: %v", err)
	}
	if _, err := store.AcquireLease(ctx, "r1", "nodeB"); !errors.Is(err, ErrNotHeld) {
		t.Fatalf("second acquire = %v, want ErrNotHeld", err)
	}

	// Renewal by the owner succeeds; a foreign node cannot renew.
	if err := store.RenewLease(ctx, l1, "nodeA"); err != nil {
		t.Fatalf("owner renew: %v", err)
	}
	if err := store.RenewLease(ctx, l1, "nodeB"); !errors.Is(err, ErrNotHeld) {
		t.Fatalf("foreign renew = %v, want ErrNotHeld", err)
	}

	// Fast-forward past the TTL: nodeB takes over with a newer generation.
	mr.FastForward(71 * time.Second)
	l2, err := store.AcquireLease(ctx, "r1", "nodeB")
	if err != nil {
		t.Fatalf("takeover acquire after expiry: %v", err)
	}
	if l2.Fence <= l1.Fence {
		t.Fatalf("takeover fence %d not greater than %d", l2.Fence, l1.Fence)
	}

	// nodeA's stale renewal/release must not touch nodeB's lease.
	if err := store.RenewLease(ctx, l1, "nodeA"); !errors.Is(err, ErrNotHeld) {
		t.Fatalf("stale owner renew = %v, want ErrNotHeld", err)
	}
	if err := store.ReleaseLease(ctx, l1, "nodeA"); err != nil {
		t.Fatalf("stale release: %v", err)
	}
	got, err := mr.Get(store.leaseKey("r1"))
	if err != nil || got != "nodeB" {
		t.Fatalf("lease value = %q (err %v), want nodeB (stale release must not clear it)", got, err)
	}
}

// TestPublishFencingBlocksOlderOutcome ensures an old generation can never
// overwrite a newer published result, even when probes finish out of order.
func TestPublishFencingBlocksOlderOutcome(t *testing.T) {
	now := time.Unix(1_700_000_000, 0)
	store, _ := newTestStore(t, func() time.Time { return now })
	ctx := context.Background()
	router := "r1"

	older := Outcome{Healthy: false, Checked: now.Add(-time.Minute), Source: "A", Fence: 1}
	newer := Outcome{Healthy: true, Checked: now, Source: "B", Fence: 2}

	if err := store.Publish(ctx, router, newer); err != nil {
		t.Fatalf("publish newer: %v", err)
	}
	if err := store.Publish(ctx, router, older); !errors.Is(err, ErrStalePublish) {
		t.Fatalf("publish older = %v, want ErrStalePublish", err)
	}
	got, err := store.ReadOutcome(ctx, router)
	if err != nil {
		t.Fatalf("read: %v", err)
	}
	if !got.Healthy || got.Fence != 2 {
		t.Fatalf("published state overwritten by stale outcome: %+v", got)
	}

	// An equal-generation republish (same holder's retry) is allowed and
	// refreshes the TTL; a greater generation wins.
	sameGen := Outcome{Healthy: false, Checked: now.Add(time.Second), Source: "B2", Fence: 2}
	if err := store.Publish(ctx, router, sameGen); err != nil {
		t.Fatalf("same-gen republish: %v", err)
	}
	next := Outcome{Healthy: true, Checked: now.Add(2 * time.Second), Source: "C", Fence: 3}
	if err := store.Publish(ctx, router, next); err != nil {
		t.Fatalf("newer-gen publish: %v", err)
	}
	got, _ = store.ReadOutcome(ctx, router)
	if got.Fence != 3 || !got.Healthy {
		t.Fatalf("want fence 3 healthy, got %+v", got)
	}
}

// TestStateTTLExpiry proves published outcomes disappear on their own when
// no holder keeps refreshing them, which is what makes takeover visible.
func TestStateTTLExpiry(t *testing.T) {
	base := time.Unix(1_700_000_000, 0)
	clock := &atomic.Value{}
	clock.Store(base)
	store, mr := newTestStore(t, func() time.Time { return clock.Load().(time.Time) },
		WithStateTTL(5*time.Minute))
	ctx := context.Background()
	if err := store.Publish(ctx, "r", Outcome{Healthy: true, Checked: base, Fence: 1}); err != nil {
		t.Fatal(err)
	}
	mr.FastForward(4 * time.Minute)
	if _, err := store.ReadOutcome(ctx, "r"); err != nil {
		t.Fatalf("state should survive within TTL: %v", err)
	}
	mr.FastForward(2 * time.Minute)
	if _, err := store.ReadOutcome(ctx, "r"); !errors.Is(err, ErrNoState) {
		t.Fatalf("after TTL err = %v, want ErrNoState", err)
	}
}

// TestReadMissingState covers the cold-start read path.
func TestReadMissingState(t *testing.T) {
	store, _ := newTestStore(t, time.Now)
	if _, err := store.ReadOutcome(context.Background(), "ghost"); !errors.Is(err, ErrNoState) {
		t.Fatalf("err = %v, want ErrNoState", err)
	}
}

// probeGuard is a process-wide guard asserting that no router is probed by
// two replicas concurrently, regardless of which fakeProbe instance fires.
var (
	probeGuardMu  sync.Mutex
	probeGuard    = map[string]int{}
	probeGuardMax = map[string]int{}
)

// fakeProbe records how often each router was probed and returns scripted
// verdicts, letting tests assert mutual exclusion and adoption.
type fakeProbe struct {
	mu      sync.Mutex
	counts  map[string]int
	active  map[string]int
	verdict map[string]bool
	gate    map[string]chan struct{}
	maxSeen map[string]int
	tag     string
}

func newFakeProbe() *fakeProbe {
	return &fakeProbe{
		counts:  make(map[string]int),
		active:  make(map[string]int),
		verdict: make(map[string]bool),
		gate:    make(map[string]chan struct{}),
		maxSeen: make(map[string]int),
	}
}

func (f *fakeProbe) probe(ctx context.Context, router string) (bool, error) {
	probeGuardMu.Lock()
	probeGuard[router]++
	if probeGuard[router] > probeGuardMax[router] {
		probeGuardMax[router] = probeGuard[router]
	}
	f.mu.Lock()
	f.counts[router]++
	f.active[router]++
	if f.active[router] > f.maxSeen[router] {
		f.maxSeen[router] = f.active[router]
	}
	gate := f.gate[router]
	healthy := f.verdict[router]
	f.mu.Unlock()
	probeGuardMu.Unlock()
	if gate != nil {
		select {
		case <-gate:
		case <-ctx.Done():
		}
	}
	probeGuardMu.Lock()
	probeGuard[router]--
	probeGuardMu.Unlock()
	f.mu.Lock()
	f.active[router]--
	f.mu.Unlock()
	return healthy, nil
}

func (f *fakeProbe) calls(router string) int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.counts[router]
}

func (f *fakeProbe) concurrentMax(router string) int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.maxSeen[router]
}

// TestCoordinatorSingleProbeAtATime stands up three replicas sharing one
// Redis and proves that across many sweeps every router is probed by at
// most one replica per sweep and all replicas converge on one verdict.
func TestCoordinatorSingleProbeAtATime(t *testing.T) {
	mr := miniredis.RunT(t)
	routers := []string{"r1", "r2", "r3"}
	now := time.Unix(1_700_000_000, 0)
	var clockTick atomic.Int64
	clockNow := func() time.Time {
		return now.Add(time.Duration(clockTick.Load()) * time.Second)
	}

	type replica struct {
		coord *Coordinator
		probe *fakeProbe
	}
	var reps []replica
	for i := 0; i < 3; i++ {
		rdb := redis.NewClient(&redis.Options{Addr: mr.Addr()})
		t.Cleanup(func() { _ = rdb.Close() })
		store := NewStore(rdb,
			WithClock(clockNow),
			WithLeaseTTL(30*time.Second))
		fp := newFakeProbe()
		for _, r := range routers {
			fp.verdict[r] = true
		}
		coord := NewCoordinator(store, fmt.Sprintf("node-%d", i),
			func() []string { return routers },
			fp.probe,
			WithInterval(time.Hour),
			WithFreshness(2*time.Minute),
			WithConcurrency(4))
		reps = append(reps, replica{coord, fp})
	}

	// Drive N concurrent sweeps. With stable ownership exactly one replica
	// wins each router's lease on the first sweep and stays its sole prober
	// for every subsequent sweep; the others only adopt published outcomes.
	for sweep := 0; sweep < 6; sweep++ {
		clockTick.Add(10)
		var wg sync.WaitGroup
		for _, rp := range reps {
			wg.Add(1)
			go func(c *Coordinator) { defer wg.Done(); c.SweepOnce(context.Background()) }(rp.coord)
		}
		wg.Wait()
	}

	for _, router := range routers {
		var holders, totalProbes int
		for _, rp := range reps {
			n := rp.probe.calls(router)
			totalProbes += n
			if n > 0 {
				holders++
			}
			if rp.probe.concurrentMax(router) > 1 {
				t.Fatalf("router %s: %d concurrent probes inside one replica", router, rp.probe.concurrentMax(router))
			}
		}
		if totalProbes == 0 {
			t.Fatalf("router %s was never probed", router)
		}
		if holders != 1 {
			t.Fatalf("router %s had %d probing replicas; want exactly one stable holder", router, holders)
		}
		if totalProbes != 6 {
			t.Fatalf("router %s probed %d times across 6 sweeps; want exactly 6 from the single holder", router, totalProbes)
		}
		if probeGuardMax[router] > 1 {
			t.Fatalf("router %s: %d replicas probed concurrently", router, probeGuardMax[router])
		}
		for i, rp := range reps {
			snap, ok := rp.coord.Snapshot(router)
			if !ok {
				t.Fatalf("replica %d has no snapshot for %s", i, router)
			}
			if !snap.Healthy {
				t.Fatalf("replica %d did not converge to healthy for %s: %+v", i, router, snap)
			}
		}
	}

	// After the holder's lease expires (holder process gone), a follower
	// takes over on its next sweep and becomes the new sole prober.
	mr.FastForward(31 * time.Second)
	clockTick.Add(120)
	var wg sync.WaitGroup
	for _, rp := range reps {
		wg.Add(1)
		go func(c *Coordinator) { defer wg.Done(); c.SweepOnce(context.Background()) }(rp.coord)
	}
	wg.Wait()
	for _, router := range routers {
		if probeGuardMax[router] > 1 {
			t.Fatalf("router %s: concurrent probing during takeover", router)
		}
	}
}

// TestFollowerAdoptsNewOutcomeNextSweep verifies the headline freshness
// requirement: after the holder publishes a changed verdict, every follower
// adopts it on its very next sweep with the matching timestamp.
func TestFollowerAdoptsNewOutcomeNextSweep(t *testing.T) {
	mr := miniredis.RunT(t)
	base := time.Unix(1_700_000_000, 0)
	var clockTick atomic.Int64
	clockNow := func() time.Time { return base.Add(time.Duration(clockTick.Load()) * time.Second) }
	ctx := context.Background()
	router := "r1"

	newNode := func(id string, fp *fakeProbe) *Coordinator {
		rdb := redis.NewClient(&redis.Options{Addr: mr.Addr()})
		t.Cleanup(func() { _ = rdb.Close() })
		return NewCoordinator(
			NewStore(rdb, WithClock(clockNow), WithLeaseTTL(30*time.Second)),
			id, func() []string { return []string{router} }, fp.probe,
			WithInterval(time.Hour), WithFreshness(90*time.Second), WithConcurrency(1))
	}

	holderProbe := newFakeProbe()
	holderProbe.verdict[router] = true
	holder := newNode("holder", holderProbe)
	followProbe := newFakeProbe()
	follower := newNode("follower", followProbe)

	// Sweep 1: holder publishes healthy.
	clockTick.Add(1)
	holder.SweepOnce(ctx)
	clockTick.Add(1)
	follower.SweepOnce(ctx)

	snap, ok := follower.Snapshot(router)
	if !ok || !snap.Healthy || snap.Source != "peer:holder" {
		t.Fatalf("follower did not adopt holder verdict: %+v ok=%v", snap, ok)
	}
	if followProbe.calls(router) != 0 {
		t.Fatalf("follower probed locally %d times; it should only read published state", followProbe.calls(router))
	}

	// The router fails: holder's next probe publishes unhealthy and the
	// follower's next sweep must reflect it immediately.
	holderProbe.verdict[router] = false
	clockTick.Add(60)
	holder.SweepOnce(ctx)
	failureTime := clockNow()
	clockTick.Add(1)
	follower.SweepOnce(ctx)

	snap, _ = follower.Snapshot(router)
	if snap.Healthy {
		t.Fatalf("follower kept stale healthy verdict after router failure")
	}
	if !snap.Checked.Equal(failureTime) {
		t.Fatalf("adopted timestamp %v != last probe time %v", snap.Checked, failureTime)
	}
	if snap.Fence == 0 {
		t.Fatalf("adopted snapshot lost its fencing token")
	}

	// Recovery flips it back.
	holderProbe.verdict[router] = true
	clockTick.Add(60)
	holder.SweepOnce(ctx)
	recoveryTime := clockNow()
	clockTick.Add(1)
	follower.SweepOnce(ctx)
	snap, _ = follower.Snapshot(router)
	if !snap.Healthy || !snap.Checked.Equal(recoveryTime) {
		t.Fatalf("follower did not adopt recovery: %+v", snap)
	}
}

// TestTakeoverAfterHolderVanishes simulates a holder crash: its lease
// expires, a survivor acquires the next generation, probes, and publishes.
// All replicas share one miniredis, as they would share one real Redis.
func TestTakeoverAfterHolderVanishes(t *testing.T) {
	mr := miniredis.RunT(t)
	base := time.Unix(1_700_000_000, 0)
	var clockTick atomic.Int64
	clockNow := func() time.Time { return base.Add(time.Duration(clockTick.Load()) * time.Second) }
	ctx := context.Background()
	router := "r1"

	newStore := func() *Store {
		rdb := redis.NewClient(&redis.Options{Addr: mr.Addr()})
		t.Cleanup(func() { _ = rdb.Close() })
		return NewStore(rdb, WithClock(clockNow),
			WithLeaseTTL(30*time.Second))
	}

	holderProbe := newFakeProbe()
	holderProbe.verdict[router] = true
	holder := NewCoordinator(newStore(), "holder",
		func() []string { return []string{router} }, holderProbe.probe,
		WithInterval(time.Hour), WithFreshness(90*time.Second))
	clockTick.Add(1)
	holder.SweepOnce(ctx)
	firstFence, err := newStore().debugFence(ctx, router)
	if err != nil || firstFence == 0 {
		t.Fatalf("fence counter not initialised: %v", err)
	}

	// Holder process dies. The survivor starts with an empty memory and
	// shares the same Redis data.
	survivorProbe := newFakeProbe()
	survivorProbe.verdict[router] = false
	survivor := NewCoordinator(newStore(), "survivor",
		func() []string { return []string{router} }, survivorProbe.probe,
		WithInterval(time.Hour), WithFreshness(90*time.Second))

	// While the holder's lease is still alive the survivor cannot probe;
	// the fresh published outcome is adopted instead.
	clockTick.Add(1)
	survivor.SweepOnce(ctx)
	if survivorProbe.calls(router) != 0 {
		t.Fatalf("survivor probed while holder lease was alive")
	}
	if snap, ok := survivor.Snapshot(router); !ok || !snap.Healthy || snap.Fence != firstFence {
		t.Fatalf("survivor did not adopt holder outcome: %+v ok=%v", snap, ok)
	}

	// Lease expires in Redis time; the survivor takes over with a newer
	// generation and its own (unhealthy) verdict becomes authoritative.
	mr.FastForward(31 * time.Second)
	clockTick.Add(120) // wall clock also moves past the freshness window
	survivor.SweepOnce(ctx)
	if survivorProbe.calls(router) != 1 {
		t.Fatalf("survivor did not take over after lease expiry, calls=%d", survivorProbe.calls(router))
	}
	snap, ok := survivor.Snapshot(router)
	if !ok || snap.Healthy || snap.Source != "local:survivor" {
		t.Fatalf("takeover snapshot wrong: %+v ok=%v", snap, ok)
	}
	if snap.Fence <= firstFence {
		t.Fatalf("takeover fence %d not greater than holder fence %d", snap.Fence, firstFence)
	}
	published, err := newStore().ReadOutcome(ctx, router)
	if err != nil || published.Healthy || published.Fence != snap.Fence {
		t.Fatalf("published state after takeover wrong: %+v err=%v", published, err)
	}
}

// TestPublishFailureKeepsLastAdoptedState forces Redis to fail the publish
// command and asserts the replica's in-memory snapshot does not diverge
// from the previously published value.
func TestPublishFailureKeepsLastAdoptedState(t *testing.T) {
	mr := miniredis.RunT(t)
	now := time.Unix(1_700_000_000, 0)
	var clockTick atomic.Int64
	clockNow := func() time.Time { return now.Add(time.Duration(clockTick.Load()) * time.Second) }
	ctx := context.Background()
	router := "r1"

	rdb := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	t.Cleanup(func() { _ = rdb.Close() })
	store := NewStore(rdb, WithClock(clockNow),
		WithLeaseTTL(30*time.Second))

	// Seed a published healthy outcome (fence 1) which the coordinator has
	// adopted on a previous sweep.
	if err := store.Publish(ctx, router, Outcome{Healthy: true, Checked: clockNow(), Source: "peer", Fence: 1}); err != nil {
		t.Fatal(err)
	}
	fp := newFakeProbe()
	coord := NewCoordinator(store, "node", func() []string { return []string{router} }, fp.probe,
		WithInterval(time.Hour), WithFreshness(90*time.Second))
	coord.apply(router, Snapshot{Healthy: true, Checked: clockNow(), Source: "peer:peer", Fence: 1})

	// Now the local probe says unhealthy, but Redis goes away before the
	// publish lands.
	fp.verdict[router] = false
	mr.SetError("ERR simulated redis outage")
	clockTick.Add(30)
	coord.SweepOnce(ctx)
	mr.SetError("")

	snap, _ := coord.Snapshot(router)
	if !snap.Healthy {
		t.Fatalf("publish failure changed in-memory state to %+v; want last adopted healthy", snap)
	}
	if snap.Source != "peer:peer" {
		t.Fatalf("snapshot source changed after failed publish: %s", snap.Source)
	}

	// Once Redis recovers, the next sweep re-acquires and publishes its real
	// verdict, which then becomes the adopted state.
	clockTick.Add(30)
	coord.SweepOnce(ctx)
	snap, _ = coord.Snapshot(router)
	if snap.Healthy {
		t.Fatalf("recovered sweep did not adopt the real unhealthy verdict")
	}
}

// TestStalePeerOutcomeNeverOverwritesNewerLocalState ages a published
// outcome beyond the freshness window and checks the coordinator keeps its
// current snapshot rather than stepping backwards.
func TestStalePeerOutcomeNeverOverwritesNewerLocalState(t *testing.T) {
	mr := miniredis.RunT(t)
	base := time.Unix(1_700_000_000, 0)
	var clockTick atomic.Int64
	clockNow := func() time.Time { return base.Add(time.Duration(clockTick.Load()) * time.Second) }
	ctx := context.Background()
	router := "r1"

	rdb := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	t.Cleanup(func() { _ = rdb.Close() })
	store := NewStore(rdb, WithClock(clockNow),
		WithLeaseTTL(30*time.Second))

	// Newest adopted state: fence 5, healthy, produced "now".
	coord := NewCoordinator(store, "node", func() []string { return []string{router} },
		newFakeProbe().probe, WithInterval(time.Hour), WithFreshness(60*time.Second))
	coord.apply(router, Snapshot{Healthy: true, Checked: clockNow(), Source: "local:node", Fence: 5})

	// Redis carries an older, stale unhealthy verdict (fence 2). Seed a
	// live lease owned by another node so this replica takes the follower
	// branch and tries to adopt it instead of probing.
	if err := store.Publish(ctx, router, Outcome{
		Healthy: false, Checked: clockNow().Add(-10 * time.Minute), Source: "old", Fence: 2,
	}); err != nil {
		t.Fatal(err)
	}
	mr.Set(store.leaseKey(router), "other-node")
	mr.SetTTL(store.leaseKey(router), 30*time.Second)
	mr.Set(store.tokenKey(router), "5")
	mr.SetTTL(store.tokenKey(router), 30*time.Second)

	coord.SweepOnce(ctx)

	snap, _ := coord.Snapshot(router)
	if !snap.Healthy || snap.Fence != 5 {
		t.Fatalf("stale peer outcome overwrote newer state: %+v", snap)
	}
}

// TestRunStopsCleanlyOnContextCancel verifies the sweep goroutine exits and
// in-flight probes are awaited when the service shuts down.
func TestRunStopsCleanlyOnContextCancel(t *testing.T) {
	mr := miniredis.RunT(t)
	rdb := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	t.Cleanup(func() { _ = rdb.Close() })

	router := "r1"
	fp := newFakeProbe()
	gate := make(chan struct{})
	fp.gate[router] = gate
	fp.verdict[router] = true

	coord := NewCoordinator(NewStore(rdb, WithLeaseTTL(30*time.Second)),
		"node", func() []string { return []string{router} }, fp.probe,
		WithInterval(10*time.Millisecond))

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { coord.Run(ctx); close(done) }()

	// Wait until the first sweep's probe is in flight, then cancel and
	// release the probe; Run must return rather than leak the goroutine.
	deadline := time.Now().Add(5 * time.Second)
	for fp.calls(router) == 0 && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	if fp.calls(router) == 0 {
		t.Fatal("probe never started")
	}
	cancel()
	close(gate)
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("coordinator did not stop after context cancellation")
	}
}

// TestUncoordinatedStoreProbesLocally covers the nil-Redis single-replica
// path: every sweep probes and applies locally with no fencing.
func TestUncoordinatedStoreProbesLocally(t *testing.T) {
	fp := newFakeProbe()
	fp.verdict["r1"] = true
	coord := NewCoordinator(NewStore(nil), "solo",
		func() []string { return []string{"r1"} }, fp.probe, WithInterval(time.Hour))
	ctx := context.Background()
	coord.SweepOnce(ctx)
	if fp.calls("r1") != 1 {
		t.Fatalf("local probe calls = %d, want 1", fp.calls("r1"))
	}
	snap, ok := coord.Snapshot("r1")
	if !ok || !snap.Healthy || snap.Source != "local" {
		t.Fatalf("uncoordinated snapshot wrong: %+v ok=%v", snap, ok)
	}
}

// TestOnChangeFiresOnTransition checks the gRPC-health callback contract:
// it fires only on healthy-bit flips and carries the adopted snapshot.
func TestOnChangeFiresOnTransition(t *testing.T) {
	mr := miniredis.RunT(t)
	rdb := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	t.Cleanup(func() { _ = rdb.Close() })
	ctx := context.Background()
	router := "r1"

	fp := newFakeProbe()
	fp.verdict[router] = true
	coord := NewCoordinator(NewStore(rdb, WithLeaseTTL(30*time.Second)), "node",
		func() []string { return []string{router} }, fp.probe, WithInterval(time.Hour))
	var events []bool
	var mu sync.Mutex
	coord.OnHealthyChange(func(_ string, s Snapshot) {
		mu.Lock()
		events = append(events, s.Healthy)
		mu.Unlock()
	})

	coord.SweepOnce(ctx) // healthy transition
	coord.SweepOnce(ctx) // no change (lease released; reacquires, same verdict)
	fp.verdict[router] = false
	coord.SweepOnce(ctx) // unhealthy transition
	coord.SweepOnce(ctx) // no change

	mu.Lock()
	defer mu.Unlock()
	want := []bool{true, false}
	if len(events) != len(want) {
		t.Fatalf("transition events = %v, want %v", events, want)
	}
	for i := range want {
		if events[i] != want[i] {
			t.Fatalf("event %d = %v, want %v", i, events[i], want[i])
		}
	}
}
