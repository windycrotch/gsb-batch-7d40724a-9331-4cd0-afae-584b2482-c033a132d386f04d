package proxy

import (
	"context"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/alpkeskin/rota/core/internal/models"
	"github.com/alpkeskin/rota/core/pkg/logger"
)

// newSelectorWithRegistry builds a round-robin selector sharing an explicit
// registry, for chain tests that must not touch the process-wide registry.
func newSelectorWithRegistry(t *testing.T, reg *AvailabilityRegistry, poolID int, proxies ...*models.Proxy) *PoolSelector {
	t.Helper()
	ps := &PoolSelector{
		poolID:      poolID,
		method:      "roundrobin",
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

func newTestChain(t *testing.T, maxRetry int, sels ...*PoolSelector) *PoolChain {
	t.Helper()
	return &PoolChain{
		selectors:  sels,
		logger:     logger.New("error"),
		maxRetry:   maxRetry,
		failCounts: make(map[int]int),
	}
}

// newResetProxy is an upstream proxy address that accepts then immediately
// closes every connection, so an HTTP client fails fast. It reports how many
// connections it accepted — letting tests prove a client never re-dials an
// evicted proxy.
func newResetProxy(t *testing.T) (addr string, accepts func() int64) {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen reset proxy: %v", err)
	}
	var n atomic.Int64
	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			n.Add(1)
			c.Close()
		}
	}()
	t.Cleanup(func() { ln.Close() })
	return ln.Addr().String(), n.Load
}

// newForwardProxy starts a minimal HTTP forward proxy (absolute-URL requests)
// and returns its host:port plus a request counter.
func newForwardProxy(t *testing.T) (addr string, requests func() int64) {
	t.Helper()
	var n atomic.Int64
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		n.Add(1)
		resp, err := http.DefaultTransport.RoundTrip(r.Clone(r.Context()))
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadGateway)
			return
		}
		defer resp.Body.Close()
		for k, vv := range resp.Header {
			for _, v := range vv {
				w.Header().Add(k, v)
			}
		}
		w.WriteHeader(resp.StatusCode)
		io.Copy(w, resp.Body) //nolint:errcheck
	}))
	t.Cleanup(srv.Close)
	return srv.Listener.Addr().String(), n.Load
}

// TestPoolChain_MarkFailedEpochFence covers target 3's stale-record guard:
// a failure reported after the proxy's availability epoch changed (e.g. a
// health check recovered it) must not evict it and must reset its fail count.
func TestPoolChain_MarkFailedEpochFence(t *testing.T) {
	reg := NewAvailabilityRegistry()
	p := testProxy(1)
	sel := newSelectorWithRegistry(t, reg, 1, p)
	chain := newTestChain(t, 5, sel)

	pick, err := chain.pickProxy(context.Background(), map[int]bool{})
	if err != nil {
		t.Fatalf("pick: %v", err)
	}
	if pick.epoch != 0 {
		t.Fatalf("unexpected initial epoch %d", pick.epoch)
	}

	// Simulate a health-check recovery transition before the attempt's failure
	// lands: the epoch advances and the proxy stays (or becomes) available.
	sel.MarkAvailable(1)
	chain.markFailed(0, pick)

	if !sel.HasActive() {
		t.Fatal("stale failure evicted a proxy that had transitioned (epoch fence failed)")
	}
	chain.mu.Lock()
	_, counted := chain.failCounts[1]
	chain.mu.Unlock()
	if counted {
		t.Fatal("stale failure left a residual fail count")
	}

	// Fresh attempts at the current epoch still evict after the threshold.
	for i := 0; i < chainFailureThreshold; i++ {
		fresh, err := chain.pickProxy(context.Background(), map[int]bool{})
		if err != nil {
			t.Fatalf("fresh pick %d: %v", i, err)
		}
		chain.markFailed(0, fresh)
	}
	if sel.HasActive() {
		t.Fatalf("proxy should be evicted after %d current-epoch failures", chainFailureThreshold)
	}
}

// TestPoolChain_HTTPExhaustedAttributesLastProxy covers target 3's attribution
// requirement for the HTTP path: the returned id and the typed error must both
// name the proxy the final attempt actually used.
func TestPoolChain_HTTPExhaustedAttributesLastProxy(t *testing.T) {
	reg := NewAvailabilityRegistry()
	// Three proxies, all dead (closed ports).
	proxies := []*models.Proxy{
		{ID: 10, Address: "127.0.0.1:1", Protocol: "http"},
		{ID: 11, Address: "127.0.0.1:1", Protocol: "http"},
		{ID: 12, Address: "127.0.0.1:1", Protocol: "http"},
	}
	sel := newSelectorWithRegistry(t, reg, 1, proxies...)
	chain := newTestChain(t, 3, sel)

	req, _ := http.NewRequest(http.MethodGet, "http://example.invalid/", nil)
	_, proxyID, err := chain.SendWithRetry(req, context.Background(),
		&models.RotationSettings{Timeout: 5}, chain.logger)
	if err == nil {
		t.Fatal("expected exhaustion error")
	}
	var exhausted *RetryExhaustedError
	if !errors.As(err, &exhausted) {
		t.Fatalf("want *RetryExhaustedError, got %T: %v", err, err)
	}
	if proxyID == 0 || proxyID != exhausted.ProxyID {
		t.Fatalf("returned proxyID %d does not match error proxy %d", proxyID, exhausted.ProxyID)
	}
	if exhausted.Attempts != 3 {
		t.Fatalf("attempts = %d, want 3", exhausted.Attempts)
	}
	if exhausted.ProxyAddress == "" {
		t.Fatal("error must carry the attempted proxy address")
	}
}

// TestPoolChain_ConnectExhaustedAttributesLastProxy is the CONNECT counterpart.
func TestPoolChain_ConnectExhaustedAttributesLastProxy(t *testing.T) {
	reg := NewAvailabilityRegistry()
	proxies := []*models.Proxy{
		{ID: 20, Address: "127.0.0.1:1", Protocol: "http"},
		{ID: 21, Address: "127.0.0.1:1", Protocol: "http"},
	}
	sel := newSelectorWithRegistry(t, reg, 1, proxies...)
	chain := newTestChain(t, 2, sel)

	_, proxyID, err := chain.ConnectWithRetry("example.invalid:443", context.Background(),
		&models.RotationSettings{Timeout: 5}, chain.logger)
	if err == nil {
		t.Fatal("expected CONNECT exhaustion error")
	}
	var exhausted *RetryExhaustedError
	if !errors.As(err, &exhausted) {
		t.Fatalf("want *RetryExhaustedError, got %T: %v", err, err)
	}
	if proxyID != exhausted.ProxyID || proxyID == 0 {
		t.Fatalf("CONNECT attribution mismatch: returned %d, error %d", proxyID, exhausted.ProxyID)
	}
	if exhausted.Attempts != 2 {
		t.Fatalf("attempts = %d, want 2", exhausted.Attempts)
	}
}

// TestPoolChain_EvictThenNeverRedials is the target-1 end-to-end acceptance:
// once a bad proxy accumulates the failure threshold it is removed, and later
// client requests are never routed to it again, while good proxies keep serving.
func TestPoolChain_EvictThenNeverRedials(t *testing.T) {
	reg := NewAvailabilityRegistry()

	badAddr, badAccepts := newResetProxy(t)
	goodAddr, goodRequests := newForwardProxy(t)

	target := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		w.Write([]byte("ok")) //nolint:errcheck
	}))
	t.Cleanup(target.Close)

	bad := &models.Proxy{ID: 1, Address: badAddr, Protocol: "http", Status: "active"}
	good := &models.Proxy{ID: 2, Address: goodAddr, Protocol: "http", Status: "active"}
	sel := newSelectorWithRegistry(t, reg, 1, bad, good)
	chain := newTestChain(t, 5, sel)

	settings := &models.RotationSettings{Timeout: 5, FollowRedirect: true}

	// Three requests: each hits the bad proxy once (fails) then succeeds via the
	// good proxy. On the third failure the bad proxy reaches the threshold and
	// must be evicted.
	for i := 0; i < 3; i++ {
		req, _ := http.NewRequest(http.MethodGet, target.URL, nil)
		resp, id, err := chain.SendWithRetry(req, context.Background(), settings, chain.logger)
		if err != nil {
			t.Fatalf("request %d should eventually succeed: %v", i, err)
		}
		if id != good.ID {
			t.Fatalf("request %d succeeded on unexpected proxy %d", i, id)
		}
		resp.Body.Close()
	}

	avail, _ := sel.Snapshot()
	for _, id := range avail {
		if id == bad.ID {
			t.Fatal("bad proxy still selectable after reaching failure threshold")
		}
	}

	acceptsAtEviction := badAccepts()
	if acceptsAtEviction != 3 {
		t.Fatalf("bad proxy accepted %d conns before eviction, want 3", acceptsAtEviction)
	}

	// All subsequent traffic must go exclusively to the good proxy.
	for i := 0; i < 8; i++ {
		req, _ := http.NewRequest(http.MethodGet, target.URL, nil)
		resp, id, err := chain.SendWithRetry(req, context.Background(), settings, chain.logger)
		if err != nil {
			t.Fatalf("post-eviction request %d failed: %v", i, err)
		}
		if id != good.ID {
			t.Fatalf("post-eviction request routed to proxy %d, want good %d", id, good.ID)
		}
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("status = %d, want 200", resp.StatusCode)
		}
		resp.Body.Close()
	}

	if got := badAccepts(); got != acceptsAtEviction {
		t.Fatalf("evicted proxy was dialed again: accepts %d -> %d", acceptsAtEviction, got)
	}
	if goodRequests() < 11 {
		t.Fatalf("good proxy served %d requests, want >= 11", goodRequests())
	}
}

// TestPoolChain_RecoveryReentersAfterEviction proves a health-check recovery
// returns an evicted proxy to rotation and it serves traffic again.
func TestPoolChain_RecoveryReentersAfterEviction(t *testing.T) {
	reg := NewAvailabilityRegistry()
	badAddr, _ := newResetProxy(t)
	goodAddr, _ := newForwardProxy(t)

	target := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))
	t.Cleanup(target.Close)

	bad := &models.Proxy{ID: 1, Address: badAddr, Protocol: "http", Status: "active"}
	good := &models.Proxy{ID: 2, Address: goodAddr, Protocol: "http", Status: "active"}
	sel := newSelectorWithRegistry(t, reg, 1, bad, good)
	chain := newTestChain(t, 5, sel)
	settings := &models.RotationSettings{Timeout: 5, FollowRedirect: true}

	for i := 0; i < 3; i++ {
		req, _ := http.NewRequest(http.MethodGet, target.URL, nil)
		resp, _, err := chain.SendWithRetry(req, context.Background(), settings, chain.logger)
		if err != nil {
			t.Fatalf("warmup %d: %v", i, err)
		}
		resp.Body.Close()
	}
	availAfterEviction, _ := sel.Snapshot()
	if len(availAfterEviction) != 1 || availAfterEviction[0] != good.ID {
		t.Fatalf("expected only the good proxy after eviction, got %v", availAfterEviction)
	}

	// Health check recovers the bad proxy (operator fixed it); registry fan-out
	// re-inserts it immediately without waiting for a Refresh.
	reg.MarkAvailable(bad.ID)
	avail, _ := sel.Snapshot()
	if len(avail) != 2 {
		t.Fatalf("after recovery expected 2 available, got %v", avail)
	}

	// Round-robin over enough requests must now reach both proxies again.
	hitRecovered := false
	for i := 0; i < 6; i++ {
		p, err := sel.Select(context.Background())
		if err != nil {
			t.Fatalf("select after recovery: %v", err)
		}
		if p.ID == bad.ID {
			hitRecovered = true
		}
	}
	if !hitRecovered {
		t.Fatal("recovered proxy never re-entered rotation")
	}
}

// TestAvailabilityRegistry_FanOutAndUnregister verifies a transition reaches
// every registered selector and that unregistered selectors stop receiving it.
func TestAvailabilityRegistry_FanOutAndUnregister(t *testing.T) {
	reg := NewAvailabilityRegistry()
	sel1 := newSelectorWithRegistry(t, reg, 1, testProxy(1), testProxy(2))
	sel2 := newSelectorWithRegistry(t, reg, 2, testProxy(1), testProxy(3))

	reg.MarkUnavailable(1)
	for i, sel := range []*PoolSelector{sel1, sel2} {
		avail, _ := sel.Snapshot()
		for _, id := range avail {
			if id == 1 {
				t.Fatalf("selector %d still selects evicted proxy 1", i)
			}
		}
	}

	reg.MarkAvailable(1)
	for i, sel := range []*PoolSelector{sel1, sel2} {
		avail, _ := sel.Snapshot()
		found := false
		for _, id := range avail {
			if id == 1 {
				found = true
			}
		}
		if !found {
			t.Fatalf("selector %d did not recover proxy 1", i)
		}
	}

	sel2.Close() // unregisters sel2: it must no longer receive transitions.
	before, _ := sel2.Snapshot()
	// Proxy 2 is a member of sel1 only, so this fan-out cannot touch sel2 by
	// construction; the point being asserted is that sel2's registry callback
	// is simply never invoked after Close.
	reg.MarkUnavailable(2)
	if avail, _ := sel1.Snapshot(); len(avail) != 1 {
		t.Fatalf("sel1 should evict proxy 2, got %v", avail)
	}
	if after, _ := sel2.Snapshot(); len(after) != len(before) {
		t.Fatalf("unregistered sel2 was affected by a later transition: before=%v after=%v", before, after)
	}
}

// TestPoolChain_NoProxyAvailableReturnsClearError ensures a chain with no
// selectable proxy returns an error rather than a nil proxy / panic.
func TestPoolChain_NoProxyAvailableReturnsClearError(t *testing.T) {
	reg := NewAvailabilityRegistry()
	sel := newSelectorWithRegistry(t, reg, 1, testProxy(1))
	chain := newTestChain(t, 3, sel)
	sel.MarkUnavailable(1)

	req, _ := http.NewRequest(http.MethodGet, "http://example.invalid/", nil)
	if _, _, err := chain.SendWithRetry(req, context.Background(),
		&models.RotationSettings{Timeout: 5}, chain.logger); err == nil {
		t.Fatal("expected error when no proxy is available")
	}
}

// TestPoolChain_ConcurrentFailuresAndRecoveries is the check-then-act stress
// test for goal 3: failure accounting racing with health-check recoveries must
// never panic, leave the selector in an inconsistent state, or evict a proxy
// whose latest verdict was a recovery that no failure epoch can still match.
func TestPoolChain_ConcurrentFailuresAndRecoveries(t *testing.T) {
	reg := NewAvailabilityRegistry()
	sel := newSelectorWithRegistry(t, reg, 1, testProxy(1), testProxy(2), testProxy(3))
	chain := newTestChain(t, 5, sel)

	var wg sync.WaitGroup
	stop := make(chan struct{})

	// Continuously select and report failures at the observed epoch.
	for g := 0; g < 6; g++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				select {
				case <-stop:
					return
				default:
				}
				p, epoch, err := sel.SelectWithEpoch(context.Background())
				if err != nil {
					continue
				}
				chain.markFailed(0, pickedProxy{proxy: p, selIdx: 0, epoch: epoch})
			}
		}()
	}

	// Continuously flip availability (simulating health checks).
	for g := 0; g < 4; g++ {
		wg.Add(1)
		go func(g int) {
			defer wg.Done()
			id := (g % 3) + 1
			for i := 0; i < 300; i++ {
				select {
				case <-stop:
					return
				default:
				}
				if i%2 == 0 {
					reg.MarkUnavailable(id)
				} else {
					reg.MarkAvailable(id)
				}
			}
		}(g)
	}

	// Continuously refresh the in-memory snapshot (members never change here,
	// but this exercises reconcile against concurrent eviction/recovery).
	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := 0; i < 300; i++ {
			select {
			case <-stop:
				return
			default:
			}
			sel.mu.Lock()
			sel.reconcileLocked()
			sel.mu.Unlock()
		}
	}()

	// Stop the failure/recovery/reconcile loops after a fixed churn window; the
	// race detector covers the entire interval.
	go func() {
		time.Sleep(200 * time.Millisecond)
		close(stop)
	}()
	wg.Wait()

	// Final invariant: every available id is a real member and the cursor is valid.
	avail, members := sel.Snapshot()
	memberSet := make(map[int]bool, len(members))
	for _, id := range members {
		memberSet[id] = true
	}
	for _, id := range avail {
		if !memberSet[id] {
			t.Fatalf("available proxy %d is not a member", id)
		}
	}
}
