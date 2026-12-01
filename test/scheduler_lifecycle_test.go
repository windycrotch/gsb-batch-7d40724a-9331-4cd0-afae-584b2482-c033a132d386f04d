package test

import (
	"encoding/json"
	"net"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"github.com/yyyar/gobetween/balance"
	"github.com/yyyar/gobetween/config"
	"github.com/yyyar/gobetween/core"
	"github.com/yyyar/gobetween/discovery"
	"github.com/yyyar/gobetween/healthcheck"
	"github.com/yyyar/gobetween/server/scheduler"
	"github.com/yyyar/gobetween/stats"
)

/**
 * JSON discovery server whose backend list can be swapped at runtime, used to
 * reproduce "backend disappears from discovery" scenarios.
 */
type dynamicDiscovery struct {
	mu   sync.Mutex
	list []core.Backend
}

func (d *dynamicDiscovery) set(list []core.Backend) {
	d.mu.Lock()
	d.list = list
	d.mu.Unlock()
}

func (d *dynamicDiscovery) serveHTTP(w http.ResponseWriter, r *http.Request) {
	d.mu.Lock()
	list := d.list
	d.mu.Unlock()

	out := make([]map[string]interface{}, 0, len(list))
	for _, b := range list {
		out = append(out, map[string]interface{}{
			"host": b.Host,
			"port": b.Port,
		})
	}
	_ = json.NewEncoder(w).Encode(out)
}

func schedulerWithDynamicDiscovery(t *testing.T, serverName string, interval string) (*scheduler.Scheduler, *config.Server, *dynamicDiscovery, func()) {
	t.Helper()

	dyn := &dynamicDiscovery{}
	ts := httptest.NewServer(http.HandlerFunc(dyn.serveHTTP))

	maxConn := 0
	zero := "0"
	cfg := config.Server{
		ConnectionOptions: config.ConnectionOptions{
			MaxConnections:           &maxConn,
			ClientIdleTimeout:        &zero,
			BackendIdleTimeout:       &zero,
			BackendConnectionTimeout: &zero,
		},
		Bind:     "127.0.0.1:0",
		Protocol: "tcp",
		Balance:  "leastconn",
		Discovery: &config.DiscoveryConfig{
			Kind:       "json",
			Interval:   interval,
			Failpolicy: "setempty",
			JsonDiscoveryConfig: &config.JsonDiscoveryConfig{
				JsonEndpoint: ts.URL,
			},
		},
		Healthcheck: &config.HealthcheckConfig{
			Kind:     "none",
			Interval: "0s",
			Timeout:  "0s",
			Fails:    1,
			Passes:   1,
		},
	}

	statsHandler := stats.NewHandler(serverName)
	s := &scheduler.Scheduler{
		Balancer:     balance.New(cfg.Sni, cfg.Balance),
		Discovery:    discovery.New("json", *cfg.Discovery),
		Healthcheck:  healthcheck.New("none", *cfg.Healthcheck),
		StatsHandler: statsHandler,
	}

	// The scheduler publishes to the stats handler; start it like production.
	statsHandler.Start()

	cleanup := func() {
		s.Stop()
		statsHandler.Stop()
		ts.Close()
	}

	return s, &cfg, dyn, cleanup
}

/**
 * Directly inspect the scheduler's backend list / election results through its
 * public surface.
 */
func schedulerBackends(s *scheduler.Scheduler) []core.Backend { return s.Backends() }

func hasBackend(backends []core.Backend, addr string) bool {
	for _, b := range backends {
		if b.Host+":"+b.Port == addr {
			return true
		}
	}
	return false
}

func backendAddr(b *core.Backend) string { return b.Host + ":" + b.Port }

/**
 * Test that:
 *  - a backend with an active connection is NOT removed when it disappears
 *    from discovery;
 *  - once the connection ends it IS removed;
 *  - after removal, elections never return it even if stale snapshots exist.
 */
func TestSchedulerRemovalLifecycle(t *testing.T) {
	const serverName = "scheduler-removal"

	b := newFakeBackend(t)
	defer b.close()
	stale := newFakeBackend(t)
	defer stale.close()

	s, cfg, dyn, cleanup := schedulerWithDynamicDiscovery(t, serverName, "100ms")
	defer cleanup()

	dyn.set([]core.Backend{
		{Target: core.Target{Host: mustHost(t, b.addr()), Port: mustPort(t, b.addr())}},
		{Target: core.Target{Host: mustHost(t, stale.addr()), Port: mustPort(t, stale.addr())}},
	})

	s.Start()

	waitFor(t, 3*time.Second, "both backends discovered", func() bool {
		bs := schedulerBackends(s)
		return hasBackend(bs, b.addr()) && hasBackend(bs, stale.addr())
	})

	// Elect a backend and mark it active so the counter is 1.
	ctx := DummyContext{}
	backend, err := s.TakeBackend(ctx)
	if err != nil {
		t.Fatalf("failed to elect backend: %v", err)
	}
	s.IncrementConnection(*backend)
	activeAddr := backendAddr(backend)

	// The other backend is idle; remove only it from discovery and expect it
	// to be dropped immediately.
	idleAddr := stale.addr()
	if activeAddr == idleAddr {
		idleAddr = b.addr()
	}

	remaining := []core.Backend{}
	if idleAddr == b.addr() {
		remaining = append(remaining, core.Backend{Target: core.Target{Host: mustHost(t, stale.addr()), Port: mustPort(t, stale.addr())}})
	} else {
		remaining = append(remaining, core.Backend{Target: core.Target{Host: mustHost(t, b.addr()), Port: mustPort(t, b.addr())}})
	}
	dyn.set(remaining)

	waitFor(t, 3*time.Second, "idle backend removed", func() bool {
		return !hasBackend(schedulerBackends(s), idleAddr)
	})
	// Give discovery a couple more cycles to (incorrectly) try removing it.
	time.Sleep(300 * time.Millisecond)
	if !hasBackend(schedulerBackends(s), activeAddr) {
		t.Fatalf("backend with active connection must not be removed")
	}

	// Any election while the backend has an active connection must still return
	// it (it is the only live backend left).
	got, err := s.TakeBackend(ctx)
	if err != nil {
		t.Fatalf("election failed while backend active: %v", err)
	}
	if backendAddr(got) != activeAddr {
		t.Fatalf("unexpected backend elected: %s", backendAddr(got))
	}
	s.CancelElection(*got)

	// Now disappear the active backend from discovery too: it must stay until
	// its connection ends.
	dyn.set(nil)

	time.Sleep(300 * time.Millisecond)
	if !hasBackend(schedulerBackends(s), activeAddr) {
		t.Fatalf("backend with active connection must not be removed")
	}

	// End the connection: the backend must then be removed.
	if backendAddr(backend) != activeAddr {
		t.Fatalf("unexpected backend tracked: %s", backendAddr(backend))
	}
	s.DecrementConnection(*backend)

	waitFor(t, 3*time.Second, "backend removed after connection ended", func() bool {
		return !hasBackend(schedulerBackends(s), activeAddr)
	})

	// After removal, election must not return it even though it was part of
	// earlier backend snapshots.
	if _, err := s.TakeBackend(ctx); err == nil {
		t.Fatalf("election unexpectedly succeeded with all backends removed")
	}

	_ = cfg
}

/**
 * Test that counters never go negative even under erroneous double decrements.
 */
func TestSchedulerCounterNeverNegative(t *testing.T) {
	const serverName = "scheduler-nonneg"

	b := newFakeBackend(t)
	defer b.close()

	s, _, dyn, cleanup := schedulerWithDynamicDiscovery(t, serverName, "100ms")
	defer cleanup()

	dyn.set([]core.Backend{
		{Target: core.Target{Host: mustHost(t, b.addr()), Port: mustPort(t, b.addr())}},
	})
	s.Start()

	waitFor(t, 3*time.Second, "backend discovered", func() bool {
		return hasBackend(schedulerBackends(s), b.addr())
	})

	backend, err := s.TakeBackend(DummyContext{})
	if err != nil {
		t.Fatalf("election failed: %v", err)
	}

	// Three increments, four decrements: floor is zero.
	s.IncrementConnection(*backend)
	waitFor(t, time.Second, "increment applied", func() bool {
		for _, bb := range schedulerBackends(s) {
			if backendAddr(&bb) == b.addr() && bb.Stats.ActiveConnections == 1 {
				return true
			}
		}
		return false
	})

	for i := 0; i < 3; i++ {
		s.DecrementConnection(*backend)
	}
	time.Sleep(300 * time.Millisecond)

	for _, bb := range schedulerBackends(s) {
		if backendAddr(&bb) == b.addr() {
			if bb.Stats.ActiveConnections != 0 {
				t.Fatalf("expected active connections 0, got %d", bb.Stats.ActiveConnections)
			}
		}
	}
}

/**
 * Test scheduler stop semantics: after Stop() returns, TakeBackend must fail
 * immediately rather than hang, and no goroutine blocks.
 */
func TestSchedulerStopRejectsElections(t *testing.T) {
	const serverName = "scheduler-stop"

	b := newFakeBackend(t)
	defer b.close()

	s, _, dyn, cleanup := schedulerWithDynamicDiscovery(t, serverName, "100ms")
	defer cleanup()

	dyn.set([]core.Backend{
		{Target: core.Target{Host: mustHost(t, b.addr()), Port: mustPort(t, b.addr())}},
	})
	s.Start()

	waitFor(t, 2*time.Second, "backend discovered", func() bool {
		return hasBackend(schedulerBackends(s), b.addr())
	})

	// Stop must return promptly (not block on unreachable internal channels).
	done := make(chan struct{})
	go func() {
		s.Stop()
		close(done)
	}()
	select {
	case <-done:
		t.Logf("stop returned")
	case <-time.After(2 * time.Second):
		t.Fatal("scheduler Stop blocked")
	}

	// Any later election must return an explicit error, quickly, instead of
	// hanging forever.
	res := make(chan error, 1)
	go func() {
		_, err := s.TakeBackend(DummyContext{})
		res <- err
	}()
	select {
	case err := <-res:
		if err == nil {
			t.Fatal("expected error from TakeBackend after stop")
		}
	case <-time.After(2 * time.Second):
		t.Fatal("TakeBackend hung after scheduler stop")
	}

	// Operations after stop must return immediately (not block).
	opDone := make(chan struct{})
	go func() {
		s.IncrementConnection(*dynBackend(s, b.addr()))
		s.DecrementConnection(*dynBackend(s, b.addr()))
		s.IncrementRefused(*dynBackend(s, b.addr()))
		close(opDone)
	}()
	select {
	case <-opDone:
	case <-time.After(2 * time.Second):
		t.Fatal("scheduler operations blocked after stop")
	}
}

func dynBackend(s *scheduler.Scheduler, addr string) *core.Backend {
	for _, b := range s.Backends() {
		if b.Host+":"+b.Port == addr {
			bb := b
			return &bb
		}
	}
	host, port := splitAddr(addr)
	return &core.Backend{Target: core.Target{Host: host, Port: port}}
}

func splitAddr(addr string) (string, string) {
	host, port, err := net.SplitHostPort(addr)
	if err != nil {
		return addr, ""
	}
	return host, port
}

func mustHost(t *testing.T, addr string) string {
	h, _, err := net.SplitHostPort(addr)
	if err != nil {
		t.Fatalf("bad addr %q: %v", addr, err)
	}
	return h
}

func mustPort(t *testing.T, addr string) string {
	_, p, err := net.SplitHostPort(addr)
	if err != nil {
		t.Fatalf("bad addr %q: %v", addr, err)
	}
	return p
}
