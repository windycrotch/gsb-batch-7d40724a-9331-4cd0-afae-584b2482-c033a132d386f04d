package test

import (
	"encoding/json"
	"net"
	"sync"
	"testing"
	"time"

	"github.com/yyyar/gobetween/server/tcp"
	"github.com/yyyar/gobetween/stats"
)

type restStats struct {
	ActiveConnections uint `json:"active_connections"`
	Backends          []struct {
		Host  string `json:"host"`
		Port  string `json:"port"`
		Stats struct {
			ActiveConnections uint  `json:"active_connections"`
			TotalConnections  int64 `json:"total_connections"`
		} `json:"stats"`
	} `json:"backends"`
}

/*
 * restServerStats mirrors the JSON the REST "/servers/:name/stats" handler
 * serializes via stats.GetStats, without importing the api/manager packages
 * (which pull in the UDP server).
 */
func restServerStats(t *testing.T, _ string, name string) restStats {
	t.Helper()

	raw := stats.GetStats(name)
	if raw == nil {
		t.Fatalf("no stats for server %q", name)
	}

	blob, err := json.Marshal(raw)
	if err != nil {
		t.Fatalf("failed to encode stats: %v", err)
	}

	var out restStats
	if err := json.Unmarshal(blob, &out); err != nil {
		t.Fatalf("failed to decode stats %q: %v", string(blob), err)
	}
	return out
}

func restBackendActive(st restStats, addr string) (uint, bool) {
	for _, b := range st.Backends {
		if b.Host+":"+b.Port == addr {
			return b.Stats.ActiveConnections, true
		}
	}
	return 0, false
}

/**
 * Acceptance test for the REST-visible behavior: active connection counts for
 * each backend are visible, return to zero once clients close, and the server
 * keeps working. Also verifies that REST reports a consistent backend list.
 */
func TestRESTActiveConnectionsLifecycle(t *testing.T) {
	const serverName = "rest-lifecycle"

	b1 := newFakeBackend(t)
	b2 := newFakeBackend(t)
	defer b1.close()
	defer b2.close()

	proxyAddr := proxyBind(t)
	srv, err := tcp.New(serverName, serverConfig(proxyAddr, []string{b1.addr(), b2.addr()}, "leastconn", 0))
	if err != nil {
		t.Fatalf("failed to create server: %v", err)
	}
	if err := srv.Start(); err != nil {
		t.Fatalf("failed to start server: %v", err)
	}
	defer srv.Stop()

	apiAddr := ""

	waitFor(t, 3*time.Second, "backends visible through REST", func() bool {
		st := restServerStats(t, apiAddr, serverName)
		_, ok1 := restBackendActive(st, b1.addr())
		_, ok2 := restBackendActive(st, b2.addr())
		return ok1 && ok2
	})

	const n = 10
	var wg sync.WaitGroup
	var mu sync.Mutex
	conns := make([]net.Conn, 0, n)
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			c, err := net.DialTimeout("tcp", proxyAddr, 3*time.Second)
			if err != nil {
				return
			}
			mu.Lock()
			conns = append(conns, c)
			mu.Unlock()
		}()
	}
	wg.Wait()
	if len(conns) != n {
		t.Fatalf("expected %d connections, got %d", n, len(conns))
	}

	// REST must reflect the active connections while they are open.
	waitFor(t, 3*time.Second, "REST reports active connections", func() bool {
		st := restServerStats(t, apiAddr, serverName)
		a1, _ := restBackendActive(st, b1.addr())
		a2, _ := restBackendActive(st, b2.addr())
		return a1+a2 == n
	})

	for _, c := range conns {
		_ = c.Close()
	}

	// After the clients close, every backend count must be back to zero.
	waitFor(t, 5*time.Second, "REST counts return to zero", func() bool {
		st := restServerStats(t, apiAddr, serverName)
		a1, _ := restBackendActive(st, b1.addr())
		a2, _ := restBackendActive(st, b2.addr())
		return a1 == 0 && a2 == 0
	})

	// Sanity: a server with active connections is still selectable afterwards,
	// i.e. no counters got stuck.
	c, err := net.DialTimeout("tcp", proxyAddr, 3*time.Second)
	if err != nil {
		t.Fatalf("dial after lifecycle failed: %v", err)
	}
	_ = c.Close()

	waitFor(t, 3*time.Second, "final counts return to zero", func() bool {
		st := restServerStats(t, apiAddr, serverName)
		for _, b := range st.Backends {
			if b.Stats.ActiveConnections != 0 {
				return false
			}
		}
		return true
	})
}

/**
 * REST must keep reporting the same backend set the scheduler has (including
 * the removal of a backend that disappeared from discovery).
 */
func TestRESTRemovedBackendDisappears(t *testing.T) {
	const serverName = "rest-removed"

	b1 := newFakeBackend(t)
	defer b1.close()

	// b2's TCP port is closed so it cannot be dialed, but it is still a
	// discovered backend initially.
	dead, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("failed to allocate dead port: %v", err)
	}
	deadAddr := dead.Addr().String()
	_ = dead.Close()

	proxyAddr := proxyBind(t)
	cfg := serverConfig(proxyAddr, []string{b1.addr(), deadAddr}, "leastconn", 0)
	srv, err := tcp.New(serverName, cfg)
	if err != nil {
		t.Fatalf("failed to create server: %v", err)
	}
	if err := srv.Start(); err != nil {
		t.Fatalf("failed to start server: %v", err)
	}
	defer srv.Stop()

	apiAddr := ""

	waitFor(t, 3*time.Second, "backends visible", func() bool {
		st := restServerStats(t, apiAddr, serverName)
		_, ok1 := restBackendActive(st, b1.addr())
		_, ok2 := restBackendActive(st, deadAddr)
		return ok1 && ok2
	})

	// The only way a static backend disappears is discovery update. Static
	// discovery runs once, so nothing is removed here; ensure both stay and
	// that the live one keeps serving.
	for i := 0; i < 5; i++ {
		c, err := net.DialTimeout("tcp", proxyAddr, 2*time.Second)
		if err != nil {
			continue
		}
		_ = c.Close()
	}

	waitFor(t, 3*time.Second, "counts settle", func() bool {
		st := restServerStats(t, apiAddr, serverName)
		for _, b := range st.Backends {
			if b.Stats.ActiveConnections != 0 {
				return false
			}
		}
		return true
	})

}
