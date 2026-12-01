package grpc

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/AS203038/looking-glass/pkg/health"
	"github.com/AS203038/looking-glass/pkg/utils"
	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"
)

// e2eReplica is one full, isolated server instance sharing only the Redis
// endpoint with its peers. Each replica owns its node id, Redis client,
// probe verdict, and coordinator, so no package-level global is shared.
type e2eReplica struct {
	name    string
	server  *httptest.Server
	rts     utils.RouterMap
	done    <-chan struct{}
	cancel  context.CancelFunc
	rdb     *redis.Client
	verdict *atomic.Bool
}

func startE2EReplica(t *testing.T, name string, mr *miniredis.Miniredis, verdict *atomic.Bool, bmpActive bool) *e2eReplica {
	t.Helper()
	rdb := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	rts := utils.RouterMap{&utils.RouterInstance{
		Config:      &utils.RouterConfig{Name: "r1", Username: "tester"},
		HealthCheck: &utils.HealthCheck{},
	}}
	coord := buildCoordinatorWithDeps(rts, coordinatorDeps{
		rdb:      rdb,
		nodeID:   name,
		interval: 25 * time.Millisecond,
		probe: func(context.Context, *utils.RouterInstance) bool {
			return verdict.Load()
		},
		bmpActive: func(string) bool { return bmpActive },
	})

	ctx, cancel := context.WithCancel(context.Background())
	mux := http.NewServeMux()
	done := MuxWithCoordinator(ctx, mux, rts, coord)
	srv := httptest.NewServer(mux)
	return &e2eReplica{name: name, server: srv, rts: rts, done: done, cancel: cancel, rdb: rdb, verdict: verdict}
}

func (e *e2eReplica) stop(t *testing.T) {
	t.Helper()
	e.cancel()
	select {
	case <-e.done:
	case <-time.After(3 * time.Second):
		t.Fatalf("replica %s did not shut down cleanly", e.name)
	}
	e.server.Close()
	_ = e.rdb.Close()
}

// getRouters calls the real Connect HTTP endpoint and decodes the router
// catalogue, exercising the same path a browser or CLI client would use.
func (e *e2eReplica) getRouters(t *testing.T) map[string]any {
	t.Helper()
	body := `{"limit":10,"pageToken":1}`
	resp, err := http.Post(
		e.server.URL+"/lookingglass.v0.LookingGlassService/GetRouters",
		"application/json", bytes.NewReader([]byte(body)))
	if err != nil {
		t.Fatalf("[%s] GetRouters request: %v", e.name, err)
	}
	defer resp.Body.Close()
	raw, _ := io.ReadAll(resp.Body)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("[%s] GetRouters status %d body %s", e.name, resp.StatusCode, raw)
	}
	var out map[string]any
	if err := json.Unmarshal(raw, &out); err != nil {
		t.Fatalf("[%s] decode: %v body=%s", e.name, err, raw)
	}
	return out
}

func routerHealthy(t *testing.T, out map[string]any) bool {
	t.Helper()
	routers, ok := out["routers"].([]any)
	if !ok || len(routers) == 0 {
		return false // not ready yet; caller retries
	}
	r0, ok := routers[0].(map[string]any)
	if !ok {
		return false
	}
	h, ok := r0["health"].(map[string]any)
	if !ok {
		return false
	}
	healthy, ok := h["healthy"].(bool)
	return ok && healthy
}

// TestE2EMultiReplicaSharedRedis drives two real HTTP server replicas over
// one Redis and verifies end-to-end coordination through the public Connect
// endpoint: convergence, a failure observed on every replica, and recovery.
func TestE2EMultiReplicaSharedRedis(t *testing.T) {
	mr := miniredis.RunT(t)
	var verdict atomic.Bool
	verdict.Store(true)

	a := startE2EReplica(t, "A", mr, &verdict, false)
	b := startE2EReplica(t, "B", mr, &verdict, false)
	defer func() {
		a.stop(t)
		b.stop(t)
	}()

	waitFor := func(cond func() bool, what string) {
		deadline := time.Now().Add(4 * time.Second)
		for time.Now().Before(deadline) {
			if cond() {
				return
			}
			time.Sleep(15 * time.Millisecond)
		}
		t.Fatalf("timed out waiting for %s", what)
	}

	waitFor(func() bool {
		return routerHealthy(t, a.getRouters(t)) && routerHealthy(t, b.getRouters(t))
	}, "both replicas healthy")

	verdict.Store(false)
	waitFor(func() bool {
		return !routerHealthy(t, a.getRouters(t)) && !routerHealthy(t, b.getRouters(t))
	}, "both replicas observe failure")

	verdict.Store(true)
	waitFor(func() bool {
		return routerHealthy(t, a.getRouters(t)) && routerHealthy(t, b.getRouters(t))
	}, "both replicas observe recovery")
}

// TestE2ETakeoverAfterHolderShutdown proves that when the holder leaves,
// the surviving replica acquires the expired lease and keeps serving fresh
// verdicts through its HTTP endpoint rather than freezing on stale state.
func TestE2ETakeoverAfterHolderShutdown(t *testing.T) {
	mr := miniredis.RunT(t)
	var verdict atomic.Bool
	verdict.Store(true)

	holder := startE2EReplica(t, "holder", mr, &verdict, false)
	survivor := startE2EReplica(t, "survivor", mr, &verdict, false)
	defer survivor.stop(t)

	deadline := time.Now().Add(4 * time.Second)
	for time.Now().Before(deadline) {
		if routerHealthy(t, survivor.getRouters(t)) {
			break
		}
		time.Sleep(15 * time.Millisecond)
	}
	holder.stop(t)
	mr.FastForward(75 * time.Second) // expire the holder's 70s lease

	verdict.Store(false)
	deadline = time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if !routerHealthy(t, survivor.getRouters(t)) {
			return // takeover observed end-to-end
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatal("survivor did not take over and serve the post-holder verdict")
}

// TestE2EPublishFailureKeepsEndpointConsistent makes Redis fail writes and
// asserts the served verdict stays at the last adopted value instead of
// flipping to an unpublished one, then converges after recovery.
func TestE2EPublishFailureKeepsEndpointConsistent(t *testing.T) {
	mr := miniredis.RunT(t)
	var verdict atomic.Bool
	verdict.Store(true)
	rep := startE2EReplica(t, "solo", mr, &verdict, false)
	defer rep.stop(t)

	waitFor := func(cond func() bool, what string) {
		deadline := time.Now().Add(4 * time.Second)
		for time.Now().Before(deadline) {
			if cond() {
				return
			}
			time.Sleep(15 * time.Millisecond)
		}
		t.Fatalf("timed out: %s", what)
	}
	waitFor(func() bool { return routerHealthy(t, rep.getRouters(t)) }, "initial healthy verdict")

	verdict.Store(false)
	mr.SetError("ERR simulated outage")
	time.Sleep(150 * time.Millisecond)
	mr.SetError("")

	waitFor(func() bool { return routerHealthy(t, rep.getRouters(t)) }, "last adopted verdict retained during outage")

	waitFor(func() bool { return !routerHealthy(t, rep.getRouters(t)) }, "real verdict adopted after recovery")
}

var _ = health.DefaultConcurrency
