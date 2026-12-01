package grpc

import (
	"context"
	"net/http"
	"sync"
	"testing"
	"time"

	connecthealth "connectrpc.com/grpchealth/v2"
	"github.com/AS203038/looking-glass/pkg/health"
	"github.com/AS203038/looking-glass/pkg/utils"
	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"
)

// testEnv bundles a miniredis-backed coordination setup with the probe and
// BMP overrides restored on cleanup.
type testEnv struct {
	mr  *miniredis.Miniredis
	rdb *redis.Client
}

func newTestEnv(t *testing.T) *testEnv {
	t.Helper()
	mr := miniredis.RunT(t)
	rdb := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	t.Cleanup(func() {
		_ = rdb.Close()
		SetRedis(nil)
		probeOverride = nil
		bmpActiveOverride = nil
		healthCoordinator = nil
	})
	SetRedis(rdb)
	return &testEnv{mr: mr, rdb: rdb}
}

func routerMap(names ...string) utils.RouterMap {
	rm := make(utils.RouterMap, 0, len(names))
	for _, n := range names {
		rm = append(rm, &utils.RouterInstance{
			Config:      &utils.RouterConfig{Name: n, Username: "tester"},
			HealthCheck: &utils.HealthCheck{},
		})
	}
	return rm
}

// routerHealthStatus reads the per-router gRPC health checker verdict.
func routerHealthStatus(routerName string) connecthealth.Status {
	svc := lookingGlassRouterService(routerName)
	resp, err := Health.Check(context.Background(), &connecthealth.CheckRequest{Service: svc})
	if err != nil {
		return connecthealth.StatusUnknown
	}
	return resp.Status
}

func lookingGlassRouterService(routerName string) string {
	return "lookingglass.v0.LookingGlassService/" + routerName
}

// TestProbeRouterBMPOverride verifies the standing rule: an SSH probe
// failure is overridden to healthy when BMP is active, and BMP absence
// leaves the router unhealthy.
func TestProbeRouterBMPOverride(t *testing.T) {
	newTestEnv(t)
	r := &utils.RouterInstance{
		Config:      &utils.RouterConfig{Name: "r1", Username: "tester"},
		HealthCheck: &utils.HealthCheck{},
	}

	probeOverride = func(context.Context, *utils.RouterInstance) (bool, error) {
		return false, nil
	}
	bmpActiveOverride = func(string) bool { return true }
	if !probeRouter(context.Background(), r) {
		t.Fatal("BMP-active router should override an SSH failure to healthy")
	}

	bmpActiveOverride = func(string) bool { return false }
	if probeRouter(context.Background(), r) {
		t.Fatal("SSH failure with inactive BMP must be unhealthy")
	}

	// Successful SSH probe wins regardless of BMP.
	probeOverride = func(context.Context, *utils.RouterInstance) (bool, error) {
		return true, nil
	}
	if !probeRouter(context.Background(), r) {
		t.Fatal("successful SSH probe must be healthy")
	}
}

// TestProbeRouterNoCredentialsBMPOnly covers the no-SSH path.
func TestProbeRouterNoCredentialsBMPOnly(t *testing.T) {
	newTestEnv(t)
	r := &utils.RouterInstance{
		Config:      &utils.RouterConfig{Name: "r1"}, // no username
		HealthCheck: &utils.HealthCheck{},
	}
	bmpActiveOverride = func(string) bool { return true }
	if !probeRouter(context.Background(), r) {
		t.Fatal("no-SSH router with active BMP must be healthy")
	}
	bmpActiveOverride = func(string) bool { return false }
	if probeRouter(context.Background(), r) {
		t.Fatal("no-SSH router with inactive BMP must be unhealthy")
	}
}

// TestCoordinatorAdoptionUpdatesReadModelAndGrpc proves that a published
// verdict updates the router's HealthCheck record and the gRPC per-router
// status together, with the exact adopted timestamp.
func TestCoordinatorAdoptionUpdatesReadModelAndGrpc(t *testing.T) {
	env := newTestEnv(t)
	rts := routerMap("r1")
	probeOverride = func(context.Context, *utils.RouterInstance) (bool, error) {
		return true, nil
	}
	bmpActiveOverride = func(string) bool { return false }

	coord := buildCoordinator(rts)
	coord.SweepOnce(context.Background())

	r, _ := rts.Get("r1")
	if !r.HealthSnapshot().Healthy {
		t.Fatal("HealthCheck record not updated to healthy")
	}
	if r.HealthSnapshot().Checked.IsZero() {
		t.Fatal("HealthCheck timestamp not populated")
	}
	if got := routerHealthStatus("r1"); got != connecthealth.StatusServing {
		t.Fatalf("gRPC status = %q, want SERVING", got)
	}

	// Flip the verdict; both read models must follow on the next sweep.
	probeOverride = func(context.Context, *utils.RouterInstance) (bool, error) {
		return false, nil
	}
	coord.SweepOnce(context.Background())
	if r.HealthSnapshot().Healthy {
		t.Fatal("HealthCheck record did not follow unhealthy transition")
	}
	if got := routerHealthStatus("r1"); got != connecthealth.StatusNotServing {
		t.Fatalf("gRPC status = %q, want NOT_SERVING", got)
	}
	_ = env
}

// TestPublishFailureKeepsMemoryConsistent forces Redis down for the publish
// and asserts the in-memory HealthCheck stays at the previously adopted
// value rather than diverging.
func TestPublishFailureKeepsMemoryConsistent(t *testing.T) {
	env := newTestEnv(t)
	rts := routerMap("r1")
	var verdict bool
	probeOverride = func(context.Context, *utils.RouterInstance) (bool, error) {
		return verdict, nil
	}
	bmpActiveOverride = func(string) bool { return false }
	coord := buildCoordinator(rts)

	// First successful sweep adopts healthy and publishes it.
	verdict = true
	coord.SweepOnce(context.Background())
	r, _ := rts.Get("r1")
	adoptedTime := r.HealthSnapshot().Checked
	if !r.HealthSnapshot().Healthy {
		t.Fatal("expected initial healthy adoption")
	}

	// Redis outage while the local probe now reports unhealthy.
	verdict = false
	env.mr.SetError("ERR simulated outage")
	coord.SweepOnce(context.Background())
	env.mr.SetError("")

	if !r.HealthSnapshot().Healthy {
		t.Fatal("failed publish must not change the in-memory healthy bit")
	}
	if !r.HealthSnapshot().Checked.Equal(adoptedTime) {
		t.Fatal("failed publish must not move the adopted timestamp")
	}
	if got := routerHealthStatus("r1"); got != connecthealth.StatusServing {
		t.Fatalf("gRPC status changed after failed publish: %q", got)
	}

	// After Redis recovers the real verdict lands and is adopted.
	coord.SweepOnce(context.Background())
	if r.HealthSnapshot().Healthy {
		t.Fatal("recovered sweep should adopt the unhealthy verdict")
	}
}

// TestMuxStopsCleanly verifies the loop goroutine exits and the returned
// channel closes on context cancellation.
func TestMuxStopsCleanly(t *testing.T) {
	env := newTestEnv(t)
	rts := routerMap("r1")
	probeOverride = func(context.Context, *utils.RouterInstance) (bool, error) {
		return true, nil
	}
	bmpActiveOverride = func(string) bool { return false }
	healthInterval = 5 * time.Millisecond
	t.Cleanup(func() { healthInterval = time.Minute })

	ctx, cancel := context.WithCancel(context.Background())
	done := Mux(ctx, http.NewServeMux(), rts)
	time.Sleep(20 * time.Millisecond)
	cancel()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("health loop did not stop on cancellation")
	}
	_ = env
}

// TestMuxWithNilRedisProbesLocally keeps single-replica semantics working.
func TestMuxWithNilRedisProbesLocally(t *testing.T) {
	SetRedis(nil)
	rts := routerMap("solo")
	probeOverride = func(context.Context, *utils.RouterInstance) (bool, error) {
		return true, nil
	}
	bmpActiveOverride = func(string) bool { return false }
	healthInterval = time.Hour
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := Mux(ctx, http.NewServeMux(), rts)
	r, _ := rts.Get("solo")
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) && !r.HealthSnapshot().Healthy {
		time.Sleep(2 * time.Millisecond)
	}
	if !r.HealthSnapshot().Healthy {
		t.Fatal("uncoordinated replica did not probe locally")
	}
	cancel()
	<-done
}

// TestStaleStateDoesNotOverwrite ensures a replica ignores an older, stale
// published outcome instead of adopting it over fresher knowledge.
func TestStaleStateDoesNotOverwrite(t *testing.T) {
	env := newTestEnv(t)
	probeOverride = func(context.Context, *utils.RouterInstance) (bool, error) {
		return true, nil
	}
	bmpActiveOverride = func(string) bool { return false }

	// The first replica adopts a fresh healthy outcome.
	rtsA := routerMap("r1")
	coordA := buildCoordinator(rtsA)
	coordA.SweepOnce(context.Background())
	rA, _ := rtsA.Get("r1")
	good := rA.HealthSnapshot().Checked
	if !rA.HealthSnapshot().Healthy {
		t.Fatal("first replica should adopt healthy")
	}

	// A second, independent replica starts with empty memory. Seed a live
	// foreign lease so it follows rather than acquires, and put an old,
	// stale, unhealthy outcome directly in Redis.
	env.mr.Set("lg:health:lease:r1", "other-node")
	env.mr.SetTTL("lg:health:lease:r1", healthLeaseTTL)
	store := health.NewStore(healthRedis)
	if err := store.ForcePublishForTest(context.Background(), "r1", health.Outcome{
		Healthy: false,
		Checked: good.Add(-10 * time.Minute),
		Source:  "old-peer",
		Fence:   0,
	}); err != nil {
		t.Fatalf("seed stale state: %v", err)
	}

	rtsB := routerMap("r1")
	coordB := buildCoordinator(rtsB)
	coordB.SweepOnce(context.Background())
	rB, _ := rtsB.Get("r1")

	if snap, ok := coordB.Snapshot("r1"); ok {
		t.Fatalf("stale outcome should not be adopted, got snapshot %+v", snap)
	}
	if !rB.HealthSnapshot().Checked.IsZero() {
		t.Fatalf("stale outcome mutated an untouched replica: %+v", rB.HealthSnapshot())
	}
}

// TestConcurrentSweepSingleProber stands up two coordinators sharing one
// Redis and asserts that across many concurrent sweeps only one replica
// ever probes a router at a time.
func TestConcurrentSweepSingleProber(t *testing.T) {
	newTestEnv(t)
	rtsA := routerMap("shared")
	rtsB := routerMap("shared")

	var (
		mu      sync.Mutex
		active  int
		maxSeen int
		probes  int
	)
	probe := func(context.Context, *utils.RouterInstance) (bool, error) {
		mu.Lock()
		active++
		probes++
		if active > maxSeen {
			maxSeen = active
		}
		mu.Unlock()
		time.Sleep(2 * time.Millisecond)
		mu.Lock()
		active--
		mu.Unlock()
		return true, nil
	}

	coordA := buildCoordinator(rtsA)
	probeOverride = probe
	coordB := buildCoordinator(rtsB)

	for i := 0; i < 10; i++ {
		var wg sync.WaitGroup
		wg.Add(2)
		go func() { defer wg.Done(); coordA.SweepOnce(context.Background()) }()
		go func() { defer wg.Done(); coordB.SweepOnce(context.Background()) }()
		wg.Wait()
	}
	if maxSeen > 1 {
		t.Fatalf("observed %d concurrent probes for one router", maxSeen)
	}
	if probes < 10 {
		t.Fatalf("expected at least 10 probes, got %d", probes)
	}
}
