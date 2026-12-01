package grpc

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"os"
	"time"

	"github.com/AS203038/looking-glass/pkg/health"
	"github.com/AS203038/looking-glass/pkg/utils"
	"github.com/redis/go-redis/v9"
)

// Timing knobs for coordinated probing. The lease comfortably outlasts the
// one-minute sweep interval and is renewed continuously, so a healthy
// holder keeps stable ownership; a crashed holder is taken over within one
// TTL. The freshness window (two sweeps) keeps stale published verdicts
// from being applied while still covering normal sweep jitter.
const (
	healthLeaseTTL  = 70 * time.Second
	healthStateTTL  = 5 * time.Minute
	healthFreshness = 2 * time.Minute
)

// healthRedis is the optional shared coordination store; nil disables
// coordination and every replica probes every router itself.
var healthRedis *redis.Client

// healthCoordinator drives the background probe loop once [Mux] starts.
var healthCoordinator *health.Coordinator

// nodeID identifies this process to peers via the coordination store.
var nodeID = newNodeID()

// healthInterval is the sweep period, mirrored from the old package knob so
// tests can shorten the loop.
var healthInterval = time.Minute

// newNodeID builds a hostname-suffixed random identifier unique per process.
func newNodeID() string {
	host, _ := os.Hostname()
	var rnd [4]byte
	_, _ = rand.Read(rnd[:])
	return fmt.Sprintf("%s-%s", host, hex.EncodeToString(rnd[:]))
}

// SetRedis registers c as the shared coordination store for the
// background health-check loop. A nil c disables coordination. Must be
// called before [Mux].
func SetRedis(c *redis.Client) {
	healthRedis = c
}

// coordinatorDeps carries the injectable dependencies of one coordinator so
// tests can run several fully isolated replicas in one process without
// clobbering package-level Redis clients, probe seams, or node ids.
type coordinatorDeps struct {
	rdb       *redis.Client
	nodeID    string
	probe     func(ctx context.Context, r *utils.RouterInstance) bool
	bmpActive func(routerName string) bool
	interval  time.Duration
}

// buildCoordinator wires the health coordinator over rts using the
// currently-registered package defaults.
func buildCoordinator(rts utils.RouterMap) *health.Coordinator {
	return buildCoordinatorWithDeps(rts, coordinatorDeps{
		rdb:       healthRedis,
		nodeID:    nodeID,
		probe:     probeRouter,
		bmpActive: bmpActive,
		interval:  healthInterval,
	})
}

// buildCoordinatorWithDeps constructs an isolated coordinator. Nil probe or
// bmpActive functions fall back to the production implementations.
func buildCoordinatorWithDeps(rts utils.RouterMap, deps coordinatorDeps) *health.Coordinator {
	if deps.nodeID == "" {
		deps.nodeID = nodeID
	}
	if deps.interval <= 0 {
		deps.interval = healthInterval
	}
	probeFn := deps.probe
	if probeFn == nil {
		probeFn = probeRouter
	}
	bmpFn := deps.bmpActive
	if bmpFn == nil {
		bmpFn = bmpActive
	}

	store := health.NewStore(deps.rdb,
		health.WithLeaseTTL(healthLeaseTTL),
		health.WithStateTTL(healthStateTTL))

	list := func() []string {
		names := make([]string, 0, len(rts))
		for _, r := range rts {
			names = append(names, r.Config.Name)
		}
		return names
	}

	probe := func(ctx context.Context, name string) (bool, error) {
		r, ok := rts.Get(name)
		if !ok {
			return false, errRouterMissing
		}
		return probeWithSeams(ctx, r, probeFn, bmpFn, deps.rdb), nil
	}

	coord := health.NewCoordinator(store, deps.nodeID, list, probe,
		health.WithInterval(deps.interval),
		health.WithFreshness(healthFreshness),
		health.WithConcurrency(health.DefaultConcurrency))

	// Mirror every adopted snapshot into the per-router HealthCheck record
	// that GetRouters serves, and flip the gRPC per-router status when the
	// healthy bit changes. Both callbacks fire only for outcomes that were
	// actually adopted, so a failed publish can never desynchronise them.
	coord.OnApply(func(routerName string, snap health.Snapshot) {
		if r, ok := rts.Get(routerName); ok {
			r.SetHealth(snap.Healthy, snap.Checked)
		}
	})
	coord.OnHealthyChange(func(routerName string, snap health.Snapshot) {
		setRouterHealthStatus(routerName, snap.Healthy)
	})

	return coord
}
