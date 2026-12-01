package health

import (
	"context"
	"log/slog"
	"sync"
	"time"

	"github.com/AS203038/looking-glass/pkg/logging"
)

// ProbeFunc performs one reachability probe for the named router and
// returns the final verdict (after every override the deployment applies,
// such as BMP activity) plus the underlying probe error for logging.
type ProbeFunc func(ctx context.Context, router string) (healthy bool, err error)

// Snapshot is the adopted health state of one router. It is a value type
// safe to read concurrently with sweeps.
type Snapshot struct {
	// Healthy is the latest adopted verdict.
	Healthy bool
	// Checked is when that verdict was produced.
	Checked time.Time
	// Source names the replica that produced it ("local" when uncoordinated).
	Source string
	// Fence is the lease generation the verdict was produced under.
	Fence int64
}

// RouterLister yields the routers each sweep must cover. Returning a fresh
// slice lets deployments add devices without restarting the coordinator.
type RouterLister func() []string

// Coordinator drives the per-minute sweeps and owns the authoritative
// in-memory health snapshots. Every mutation goes through [Coordinator] so
// RPC handlers and the gRPC health checker always observe a state that
// matches an actually-adopted probe outcome.
//
// Ownership model: a lease is not a per-sweep lock. A replica that wins a
// lease keeps it across sweeps and renews it continuously; other replicas
// read published outcomes until the lease expires because the holder died
// or stalled. This gives stable single-prober ownership while bounding
// takeover time to roughly one lease TTL.
type Coordinator struct {
	store       *Store
	nodeID      string
	probe       ProbeFunc
	listRouters RouterLister
	log         *slog.Logger

	interval    time.Duration
	freshness   time.Duration
	concurrency int
	// shutdownPublishTimeout bounds the detached Redis calls made while the
	// service context is already cancelled.
	shutdownPublishTimeout time.Duration

	mu   sync.RWMutex
	snap map[string]Snapshot
	// onChange, when set, is invoked after a snapshot's Healthy bit flips,
	// holding no coordinator lock.
	onChange func(router string, snap Snapshot)
	// onApply, when set, is invoked for every adopted snapshot including
	// unchanged verdicts, so read models stay timestamp-accurate.
	onApply func(router string, snap Snapshot)

	// owners is the set of leases currently held by this replica. The
	// maintenance goroutine renews them; sweeps consult the map instead of
	// re-acquiring, so exactly one replica probes a router at any time.
	ownerMu      sync.Mutex
	owners       map[string]Lease
	maintainWG   sync.WaitGroup
	maintainStop chan struct{}

	wg      sync.WaitGroup
	started bool
}

// Option customises a [Coordinator].
type Option func(*Coordinator)

// WithInterval overrides the sweep interval.
func WithInterval(d time.Duration) Option {
	return func(c *Coordinator) { c.interval = d }
}

// WithFreshness overrides the max age of an adoptable peer outcome.
func WithFreshness(d time.Duration) Option {
	return func(c *Coordinator) { c.freshness = d }
}

// WithConcurrency overrides the per-sweep probe worker count.
func WithConcurrency(n int) Option {
	return func(c *Coordinator) {
		if n > 0 {
			c.concurrency = n
		}
	}
}

// WithShutdownPublishTimeout bounds Redis publish/release calls after the
// service context has been cancelled, so peers still receive the last
// verdict without blocking shutdown.
func WithShutdownPublishTimeout(d time.Duration) Option {
	return func(c *Coordinator) { c.shutdownPublishTimeout = d }
}

// WithLogger injects a logger (mainly for tests).
func WithLogger(log *slog.Logger) Option {
	return func(c *Coordinator) { c.log = log }
}

// OnHealthyChange registers a callback fired whenever the adopted healthy
// bit for a router flips. It runs on a sweep goroutine and must not block.
func (c *Coordinator) OnHealthyChange(fn func(router string, snap Snapshot)) {
	c.mu.Lock()
	c.onChange = fn
	c.mu.Unlock()
}

// OnApply registers a callback fired for every adopted snapshot, including
// repeats that do not change the healthy bit. Read models use it to mirror
// the latest timestamp as well as the verdict. It runs on a sweep
// goroutine and must not block.
func (c *Coordinator) OnApply(fn func(router string, snap Snapshot)) {
	c.mu.Lock()
	c.onApply = fn
	c.mu.Unlock()
}

// NewCoordinator wires the coordination loop. nodeID must be unique per
// replica; listRouters and probe are the catalogue source and the local
// probe implementation respectively.
func NewCoordinator(store *Store, nodeID string, listRouters RouterLister, probe ProbeFunc, opts ...Option) *Coordinator {
	c := &Coordinator{
		store:                  store,
		nodeID:                 nodeID,
		listRouters:            listRouters,
		probe:                  probe,
		log:                    logging.Component("health"),
		interval:               DefaultInterval,
		freshness:              DefaultFreshness,
		concurrency:            DefaultConcurrency,
		shutdownPublishTimeout: 5 * time.Second,
		snap:                   make(map[string]Snapshot),
		owners:                 make(map[string]Lease),
	}
	for _, o := range opts {
		o(c)
	}
	return c
}

// Snapshot returns the adopted state for router and whether one exists.
func (c *Coordinator) Snapshot(router string) (Snapshot, bool) {
	c.mu.RLock()
	defer c.mu.RUnlock()
	s, ok := c.snap[router]
	return s, ok
}

// Snapshots returns a copy of every adopted state, keyed by router name.
func (c *Coordinator) Snapshots() map[string]Snapshot {
	c.mu.RLock()
	defer c.mu.RUnlock()
	out := make(map[string]Snapshot, len(c.snap))
	for k, v := range c.snap {
		out[k] = v
	}
	return out
}

// Run executes sweeps until ctx is cancelled and returns after every
// in-flight probe goroutine has stopped and every lease this node owned
// has been released. The first sweep runs immediately so a freshly started
// replica serves real verdicts without waiting a full interval.
func (c *Coordinator) Run(ctx context.Context) {
	c.mu.Lock()
	if c.started {
		c.mu.Unlock()
		return
	}
	c.started = true
	c.mu.Unlock()

	if c.store.Coordinated() {
		c.log.Info("health probes coordinated via redis",
			slog.String("node", c.nodeID),
			slog.Duration("lease_ttl", c.store.LeaseTTL()),
			slog.Duration("state_ttl", c.store.StateTTL()),
			slog.Duration("freshness", c.freshness))
		c.startLeaseMaintenance(ctx)
	} else {
		c.log.Info("health probes uncoordinated; this replica probes every router")
	}

	c.sweep(ctx)
	ticker := time.NewTicker(c.interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			c.wg.Wait()
			if c.store.Coordinated() {
				c.stopLeaseMaintenance()
				c.releaseAllOwners()
			}
			c.log.Info("health sweep loop stopped")
			return
		case <-ticker.C:
			c.sweep(ctx)
		}
	}
}

// SweepOnce runs one sweep on demand. Exported for tests and for an
// operator-triggered "probe now" path; the background loop calls the same
// code so behaviour cannot drift.
func (c *Coordinator) SweepOnce(ctx context.Context) {
	c.sweep(ctx)
}

// sweep visits every router with a bounded worker pool. A semaphore, not
// one goroutine per router, bounds SSH/connection pressure, and the
// waitgroup makes shutdown wait for in-flight probes.
func (c *Coordinator) sweep(ctx context.Context) {
	routers := c.listRouters()
	c.log.Debug("health sweep start", slog.Int("routers", len(routers)))
	sem := make(chan struct{}, c.concurrency)
	var wg sync.WaitGroup
	for _, name := range routers {
		select {
		case <-ctx.Done():
			wg.Wait()
			return
		case sem <- struct{}{}:
		}
		wg.Add(1)
		c.wg.Add(1)
		go func(router string) {
			defer wg.Done()
			defer c.wg.Done()
			defer func() { <-sem }()
			c.sweepRouter(ctx, router)
		}(name)
	}
	wg.Wait()
	c.log.Debug("health sweep complete", slog.Int("routers", len(routers)))
}

// sweepRouter implements the per-router state machine:
//
//  1. If this node already owns a live lease, probe and publish as holder.
//  2. Otherwise try to acquire the lease. On success the lease is retained
//     for future sweeps (renewed by the maintenance goroutine) and this
//     node becomes the router's sole prober.
//  3. On lease contention, adopt the freshest published outcome. Stale or
//     missing outcomes never replace current local knowledge; the node
//     keeps retrying takeover on later sweeps once the lease expires.
//  4. A Redis outage never blocks the sweep. With no adopted verdict yet
//     the local probe stands in (marked unpublished); once a verdict has
//     been adopted, local state is frozen until Redis recovers so it can
//     never diverge from the last published value.
func (c *Coordinator) sweepRouter(ctx context.Context, router string) {
	if lease, ok := c.currentOwner(router); ok {
		c.runAsHolder(ctx, router, lease)
		return
	}

	lease, err := c.store.AcquireLease(ctx, router, c.nodeID)
	switch {
	case err == nil:
		c.addOwner(lease)
		c.runAsHolder(ctx, router, lease)
	case err == ErrNotHeld:
		c.runAsFollower(ctx, router)
	default:
		c.log.Warn("health lease acquire failed; redis unavailable",
			slog.String("router", router),
			slog.Any("err", err))
		c.runDegradedLocalProbe(ctx, router)
	}
}

// runAsHolder owns the lease: probe locally, publish the fenced outcome,
// and apply it to memory only when the publish landed (or the store is
// uncoordinated). A rejected publish means ownership was lost and a newer
// generation won; local state is resynced from Redis instead of diverging.
func (c *Coordinator) runAsHolder(ctx context.Context, router string, lease Lease) {
	healthy, probeErr := c.probe(ctx, router)
	outcome := Outcome{
		Healthy: healthy,
		Checked: c.store.now(),
		Source:  c.nodeID,
		Fence:   lease.Fence,
	}

	pubCtx := ctx
	if ctx.Err() != nil {
		// Shutdown must not strand the last verdict peers are waiting for.
		var cancel context.CancelFunc
		pubCtx, cancel = context.WithTimeout(context.WithoutCancel(ctx), c.shutdownPublishTimeout)
		defer cancel()
	}
	pubErr := c.store.Publish(pubCtx, router, outcome)

	switch {
	case pubErr == nil:
		source := "local"
		if c.store.Coordinated() {
			source = "local:" + c.nodeID
		}
		c.apply(router, Snapshot{
			Healthy: outcome.Healthy,
			Checked: outcome.Checked,
			Source:  source,
			Fence:   outcome.Fence,
		})
		c.logProbe(router, healthy, probeErr, "holder")
	case pubErr == ErrStalePublish:
		// The lease lapsed during a slow probe and another holder published
		// a newer generation. Drop ownership and adopt the winner's state.
		c.log.Warn("health probe outcome superseded before publish; adopting newer state",
			slog.String("router", router),
			slog.Int64("fence", lease.Fence))
		c.removeOwner(router)
		c.runAsFollower(pubCtx, router)
	default:
		// Publish failed (e.g. Redis brief outage). The authoritative
		// published state is unchanged, so local state must not adopt a
		// divergent verdict: keep the previous snapshot untouched and let
		// the next sweep retry. Ownership is retained; if Redis stays down
		// the lease will simply expire and a peer can take over.
		c.log.Warn("health state publish failed; keeping last adopted state",
			slog.String("router", router),
			slog.Bool("probe_healthy", healthy),
			slog.Any("err", pubErr))
	}
}

// runAsFollower reads the shared outcome and adopts it when fresh.
func (c *Coordinator) runAsFollower(ctx context.Context, router string) {
	outcome, err := c.store.ReadOutcome(ctx, router)
	if err != nil {
		if err == ErrNoState {
			c.log.Debug("health state not published yet; keeping local state",
				slog.String("router", router))
			return
		}
		c.log.Warn("health state read failed; redis unavailable",
			slog.String("router", router),
			slog.Any("err", err))
		c.runDegradedLocalProbe(ctx, router)
		return
	}
	if !c.store.Fresh(outcome, c.freshness) {
		// The holder is likely dead or stuck. Do not apply the stale
		// verdict; once its lease expires this node acquires and probes.
		c.log.Debug("health published state stale; awaiting takeover",
			slog.String("router", router),
			slog.Time("checked", outcome.Checked),
			slog.Int64("fence", outcome.Fence))
		return
	}
	if current, ok := c.snapshotOf(router); ok && current.Fence > outcome.Fence {
		// Defensive: never let an older generation overwrite a newer one
		// already adopted in this replica's memory.
		c.log.Debug("health ignoring older peer outcome",
			slog.String("router", router),
			slog.Int64("have", current.Fence),
			slog.Int64("seen", outcome.Fence))
		return
	}
	c.apply(router, Snapshot{
		Healthy: outcome.Healthy,
		Checked: outcome.Checked,
		Source:  "peer:" + outcome.Source,
		Fence:   outcome.Fence,
	})
	c.log.Debug("health adopted peer outcome",
		slog.String("router", router),
		slog.String("peer", outcome.Source),
		slog.Bool("healthy", outcome.Healthy),
		slog.Int64("fence", outcome.Fence))
}

// runDegradedLocalProbe is the path used while Redis is unreachable. It
// keeps local health monitoring useful without ever diverging from the
// last published value: a router with no adopted verdict yet receives the
// local one (marked unpublished), while a router with an adopted verdict
// keeps it frozen until Redis recovers and the next probe can be
// published. The probe itself still runs so the SSH path is exercised and
// the result is logged, but its verdict is not applied to memory.
func (c *Coordinator) runDegradedLocalProbe(ctx context.Context, router string) {
	healthy, probeErr := c.probe(ctx, router)
	if _, adopted := c.snapshotOf(router); adopted {
		c.log.Warn("redis unavailable; keeping last adopted health state",
			slog.String("router", router),
			slog.Bool("probe_healthy", healthy))
		return
	}
	snap := Snapshot{
		Healthy: healthy,
		Checked: c.store.now(),
		Source:  "local-unpublished",
	}
	c.apply(router, snap)
	c.logProbe(router, healthy, probeErr, "degraded-first-probe")
}

// startLeaseMaintenance runs one goroutine that renews every owned lease
// at one third of its TTL. A lease whose renewal reports ErrNotHeld is
// dropped from the ownership set so the next sweep re-acquires (or follows
// the new holder) instead of probing on a stale claim.
func (c *Coordinator) startLeaseMaintenance(ctx context.Context) {
	c.maintainStop = make(chan struct{})
	c.maintainWG.Add(1)
	go func() {
		defer c.maintainWG.Done()
		interval := c.store.LeaseTTL() / 3
		if interval <= 0 {
			interval = time.Second
		}
		t := time.NewTicker(interval)
		defer t.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-c.maintainStop:
				return
			case <-t.C:
				c.renewOwnedLeases(ctx)
			}
		}
	}()
}

// renewOwnedLeases renews every lease this node currently owns.
func (c *Coordinator) renewOwnedLeases(ctx context.Context) {
	c.ownerMu.Lock()
	leases := make([]Lease, 0, len(c.owners))
	for _, l := range c.owners {
		leases = append(leases, l)
	}
	c.ownerMu.Unlock()

	for _, l := range leases {
		err := c.store.RenewLease(ctx, l, c.nodeID)
		switch {
		case err == nil:
		case err == ErrNotHeld:
			c.log.Warn("health lease lost; yielding probe ownership",
				slog.String("router", l.Router),
				slog.Int64("fence", l.Fence))
			c.removeOwner(l.Router)
		default:
			c.log.Debug("health lease renew failed",
				slog.String("router", l.Router),
				slog.Any("err", err))
		}
	}
}

// stopLeaseMaintenance signals the renewer to stop and waits for it.
func (c *Coordinator) stopLeaseMaintenance() {
	if c.maintainStop == nil {
		return
	}
	close(c.maintainStop)
	c.maintainWG.Wait()
}

// releaseAllOwners frees every lease still held at shutdown using a
// detached context so a cancelled service context cannot block the
// release that lets peers take over immediately.
func (c *Coordinator) releaseAllOwners() {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(context.Background()), c.shutdownPublishTimeout)
	defer cancel()
	c.ownerMu.Lock()
	leases := make([]Lease, 0, len(c.owners))
	for _, l := range c.owners {
		leases = append(leases, l)
	}
	c.owners = make(map[string]Lease)
	c.ownerMu.Unlock()
	for _, l := range leases {
		if err := c.store.ReleaseLease(ctx, l, c.nodeID); err != nil {
			c.log.Debug("health lease release failed at shutdown",
				slog.String("router", l.Router),
				slog.Any("err", err))
		}
	}
}

func (c *Coordinator) addOwner(l Lease) {
	c.ownerMu.Lock()
	c.owners[l.Router] = l
	c.ownerMu.Unlock()
}

func (c *Coordinator) removeOwner(router string) {
	c.ownerMu.Lock()
	delete(c.owners, router)
	c.ownerMu.Unlock()
}

func (c *Coordinator) currentOwner(router string) (Lease, bool) {
	c.ownerMu.Lock()
	defer c.ownerMu.Unlock()
	l, ok := c.owners[router]
	return l, ok
}

// snapshotOf is the internal read used on sweep goroutines.
func (c *Coordinator) snapshotOf(router string) (Snapshot, bool) {
	c.mu.RLock()
	defer c.mu.RUnlock()
	s, ok := c.snap[router]
	return s, ok
}

// apply records snap for router and fires the apply callback on every
// adoption (so read models mirror the timestamp) and the change callback
// when the healthy bit flips. Callbacks run outside the lock to avoid
// deadlocks with handlers that read snapshots.
func (c *Coordinator) apply(router string, snap Snapshot) {
	c.mu.Lock()
	prev, existed := c.snap[router]
	c.snap[router] = snap
	applyCB := c.onApply
	changeCB := c.onChange
	c.mu.Unlock()

	if applyCB != nil {
		applyCB(router, snap)
	}
	changed := !existed || prev.Healthy != snap.Healthy
	if changed && changeCB != nil {
		changeCB(router, snap)
	}
	if changed {
		if snap.Healthy {
			c.log.Info("router healthy",
				slog.String("router", router),
				slog.String("source", snap.Source))
		} else {
			c.log.Warn("router unhealthy",
				slog.String("router", router),
				slog.String("source", snap.Source))
		}
	}
}

// logProbe centralises probe-result debug logging.
func (c *Coordinator) logProbe(router string, healthy bool, probeErr error, mode string) {
	if healthy {
		c.log.Debug("health probe ok",
			slog.String("router", router),
			slog.String("mode", mode))
		return
	}
	c.log.Debug("health probe failed",
		slog.String("router", router),
		slog.String("mode", mode),
		slog.Any("err", probeErr))
}
