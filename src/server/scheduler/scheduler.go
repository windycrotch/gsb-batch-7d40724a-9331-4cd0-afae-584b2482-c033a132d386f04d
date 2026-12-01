package scheduler

/**
 * scheduler.go - schedule operations on backends and manages them
 *
 * @author Yaroslav Pogrebnyak <yyyaroslav@gmail.com>
 */

import (
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"github.com/yyyar/gobetween/core"
	"github.com/yyyar/gobetween/discovery"
	"github.com/yyyar/gobetween/healthcheck"
	"github.com/yyyar/gobetween/logging"
	"github.com/yyyar/gobetween/metrics"
	"github.com/yyyar/gobetween/stats"
	"github.com/yyyar/gobetween/stats/counters"
)

/**
 * Error returned for operations requested after scheduler has been stopped
 */
var ErrSchedulerStopped = errors.New("scheduler is stopped")

/**
 * Backend Operation action
 */
type OpAction int

/**
 * Constants for backend operation
 */
const (
	IncrementConnection OpAction = iota
	DecrementConnection
	IncrementRefused
	IncrementTx
	IncrementRx
	CancelElection
)

/**
 * Operation on backend
 */
type Op struct {
	target core.Target
	op     OpAction
	param  interface{}
}

/**
 * Request to elect backend
 */
type ElectRequest struct {
	Context  core.Context
	Response chan core.Backend
	Err      chan error
}

/**
 * Scheduler
 */
type Scheduler struct {

	/* Balancer impl */
	Balancer core.Balancer

	/* Discovery impl */
	Discovery *discovery.Discovery

	/* Healthcheck impl */
	Healthcheck *healthcheck.Healthcheck

	/* ----- backends ------*/

	/* Current cached backends map */
	backends map[core.Target]*core.Backend

	/*
	 * Protects backends map and backend stats from concurrent readers
	 * (Backends(), Targets(), TakeBackend) while the scheduler goroutine
	 * mutates them.
	 */
	mu sync.RWMutex

	/*
	 * Backends that were elected but whose connection result (success or
	 * failure) has not been reported yet. Such backends must not be
	 * removed by discovery updates, otherwise an outstanding
	 * increment/decrement could hit a dropped backend.
	 */
	pending map[core.Target]uint

	/* Stats */
	StatsHandler *stats.Handler

	/* ----- channels ----- */

	/* Backend operation channel */
	ops chan Op

	/* Stop channel */
	stop chan bool

	/* Elect backend channel */
	elect chan ElectRequest

	/* Closed once the internal goroutine has fully stopped */
	done chan struct{}

	/* Lifecycle flags */
	started uint32
	stopped uint32

	/* Makes Stop idempotent */
	stopOnce sync.Once
}

/**
 * Start scheduler
 */
func (this *Scheduler) Start() {

	if !atomic.CompareAndSwapUint32(&this.started, 0, 1) {
		return
	}

	log := logging.For("scheduler")

	log.Info("Starting scheduler ", this.StatsHandler.Name)

	this.ops = make(chan Op)
	this.elect = make(chan ElectRequest)
	this.stop = make(chan bool)
	this.done = make(chan struct{})
	this.backends = make(map[core.Target]*core.Backend)
	this.pending = make(map[core.Target]uint)

	this.Discovery.Start()
	this.Healthcheck.Start()

	// backends stats pusher ticker
	backendsPushTicker := time.NewTicker(2 * time.Second)

	/**
	 * Goroutine updates and manages backends
	 */
	go func() {

		// Make sure everyone waiting on the scheduler lifecycle is released,
		// regardless of the way goroutine exits.
		defer close(this.done)

		for {
			select {

			/* ----- discovery ----- */

			// handle newly discovered backends
			case backends := <-this.Discovery.Discover():
				this.HandleBackendsUpdate(backends)
				this.dispatchTargets()

			/* ------ healthcheck ----- */

			// handle backend healthcheck result
			case checkResult := <-this.Healthcheck.Out:
				this.HandleBackendLiveChange(checkResult.Target, checkResult.Status == healthcheck.Healthy)

			/* ----- stats ----- */

			// push current backends to stats handler
			case <-backendsPushTicker.C:
				this.StatsHandler.ReportBackends(this.Backends())

			// handle new bandwidth stats of a backend
			case bs := <-this.StatsHandler.BackendsCounter.Out:
				this.HandleBackendStatsChange(bs.Target, &bs)

			/* ----- operations ----- */

			// handle backend operation
			case op := <-this.ops:
				this.HandleOp(op)

			// elect backend
			case electReq := <-this.elect:
				this.HandleBackendElect(electReq)

			/* ----- stop ----- */

			// handle scheduler stop
			case <-this.stop:
				log.Info("Stopping scheduler ", this.StatsHandler.Name)
				backendsPushTicker.Stop()

				// Mark stopped before touching anything else so that no
				// new operations or elections can be accepted/written.
				atomic.StoreUint32(&this.stopped, 1)

				this.Discovery.Stop()
				this.Healthcheck.Stop()

				// Wait briefly for sibling goroutines to unwind so their
				// channels are no longer receiving from scheduler state.
				// Do not hold the lock while stopping siblings; wait for
				// discovery to finish so it cannot push into a closed loop.
				this.mu.RLock()
				backends := make(map[core.Target]*core.Backend, len(this.backends))
				for k, v := range this.backends {
					backends[k] = v
				}
				this.mu.RUnlock()

				select {
				case <-this.Discovery.Done:
				case <-time.After(2 * time.Second):
				}
				metrics.RemoveServer(fmt.Sprintf("%s", this.StatsHandler.Name), backends)
				return
			}
		}
	}()
}

/**
 * Propagate the current target set to healthcheck and stats workers.
 *
 * This must not block the scheduler loop: those goroutines send their results
 * back into this loop, so a synchronous hand-off could deadlock (the sibling
 * waits for us to receive its result while we wait for it to accept our input).
 */
func (this *Scheduler) dispatchTargets() {

	targets := this.Targets()

	go func(targets []core.Target) {
		select {
		case this.Healthcheck.In <- targets:
		case <-this.done:
			return
		}

		this.StatsHandler.UpdateTargets(targets)
	}(targets)
}

/**
 * Returns targets of current backends
 */
func (this *Scheduler) Targets() []core.Target {

	this.mu.RLock()
	defer this.mu.RUnlock()

	keys := make([]core.Target, 0, len(this.backends))
	for k := range this.backends {
		keys = append(keys, k)
	}

	return keys
}

/**
 * Return current backends
 */
func (this *Scheduler) Backends() []core.Backend {

	this.mu.RLock()
	defer this.mu.RUnlock()

	backends := make([]core.Backend, 0, len(this.backends))
	for _, b := range this.backends {
		backends = append(backends, *b)
	}

	return backends
}

/**
 * Updated backend stats
 */
func (this *Scheduler) HandleBackendStatsChange(target core.Target, bs *counters.BandwidthStats) {

	this.mu.Lock()
	defer this.mu.Unlock()

	backend, ok := this.backends[target]
	if !ok {
		logging.For("scheduler").Warn("No backends for checkResult ", target)
		return
	}

	backend.Stats.RxBytes = bs.RxTotal
	backend.Stats.TxBytes = bs.TxTotal
	backend.Stats.RxSecond = bs.RxSecond
	backend.Stats.TxSecond = bs.TxSecond

	metrics.ReportHandleBackendStatsChange(fmt.Sprintf("%s", this.StatsHandler.Name), target, this.backends)
}

/**
 * Updated backend live status
 */
func (this *Scheduler) HandleBackendLiveChange(target core.Target, live bool) {

	this.mu.Lock()
	defer this.mu.Unlock()

	backend, ok := this.backends[target]
	if !ok {
		logging.For("scheduler").Warn("No backends for checkResult ", target)
		return
	}

	backend.Stats.Live = live

	metrics.ReportHandleBackendLiveChange(fmt.Sprintf("%s", this.StatsHandler.Name), target, live)
}

/**
 * Update backends map
 */
func (this *Scheduler) HandleBackendsUpdate(backends []core.Backend) {

	this.mu.Lock()
	defer this.mu.Unlock()

	if this.backends == nil {
		this.backends = make(map[core.Target]*core.Backend)
	}

	// first mark all existing backends as not discovered
	for _, b := range this.backends {
		b.Stats.Discovered = false
	}

	for _, b := range backends {
		oldB, ok := this.backends[b.Target]

		if ok {
			// if we have this backend, update it's discovery properties
			oldB.MergeFrom(b)
			// mark found backend as discovered
			oldB.Stats.Discovered = true
			continue
		}

		b := b // b has to be local variable in order to make unique pointers
		b.Stats.Discovered = true
		this.backends[b.Target] = &b

		b.Stats.Live = this.Healthcheck.InitialBackendHealthCheckStatus() == healthcheck.Healthy
	}

	// remove not discovered backends that have no active connections and
	// no elections still awaiting their connection result
	for t, b := range this.backends {
		if b.Stats.Discovered || b.Stats.ActiveConnections > 0 || this.pending[t] > 0 {
			continue
		}

		metrics.RemoveBackend(this.StatsHandler.Name, b)

		delete(this.backends, t)
		delete(this.pending, t)
	}

	// Publish the updated backend pool (including newly discovered and
	// dropped backends) right away. Built inline because Backends() would
	// try to take the read lock we already hold.
	this.StatsHandler.ReportBackends(this.backendsSnapshotLocked())
}

/**
 * Perform backend election
 */
func (this *Scheduler) HandleBackendElect(req ElectRequest) {

	this.mu.Lock()

	// Filter only live and discovered backends. Backends that have pending
	// (elected, not yet established) connections are exposed to the balancer
	// as if those connections were already active, so that leastconn and
	// max_connections see a consistent, up-to-date picture.
	backends := make([]*core.Backend, 0, len(this.backends))
	for t, b := range this.backends {

		if !b.Stats.Live {
			continue
		}

		if !b.Stats.Discovered {
			continue
		}

		if pending := this.pending[t]; pending > 0 {
			effective := *b
			effective.Stats.ActiveConnections += pending
			backends = append(backends, &effective)
			continue
		}

		backends = append(backends, b)
	}

	// Elect backend
	backend, err := this.Balancer.Elect(req.Context, backends)
	if err != nil {
		this.mu.Unlock()
		req.Err <- err
		return
	}

	// Reserve the elected backend until the caller reports whether the
	// backend connection was established or failed. This keeps discovery
	// from removing a backend while the connection is being dialed and
	// guarantees that a later increment will find it.
	if _, ok := this.backends[backend.Target]; ok {
		if this.pending == nil {
			this.pending = make(map[core.Target]uint)
		}
		this.pending[backend.Target]++
	}

	this.mu.Unlock()

	req.Response <- *backend
}

/**
 * Handle operation on the backend
 */
func (this *Scheduler) HandleOp(op Op) {

	// Increment global counter, even if
	// backend for this count may be out of discovery pool
	switch op.op {
	case IncrementTx:
		this.StatsHandler.ReportTraffic(core.ReadWriteCount{CountWrite: op.param.(uint), Target: op.target})
		return
	case IncrementRx:
		this.StatsHandler.ReportTraffic(core.ReadWriteCount{CountRead: op.param.(uint), Target: op.target})
		return
	}

	log := logging.For("scheduler")

	this.mu.Lock()

	backend, ok := this.backends[op.target]
	if !ok {
		this.mu.Unlock()
		log.Warn("Trying op ", op.op, " on not tracked target ", op.target)
		return
	}

	switch op.op {
	case IncrementRefused:
		// Failed backend connection: release the election reservation (if
		// any) and account the refused connection.
		this.consumePending(op.target)
		backend.Stats.RefusedConnections++
	case IncrementConnection:
		// Backend connection established: turn the election reservation
		// into an active connection, incrementing by exactly one.
		this.consumePending(op.target)
		backend.Stats.ActiveConnections++
		backend.Stats.TotalConnections++
	case DecrementConnection:
		// Closing an established connection: decrement exactly once, and
		// never take the counter below zero.
		if backend.Stats.ActiveConnections > 0 {
			backend.Stats.ActiveConnections--
		} else {
			log.Warn("DecrementConnection on backend ", op.target, " with zero active connections")
		}
	case CancelElection:
		// Election produced no tracked connection: just release it.
		this.consumePending(op.target)
	default:
		log.Warn("Don't know how to handle op ", op.op)
	}

	// Release a backend that is gone from discovery as soon as its last
	// connection (and any in-flight election) completes.
	this.removeIfObsolete(op.target)

	metrics.ReportHandleOp(fmt.Sprintf("%s", this.StatsHandler.Name), op.target, this.backends)

	// Publish the updated backend pool so REST stats reflect connection
	// count changes as they happen. Built inline while holding the lock.
	backends := this.backendsSnapshotLocked()

	this.mu.Unlock()

	this.StatsHandler.ReportBackends(backends)
}

/**
 * Snapshot backends; caller must hold this.mu (read or write).
 */
func (this *Scheduler) backendsSnapshotLocked() []core.Backend {

	backends := make([]core.Backend, 0, len(this.backends))
	for _, b := range this.backends {
		backends = append(backends, *b)
	}
	return backends
}

/**
 * Remove a backend that is no longer discovered and has neither active
 * connections nor in-flight elections.
 */
func (this *Scheduler) removeIfObsolete(target core.Target) {

	backend, ok := this.backends[target]
	if !ok {
		return
	}

	if backend.Stats.Discovered || backend.Stats.ActiveConnections > 0 || this.pending[target] > 0 {
		return
	}

	metrics.RemoveBackend(this.StatsHandler.Name, backend)
	delete(this.backends, target)
	delete(this.pending, target)
}

/**
 * Consume one pending election reservation for target, if present.
 * Returns true if a reservation was consumed.
 */
func (this *Scheduler) consumePending(target core.Target) bool {
	if this.pending == nil {
		return false
	}
	if this.pending[target] == 0 {
		return false
	}
	this.pending[target]--
	if this.pending[target] == 0 {
		delete(this.pending, target)
	}
	return true
}

/**
 * Stop scheduler. Blocks until the internal goroutine has stopped, so that
 * after this call returns no new elections are accepted and no operations
 * are written into scheduler state anymore.
 */
func (this *Scheduler) Stop() {
	this.stopOnce.Do(func() {

		if atomic.LoadUint32(&this.started) == 0 {
			atomic.StoreUint32(&this.stopped, 1)
			return
		}

		// Closing the channel reliably wakes up the scheduler goroutine.
		// It then releases everything it owns (discovery, healthcheck, metrics)
		// before the done channel is closed; after that, no references into
		// the scheduler state are left in user code.
		close(this.stop)
	})
}

/**
 * Take elect backend for proxying
 */
func (this *Scheduler) TakeBackend(context core.Context) (*core.Backend, error) {

	if atomic.LoadUint32(&this.started) == 0 {
		return nil, errors.New("scheduler is not started")
	}

	// Do not accept new elections once stopped.
	if atomic.LoadUint32(&this.stopped) == 1 {
		return nil, ErrSchedulerStopped
	}

	// Buffered reply channels: the scheduler goroutine must never block
	// trying to deliver a reply (the caller may already have given up).
	r := ElectRequest{context, make(chan core.Backend, 1), make(chan error, 1)}

	// Send must not block forever if the scheduler goroutine is stopping.
	select {
	case this.elect <- r:
	case <-this.done:
		return nil, ErrSchedulerStopped
	}

	// Never hang if the scheduler stops after accepting the request but
	// before delivering a result.
	select {
	case err := <-r.Err:
		return nil, err
	case backend := <-r.Response:
		return &backend, nil
	case <-this.done:
		return nil, ErrSchedulerStopped
	}
}

/**
 * Release a successful election reservation without counting it as an active
 * connection. Used by callers that elect a backend but deliberately do not
 * track a connection on it (e.g. UDP fire-and-forget mode).
 */
func (this *Scheduler) CancelElection(backend core.Backend) {
	this.sendOp(Op{backend.Target, CancelElection, nil})
}

/**
 * Increment connection refused count for backend
 */
func (this *Scheduler) IncrementRefused(backend core.Backend) {
	this.sendOp(Op{backend.Target, IncrementRefused, nil})
}

/**
 * Increment backend connection counter
 */
func (this *Scheduler) IncrementConnection(backend core.Backend) {
	this.sendOp(Op{backend.Target, IncrementConnection, nil})
}

/**
 * Decrement backends connection counter
 */
func (this *Scheduler) DecrementConnection(backend core.Backend) {
	this.sendOp(Op{backend.Target, DecrementConnection, nil})
}

/**
 * Increment Rx stats for backend
 */
func (this *Scheduler) IncrementRx(backend core.Backend, c uint) {
	this.sendOp(Op{backend.Target, IncrementRx, c})
}

/**
 * Increment Tx stats for backends
 */
func (this *Scheduler) IncrementTx(backend core.Backend, c uint) {
	this.sendOp(Op{backend.Target, IncrementTx, c})
}

/**
 * Deliver operation to the scheduler without blocking if the scheduler is
 * stopped or stopping. Operations issued after stop are silently dropped:
 * they must neither block the calling connection nor write into released
 * scheduler state.
 */
func (this *Scheduler) sendOp(op Op) {

	if atomic.LoadUint32(&this.started) == 0 {
		return
	}

	if atomic.LoadUint32(&this.stopped) == 1 {
		return
	}

	select {
	case this.ops <- op:
	case <-this.done:
	}
}
