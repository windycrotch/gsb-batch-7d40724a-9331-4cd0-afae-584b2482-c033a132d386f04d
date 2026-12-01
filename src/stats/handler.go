package stats

/**
 * handler.go - server stats handler
 *
 * @author Yaroslav Pogrebnyak <yyyaroslav@gmail.com>
 */

import (
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"github.com/yyyar/gobetween/core"
	"github.com/yyyar/gobetween/metrics"
	"github.com/yyyar/gobetween/stats/counters"
)

const (
	/* Stats update interval */
	INTERVAL = 2 * time.Second
)

/**
 * Handler processess data from server
 */
type Handler struct {

	/* Server's name */
	Name string

	/* Server counter */
	serverCounter *counters.BandwidthCounter
	/* Backends counters */
	BackendsCounter *counters.BackendsBandwidthCounter

	/* Current stats */
	mu          sync.RWMutex
	latestStats Stats

	/* ----- channels ----- */

	/* Server traffic data */
	Traffic chan core.ReadWriteCount

	/* Server current connections count */
	Connections chan uint

	/* Current backends pool */
	Backends chan []core.Backend

	/* Channel for indicating stop request */
	stopChan chan bool

	/* Input channel for latest stats */
	ServerStats chan counters.BandwidthStats

	/* Closed when the handler goroutine has fully stopped */
	done chan struct{}

	/* Lifecycle flags */
	started  uint32
	stopped  uint32
	stopOnce sync.Once
}

/**
 * Creates new stats handler for the server
 * with name 'name'
 */
func NewHandler(name string) *Handler {

	handler := &Handler{
		Name:        name,
		ServerStats: make(chan counters.BandwidthStats, 1),
		Traffic:     make(chan core.ReadWriteCount),
		Connections: make(chan uint),
		Backends:    make(chan []core.Backend),
		stopChan:    make(chan bool),
		done:        make(chan struct{}),
		latestStats: Stats{
			RxTotal:  0,
			TxTotal:  0,
			RxSecond: 0,
			TxSecond: 0,
			Backends: []core.Backend{},
		},
	}

	handler.serverCounter = counters.NewBandwidthCounter(INTERVAL, handler.ServerStats)
	handler.BackendsCounter = counters.NewBackendsBandwidthCounter()

	Store.Lock()
	Store.handlers[name] = handler
	Store.Unlock()

	return handler
}

/**
 * Start handler work asynchroniously
 */
func (this *Handler) Start() {

	if !atomic.CompareAndSwapUint32(&this.started, 0, 1) {
		return
	}

	// Re-register in the store in case the handler was stopped earlier.
	Store.Lock()
	Store.handlers[this.Name] = this
	Store.Unlock()

	this.serverCounter.Start()
	this.BackendsCounter.Start()

	go func() {

		// Release everyone waiting on this handler, even if we return early.
		defer close(this.done)

		for {
			select {

			/* stop stats processor requested */
			case <-this.stopChan:

				// Refuse any further input before stopping counters.
				atomic.StoreUint32(&this.stopped, 1)

				this.serverCounter.Stop()
				this.BackendsCounter.Stop()

				Store.Lock()
				delete(Store.handlers, this.Name)
				Store.Unlock()

				return

			/* New server stats available */
			case b := <-this.ServerStats:
				this.mu.Lock()
				this.latestStats.RxTotal = b.RxTotal
				this.latestStats.TxTotal = b.TxTotal
				this.latestStats.RxSecond = b.RxSecond
				this.latestStats.TxSecond = b.TxSecond
				this.mu.Unlock()

				metrics.ReportHandleStatsChange(fmt.Sprintf("%s", this.Name), b)

			/* New server backends with stats available */
			case backends := <-this.Backends:
				this.mu.Lock()
				this.latestStats.Backends = backends
				this.mu.Unlock()

			/* New sever connections count available */
			case connections := <-this.Connections:
				this.mu.Lock()
				this.latestStats.ActiveConnections = connections
				this.mu.Unlock()

				metrics.ReportHandleConnectionsChange(fmt.Sprintf("%s", this.Name), connections)

			/* New traffic stats available */
			case rwc := <-this.Traffic:
				// Forward to counters in the background. The forwarding must
				// not write into counters that are already stopped, so it
				// bails out when the handler completes shutdown.
				go func(rwc core.ReadWriteCount) {
					select {
					case this.serverCounter.Traffic <- rwc:
					case <-this.done:
					case <-this.serverCounter.Done:
						return
					}
					select {
					case this.BackendsCounter.Traffic <- rwc:
					case <-this.done:
					case <-this.BackendsCounter.Done:
					}
				}(rwc)
			}
		}
	}()

}

/**
 * Request handler stop and wait until it has fully stopped
 */
func (this *Handler) Stop() {
	this.stopOnce.Do(func() {
		atomic.StoreUint32(&this.stopped, 1)

		if atomic.LoadUint32(&this.started) == 0 {
			return
		}

		close(this.stopChan)
	})
}

/**
 * Whether the handler goroutine is running and may accept input.
 */
func (this *Handler) running() bool {
	return atomic.LoadUint32(&this.started) == 1 && atomic.LoadUint32(&this.stopped) == 0
}

/**
 * Returns a consistent copy of the latest stats
 */
func (this *Handler) Snapshot() Stats {
	this.mu.RLock()
	defer this.mu.RUnlock()
	return this.latestStats
}

/**
 * Report server active connections count if the handler is still running.
 */
func (this *Handler) ReportConnections(connections uint) {
	if !this.running() {
		return
	}
	select {
	case this.Connections <- connections:
	case <-this.done:
	}
}

/**
 * Report backends pool snapshot if the handler is still running.
 */
func (this *Handler) ReportBackends(backends []core.Backend) {
	if !this.running() {
		return
	}
	select {
	case this.Backends <- backends:
	case <-this.done:
	}
}

/**
 * Report traffic delta if the handler is still running.
 */
func (this *Handler) ReportTraffic(rwc core.ReadWriteCount) {
	if !this.running() {
		return
	}
	select {
	case this.Traffic <- rwc:
	case <-this.done:
	}
}

/**
 * Update the set of targets tracked by the backends bandwidth counter.
 */
func (this *Handler) UpdateTargets(targets []core.Target) {
	if !this.running() {
		return
	}
	select {
	case this.BackendsCounter.In <- targets:
	case <-this.BackendsCounter.Done:
	case <-this.done:
	}
}
