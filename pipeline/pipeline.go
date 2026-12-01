package pipeline

import (
	"context"
	"errors"
	"sync"
	"time"

	"github.com/go-mysql-org/go-mysql/mysql"
	"github.com/siddontang/go-log/log"
	"github.com/vnvo/prensio/config"
	"github.com/vnvo/prensio/pipeline/cdc_event"
	"github.com/vnvo/prensio/pipeline/mysql_source"
	"github.com/vnvo/prensio/pipeline/transform"
)

// BinlogSource is the source boundary of a pipeline.
type BinlogSource interface {
	Init(lastState string) error
	Run(ctx context.Context) error
	Close() error
	Query(query string) (*mysql.Result, error)
}

// Transformer applies the configured JS rules to an event.
type Transformer interface {
	Apply(e *cdc_event.CDCEvent) (int, error)
}

// shutdownGrace is the upper bound Close waits for an in-flight event to
// finish its write + state save before giving up.
const shutdownGrace = 30 * time.Second

// lifecycle states.
const (
	stateRunning = iota
	stateClosing
	stateClosed
)

type CDCPipeline struct {
	name   string
	config *config.CDCConfig

	state  *StateTracker
	src    BinlogSource
	transf Transformer
	sink   EventSink

	rawEventCh chan cdc_event.CDCEvent

	rootCtx    context.Context
	cancelRoot context.CancelFunc

	wg sync.WaitGroup

	runOnce sync.Once

	lifecycleMu sync.Mutex
	lifecycle   int
	started     bool
	runErr      error
	errOnce     sync.Once

	shutdown chan struct{}
	teardown sync.Once

	// inflight counts the event currently being processed (0 or 1). Each
	// increment publishes a new waiter on inflightDone; Close selects on that
	// channel (with the shutdown grace timeout) so an in-flight event can
	// settle instead of being cancelled mid-write.
	inflightMu   sync.Mutex
	inflight     int
	inflightDone []chan struct{}
}

func NewCDCPipeline(name string, conf *config.CDCConfig) (*CDCPipeline, error) {
	st, err := NewStateTracker(name, conf)
	if err != nil {
		log.Errorf("[%s] unable to track the state: %v", name, err)
		return nil, err
	}

	rawEventCh := make(chan cdc_event.CDCEvent)

	mys, err := mysql_source.NewMySQLBinlogSource(conf, rawEventCh)
	if err != nil {
		_ = st.Close()
		return nil, err
	}

	trn, err := transform.NewTransform(conf)
	if err != nil {
		_ = st.Close()
		_ = mys.Close()
		return nil, err
	}

	k := NewCDCKafkaSink(&conf.KafkaSink)

	return newPipelineWithDeps(name, conf, st, &mys, trn, k, rawEventCh), nil
}

// newPipelineWithDeps assembles a pipeline from explicit dependencies. It is
// the seam used by the local unit tests.
func newPipelineWithDeps(
	name string,
	conf *config.CDCConfig,
	st *StateTracker,
	src BinlogSource,
	trn Transformer,
	sink EventSink,
	rawEventCh chan cdc_event.CDCEvent,
) *CDCPipeline {
	ctx, cancel := context.WithCancel(context.Background())

	return &CDCPipeline{
		name:       name,
		config:     conf,
		state:      st,
		src:        src,
		transf:     trn,
		sink:       sink,
		rawEventCh: rawEventCh,
		rootCtx:    ctx,
		cancelRoot: cancel,
		shutdown:   make(chan struct{}),
	}
}

func (cdc *CDCPipeline) Init() error {
	return cdc.src.Init(cdc.state.State.Gtid)
}

// Run starts the source and the event processing loop and blocks until the
// pipeline shuts down. It is safe to call exactly once. The returned error is
// the reason the pipeline stopped (nil for a clean Close or context cancel).
func (cdc *CDCPipeline) Run(ctx context.Context) error {
	firstRun := false
	cdc.runOnce.Do(func() {
		firstRun = true
	})
	if !firstRun {
		return cdc.Err()
	}

	cdc.lifecycleMu.Lock()
	if cdc.lifecycle == stateClosed {
		cdc.lifecycleMu.Unlock()
		return ErrPipelineClosed
	}
	cdc.started = true
	cdc.lifecycleMu.Unlock()

	// runCtx is cancelled when either the caller's ctx ends, Close is
	// invoked, or fail() records a terminal error (cancelRoot).
	runCtx, cancelRun := context.WithCancel(cdc.rootCtx)
	go func() {
		select {
		case <-ctx.Done():
			cancelRun()
		case <-runCtx.Done():
		}
	}()

	cdc.wg.Add(2)
	go func() {
		defer cdc.wg.Done()
		if err := cdc.src.Run(runCtx); err != nil && !errors.Is(err, context.Canceled) {
			cdc.fail(err)
		}
	}()

	go func() {
		defer cdc.wg.Done()
		cdc.readFromHandler(runCtx)
	}()

	go func() {
		cdc.wg.Wait()
		cancelRun()
		// Closing shutdown unblocks any Close() waiting for the loop to exit.
		cdc.teardown.Do(func() { close(cdc.shutdown) })
	}()

	<-cdc.shutdown
	return cdc.Err()
}

// ErrPipelineClosed is returned when Run is invoked after Close.
var ErrPipelineClosed = errors.New("pipeline is closed")

// Err returns the error that stopped the pipeline, nil while it is healthy or
// after a clean shutdown.
func (cdc *CDCPipeline) Err() error {
	cdc.lifecycleMu.Lock()
	defer cdc.lifecycleMu.Unlock()
	return cdc.runErr
}

// Close shuts the pipeline down deterministically:
//
//   - an event currently being processed is either completed (Kafka write AND
//     state save both succeed) or, if it cannot finish within shutdownGrace,
//     abandoned without advancing the state;
//   - after Close returns, no event is written to Kafka and nothing is written
//     to the (closed) state connection;
//   - the caller always returns.
//
// Close models an orderly shutdown and therefore always returns nil: the
// terminal failure that stopped a pipeline (if any) remains observable through
// Err() and the error returned by Run. Close is idempotent and safe to call
// concurrently with processing.
func (cdc *CDCPipeline) Close() error {
	cdc.lifecycleMu.Lock()
	if cdc.lifecycle == stateClosed {
		cdc.lifecycleMu.Unlock()
		return nil
	}
	wasClosing := cdc.lifecycle == stateClosing
	cdc.lifecycle = stateClosing
	started := cdc.started
	cdc.lifecycleMu.Unlock()

	if wasClosing {
		// Another goroutine is already driving shutdown; just wait for it.
		<-cdc.shutdown
		return nil
	}

	// 1. Stop the source so no new events are produced, and mark the loop so
	//    it will not start another event.
	_ = cdc.src.Close()

	// 2. Give the in-flight event (if any) a bounded window to finish its
	//    write + state save. The processing loop itself is NOT cancelled yet:
	//    cancelling now would turn an in-flight write into a failure.
	settleCtx, settleCancel := context.WithTimeout(context.Background(), shutdownGrace)
	defer settleCancel()

	if done := cdc.currentInflight(); done != nil {
		select {
		case <-done:
			// The in-flight event finished its write + state save (or
			// recorded a terminal failure).
		case <-settleCtx.Done():
			log.Errorf("[%s] shutdown grace elapsed while waiting for in-flight event", cdc.name)
		}
	}

	// 3. Now terminate the loops and wait for them to exit.
	cdc.cancelRoot()

	if !started {
		cdc.teardown.Do(func() { close(cdc.shutdown) })
	}

	select {
	case <-cdc.shutdown:
	case <-settleCtx.Done():
		<-cdc.shutdown
	}

	// 4. Nothing may be written after this point: both boundaries are closed.
	_ = cdc.sink.Close()
	if err := cdc.state.Close(); err != nil {
		log.Errorf("[%s] state tracker close error: %v", cdc.name, err)
	}

	cdc.lifecycleMu.Lock()
	cdc.lifecycle = stateClosed
	cdc.lifecycleMu.Unlock()

	return nil
}

// fail records the first terminal error and signals shutdown. It never panics:
// a single failed event stops its own pipeline while other pipelines keep
// running.
func (cdc *CDCPipeline) fail(err error) {
	if err == nil {
		return
	}
	cdc.errOnce.Do(func() {
		cdc.lifecycleMu.Lock()
		cdc.runErr = err
		cdc.lifecycleMu.Unlock()
		log.Errorf("[%s] pipeline failing: %v", cdc.name, err)
	})
	cdc.cancelRoot()
}

func (cdc *CDCPipeline) isClosing() bool {
	cdc.lifecycleMu.Lock()
	defer cdc.lifecycleMu.Unlock()
	return cdc.lifecycle != stateRunning
}

func (cdc *CDCPipeline) readFromHandler(ctx context.Context) {
	for {
		if err := ctx.Err(); err != nil {
			return
		}

		select {
		case e := <-cdc.rawEventCh:
			// Refuse new work once shutdown has begun; the event stays
			// unprocessed and its GTID is not advanced.
			if cdc.isClosing() {
				return
			}
			done := cdc.beginInflight()
			cdc.processEvent(ctx, e)
			cdc.endInflight(done)
		case <-ctx.Done():
			return
		case <-time.After(time.Millisecond * 100):
		}
	}
}

// beginInflight marks one event as being processed and returns the channel
// that is closed once it finishes.
func (cdc *CDCPipeline) beginInflight() chan struct{} {
	done := make(chan struct{})
	cdc.inflightMu.Lock()
	cdc.inflight++
	cdc.inflightDone = append(cdc.inflightDone, done)
	cdc.inflightMu.Unlock()
	return done
}

func (cdc *CDCPipeline) endInflight(done chan struct{}) {
	cdc.inflightMu.Lock()
	cdc.inflight--
	remaining := make([]chan struct{}, 0, len(cdc.inflightDone))
	for _, d := range cdc.inflightDone {
		if d == done {
			close(d)
			continue
		}
		remaining = append(remaining, d)
	}
	cdc.inflightDone = remaining
	cdc.inflightMu.Unlock()
}

// currentInflight returns the completion channel of the event being processed,
// or nil when the pipeline is idle.
func (cdc *CDCPipeline) currentInflight() chan struct{} {
	cdc.inflightMu.Lock()
	defer cdc.inflightMu.Unlock()
	if cdc.inflight == 0 || len(cdc.inflightDone) == 0 {
		return nil
	}
	return cdc.inflightDone[0]
}

// processEvent handles exactly one event. Because readFromHandler is a single
// goroutine holding the inFlight gate, events are processed strictly in order
// and no later event can be persisted while an earlier one is unresolved.
func (cdc *CDCPipeline) processEvent(ctx context.Context, e cdc_event.CDCEvent) {
	tStart := time.Now().UnixMicro()
	verdict, err := cdc.transf.Apply(&e)
	log.Debugf("transform duration(us)=%d", time.Now().UnixMicro()-tStart)
	if err != nil {
		// Nothing was written and the state was not advanced: the event will
		// be re-read from the last saved GTID after a restart.
		cdc.fail(err)
		return
	}

	gtid := e.GetGTID()

	switch verdict {
	case transform.ACTION_DROP:
		// Dropped events are not delivered to Kafka, but their GTID must be
		// advanced (and persisted) so they are not reprocessed after restart.
		if err := cdc.state.Save(ctx, gtid); err != nil {
			cdc.fail(err)
		}
		return

	case transform.ACTION_CONT:
		wStart := time.Now().UnixMicro()
		d, err := e.ToJson()
		if err != nil {
			log.Errorf("unable to convert event to json ... stopping. %s", e.String())
			cdc.fail(err)
			return
		}

		// 1. Deliver first, with bounded retries.
		if err := cdc.sink.Write([]cdc_event.CDCEvent{e}, ctx); err != nil {
			// Retries exhausted (or shutdown interrupted them). The event is
			// not marked processed, no later event can overtake it, and the
			// process stays alive and closeable.
			log.Errorf("[%s] kafka write failed permanently for GTID=%s: %v", cdc.name, gtid, err)
			cdc.fail(err)
			return
		}

		// 2. Only after a successful delivery may the state advance. If the
		// save fails the in-memory GTID is not updated and a restart resumes
		// from the previous position (at-least-once redelivery of this event).
		if err := cdc.state.Save(ctx, gtid); err != nil {
			log.Errorf("[%s] state save failed after delivery of GTID=%s: %v", cdc.name, gtid, err)
			cdc.fail(err)
			return
		}

		log.Debugf("read to sink duration(us)=%d", time.Now().UnixMicro()-wStart)
		log.Debugf("===\n%s\n\nJSON: %v", e.String(), d)

	default:
		cdc.fail(errors.New("transform returned an unknown action verdict"))
	}
}

func (cdc *CDCPipeline) Query(query string) (*mysql.Result, error) {
	return cdc.src.Query(query)
}
