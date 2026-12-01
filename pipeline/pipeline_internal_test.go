package pipeline

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/go-mysql-org/go-mysql/mysql"
	"github.com/segmentio/kafka-go"
	"github.com/vnvo/prensio/config"
	"github.com/vnvo/prensio/pipeline/cdc_event"
	"github.com/vnvo/prensio/pipeline/transform"
)

// ---------------------------------------------------------------------------
// Test doubles
// ---------------------------------------------------------------------------

type fakeSource struct {
	mu       sync.Mutex
	initGTID string
	runCtx   context.Context
	closed   bool
	runDone  chan struct{}
}

func newFakeSource() *fakeSource {
	return &fakeSource{runDone: make(chan struct{})}
}

func (f *fakeSource) Init(lastState string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.initGTID = lastState
	return nil
}

func (f *fakeSource) Run(ctx context.Context) error {
	f.mu.Lock()
	f.runCtx = ctx
	f.mu.Unlock()
	<-ctx.Done()
	close(f.runDone)
	return ctx.Err()
}

func (f *fakeSource) Close() error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.closed = true
	return nil
}

func (f *fakeSource) Query(query string) (*mysql.Result, error) {
	return nil, nil
}

func (f *fakeSource) isClosed() bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.closed
}

type fakeTransformer struct {
	verdict   int
	err       error
	calls     int
	mu        sync.Mutex
	block     chan struct{} // when non-nil, Apply blocks until it closes
	gotEvents []cdc_event.CDCEvent
}

func (t2 *fakeTransformer) Apply(e *cdc_event.CDCEvent) (int, error) {
	t2.mu.Lock()
	t2.calls++
	t2.gotEvents = append(t2.gotEvents, *e)
	block := t2.block
	t2.mu.Unlock()
	if block != nil {
		<-block
	}
	return t2.verdict, t2.err
}

func (t2 *fakeTransformer) callCount() int {
	t2.mu.Lock()
	defer t2.mu.Unlock()
	return t2.calls
}

type writtenBatch struct {
	msgs []cdc_event.CDCEvent
}

type fakeSink struct {
	mu         sync.Mutex
	writes     []writtenBatch
	failures   int // first N Write calls fail
	failErr    error
	closed     bool
	blockCh    chan struct{} // when non-nil, each Write blocks until closed
	writeDelay time.Duration
	notify     chan struct{} // signalled after every Write attempt
	attempts   int
	writeFn    func(msgs []cdc_event.CDCEvent, attempt int) error // optional override
}

func newFakeSink() *fakeSink {
	return &fakeSink{failErr: errors.New("synthetic kafka outage")}
}

func (s *fakeSink) Write(msgs []cdc_event.CDCEvent, ctx context.Context) error {
	s.mu.Lock()
	block := s.blockCh
	delay := s.writeDelay
	closed := s.closed
	fn := s.writeFn
	s.mu.Unlock()

	if delay > 0 {
		select {
		case <-time.After(delay):
		case <-ctx.Done():
			return ctx.Err()
		}
	}

	s.mu.Lock()
	if closed {
		s.mu.Unlock()
		return ErrSinkClosed
	}
	s.attempts++
	attempt := s.attempts
	failures := s.failures
	failErr := s.failErr
	s.mu.Unlock()

	// The attempt is now recorded; block so tests can observe an in-flight
	// write deterministically.
	if block != nil {
		select {
		case <-block:
		case <-ctx.Done():
			return ctx.Err()
		}
	}

	if fn != nil {
		return fn(msgs, attempt)
	}
	if attempt <= failures {
		return failErr
	}

	s.mu.Lock()
	s.writes = append(s.writes, writtenBatch{msgs: append([]cdc_event.CDCEvent(nil), msgs...)})
	notify := s.notify
	s.mu.Unlock()
	if notify != nil {
		notify <- struct{}{}
	}
	return nil
}

func (s *fakeSink) Close() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.closed = true
	return nil
}

func (s *fakeSink) writeCount() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.writes)
}

func (s *fakeSink) attemptCount() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.attempts
}

func (s *fakeSink) isClosed() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.closed
}

type savedState struct {
	state *PipelineState
}

type fakeStateStore struct {
	mu        sync.Mutex
	saves     []savedState
	failures  int // first N Save calls fail
	failErr   error
	closed    bool
	saveBlock chan struct{} // when non-nil, Save blocks until closed
	attempts  int
	notify    chan struct{}
	loadState *PipelineState
	saveFn    func(state *PipelineState, attempt int) error // optional override
}

func newFakeStateStore() *fakeStateStore {
	return &fakeStateStore{failErr: errors.New("synthetic state outage")}
}

func (st *fakeStateStore) Save(ctx context.Context, state *PipelineState) error {
	st.mu.Lock()
	block := st.saveBlock
	closed := st.closed
	fn := st.saveFn
	st.mu.Unlock()

	st.mu.Lock()
	if closed {
		st.mu.Unlock()
		return ErrStateStoreClosed
	}
	st.attempts++
	attempt := st.attempts
	failures := st.failures
	failErr := st.failErr
	st.mu.Unlock()

	// The attempt is now recorded; block so tests can observe an in-flight
	// save deterministically.
	if block != nil {
		select {
		case <-block:
		case <-ctx.Done():
			return ctx.Err()
		}
	}

	if fn != nil {
		return fn(state, attempt)
	}
	if attempt <= failures {
		return failErr
	}

	st.mu.Lock()
	copyState := *state
	st.saves = append(st.saves, savedState{state: &copyState})
	notify := st.notify
	st.mu.Unlock()
	if notify != nil {
		notify <- struct{}{}
	}
	return nil
}

func (st *fakeStateStore) Load(ctx context.Context) (*PipelineState, error) {
	st.mu.Lock()
	defer st.mu.Unlock()
	if st.loadState == nil {
		return nil, nil
	}
	copyState := *st.loadState
	return &copyState, nil
}

func (st *fakeStateStore) Close() error {
	st.mu.Lock()
	defer st.mu.Unlock()
	st.closed = true
	return nil
}

func (st *fakeStateStore) saveCount() int {
	st.mu.Lock()
	defer st.mu.Unlock()
	return len(st.saves)
}

func (st *fakeStateStore) attemptCount() int {
	st.mu.Lock()
	defer st.mu.Unlock()
	return st.attempts
}

func (st *fakeStateStore) lastSavedGTID() string {
	st.mu.Lock()
	defer st.mu.Unlock()
	if len(st.saves) == 0 {
		return ""
	}
	return st.saves[len(st.saves)-1].state.Gtid
}

func (st *fakeStateStore) isClosed() bool {
	st.mu.Lock()
	defer st.mu.Unlock()
	return st.closed
}

// fakeKafkaWriter is the messageWriter double used by the sink tests.
type fakeKafkaWriter struct {
	mu       sync.Mutex
	messages []kafka.Message
	failures int
	failErr  error
	closed   bool
	attempts int
}

func (w *fakeKafkaWriter) WriteMessages(ctx context.Context, msgs ...kafka.Message) error {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.attempts++
	if w.closed {
		return errors.New("writer is closed")
	}
	if w.attempts <= w.failures {
		return w.failErr
	}
	w.messages = append(w.messages, msgs...)
	return nil
}

func (w *fakeKafkaWriter) Close() error {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.closed = true
	return nil
}

func (w *fakeKafkaWriter) attemptCount() int {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.attempts
}

func (w *fakeKafkaWriter) messageCount() int {
	w.mu.Lock()
	defer w.mu.Unlock()
	return len(w.messages)
}

// ---------------------------------------------------------------------------
// Harness
// ---------------------------------------------------------------------------

func testConfig() *config.CDCConfig {
	return &config.CDCConfig{
		Mysql: config.MySQLSourceConfig{Name: "unit-test-mysql"},
		KafkaSink: config.KafkaSink{
			Name: "unit-test-kafka",
			Addr: "localhost:9092",
		},
		State: config.StateTracking{
			KafkaAddr: "localhost:9092",
			Topic:     "prensio-unit-test-state",
		},
	}
}

func gtid(n int) string {
	return fmt.Sprintf("aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee:%d", n)
}

func newTestEvent(gtidSet string) cdc_event.CDCEvent {
	set, err := mysql.ParseGTIDSet("mysql", gtidSet)
	if err != nil {
		panic(err)
	}
	return cdc_event.NewCDCEventFromGTID(set, "test_schema", "test_table", "insert")
}

type testHarness struct {
	p       *CDCPipeline
	src     *fakeSource
	tr      *fakeTransformer
	sink    *fakeSink
	store   *fakeStateStore
	tracker *StateTracker
	eventCh chan cdc_event.CDCEvent
	runErr  chan error
}

func newHarness(t *testing.T) *testHarness {
	t.Helper()

	conf := testConfig()
	store := newFakeStateStore()
	tracker := newStateTrackerWithStore("unit-test-pipeline", conf, store)
	src := newFakeSource()
	tr := &fakeTransformer{verdict: transform.ACTION_CONT}
	sink := newFakeSink()
	eventCh := make(chan cdc_event.CDCEvent, 8)

	p := newPipelineWithDeps("unit-test-pipeline", conf, tracker, src, tr, sink, eventCh)

	return &testHarness{
		p:       p,
		src:     src,
		tr:      tr,
		sink:    sink,
		store:   store,
		tracker: tracker,
		eventCh: eventCh,
		runErr:  make(chan error, 1),
	}
}

func (h *testHarness) start() {
	go func() {
		h.runErr <- h.p.Run(context.Background())
	}()
}

func (h *testHarness) emit(e cdc_event.CDCEvent) {
	h.eventCh <- e
}

func (h *testHarness) waitFor(t *testing.T, cond func() bool, msg string) {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(time.Millisecond * 5)
	}
	t.Fatalf("timed out waiting for condition: %s", msg)
}

func (h *testHarness) waitStopped(t *testing.T) error {
	t.Helper()
	select {
	case err := <-h.runErr:
		return err
	case <-time.After(3 * time.Second):
		t.Fatal("pipeline did not stop in time")
		return nil
	}
}
