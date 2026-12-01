package stream

import (
	"context"
	"errors"
	"io"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pglogrepl"
	"github.com/samjbobb/mammoth/sync/db"
	"github.com/samjbobb/mammoth/sync/lsn"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// fakeTarget is a local stand-in for a real target (e.g. Snowflake). It records every batch it is asked to write
// and lets tests control whether the write succeeds, fails, or blocks until the context is cancelled.
type fakeTarget struct {
	mu       sync.Mutex
	batches  [][]*db.WalTransaction
	writeFn  func(ctx context.Context, batch []*db.WalTransaction) error
	closed   int
	closeErr error
}

func (f *fakeTarget) InitializeRelation(context.Context, *db.Relation, io.Reader) error {
	return nil
}

func (f *fakeTarget) VerifyRelation(context.Context, *db.Relation) (bool, error) { return true, nil }

func (f *fakeTarget) Write(ctx context.Context, batch []*db.WalTransaction) error {
	f.mu.Lock()
	f.batches = append(f.batches, batch)
	fn := f.writeFn
	f.mu.Unlock()
	if fn != nil {
		return fn(ctx, batch)
	}
	return nil
}

func (f *fakeTarget) Close(context.Context) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.closed++
	return f.closeErr
}

func (f *fakeTarget) writtenBatches() [][]*db.WalTransaction {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := make([][]*db.WalTransaction, len(f.batches))
	copy(out, f.batches)
	return out
}

func (f *fakeTarget) closeCount() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.closed
}

func newTestTx(lsnValue pglogrepl.LSN) *db.WalTransaction {
	return &db.WalTransaction{
		LSN:     lsnValue,
		Actions: []*db.RowAction{{Kind: db.Insert}},
	}
}

// pipelineHarness runs the batching + writing stages of the stream without a replication connection.
type pipelineHarness struct {
	stream     *Stream
	target     *fakeTarget
	in         chan *db.WalTransaction
	wg         *sync.WaitGroup
	errCh      chan error
	cancelOnce sync.Once
	cancel     context.CancelFunc
}

func newPipelineHarness(t *testing.T, startLSN pglogrepl.LSN, batchMaxItems int, batchTimeout time.Duration, target *fakeTarget) *pipelineHarness {
	t.Helper()
	s := &Stream{
		committed:     lsn.NewAtomicLSN(),
		target:        target,
		batchMaxItems: batchMaxItems,
		batchTimeout:  batchTimeout,
	}
	s.committed.Set(startLSN)
	h := &pipelineHarness{
		stream: s,
		target: target,
		in:     make(chan *db.WalTransaction),
		wg:     &sync.WaitGroup{},
		errCh:  make(chan error, 1),
	}
	return h
}

func (h *pipelineHarness) start(ctx context.Context) {
	pipelineCtx, cancel := context.WithCancel(ctx)
	h.cancel = cancel
	// Mirror Stream.Stream: a fatal pipeline error cancels the pipeline context so every stage unwinds.
	fail := func(err error) {
		select {
		case h.errCh <- err:
		default:
		}
		h.cancelOnce.Do(cancel)
	}
	h.stream.runPipeline(pipelineCtx, h.wg, h.in, fail)
}

// wait blocks until every pipeline goroutine has exited and returns the first pipeline error, if any.
func (h *pipelineHarness) wait(t *testing.T) error {
	t.Helper()
	done := make(chan struct{})
	go func() {
		h.wg.Wait()
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("pipeline goroutines did not exit")
	}
	select {
	case err := <-h.errCh:
		return err
	default:
		return nil
	}
}

// TestPipelineCommitsAndAcknowledgesSuccessfulBatch checks the happy path: a whole batch is written and only then
// is its LSN acknowledged, and the acknowledged LSN is monotonically increasing.
func TestPipelineCommitsAndAcknowledgesSuccessfulBatch(t *testing.T) {
	target := &fakeTarget{}
	h := newPipelineHarness(t, 5, 2, time.Hour, target)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	h.start(ctx)

	require.Equal(t, pglogrepl.LSN(5), h.stream.committed.Read())

	h.in <- newTestTx(10)
	// Not enough actions yet to form a batch and the timeout is long, so nothing should be acknowledged.
	require.Equal(t, pglogrepl.LSN(5), h.stream.committed.Read())

	h.in <- newTestTx(20)
	// Two actions reached batchMaxItems, so the batch is written and acknowledged.
	require.Eventually(t, func() bool {
		return h.stream.committed.Read() == 21
	}, 5*time.Second, time.Millisecond)

	batch := h.target.writtenBatches()[0]
	require.Len(t, batch, 2)
	assert.Equal(t, pglogrepl.LSN(10), batch[0].LSN)
	assert.Equal(t, pglogrepl.LSN(20), batch[1].LSN)

	// A second batch acknowledges a later position.
	h.in <- newTestTx(30)
	h.in <- newTestTx(40)
	require.Eventually(t, func() bool {
		return h.stream.committed.Read() == 41
	}, 5*time.Second, time.Millisecond)

	close(h.in)
	require.NoError(t, h.wait(t))
	assert.Equal(t, pglogrepl.LSN(41), h.stream.committed.Read())
}

// TestPipelineDoesNotAcknowledgeFailedBatch checks that a failed write leaves the acknowledged position untouched
// and shuts the pipeline down with the error.
func TestPipelineDoesNotAcknowledgeFailedBatch(t *testing.T) {
	writeErr := errors.New("boom")
	target := &fakeTarget{writeFn: func(context.Context, []*db.WalTransaction) error {
		return writeErr
	}}
	h := newPipelineHarness(t, 7, 1, time.Hour, target)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	h.start(ctx)

	h.in <- newTestTx(10)

	err := h.wait(t)
	require.Error(t, err)
	assert.ErrorIs(t, err, writeErr)
	assert.Equal(t, pglogrepl.LSN(7), h.stream.committed.Read(), "failed batch must not be acknowledged")
	assert.Len(t, h.target.writtenBatches(), 1)
}

// TestPipelineStopsWithoutAcknowledgingWhenWriteIsInterrupted checks that a batch interrupted by shutdown is
// abandoned as a whole: nothing is acknowledged and the pipeline reports no failure.
func TestPipelineStopsWithoutAcknowledgingWhenWriteIsInterrupted(t *testing.T) {
	writeStarted := make(chan struct{})
	target := &fakeTarget{writeFn: func(ctx context.Context, _ []*db.WalTransaction) error {
		close(writeStarted)
		<-ctx.Done()
		return ctx.Err()
	}}
	h := newPipelineHarness(t, 7, 1, time.Hour, target)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	h.start(ctx)

	h.in <- newTestTx(10)
	<-writeStarted

	// Shutdown while the batch is in flight.
	cancel()

	require.NoError(t, h.wait(t), "an interrupted in-flight batch is not a pipeline failure")
	assert.Equal(t, pglogrepl.LSN(7), h.stream.committed.Read(), "interrupted batch must not be acknowledged")
}

// TestPipelineAcknowledgesBatchThatCommitsDuringShutdown checks the other side of the shutdown contract: if the
// target manages to commit the in-flight batch even though shutdown has begun, the position is acknowledged.
func TestPipelineAcknowledgesBatchThatCommitsDuringShutdown(t *testing.T) {
	writeStarted := make(chan struct{})
	releaseWrite := make(chan struct{})
	target := &fakeTarget{writeFn: func(context.Context, []*db.WalTransaction) error {
		close(writeStarted)
		<-releaseWrite
		// Simulate a commit that completed despite the cancellation request.
		return nil
	}}
	h := newPipelineHarness(t, 7, 1, time.Hour, target)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	h.start(ctx)

	h.in <- newTestTx(10)
	<-writeStarted

	cancel()
	close(releaseWrite)

	require.NoError(t, h.wait(t))
	assert.Equal(t, pglogrepl.LSN(11), h.stream.committed.Read(), "a batch that committed must be acknowledged")
}

// TestPipelineRejectsRegressingLSN checks that the acknowledged position can only move forward.
func TestPipelineRejectsRegressingLSN(t *testing.T) {
	target := &fakeTarget{}
	h := newPipelineHarness(t, 100, 1, time.Hour, target)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	h.start(ctx)

	h.in <- newTestTx(10)

	err := h.wait(t)
	require.Error(t, err)
	assert.Equal(t, pglogrepl.LSN(100), h.stream.committed.Read(), "acknowledged position must never regress")
}

// TestPipelineStopsWithoutLeakingGoroutines ensures that closing the input drains the pipeline completely.
func TestPipelineStopsWithoutLeakingGoroutines(t *testing.T) {
	target := &fakeTarget{}
	h := newPipelineHarness(t, 0, 1, time.Hour, target)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	h.start(ctx)

	for i := 1; i <= 5; i++ {
		h.in <- newTestTx(pglogrepl.LSN(i * 10))
	}
	close(h.in)

	require.NoError(t, h.wait(t))
	assert.Equal(t, pglogrepl.LSN(51), h.stream.committed.Read())
}

// TestPipelineResumesFromLastAcknowledgedLSN simulates a restart after a failed batch: the first pipeline fails to
// write a batch, leaving the acknowledged position untouched; a new pipeline started from that position replays the
// same transactions and, once they commit, acknowledges them.
func TestPipelineResumesFromLastAcknowledgedLSN(t *testing.T) {
	writeErr := errors.New("snowflake unavailable")

	failing := &fakeTarget{writeFn: func(context.Context, []*db.WalTransaction) error {
		return writeErr
	}}
	first := newPipelineHarness(t, 50, 2, time.Hour, failing)
	ctx1, cancel1 := context.WithCancel(context.Background())
	first.start(ctx1)

	first.in <- newTestTx(60)
	first.in <- newTestTx(70)
	require.ErrorIs(t, first.wait(t), writeErr)
	lastAcked := first.stream.committed.Read()
	assert.Equal(t, pglogrepl.LSN(50), lastAcked, "failed batch must not advance the position")
	cancel1()

	// Restart: the new stream begins from the last acknowledged position and replays the same batch.
	healthy := &fakeTarget{}
	second := newPipelineHarness(t, lastAcked, 2, time.Hour, healthy)
	ctx2, cancel2 := context.WithCancel(context.Background())
	defer cancel2()
	second.start(ctx2)

	second.in <- newTestTx(60)
	second.in <- newTestTx(70)
	require.Eventually(t, func() bool {
		return second.stream.committed.Read() == 71
	}, 5*time.Second, time.Millisecond)

	close(second.in)
	require.NoError(t, second.wait(t))
	assert.Equal(t, pglogrepl.LSN(71), second.stream.committed.Read())
}
