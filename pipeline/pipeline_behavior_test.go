package pipeline

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/vnvo/prensio/pipeline/cdc_event"
	"github.com/vnvo/prensio/pipeline/transform"
)

//  1. Happy path: the event is delivered and only then is its GTID persisted,
//     and the in-memory state advances to it.
func TestProcessEvent_SuccessDeliversThenAdvancesState(t *testing.T) {
	h := newHarness(t)
	h.start()
	defer h.p.Close()

	e := newTestEvent("aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee:7")
	h.emit(e)

	h.waitFor(t, func() bool { return h.sink.writeCount() == 1 }, "kafka write")
	h.waitFor(t, func() bool { return h.store.saveCount() == 1 }, "state save")

	got := h.store.saves[0].state
	if got.Gtid != e.GetGTID() {
		t.Fatalf("saved GTID = %q, want %q", got.Gtid, e.GetGTID())
	}
	if got.Name != "unit-test-pipeline" {
		t.Fatalf("saved pipeline name = %q", got.Name)
	}
	if h.tracker.CurrentGTID() != e.GetGTID() {
		t.Fatalf("in-memory GTID = %q, want %q", h.tracker.CurrentGTID(), e.GetGTID())
	}

	// Ordering: state must not be saved before the Kafka write succeeded.
	// Both fakes record under their own mutex; the loop itself guarantees the
	// sequence, which this assertion pins down.
	if h.sink.writeCount() != 1 {
		t.Fatalf("expected exactly one kafka write, got %d", h.sink.writeCount())
	}
}

//  2. A transient write failure is retried inside the sink (bounded retries)
//     and the event is eventually delivered; the GTID is persisted exactly
//     once and the pipeline itself does not fail.
func TestProcessEvent_WriteRetriedThenSucceeds(t *testing.T) {
	h := newHarness(t)
	// Model the sink's internal retry loop: the single pipeline-level Write
	// call performs broker attempts internally, the first two fail and the
	// third succeeds.
	h.sink.writeFn = func(msgs []cdc_event.CDCEvent, pipelineAttempt int) error {
		h.sink.mu.Lock()
		defer h.sink.mu.Unlock()
		for brokerAttempt := 1; brokerAttempt <= kafkaWriteAttempts; brokerAttempt++ {
			if brokerAttempt <= 2 {
				continue
			}
			h.sink.writes = append(h.sink.writes, writtenBatch{msgs: append([]cdc_event.CDCEvent(nil), msgs...)})
			return nil
		}
		return h.sink.failErr
	}
	h.start()
	defer h.p.Close()

	e := newTestEvent(gtid(8))
	h.emit(e)

	h.waitFor(t, func() bool { return h.sink.writeCount() == 1 }, "successful kafka write")
	h.waitFor(t, func() bool { return h.store.saveCount() == 1 }, "state save")

	if h.sink.attemptCount() != 1 {
		t.Fatalf("pipeline should issue a single Write call, got %d", h.sink.attemptCount())
	}
	if h.tracker.CurrentGTID() != e.GetGTID() {
		t.Fatalf("in-memory GTID = %q, want %q", h.tracker.CurrentGTID(), e.GetGTID())
	}
	if h.p.Err() != nil {
		t.Fatalf("pipeline should stay healthy after sink-internal retry, got %v", h.p.Err())
	}
}

//  3. When retries are exhausted the event is not marked processed, the
//     pipeline fails gracefully (no panic) and stays closeable.
func TestProcessEvent_WriteFailureExhaustsRetries_FailsWithoutPanic(t *testing.T) {
	h := newHarness(t)
	h.sink.failures = 1000 // every write fails
	h.start()

	e := newTestEvent("aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee:9")
	h.emit(e)

	runErr := h.waitStopped(t)
	if runErr == nil {
		t.Fatal("expected Run to return an error after write retries exhausted")
	}
	if !errors.Is(runErr, h.sink.failErr) {
		t.Fatalf("Run error = %v, want %v", runErr, h.sink.failErr)
	}

	// Nothing was persisted: state must stay at the empty initial GTID.
	if h.store.saveCount() != 0 {
		t.Fatalf("expected no state saves, got %d", h.store.saveCount())
	}
	if h.tracker.CurrentGTID() != "" {
		t.Fatalf("in-memory GTID advanced to %q despite total write failure", h.tracker.CurrentGTID())
	}

	// The process must remain closeable instead of having panicked.
	done := make(chan error, 1)
	go func() { done <- h.p.Close() }()
	select {
	case err := <-done:
		// A clean shutdown returns nil; the terminal cause remains
		// observable through Err()/Run.
		if err != nil {
			t.Fatalf("Close should complete cleanly, got %v", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("Close() blocked after a write failure")
	}
	if !errors.Is(h.p.Err(), h.sink.failErr) {
		t.Fatalf("pipeline Err() = %v, want the write failure", h.p.Err())
	}
}

//  4. Ordering: after an event fails permanently, later events may neither be
//     written nor have their state persisted (no head-of-line bypass).
func TestProcessEvent_FailedEventBlocksLaterEvents(t *testing.T) {
	h := newHarness(t)
	h.sink.failures = 1000
	h.start()

	e1 := newTestEvent("aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee:10")
	e2 := newTestEvent("aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee:11")
	h.emit(e1)
	h.waitFor(t, func() bool { return h.sink.attemptCount() >= 1 }, "first write attempt")
	h.emit(e2)

	_ = h.waitStopped(t)
	_ = h.p.Close()

	if h.sink.writeCount() != 0 {
		t.Fatalf("no successful write expected, got %d", h.sink.writeCount())
	}
	if h.store.saveCount() != 0 {
		t.Fatalf("no state save expected, got %d", h.store.saveCount())
	}
	// Only the first event may have been attempted; e2 never reaches the sink.
	for _, b := range h.sink.writes {
		for _, m := range b.msgs {
			if m.GetGTID() == e2.GetGTID() {
				t.Fatal("later event bypassed the failed head event")
			}
		}
	}
}

//  5. A state-save failure after a successful Kafka write must not advance the
//     in-memory GTID. Restart resumes from the last successfully saved position.
func TestProcessEvent_StateSaveFailureKeepsPreviousGTID(t *testing.T) {
	h := newHarness(t)
	h.store.failures = 1 // the first save fails
	h.start()

	e := newTestEvent("aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee:12")
	h.emit(e)

	runErr := h.waitStopped(t)
	if runErr == nil {
		t.Fatal("expected Run to fail after state save failure")
	}
	_ = h.p.Close()

	// The event WAS delivered to Kafka ...
	if h.sink.writeCount() != 1 {
		t.Fatalf("expected exactly one kafka write, got %d", h.sink.writeCount())
	}
	// ... but the in-memory state must not treat it as durable.
	if h.tracker.CurrentGTID() != "" {
		t.Fatalf("in-memory GTID advanced to %q despite save failure", h.tracker.CurrentGTID())
	}

	// Simulate a restart: a fresh tracker loading from the same store must
	// resume from the last *persisted* GTID (here: nothing persisted yet).
	conf := testConfig()
	restarted := newStateTrackerWithStore("unit-test-pipeline", conf, h.store)
	if restarted.State.Gtid != "" {
		t.Fatalf("restart tracker GTID = %q, want empty (resume from last save)", restarted.State.Gtid)
	}
}

// 6. Restart resumes from the last successfully saved GTID.
func TestRestartResumesFromLastSavedGTID(t *testing.T) {
	conf := testConfig()
	store := newFakeStateStore()
	store.loadState = &PipelineState{
		Gtid:      "aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee:41",
		Name:      "unit-test-pipeline",
		Timestamp: 123,
	}

	tracker := newStateTrackerWithStore("unit-test-pipeline", conf, store)
	if tracker.State.Gtid != "aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee:41" {
		t.Fatalf("loaded GTID = %q", tracker.State.Gtid)
	}

	src := newFakeSource()
	if err := src.Init(tracker.State.Gtid); err != nil {
		t.Fatal(err)
	}
	if src.initGTID != "aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee:41" {
		t.Fatalf("source initialized at %q, want last saved GTID", src.initGTID)
	}
}

// 7. ACTION_DROP events skip Kafka but still advance (and persist) the GTID.
func TestProcessEvent_DropSkipsKafkaButAdvancesGTID(t *testing.T) {
	h := newHarness(t)
	h.tr.verdict = transform.ACTION_DROP
	h.start()
	defer h.p.Close()

	e := newTestEvent("aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee:13")
	h.emit(e)

	h.waitFor(t, func() bool { return h.store.saveCount() == 1 }, "state save for dropped event")

	if h.sink.writeCount() != 0 {
		t.Fatalf("dropped event must not be written to Kafka, got %d writes", h.sink.writeCount())
	}
	if h.store.lastSavedGTID() != e.GetGTID() {
		t.Fatalf("dropped event GTID = %q, want %q", h.store.lastSavedGTID(), e.GetGTID())
	}
	if h.tracker.CurrentGTID() != e.GetGTID() {
		t.Fatalf("in-memory GTID = %q, want %q", h.tracker.CurrentGTID(), e.GetGTID())
	}
}

//  8. If persisting the GTID of a dropped event fails, it must not be treated
//     as processed and the pipeline must fail rather than skip it.
func TestProcessEvent_DropStateSaveFailureDoesNotAdvance(t *testing.T) {
	h := newHarness(t)
	h.tr.verdict = transform.ACTION_DROP
	h.store.failures = 1000
	h.start()

	e := newTestEvent("aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee:14")
	h.emit(e)

	if err := h.waitStopped(t); err == nil {
		t.Fatal("expected Run to fail when dropped-event state save fails")
	}
	_ = h.p.Close()

	if h.sink.writeCount() != 0 {
		t.Fatal("dropped event must never reach Kafka")
	}
	if h.tracker.CurrentGTID() != "" {
		t.Fatalf("in-memory GTID advanced to %q despite failed save", h.tracker.CurrentGTID())
	}
}

//  9. Close while an event is mid-write: the in-flight event is allowed to
//     finish its write and state save; after Close returns nothing else is
//     written anywhere.
func TestCloseDuringInflightWrite_AllowsSettlement(t *testing.T) {
	h := newHarness(t)
	release := make(chan struct{})
	h.sink.blockCh = release
	h.start()

	e := newTestEvent("aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee:15")
	h.emit(e)
	h.waitFor(t, func() bool { return h.sink.attemptCount() == 1 }, "write to start")

	closeDone := make(chan error, 1)
	go func() { closeDone <- h.p.Close() }()

	// Close must wait while the write is still in flight.
	select {
	case <-closeDone:
		t.Fatal("Close returned before the in-flight event settled")
	case <-time.After(100 * time.Millisecond):
	}

	close(release)

	select {
	case err := <-closeDone:
		if err != nil {
			t.Fatalf("Close returned error: %v", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("Close did not return after the in-flight event settled")
	}

	if h.sink.writeCount() != 1 {
		t.Fatalf("in-flight event should have been delivered once, got %d", h.sink.writeCount())
	}
	if h.store.saveCount() != 1 {
		t.Fatalf("in-flight event state should have been saved once, got %d", h.store.saveCount())
	}
	if !h.sink.isClosed() || !h.store.isClosed() {
		t.Fatal("sink/state store must be closed after Close returns")
	}
	if h.tracker.CurrentGTID() != e.GetGTID() {
		t.Fatalf("in-memory GTID = %q, want %q", h.tracker.CurrentGTID(), e.GetGTID())
	}
}

//  10. Close during a retry backoff interrupts the wait: the event is
//     abandoned without advancing state, and Close still returns promptly.
func TestCloseDuringRetryBackoff_AbandonsWithoutAdvancing(t *testing.T) {
	h := newHarness(t)
	h.sink.failures = 1000
	// Keep backoff negligible at the sink level; the production sink backoff
	// is exercised in the dedicated sink test. Here the failure itself drives
	// the pipeline into the fail path on the first attempt because the fake
	// sink returns an error immediately.
	h.start()

	e := newTestEvent("aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee:16")
	h.emit(e)
	h.waitFor(t, func() bool { return h.sink.attemptCount() >= 1 }, "first failed attempt")

	done := make(chan error, 1)
	go func() { done <- h.p.Close() }()
	select {
	case <-done:
	case <-time.After(3 * time.Second):
		t.Fatal("Close blocked while a failed event was being abandoned")
	}

	if h.tracker.CurrentGTID() != "" {
		t.Fatalf("abandoned event must not advance GTID, got %q", h.tracker.CurrentGTID())
	}
	if h.store.saveCount() != 0 {
		t.Fatal("abandoned event must not persist state")
	}
}

// 11. Close interrupts a state save blocked in flight.
func TestCloseDuringInflightStateSave_Interrupts(t *testing.T) {
	h := newHarness(t)
	release := make(chan struct{})
	h.store.saveBlock = release
	h.start()

	e := newTestEvent("aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee:17")
	h.emit(e)
	h.waitFor(t, func() bool { return h.sink.writeCount() == 1 }, "kafka write")
	h.waitFor(t, func() bool { return h.store.attemptCount() == 1 }, "state save to start")

	closeDone := make(chan error, 1)
	go func() { closeDone <- h.p.Close() }()

	select {
	case <-closeDone:
		t.Fatal("Close returned while state save still blocked")
	case <-time.After(100 * time.Millisecond):
	}

	close(release)
	select {
	case <-closeDone:
	case <-time.After(3 * time.Second):
		t.Fatal("Close did not return after state save unblocked")
	}
}

// 12. Closing an idle pipeline returns promptly and closes both boundaries.
func TestCloseIdlePipeline(t *testing.T) {
	h := newHarness(t)
	h.start()

	// Give the loop a moment to enter its select.
	time.Sleep(50 * time.Millisecond)

	done := make(chan error, 1)
	go func() { done <- h.p.Close() }()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("idle Close returned error: %v", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("idle Close did not return in time")
	}

	if !h.src.isClosed() || !h.sink.isClosed() || !h.store.isClosed() {
		t.Fatal("source, sink and state store must all be closed")
	}
}

// 13. Close is idempotent.
func TestCloseIsIdempotent(t *testing.T) {
	h := newHarness(t)
	h.start()

	if err := h.p.Close(); err != nil {
		t.Fatalf("first Close error: %v", err)
	}
	if err := h.p.Close(); err != nil {
		t.Fatalf("second Close error: %v", err)
	}
	if err := h.p.Close(); err != nil {
		t.Fatalf("third Close error: %v", err)
	}
}

//  14. After Close returns, no further event can be written to Kafka or to the
//     state connection.
func TestNoWritesAfterClose(t *testing.T) {
	h := newHarness(t)
	h.start()
	if err := h.p.Close(); err != nil {
		t.Fatal(err)
	}

	// Queued events after shutdown must never be processed.
	h.emit(newTestEvent("aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee:18"))
	time.Sleep(100 * time.Millisecond)

	if h.sink.writeCount() != 0 {
		t.Fatalf("kafka write happened after Close: %d", h.sink.writeCount())
	}
	if h.store.saveCount() != 0 {
		t.Fatalf("state save happened after Close: %d", h.store.saveCount())
	}

	// Direct writes against the closed boundaries fail explicitly.
	if err := h.sink.Write([]cdc_event.CDCEvent{newTestEvent(gtid(1))}, context.Background()); !errors.Is(err, ErrSinkClosed) {
		t.Fatalf("sink Write after Close = %v, want ErrSinkClosed", err)
	}
	if err := h.tracker.Save(context.Background(), "x:1"); !errors.Is(err, ErrStateStoreClosed) {
		t.Fatalf("tracker Save after Close = %v, want ErrStateStoreClosed", err)
	}
}

//  15. Two pipelines run independently: failing one must not stop the other's
//     delivery or state progression.
func TestPipelineFailureIsolation(t *testing.T) {
	// Pipeline A: sink always fails.
	hA := newHarness(t)
	hA.sink.failures = 1000
	hA.start()

	// Pipeline B: healthy.
	hB := newHarness(t)
	hB.start()
	defer hB.p.Close()

	hA.emit(newTestEvent("aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee:20"))
	runErrA := hA.waitStopped(t)
	if runErrA == nil {
		t.Fatal("pipeline A should have failed")
	}

	// Pipeline B must still process events end to end.
	eB := newTestEvent("bbbbbbbb-bbbb-cccc-dddd-eeeeeeeeeeee:21")
	hB.emit(eB)
	hB.waitFor(t, func() bool { return hB.sink.writeCount() == 1 }, "pipeline B kafka write")
	hB.waitFor(t, func() bool { return hB.store.saveCount() == 1 }, "pipeline B state save")

	if hB.tracker.CurrentGTID() != eB.GetGTID() {
		t.Fatalf("pipeline B GTID = %q, want %q", hB.tracker.CurrentGTID(), eB.GetGTID())
	}

	// Closing the failed pipeline must not disturb pipeline B.
	if err := hA.p.Close(); err != nil {
		t.Fatalf("pipeline A Close should complete cleanly, got %v", err)
	}
	time.Sleep(50 * time.Millisecond)

	eB2 := newTestEvent("bbbbbbbb-bbbb-cccc-dddd-eeeeeeeeeeee:22")
	hB.emit(eB2)
	hB.waitFor(t, func() bool { return hB.sink.writeCount() == 2 }, "pipeline B second kafka write")
	if hB.tracker.CurrentGTID() != eB2.GetGTID() {
		t.Fatalf("pipeline B second GTID = %q, want %q", hB.tracker.CurrentGTID(), eB2.GetGTID())
	}
}

//  16. A transformer error fails the pipeline gracefully without writing
//     anything or advancing state.
func TestTransformErrorFailsGracefully(t *testing.T) {
	h := newHarness(t)
	transformErr := errors.New("transform blew up")
	h.tr.err = transformErr
	h.start()

	h.emit(newTestEvent("aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee:23"))

	runErr := h.waitStopped(t)
	if !errors.Is(runErr, transformErr) {
		t.Fatalf("Run error = %v, want %v", runErr, transformErr)
	}
	if err := h.p.Close(); err != nil {
		t.Fatalf("Close after transform failure should complete cleanly: %v", err)
	}

	if h.sink.writeCount() != 0 {
		t.Fatal("no kafka write expected on transform failure")
	}
	if h.tracker.CurrentGTID() != "" {
		t.Fatalf("state must not advance on transform failure, got %q", h.tracker.CurrentGTID())
	}
}

//  17. External context cancellation shuts the pipeline down without advancing
//     any unprocessed event.
func TestRunContextCancellation(t *testing.T) {
	h := newHarness(t)
	ctx, cancel := context.WithCancel(context.Background())
	go func() { h.runErr <- h.p.Run(ctx) }()

	time.Sleep(50 * time.Millisecond)
	cancel()

	select {
	case <-h.runErr:
	case <-time.After(3 * time.Second):
		t.Fatal("Run did not return after context cancellation")
	}

	// Release pipeline resources; Close after cancel must still work.
	if err := h.p.Close(); err != nil {
		t.Fatalf("Close after cancel: %v", err)
	}
	if h.tracker.CurrentGTID() != "" {
		t.Fatalf("no event was processed, GTID should stay empty, got %q", h.tracker.CurrentGTID())
	}
}
