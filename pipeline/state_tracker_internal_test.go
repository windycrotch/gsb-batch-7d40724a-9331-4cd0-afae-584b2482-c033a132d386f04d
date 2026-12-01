package pipeline

import (
	"context"
	"errors"
	"testing"
	"time"
)

// StateTracker.Save only advances the in-memory GTID after persistence
// succeeds.
func TestStateTracker_SaveSuccessAdvancesInMemoryGTID(t *testing.T) {
	conf := testConfig()
	store := newFakeStateStore()
	tracker := newStateTrackerWithStore("st-pipeline", conf, store)

	if err := tracker.Save(context.Background(), "uuid-x:1"); err != nil {
		t.Fatalf("Save: %v", err)
	}
	if tracker.State.Gtid != "uuid-x:1" {
		t.Fatalf("in-memory GTID = %q, want uuid-x:1", tracker.State.Gtid)
	}
	if store.lastSavedGTID() != "uuid-x:1" {
		t.Fatalf("persisted GTID = %q", store.lastSavedGTID())
	}
}

// On persistence failure the in-memory GTID must remain at the previous value.
func TestStateTracker_SaveFailureDoesNotAdvanceInMemoryGTID(t *testing.T) {
	conf := testConfig()
	store := newFakeStateStore()
	tracker := newStateTrackerWithStore("st-pipeline", conf, store)

	// First save succeeds and establishes the durable position.
	if err := tracker.Save(context.Background(), "uuid-x:10"); err != nil {
		t.Fatalf("Save: %v", err)
	}

	store.failures = 1000
	err := tracker.Save(context.Background(), "uuid-x:11")
	if err == nil {
		t.Fatal("expected save failure")
	}

	if tracker.State.Gtid != "uuid-x:10" {
		t.Fatalf("in-memory GTID = %q, must stay at uuid-x:10", tracker.State.Gtid)
	}
}

// After a failed Save, a later successful Save (the Kafka store's internal
// retry surfaces as separate attempts through the boundary) still advances
// exactly once and leaves exactly one durable record.
func TestStateTracker_RetriesThenSucceeds(t *testing.T) {
	conf := testConfig()
	store := newFakeStateStore()
	tracker := newStateTrackerWithStore("st-pipeline", conf, store)

	// First attempt fails and must not advance state.
	store.failures = 1
	err := tracker.Save(context.Background(), "uuid-x:20")
	if err == nil {
		t.Fatal("expected first Save to fail")
	}
	if tracker.State.Gtid != "" {
		t.Fatalf("in-memory GTID advanced to %q after failed save", tracker.State.Gtid)
	}

	// Retry succeeds and advances exactly once.
	store.failures = 0
	if err := tracker.Save(context.Background(), "uuid-x:20"); err != nil {
		t.Fatalf("retry Save: %v", err)
	}
	if store.saveCount() != 1 {
		t.Fatalf("expected 1 durable save, got %d", store.saveCount())
	}
	if tracker.State.Gtid != "uuid-x:20" {
		t.Fatalf("in-memory GTID = %q", tracker.State.Gtid)
	}
}

// Context cancellation interrupts a blocked save and leaves state untouched.
func TestStateTracker_ContextCancellationInterruptsSave(t *testing.T) {
	conf := testConfig()
	store := newFakeStateStore()
	tracker := newStateTrackerWithStore("st-pipeline", conf, store)

	release := make(chan struct{})
	store.saveBlock = release

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- tracker.Save(ctx, "uuid-x:30") }()

	time.Sleep(20 * time.Millisecond)
	cancel()

	select {
	case err := <-done:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("Save error = %v, want context.Canceled", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("Save did not return after cancellation")
	}
	close(release)

	if tracker.State.Gtid != "" {
		t.Fatalf("in-memory GTID = %q, must stay empty after interrupted save", tracker.State.Gtid)
	}
	if store.saveCount() != 0 {
		t.Fatal("interrupted save must not be durable")
	}
}

// After Close, Save fails explicitly and the store is never written again.
func TestStateTracker_CloseGuardsWrites(t *testing.T) {
	conf := testConfig()
	store := newFakeStateStore()
	tracker := newStateTrackerWithStore("st-pipeline", conf, store)

	if err := tracker.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if !store.isClosed() {
		t.Fatal("underlying store was not closed")
	}

	if err := tracker.Save(context.Background(), "uuid-x:40"); !errors.Is(err, ErrStateStoreClosed) {
		t.Fatalf("Save after Close = %v, want ErrStateStoreClosed", err)
	}
	if store.saveCount() != 0 {
		t.Fatal("no durable save allowed after Close")
	}

	// Idempotent.
	if err := tracker.Close(); err != nil {
		t.Fatalf("second Close: %v", err)
	}
}

// On construction the tracker restores the last persisted GTID so a restart
// resumes from it.
func TestStateTracker_LoadsLastPersistedGTIDOnConstruction(t *testing.T) {
	conf := testConfig()
	store := newFakeStateStore()
	store.loadState = &PipelineState{
		Gtid:      "uuid-restart:99",
		Name:      "st-pipeline",
		Timestamp: 42,
	}

	tracker := newStateTrackerWithStore("st-pipeline", conf, store)
	if tracker.State.Gtid != "uuid-restart:99" {
		t.Fatalf("restored GTID = %q, want uuid-restart:99", tracker.State.Gtid)
	}
	if tracker.State.Name != "st-pipeline" {
		t.Fatalf("restored name = %q", tracker.State.Name)
	}
}

// An empty state topic means "start from the beginning".
func TestStateTracker_EmptyStoreStartsEmpty(t *testing.T) {
	conf := testConfig()
	store := newFakeStateStore()
	tracker := newStateTrackerWithStore("st-pipeline", conf, store)

	if tracker.State.Gtid != "" {
		t.Fatalf("GTID = %q, want empty for a fresh state topic", tracker.State.Gtid)
	}
}

// Saving an empty GTID (the old close-time behaviour) keeps the current GTID
// and does not regress the position.
func TestStateTracker_EmptyGTIDKeepsCurrentPosition(t *testing.T) {
	conf := testConfig()
	store := newFakeStateStore()
	tracker := newStateTrackerWithStore("st-pipeline", conf, store)

	if err := tracker.Save(context.Background(), "uuid-x:50"); err != nil {
		t.Fatalf("Save: %v", err)
	}
	if err := tracker.Save(context.Background(), ""); err != nil {
		t.Fatalf("Save empty: %v", err)
	}
	if tracker.State.Gtid != "uuid-x:50" {
		t.Fatalf("GTID = %q, must keep uuid-x:50", tracker.State.Gtid)
	}
}
