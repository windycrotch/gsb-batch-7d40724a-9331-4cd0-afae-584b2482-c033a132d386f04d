package main

// Tests for the drain wait loop that decides when a draining node may
// finally shut down. It must exit as soon as all players are gone (or were
// migrated) and fall back to a timeout otherwise.

import (
	"context"
	"io"
	"log/slog"
	"sync/atomic"
	"testing"
	"time"
)

type fakePlayerCounter struct {
	remaining atomic.Int64
}

func (f *fakePlayerCounter) PlayerCount() int {
	return int(f.remaining.Load())
}

func TestWaitForDrainReturnsWhenCountReachesZero(t *testing.T) {
	counter := &fakePlayerCounter{}
	counter.remaining.Store(3)

	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	// Migrate players away while the loop is polling.
	go func() {
		for range 3 {
			time.Sleep(20 * time.Millisecond)
			counter.remaining.Add(-1)
		}
	}()

	start := time.Now()
	if err := waitForDrain(ctx, counter, 10*time.Millisecond, logger); err != nil {
		t.Fatalf("waitForDrain returned error: %v", err)
	}
	if elapsed := time.Since(start); elapsed > time.Second {
		t.Fatalf("waitForDrain took %v, expected it to return once the count hit zero", elapsed)
	}
}

func TestWaitForDrainTimesOut(t *testing.T) {
	counter := &fakePlayerCounter{}
	counter.remaining.Store(1)

	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	ctx, cancel := context.WithTimeout(context.Background(), 80*time.Millisecond)
	defer cancel()

	start := time.Now()
	if err := waitForDrain(ctx, counter, 5*time.Millisecond, logger); err == nil {
		t.Fatalf("waitForDrain returned nil despite a player remaining")
	}
	if elapsed := time.Since(start); elapsed < 50*time.Millisecond {
		t.Fatalf("waitForDrain returned too early (%v)", elapsed)
	}
}
