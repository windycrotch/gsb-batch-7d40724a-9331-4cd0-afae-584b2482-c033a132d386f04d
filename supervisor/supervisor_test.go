package supervisor

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/samjbobb/mammoth/config"
	"github.com/samjbobb/mammoth/sync/stream"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestServiceLoopRestartsAfterRelationChange checks that a schema change triggers a restart and that the
// previous service is cleaned up before the next one is created. This is what allows a fresh replication slot
// to be built: the old replication connection must already be closed.
func TestServiceLoopRestartsAfterRelationChange(t *testing.T) {
	var (
		runs        int32
		openConns   int32
		maxOpen     int32
		cleanups    int32
		ctx, cancel = context.WithCancel(context.Background())
	)
	defer cancel()

	runner := func(_ context.Context) (error, func()) {
		atomic.AddInt32(&openConns, 1)
		for {
			cur := atomic.LoadInt32(&openConns)
			old := atomic.LoadInt32(&maxOpen)
			if cur <= old || atomic.CompareAndSwapInt32(&maxOpen, old, cur) {
				break
			}
		}
		n := atomic.AddInt32(&runs, 1)
		return func() error {
				if n < 3 {
					// First two runs observe a schema change and ask to restart.
					return stream.ErrRelationChanged
				}
				// The third run shuts down normally because the context was cancelled.
				return context.Canceled
			}(), func() {
				atomic.AddInt32(&cleanups, 1)
				atomic.AddInt32(&openConns, -1)
			}
	}

	err := runServiceLoop(ctx, &config.Config{}, runner, time.Millisecond)
	require.ErrorIs(t, err, context.Canceled)

	assert.Equal(t, int32(3), atomic.LoadInt32(&runs), "service should restart after each relation change")
	assert.Equal(t, int32(3), atomic.LoadInt32(&cleanups), "every run must be cleaned up")
	assert.Equal(t, int32(0), atomic.LoadInt32(&openConns), "no connections may remain after the loop exits")
	assert.Equal(t, int32(1), atomic.LoadInt32(&maxOpen), "cleanup must happen before the next service is created")
}

// TestServiceLoopStopsOnSignalDuringRestartDelay checks that a signal received while waiting to restart does not
// hang and does not start another service.
func TestServiceLoopStopsOnSignalDuringRestartDelay(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	var runs int32
	var cleaned int32

	runner := func(_ context.Context) (error, func()) {
		atomic.AddInt32(&runs, 1)
		return stream.ErrRelationChanged, func() {
			atomic.AddInt32(&cleaned, 1)
			// Simulate the signal arriving during the restart delay.
			cancel()
		}
	}

	start := time.Now()
	err := runServiceLoop(ctx, &config.Config{}, runner, time.Hour)
	require.ErrorIs(t, err, context.Canceled)
	assert.Less(t, time.Since(start), 10*time.Second, "must not wait out the full restart delay after cancellation")
	assert.Equal(t, int32(1), atomic.LoadInt32(&runs))
	assert.Equal(t, int32(1), atomic.LoadInt32(&cleaned))
}

// TestServiceLoopReturnsFatalError checks that a non-restart error terminates the loop after cleanup.
func TestServiceLoopReturnsFatalError(t *testing.T) {
	fatal := errors.New("fatal")
	var cleaned int32
	runner := func(_ context.Context) (error, func()) {
		return fatal, func() {
			atomic.AddInt32(&cleaned, 1)
		}
	}

	err := runServiceLoop(context.Background(), &config.Config{}, runner, time.Millisecond)
	require.ErrorIs(t, err, fatal)
	assert.Equal(t, int32(1), atomic.LoadInt32(&cleaned))
}

// TestServiceLoopCleansUpOnCleanShutdown checks that a nil error still releases resources exactly once.
func TestServiceLoopCleansUpOnCleanShutdown(t *testing.T) {
	var cleaned int32
	runner := func(_ context.Context) (error, func()) {
		return nil, func() {
			atomic.AddInt32(&cleaned, 1)
		}
	}

	require.NoError(t, runServiceLoop(context.Background(), &config.Config{}, runner, time.Millisecond))
	assert.Equal(t, int32(1), atomic.LoadInt32(&cleaned))
}
