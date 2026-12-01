package service

import (
	"context"
	"errors"
	"io"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/samjbobb/mammoth/config"
	"github.com/samjbobb/mammoth/sync/db"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// fakeTarget is a local stand-in for a real target (e.g. Snowflake) used to exercise cleanup behavior
// without any external services.
type fakeTarget struct {
	closeCalls int32
	closeErr   error
}

func (f *fakeTarget) InitializeRelation(context.Context, *db.Relation, io.Reader) error { return nil }
func (f *fakeTarget) VerifyRelation(context.Context, *db.Relation) (bool, error)        { return true, nil }
func (f *fakeTarget) Write(context.Context, []*db.WalTransaction) error                 { return nil }
func (f *fakeTarget) Close(context.Context) error {
	atomic.AddInt32(&f.closeCalls, 1)
	return f.closeErr
}

func (f *fakeTarget) closeCount() int {
	return int(atomic.LoadInt32(&f.closeCalls))
}

func newTestService(t *testing.T, target *fakeTarget) *service {
	t.Helper()
	cfg := &config.Config{Sync: config.SyncCfg{Tables: []string{"public.table1"}}}
	return &service{
		cfg:           cfg,
		target:        target,
		relationNames: nil,
		// pool and streamer deliberately nil: Stop must tolerate that.
	}
}

// TestStopClosesTargetExactlyOnce verifies that cleanup is idempotent and that calling Stop concurrently from
// several goroutines still closes the target exactly once.
func TestStopClosesTargetExactlyOnce(t *testing.T) {
	target := &fakeTarget{}
	s := newTestService(t, target)

	const goroutines = 16
	var wg sync.WaitGroup
	wg.Add(goroutines)
	errs := make([]error, goroutines)
	for i := 0; i < goroutines; i++ {
		go func(i int) {
			defer wg.Done()
			errs[i] = s.Stop(context.Background())
		}(i)
	}
	wg.Wait()

	for _, err := range errs {
		require.NoError(t, err)
	}
	assert.Equal(t, 1, target.closeCount(), "target must be closed exactly once")

	// A later call is a no-op and does not close the target again.
	require.NoError(t, s.Stop(context.Background()))
	assert.Equal(t, 1, target.closeCount())
}

// TestStopReportsCleanupErrors checks that a failing target close is reported but does not cause a panic or a
// second close attempt.
func TestStopReportsCleanupErrors(t *testing.T) {
	closeErr := errors.New("close failed")
	target := &fakeTarget{closeErr: closeErr}
	s := newTestService(t, target)

	err := s.Stop(context.Background())
	require.Error(t, err)
	assert.ErrorIs(t, err, closeErr)
	assert.Equal(t, 1, target.closeCount())

	// Subsequent Stop calls keep returning the recorded result without re-closing.
	err = s.Stop(context.Background())
	require.Error(t, err)
	assert.ErrorIs(t, err, closeErr)
	assert.Equal(t, 1, target.closeCount())
}

// TestStopIsSafeWithCancelledContext documents that shutdown must not depend on a live caller context: the
// supervisor calls Stop with a background context after a signal has cancelled the run context.
func TestStopIsSafeWithCancelledContext(t *testing.T) {
	target := &fakeTarget{}
	s := newTestService(t, target)

	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	require.NoError(t, s.Stop(ctx))
	assert.Equal(t, 1, target.closeCount())
}
