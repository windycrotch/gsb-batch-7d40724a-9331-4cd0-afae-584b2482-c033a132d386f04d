package api

import (
	"context"
	"errors"
	"io"
	"strings"
	"testing"
	"time"
)

// contextWithTimeout returns a context that expires after d and is cleaned up with the test.
func contextWithTimeout(t *testing.T, d time.Duration) context.Context {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), d)
	t.Cleanup(cancel)
	return ctx
}

func TestLifecycleAdmissionAndDrain(t *testing.T) {
	resetLifecycleForTest(t)

	if IsDraining() {
		t.Fatal("should not start in draining state")
	}
	if !lifecycle.admit() {
		t.Fatal("admit should succeed while healthy")
	}
	if InFlightAppends() != 1 {
		t.Fatalf("expected 1 in flight, got %d", InFlightAppends())
	}

	// Once draining, new admissions are rejected but existing work stays registered.
	SetDraining(true)
	if lifecycle.admit() {
		t.Fatal("admit must fail while draining")
	}
	if InFlightAppends() != 1 {
		t.Fatalf("draining must not drop the in-flight append, got %d", InFlightAppends())
	}
	if !IsDraining() {
		t.Fatal("IsDraining should report true")
	}

	lifecycle.finish()
	if InFlightAppends() != 0 {
		t.Fatalf("expected 0 in flight after finish, got %d", InFlightAppends())
	}
	if remaining := WaitForAppends(contextWithTimeout(t, time.Second)); remaining != 0 {
		t.Fatalf("wait should return 0 remaining, got %d", remaining)
	}

	// Returning to healthy admits again.
	SetDraining(false)
	if !lifecycle.admit() {
		t.Fatal("admit should succeed after leaving drain")
	}
	lifecycle.finish()
}

func TestLifecycleWaitTimeout(t *testing.T) {
	resetLifecycleForTest(t)
	if !lifecycle.admit() {
		t.Fatal("admit failed")
	}
	defer lifecycle.finish()

	start := time.Now()
	remaining := WaitForAppends(contextWithTimeout(t, 50*time.Millisecond))
	elapsed := time.Since(start)
	if remaining != 1 {
		t.Fatalf("expected 1 remaining on timeout, got %d", remaining)
	}
	if elapsed < 40*time.Millisecond {
		t.Fatalf("wait should block for roughly the timeout, returned after %v", elapsed)
	}
}

func TestCancelableReader(t *testing.T) {
	t.Run("passes data through when healthy", func(t *testing.T) {
		r := &cancelableReader{ctx: context.Background(), reader: strings.NewReader("hello")}
		buf := make([]byte, 5)
		n, err := r.Read(buf)
		if err != nil || n != 5 || string(buf) != "hello" {
			t.Fatalf("n=%d err=%v data=%q", n, err, string(buf[:n]))
		}
	})

	t.Run("unblocks immediately on cancellation while blocked", func(t *testing.T) {
		pr, pw := io.Pipe()
		defer pw.Close()
		ctx, cancel := context.WithCancel(context.Background())
		r := &cancelableReader{ctx: ctx, reader: pr}

		done := make(chan error, 1)
		go func() {
			_, err := r.Read(make([]byte, 4))
			done <- err
		}()

		cancel()
		select {
		case err := <-done:
			if !errors.Is(err, context.Canceled) {
				t.Fatalf("expected context.Canceled, got %v", err)
			}
		case <-time.After(2 * time.Second):
			t.Fatal("blocked read did not unblock on cancellation")
		}
	})

	t.Run("pre-cancelled context never reads", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		r := &cancelableReader{ctx: ctx, reader: strings.NewReader("data")}
		if _, err := r.Read(make([]byte, 4)); !errors.Is(err, context.Canceled) {
			t.Fatalf("expected context.Canceled, got %v", err)
		}
	})

	t.Run("reader error propagates", func(t *testing.T) {
		wantErr := errors.New("boom")
		r := &cancelableReader{ctx: context.Background(), reader: &errReader{err: wantErr}}
		if _, err := r.Read(make([]byte, 4)); !errors.Is(err, wantErr) {
			t.Fatalf("expected %v, got %v", wantErr, err)
		}
	})
}

type errReader struct{ err error }

func (e *errReader) Read([]byte) (int, error) { return 0, e.err }
