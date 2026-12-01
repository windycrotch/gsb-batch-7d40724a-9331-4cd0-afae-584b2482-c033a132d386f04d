package store

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// newKrwAOFStore creates a Store with AOF enabled in a temp directory and
// registers Stop as a cleanup. GC is effectively disabled via a very long
// interval so TTL assertions are not perturbed by the active expiry loop.
func newKrwAOFStore(t *testing.T, policy FsyncPolicy) (*Store, string) {
	t.Helper()
	dir := t.TempDir()
	aofPath := filepath.Join(dir, "appendonly.aof")
	s := New(&StoreConfig{AOFPath: aofPath, GCInterval: time.Hour})
	require.NoError(t, s.EnableAOF(aofPath, policy))
	t.Cleanup(s.Stop)
	return s, aofPath
}

func krwReloadAOF(t *testing.T, path string) *Store {
	t.Helper()
	s2 := New(&StoreConfig{GCInterval: time.Hour})
	require.NoError(t, s2.LoadAOF(path))
	t.Cleanup(s2.Stop)
	return s2
}

// TestKacheRewriteDeltaWindowNoLoss deterministically parks the rewrite after the
// snapshot barrier (before commit) while a full mix of writes runs. Every
// such write must be carried by the delta tail into the new AOF and survive
// reload with exact values, ordering, and absolute TTL semantics.
func TestKacheRewriteDeltaWindowNoLoss(t *testing.T) {
	s, aofPath := newKrwAOFStore(t, FsyncNo)

	// Baseline data, including a TTL key whose deadline predates the rewrite.
	for i := 0; i < 300; i++ {
		require.NoError(t, s.Set(fmt.Sprintf("base-%04d", i), fmt.Sprintf("base-val-%d", i), nil))
	}
	baseTTL := time.Now().Add(3600 * time.Second)
	require.NoError(t, s.Set("base-ttl", "base-ttl-val", &baseTTL))

	entered := make(chan struct{})
	release := make(chan struct{})
	var releaseOnce sync.Once
	oldHook := krwAofBeforeCommitHook
	krwAofBeforeCommitHook = func() {
		close(entered)
		<-release
	}
	t.Cleanup(func() {
		krwAofBeforeCommitHook = oldHook
		releaseOnce.Do(func() { close(release) })
	})

	rwErr := make(chan error, 1)
	go func() { rwErr <- s.RewriteAOF() }()

	select {
	case <-entered:
	case <-time.After(10 * time.Second):
		t.Fatal("rewrite did not reach the pre-commit hook")
	}

	// All writes below happen strictly after the snapshot barrier and while
	// the rewrite is parked, so they must travel through the delta tail.
	const writers = 4
	const iters = 100

	var mu sync.Mutex
	wantStr := make(map[string]string)
	wantTTL := make(map[string]int64) // key -> expected approximate remaining seconds
	wantHash := make(map[string]map[string]string)
	deletedKeys := make(map[string]struct{})

	var wg sync.WaitGroup
	for w := 0; w < writers; w++ {
		wg.Add(1)
		go func(wid int) {
			defer wg.Done()
			counterKey := fmt.Sprintf("counter-%d", wid)
			lpKey := fmt.Sprintf("lp-%d", wid)
			rpKey := fmt.Sprintf("rp-%d", wid)
			hashKey := fmt.Sprintf("hash-%d", wid)

			for i := 0; i < iters; i++ {
				sk := fmt.Sprintf("win-str-%d-%03d", wid, i)
				sv := fmt.Sprintf("str-val-%d-%d", wid, i)
				if err := s.Set(sk, sv, nil); err != nil {
					t.Errorf("set %s: %v", sk, err)
					return
				}
				mu.Lock()
				wantStr[sk] = sv
				mu.Unlock()

				tk := fmt.Sprintf("win-ttl-%d-%03d", wid, i)
				ttlAt := time.Now().Add(600 * time.Second)
				if err := s.Set(tk, "ttl-val", &ttlAt); err != nil {
					t.Errorf("set ttl %s: %v", tk, err)
					return
				}
				mu.Lock()
				wantTTL[tk] = 600
				mu.Unlock()

				if _, err := s.Incr(counterKey); err != nil {
					t.Errorf("incr %s: %v", counterKey, err)
					return
				}

				if _, err := s.LPush(lpKey, fmt.Sprintf("e-%03d", i)); err != nil {
					t.Errorf("lpush: %v", err)
					return
				}
				if _, err := s.RPush(rpKey, fmt.Sprintf("e-%03d", i)); err != nil {
					t.Errorf("rpush: %v", err)
					return
				}

				field := fmt.Sprintf("f-%03d", i)
				if _, err := s.HSet(hashKey, field, fmt.Sprintf("hv-%d-%d", wid, i)); err != nil {
					t.Errorf("hset: %v", err)
					return
				}
				mu.Lock()
				if wantHash[hashKey] == nil {
					wantHash[hashKey] = make(map[string]string)
				}
				wantHash[hashKey][field] = fmt.Sprintf("hv-%d-%d", wid, i)
				mu.Unlock()

				// Create then delete a key within the window; the DEL must be
				// replayed so the key stays absent after restart.
				dk := fmt.Sprintf("del-%d-%03d", wid, i)
				if err := s.Set(dk, "ghost", nil); err != nil {
					t.Errorf("set del key: %v", err)
					return
				}
				if _, err := s.Del(dk); err != nil {
					t.Errorf("del: %v", err)
					return
				}
				mu.Lock()
				deletedKeys[dk] = struct{}{}
				mu.Unlock()
			}
		}(w)
	}
	wg.Wait()

	// Let the parked commit proceed.
	releaseOnce.Do(func() { close(release) })
	select {
	case err := <-rwErr:
		require.NoError(t, err, "rewrite must succeed with concurrent delta writes")
	case <-time.After(30 * time.Second):
		t.Fatal("rewrite did not finish after hook release")
	}
	require.False(t, s.RewriteInProgress())

	// Writes after the switch must land in the newly activated log.
	require.NoError(t, s.Set("after-rewrite", "after-val", nil))
	if v, err := s.Incr("post-counter"); err != nil || v != 1 {
		t.Fatalf("post-switch incr: v=%d err=%v", v, err)
	}
	if v, err := s.Incr("post-counter"); err != nil || v != 2 {
		t.Fatalf("post-switch incr: v=%d err=%v", v, err)
	}

	// Stop the writer store (closes the AOF cleanly) and replay into a fresh one.
	s.Stop()

	s2 := krwReloadAOF(t, aofPath)

	// Baseline.
	for i := 0; i < 300; i++ {
		v, err := s2.Get(fmt.Sprintf("base-%04d", i))
		require.NoError(t, err)
		assert.Equal(t, fmt.Sprintf("base-val-%d", i), fmt.Sprintf("%v", v))
	}
	v, err := s2.Get("base-ttl")
	require.NoError(t, err)
	assert.Equal(t, "base-ttl-val", fmt.Sprintf("%v", v))
	assert.Greater(t, s2.TTL("base-ttl"), 3000*time.Second, "base TTL must survive rewrite as absolute deadline")

	// Window string keys.
	mu.Lock()
	defer mu.Unlock()
	for key, want := range wantStr {
		v, err := s2.Get(key)
		require.NoError(t, err, "window key missing after reload: %s", key)
		assert.Equal(t, want, fmt.Sprintf("%v", v), "value mismatch for %s", key)
	}

	// Window TTL keys: absolute deadline preserved, still far from expiry.
	for key := range wantTTL {
		v, err := s2.Get(key)
		require.NoError(t, err, "TTL window key missing: %s", key)
		assert.Equal(t, "ttl-val", fmt.Sprintf("%v", v))
		ttl := s2.TTL(key)
		assert.Greater(t, ttl, 300*time.Second, "TTL drift for %s: %v", key, ttl)
		assert.LessOrEqual(t, ttl, 601*time.Second, "TTL unexpectedly extended for %s: %v", key, ttl)
	}

	// Counters (INCR commands replayed from the delta tail).
	for w := 0; w < writers; w++ {
		v, err := s2.Get(fmt.Sprintf("counter-%d", w))
		require.NoError(t, err)
		assert.Equal(t, int64(iters), v, "counter-%d", w)
	}
	pv, err := s2.Get("post-counter")
	require.NoError(t, err)
	assert.Equal(t, int64(2), pv)

	// Lists: LPUSH reverses iteration order, RPUSH preserves it.
	for w := 0; w < writers; w++ {
		lp, err := s2.LRange(fmt.Sprintf("lp-%d", w), 0, -1)
		require.NoError(t, err)
		require.Len(t, lp, iters)
		for i := 0; i < iters; i++ {
			assert.Equal(t, fmt.Sprintf("e-%03d", iters-1-i), lp[i], "lp order w=%d pos=%d", w, i)
		}

		rp, err := s2.LRange(fmt.Sprintf("rp-%d", w), 0, -1)
		require.NoError(t, err)
		require.Len(t, rp, iters)
		for i := 0; i < iters; i++ {
			assert.Equal(t, fmt.Sprintf("e-%03d", i), rp[i], "rp order w=%d pos=%d", w, i)
		}
	}

	// Hashes.
	for hashKey, fields := range wantHash {
		got, err := s2.HGetAll(hashKey)
		require.NoError(t, err)
		assert.Len(t, got, len(fields))
		for field, wantVal := range fields {
			assert.Equal(t, wantVal, got[field], "hash %s field %s", hashKey, field)
		}
	}

	// Keys deleted inside the window must stay deleted.
	for dk := range deletedKeys {
		_, err := s2.Get(dk)
		assert.ErrorIs(t, err, ErrKeyNotFound, "deleted key resurrected: %s", dk)
	}

	// Post-switch key.
	v, err = s2.Get("after-rewrite")
	require.NoError(t, err)
	assert.Equal(t, "after-val", fmt.Sprintf("%v", v))
}

// TestKacheRewriteRenameFailureRestoresOldLog injects a rename failure and verifies
// the original AOF remains attached and recoverable, including writes made
// after the failed rewrite.
func TestKacheRewriteRenameFailureRestoresOldLog(t *testing.T) {
	s, aofPath := newKrwAOFStore(t, FsyncAlways)
	tmpPath := aofPath + ".tmp"

	for i := 0; i < 50; i++ {
		require.NoError(t, s.Set(fmt.Sprintf("before-%03d", i), "b", nil))
	}

	injected := errors.New("injected rename failure")
	oldRename := krwAofRenameFile
	krwAofRenameFile = func(oldPath, newPath string) error {
		return injected
	}
	t.Cleanup(func() { krwAofRenameFile = oldRename })

	err := s.RewriteAOF()
	require.Error(t, err)
	assert.ErrorIs(t, err, injected)
	assert.False(t, s.RewriteInProgress())

	// The temp file must have been cleaned up.
	_, statErr := os.Stat(tmpPath)
	assert.True(t, os.IsNotExist(statErr), "temp file should be removed after failed rename")

	// The active writer must be restored to the original log and keep serving.
	require.NoError(t, s.Set("after-failure", "still-logged", nil))
	require.NoError(t, s.Set("after-failure-ttl", "x", krwPtrTime(time.Now().Add(300*time.Second))))

	s.Stop()

	s2 := krwReloadAOF(t, aofPath)
	for i := 0; i < 50; i++ {
		v, err := s2.Get(fmt.Sprintf("before-%03d", i))
		require.NoError(t, err, "pre-failure key lost: %d", i)
		assert.Equal(t, "b", fmt.Sprintf("%v", v))
	}
	v, err := s2.Get("after-failure")
	require.NoError(t, err, "post-failure write missing from old log")
	assert.Equal(t, "still-logged", fmt.Sprintf("%v", v))
	v, err = s2.Get("after-failure-ttl")
	require.NoError(t, err)
	assert.Equal(t, "x", fmt.Sprintf("%v", v))
	assert.Greater(t, s2.TTL("after-failure-ttl"), 200*time.Second)
}

// TestKacheRewriteRenameFailureThenRetry verifies the single-flight and file
// resources are released after a failure so a subsequent rewrite succeeds.
func TestKacheRewriteRenameFailureThenRetry(t *testing.T) {
	s, aofPath := newKrwAOFStore(t, FsyncNo)

	require.NoError(t, s.Set("seed", "1", nil))

	var renameCalls int
	var mu sync.Mutex
	oldRename := krwAofRenameFile
	krwAofRenameFile = func(oldPath, newPath string) error {
		mu.Lock()
		renameCalls++
		calls := renameCalls
		mu.Unlock()
		if calls == 1 {
			return errors.New("first rename fails")
		}
		return os.Rename(oldPath, newPath)
	}
	t.Cleanup(func() { krwAofRenameFile = oldRename })

	require.Error(t, s.RewriteAOF())
	require.NoError(t, s.Set("between", "2", nil))
	require.NoError(t, s.RewriteAOF(), "rewrite must be reusable after failure")
	require.NoError(t, s.Set("after-second", "3", nil))

	s.Stop()
	s2 := krwReloadAOF(t, aofPath)
	want := map[string]string{"seed": "1", "between": "2", "after-second": "3"}
	for k, w := range want {
		v, err := s2.Get(k)
		require.NoError(t, err, "key %s missing", k)
		assert.Equal(t, w, fmt.Sprintf("%v", v), "value for %s", k)
	}
}

// TestKacheRewriteTempCreateFailureKeepsOldLog exercises the failure mode where the
// temp path cannot be created (here: an empty directory occupies the .tmp
// path). The old log must recover all data.
func TestKacheRewriteTempCreateFailureKeepsOldLog(t *testing.T) {
	s, aofPath := newKrwAOFStore(t, FsyncNo)
	tmpPath := aofPath + ".tmp"
	require.NoError(t, os.Mkdir(tmpPath, 0o755))
	t.Cleanup(func() { _ = os.RemoveAll(tmpPath) })

	for i := 0; i < 20; i++ {
		require.NoError(t, s.Set(fmt.Sprintf("pre-tmpfail-%02d", i), "v", nil))
	}

	err := s.RewriteAOF()
	require.Error(t, err)
	assert.False(t, s.RewriteInProgress())

	for i := 0; i < 20; i++ {
		require.NoError(t, s.Set(fmt.Sprintf("post-tmpfail-%02d", i), "w", nil))
	}

	s.Stop()
	s2 := krwReloadAOF(t, aofPath)
	checks := []struct {
		prefix string
		value  string
	}{
		{"pre-tmpfail", "v"},
		{"post-tmpfail", "w"},
	}
	for _, c := range checks {
		for i := 0; i < 20; i++ {
			k := fmt.Sprintf("%s-%02d", c.prefix, i)
			v, err := s2.Get(k)
			require.NoError(t, err, "key %s missing after failed rewrite", k)
			assert.Equal(t, c.value, fmt.Sprintf("%v", v), "value for %s", k)
		}
	}
}

// TestKacheRewriteSingleFlight ensures duplicate triggers do not run two rewrites
// concurrently and that the lock is released afterwards.
func TestKacheRewriteSingleFlight(t *testing.T) {
	s, _ := newKrwAOFStore(t, FsyncNo)
	require.NoError(t, s.Set("k", "v", nil))

	entered := make(chan struct{})
	release := make(chan struct{})
	var releaseOnce sync.Once
	oldHook := krwAofRewriteHook
	krwAofRewriteHook = func() {
		select {
		case <-entered:
		default:
			close(entered)
		}
		<-release
	}
	t.Cleanup(func() {
		krwAofRewriteHook = oldHook
		releaseOnce.Do(func() { close(release) })
	})

	first := make(chan error, 1)
	go func() { first <- s.RewriteAOF() }()
	select {
	case <-entered:
	case <-time.After(10 * time.Second):
		t.Fatal("first rewrite did not start")
	}

	// Concurrent direct call must be rejected.
	err := s.RewriteAOF()
	require.ErrorIs(t, err, ErrRewriteInProgress)

	// Async and background triggers likewise become no-ops.
	asyncCh := s.RewriteAOFAsync()
	select {
	case err := <-asyncCh:
		require.ErrorIs(t, err, ErrRewriteInProgress)
	case <-time.After(5 * time.Second):
		t.Fatal("async duplicate did not return")
	}
	s.RewriteAOFBackground()

	// While the first rewrite is parked, the status flag must report busy.
	assert.True(t, s.RewriteInProgress())

	releaseOnce.Do(func() { close(release) })
	select {
	case err := <-first:
		require.NoError(t, err)
	case <-time.After(30 * time.Second):
		t.Fatal("first rewrite did not finish")
	}
	assert.False(t, s.RewriteInProgress())

	// The single-flight slot and resources are released: another rewrite runs.
	require.NoError(t, s.RewriteAOF())
}

// TestKacheStopWaitsForRewrite verifies Store.Stop does not deadlock against an
// in-flight rewrite and that both complete cleanly.
func TestKacheStopWaitsForRewrite(t *testing.T) {
	dir := t.TempDir()
	aofPath := filepath.Join(dir, "appendonly.aof")
	s := New(&StoreConfig{AOFPath: aofPath, GCInterval: time.Hour})
	require.NoError(t, s.EnableAOF(aofPath, FsyncNo))

	entered := make(chan struct{})
	release := make(chan struct{})
	var releaseOnce sync.Once
	oldHook := krwAofBeforeCommitHook
	krwAofBeforeCommitHook = func() {
		close(entered)
		<-release
	}
	t.Cleanup(func() {
		krwAofBeforeCommitHook = oldHook
		releaseOnce.Do(func() { close(release) })
	})

	rwErr := make(chan error, 1)
	go func() { rwErr <- s.RewriteAOF() }()
	<-entered

	stopDone := make(chan struct{})
	go func() {
		s.Stop()
		close(stopDone)
	}()

	// Stop must wait for the rewrite's single-flight lock rather than tear
	// the AOF down mid-switch.
	select {
	case <-stopDone:
		t.Fatal("Stop returned while rewrite was still in progress")
	case <-time.After(200 * time.Millisecond):
	}

	releaseOnce.Do(func() { close(release) })
	select {
	case err := <-rwErr:
		require.NoError(t, err)
	case <-time.After(30 * time.Second):
		t.Fatal("rewrite did not complete")
	}

	select {
	case <-stopDone:
	case <-time.After(10 * time.Second):
		t.Fatal("Stop deadlocked waiting for rewrite")
	}
}

func krwPtrTime(t time.Time) *time.Time { return &t }
