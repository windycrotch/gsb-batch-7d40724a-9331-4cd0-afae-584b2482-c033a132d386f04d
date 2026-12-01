package store

import (
	"bufio"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"strconv"
	"time"

	"github.com/hoangNguyenDev3/kache/resp"
)

// ErrRewriteInProgress is returned by RewriteAOF when another rewrite is
// already running. Callers (notably the BGREWRITEAOF handler) treat this as a
// no-op rather than a failure.
var ErrRewriteInProgress = errors.New("aof rewrite already in progress")

// Filesystem indirections used by tests to inject failures. Production code
// always uses the real os functions; tests in package store may override and
// must restore the previous values.
var (
	krwAofCreateFile = os.Create
	krwAofRenameFile = os.Rename
	// krwAofRewriteHook, if set, is invoked after the single-flight lock is
	// acquired and before any rewrite work begins (single-flight tests).
	krwAofRewriteHook func()
	// krwAofBeforeCommitHook, if set, is invoked after the snapshot base is
	// durable and before the commit cutover (overlap/delta tests).
	krwAofBeforeCommitHook func()
)

// RewriteInProgress reports whether an AOF rewrite is currently running.
func (s *Store) RewriteInProgress() bool {
	return s.rewriting.Load()
}

// RewriteRunCount returns the number of rewrite executions that acquired the
// single-flight lock (i.e. actually ran, excluding duplicate triggers that were
// rejected with ErrRewriteInProgress).
func (s *Store) RewriteRunCount() int64 {
	return s.rewriteRuns.Load()
}

// RewriteAOF creates a new, compacted AOF file from the current dataset while
// remaining transparent to concurrent writers.
//
// Correctness protocol:
//  1. Single-flight: rewriteMu.TryLock guarantees at most one rewrite.
//  2. Barrier: all shard write locks are acquired, so no mutation (and thus no
//     AOF append) is in flight. The active AOF byte offset at this point is
//     recorded as deltaStart. The compacted snapshot is serialized from the
//     consistent in-memory state while the locks are held.
//  3. Writers resume and keep appending every command to the active AOF.
//  4. Commit under logMu (which every logAOF holds for the whole append): the
//     bytes in [deltaStart, currentSize) of the old log — exactly the commands
//     accepted after the barrier — are copied into the temporary file after
//     the snapshot. The temp file is synced and closed.
//  5. The active writer detaches its file handle, the temp file is atomically
//     renamed over the AOF path, and the writer reopens the new file. If the
//     rename fails, the original path is reopened so the old log keeps serving
//     all subsequent writes.
//
// Every write that returned success during the rewrite is therefore present
// in the final AOF: either its effect is captured by the snapshot (command
// before/at the barrier) or its raw command is carried in the delta range
// (command after the barrier). TTLs are encoded as absolute PEXPIREAT/PXAT
// timestamps so restart preserves the original expiration instant.
func (s *Store) RewriteAOF() error {
	if !s.rewriteMu.TryLock() {
		return ErrRewriteInProgress
	}
	defer s.rewriteMu.Unlock()

	s.rewriteRuns.Add(1)
	s.rewriting.Store(true)
	defer s.rewriting.Store(false)

	if krwAofRewriteHook != nil {
		krwAofRewriteHook()
	}

	return s.rewriteLocked()
}

// RewriteAOFAsync runs RewriteAOF in a background goroutine and returns a
// channel that receives the result (buffered, so the goroutine never blocks).
func (s *Store) RewriteAOFAsync() <-chan error {
	ch := make(chan error, 1)
	go func() {
		ch <- s.RewriteAOF()
	}()
	return ch
}

// RewriteAOFBackground launches RewriteAOF in a background goroutine.
// If a rewrite is already in progress, the trigger is ignored (the single
// flight inside RewriteAOF makes the duplicate a no-op). Failures are logged;
// the old AOF remains usable on failure.
func (s *Store) RewriteAOFBackground() {
	go func() {
		if err := s.RewriteAOF(); err != nil && !errors.Is(err, ErrRewriteInProgress) {
			slog.Error("background aof rewrite failed", "error", err)
		}
	}()
}

// rewriteLocked performs the rewrite. The caller holds the single-flight
// rewriteMu (via RewriteAOF).
func (s *Store) rewriteLocked() error {
	s.logMu.Lock()
	w := s.aof
	path := ""
	if w != nil {
		path = w.Filename()
	}
	s.logMu.Unlock()

	if w == nil || path == "" {
		// AOF is disabled; nothing to rewrite.
		return nil
	}

	tmpPath := path + ".tmp"

	// Remove a stale *regular* temp file left by an earlier interrupted run.
	// A directory at tmpPath (e.g. a fault-injection setup) is left in place so
	// that creation fails explicitly below.
	if info, err := os.Stat(tmpPath); err == nil && !info.IsDir() {
		_ = os.Remove(tmpPath)
	}

	tmpFile, err := krwAofCreateFile(tmpPath)
	if err != nil {
		return fmt.Errorf("failed to create temp AOF file %s: %w", tmpPath, err)
	}
	tmpBW := bufio.NewWriter(tmpFile)

	// Cleanup for any failure before the successful rename/activation. Once
	// committed the temp path no longer exists (it was renamed).
	committed := false
	defer func() {
		if committed {
			return
		}
		_ = tmpFile.Close()
		_ = os.Remove(tmpPath)
	}()

	// ---- Phase 1: barrier + consistent snapshot -------------------------
	// Locking every shard write lock excludes all mutators: every store write
	// logs its AOF command while holding its shard lock(s), and EXEC holds all
	// shard locks for the whole transaction. Thus no append can be in flight
	// here and the recorded offset is a precise cut point.
	s.LockAll()

	deltaStart, err := w.currentSize()
	if err != nil {
		s.UnlockAll()
		return fmt.Errorf("failed to determine AOF cut offset: %w", err)
	}

	if err := s.dumpAOSSnapshot(tmpBW); err != nil {
		s.UnlockAll()
		return fmt.Errorf("failed to write AOF snapshot: %w", err)
	}

	s.UnlockAll()

	// ---- Phase 2: persist the snapshot base ----------------------------
	if err := tmpBW.Flush(); err != nil {
		return fmt.Errorf("failed to flush temp AOF snapshot: %w", err)
	}
	if err := tmpFile.Sync(); err != nil {
		return fmt.Errorf("failed to sync temp AOF snapshot: %w", err)
	}

	if krwAofBeforeCommitHook != nil {
		krwAofBeforeCommitHook()
	}

	// ---- Phase 3: cutover ----------------------------------------------
	// logAOF holds logMu for the entire append, so holding it here makes the
	// delta boundary and the file switch atomic with respect to all writes.
	s.logMu.Lock()
	defer s.logMu.Unlock()

	active := s.aof
	if active == nil || active != w {
		// AOF was disabled/replaced concurrently (e.g. Store.Stop); abort.
		return ErrAOFClosed
	}

	endOffset, err := w.currentSize()
	if err != nil {
		return fmt.Errorf("failed to read AOF end offset: %w", err)
	}
	if endOffset < deltaStart {
		endOffset = deltaStart
	}

	// Carry every command appended after the barrier into the new file, right
	// after the compacted snapshot. These raw RESP commands replay in order
	// after the snapshot and reproduce the exact post-barrier state.
	if err := w.appendRange(tmpFile, deltaStart, endOffset); err != nil {
		return err
	}
	if err := tmpFile.Sync(); err != nil {
		return fmt.Errorf("failed to sync delta tail of temp AOF: %w", err)
	}
	if err := tmpFile.Close(); err != nil {
		return fmt.Errorf("failed to close temp AOF: %w", err)
	}

	// Detach the old handle before renaming. This keeps the replacement
	// reliable on platforms (Windows) where replacing an open file can be
	// rejected, and the detached window is covered by logMu so writers wait
	// rather than hitting a closed writer.
	if err := w.detachForRewrite(); err != nil {
		return fmt.Errorf("failed to detach old AOF for replacement: %w", err)
	}

	if err := krwAofRenameFile(tmpPath, path); err != nil {
		// Replacement failed: the original AOF path is still the old log.
		// Reattach the writer to it so service continues with full recovery.
		if reopenErr := w.openAt(path); reopenErr != nil {
			slog.Error("aof rewrite: failed to reopen original AOF after rename failure",
				"path", path, "rename_error", err, "reopen_error", reopenErr)
		}
		return fmt.Errorf("failed to replace AOF file %s: %w", path, err)
	}

	if err := w.openAt(path); err != nil {
		// The rename succeeded and the new compacted file is in place, but we
		// could not attach the writer to it. Nothing else can recover this
		// handle inside the process; surface the error loudly. On restart the
		// renamed file is still a complete, replayable AOF.
		return fmt.Errorf("failed to attach rewritten AOF %s: %w", path, err)
	}

	committed = true
	slog.Info("aof rewrite completed",
		"path", path,
		"delta_bytes", endOffset-deltaStart,
		"component", "aof")
	return nil
}

// dumpAOSSnapshot serializes the current dataset as compact RESP commands into
// bw. The caller must hold all shard write locks (the rewrite barrier) so the
// image is a consistent point-in-time snapshot. Expired entries are skipped.
// TTLs are emitted as absolute PEXPIREAT timestamps so replay restores the
// original expiration instant rather than a shortened relative interval.
func (s *Store) dumpAOSSnapshot(bw *bufio.Writer) error {
	for _, shard := range s.shards {
		for key, entry := range shard.data {
			if entry == nil || isExpired(entry.ExpiresAt) {
				continue
			}
			if err := writeSnapshotEntry(bw, key, entry); err != nil {
				return err
			}
		}
	}
	return nil
}

// writeSnapshotEntry writes the minimal command sequence that reconstructs one
// entry, including an absolute expiry command when the key has a TTL.
func writeSnapshotEntry(bw *bufio.Writer, key string, entry *Entry) error {
	cmds := make([][]string, 0, 2)

	switch v := entry.Value.(type) {
	case string:
		cmds = append(cmds, []string{"SET", key, v})
	case int64:
		cmds = append(cmds, []string{"SET", key, strconv.FormatInt(v, 10)})
	case int:
		cmds = append(cmds, []string{"SET", key, strconv.Itoa(v)})
	case float64:
		cmds = append(cmds, []string{"SET", key, strconv.FormatFloat(v, 'g', -1, 64)})
	case bool:
		cmds = append(cmds, []string{"SET", key, strconv.FormatBool(v)})
	case *Hash:
		for field, val := range v.GetFields() {
			cmds = append(cmds, []string{"HSET", key, field, val})
		}
	case *List:
		elements := v.GetElements()
		if len(elements) > 0 {
			cmds = append(cmds, append([]string{"RPUSH", key}, elements...))
		}
	default:
		cmds = append(cmds, []string{"SET", key, fmt.Sprintf("%v", entry.Value)})
	}

	if entry.ExpiresAt != nil {
		cmds = append(cmds, []string{
			"PEXPIREAT", key, strconv.FormatInt(entry.ExpiresAt.UnixMilli(), 10),
		})
	}

	for _, cmd := range cmds {
		if _, err := bw.Write(resp.FormatCommand(cmd)); err != nil {
			return err
		}
	}
	return nil
}

// ExpireAt sets the expiration time of an existing key to the given absolute
// instant. It returns true if the key exists. The change is logged as an
// absolute PEXPIREAT command so restarts preserve the exact deadline.
func (s *Store) ExpireAt(key string, at time.Time) bool {
	shard := s.getShard(key)
	shard.mu.Lock()
	defer shard.mu.Unlock()

	entry, ok := shard.data[key]
	if !ok {
		return false
	}
	expiresAt := at
	entry.ExpiresAt = &expiresAt
	s.logAOF([]string{"PEXPIREAT", key, strconv.FormatInt(expiresAt.UnixMilli(), 10)})
	return true
}
