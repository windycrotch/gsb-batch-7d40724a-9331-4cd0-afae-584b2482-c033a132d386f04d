// Package store implements a sharded concurrent in-memory key-value store.
//
// AOF format:
// The Append-Only File is a sequence of RESP arrays, one per mutating command.
// Each array contains the command name and its arguments as bulk strings.
// On startup the AOF is replayed by parsing each RESP array and invoking the
// corresponding store method, reconstructing the dataset.
//
// AOF rewrite protocol (see rewrite.go):
// A rewrite builds a compacted image in a temporary file while ordinary writes
// keep appending to the active AOF. A barrier taken with all shard write locks
// defines the rewrite point; the byte offset of the active AOF at that point
// is recorded. At commit time, under the store-wide AOF log lock, all bytes
// appended after that offset are copied into the temporary file (so every
// write that arrived during the rewrite is preserved in order), the active
// writer is detached, the temporary file is atomically renamed over the AOF
// path, and the long-lived writer is reopened on the new file. Any failure
// before the rename leaves the original AOF and its writer fully usable; a
// failed rename reopens the original log.
package store

import (
	"bufio"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/hoangNguyenDev3/kache/resp"
)

// FsyncPolicy controls the durability/performance trade-off for AOF writes.
type FsyncPolicy int

const (
	// FsyncAlways fsyncs after every write. Highest durability, lowest throughput.
	FsyncAlways FsyncPolicy = iota
	// FsyncEverySec fsyncs once per second via a background goroutine.
	FsyncEverySec
	// FsyncNo lets the operating system handle flushing. Highest throughput.
	FsyncNo
)

func (p FsyncPolicy) String() string {
	switch p {
	case FsyncAlways:
		return "always"
	case FsyncEverySec:
		return "everysec"
	case FsyncNo:
		return "no"
	default:
		return "unknown"
	}
}

// ErrAOFClosed is returned by AOFWriter operations after the writer has been
// closed or detached without a replacement file attached.
var ErrAOFClosed = errors.New("aof writer is closed")

// AOFWriter handles append-only file operations. It is safe for concurrent
// use. The underlying file can be swapped in place via detachForRewrite and
// openAt, which lets a rewrite atomically replace the AOF path without ever
// exposing a closed writer to loggers.
type AOFWriter struct {
	file        *os.File
	writer      *bufio.Writer
	done        chan struct{}
	closeOnce   sync.Once
	filename    string
	mu          sync.Mutex
	fsyncPolicy FsyncPolicy
}

// NewAOFWriter creates a new AOF writer for the given file with the specified
// fsync policy. If policy is FsyncEverySec, a background goroutine is started
// to flush the file once per second.
func NewAOFWriter(filename string, policy FsyncPolicy) (*AOFWriter, error) {
	file, err := os.OpenFile(filename, os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0644)
	if err != nil {
		return nil, fmt.Errorf("failed to open AOF file: %w", err)
	}

	w := &AOFWriter{
		file:        file,
		writer:      bufio.NewWriter(file),
		filename:    filename,
		fsyncPolicy: policy,
		done:        make(chan struct{}),
	}

	if policy == FsyncEverySec {
		go w.backgroundFsync()
	}

	return w, nil
}

func (w *AOFWriter) backgroundFsync() {
	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-w.done:
			return
		case <-ticker.C:
			w.mu.Lock()
			if w.file != nil && w.writer != nil {
				if err := w.writer.Flush(); err != nil {
					slog.Warn("aof background fsync: failed to flush", "error", err)
				}
				if err := w.file.Sync(); err != nil {
					slog.Warn("aof background fsync: failed to sync", "error", err)
				}
			}
			w.mu.Unlock()
		}
	}
}

// LogOperation appends a RESP-encoded command to the AOF. The behavior depends
// on the configured fsync policy: FsyncAlways performs an immediate fsync,
// FsyncEverySec relies on the background goroutine (each call still flushes
// its buffered bytes to the OS), and FsyncNo leaves flushing to the OS.
// LogOperation is safe for concurrent use.
func (w *AOFWriter) LogOperation(cmd []string) error {
	w.mu.Lock()
	defer w.mu.Unlock()

	if w.file == nil || w.writer == nil {
		return ErrAOFClosed
	}

	data := resp.FormatCommand(cmd)
	if _, err := w.writer.Write(data); err != nil {
		return fmt.Errorf("failed to write operation: %w", err)
	}

	if err := w.writer.Flush(); err != nil {
		return fmt.Errorf("failed to flush operation: %w", err)
	}

	if w.fsyncPolicy == FsyncAlways {
		if err := w.file.Sync(); err != nil {
			return fmt.Errorf("failed to sync operation: %w", err)
		}
	}

	return nil
}

// currentSize returns the current size of the underlying AOF file in bytes.
func (w *AOFWriter) currentSize() (int64, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.file == nil {
		return 0, ErrAOFClosed
	}
	info, err := w.file.Stat()
	if err != nil {
		return 0, fmt.Errorf("failed to stat AOF file: %w", err)
	}
	return info.Size(), nil
}

// appendRange copies the byte range [start, end) of the active AOF file into
// dst. It is used by the rewrite commit to carry commands logged after the
// snapshot barrier into the compacted temporary file. The writer handle is
// opened write-only, so a separate read-only handle is used for the copy
// (this matters on Windows, where reading a write-only handle is denied).
func (w *AOFWriter) appendRange(dst *os.File, start, end int64) error {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.file == nil {
		return ErrAOFClosed
	}
	if end <= start {
		return nil
	}

	readFile, err := os.Open(w.filename)
	if err != nil {
		return fmt.Errorf("failed to open AOF for delta copy: %w", err)
	}
	defer readFile.Close()

	section := io.NewSectionReader(readFile, start, end-start)
	if _, err := io.Copy(dst, section); err != nil {
		return fmt.Errorf("failed to copy AOF range [%d,%d): %w", start, end, err)
	}
	return nil
}

// detachForRewrite flushes and closes the current underlying file but keeps
// the AOFWriter object alive. A subsequent openAt attaches a new file. While
// detached, LogOperation returns ErrAOFClosed and the background fsync loop
// skips ticks.
func (w *AOFWriter) detachForRewrite() error {
	w.mu.Lock()
	defer w.mu.Unlock()

	if w.writer != nil {
		if err := w.writer.Flush(); err != nil {
			return fmt.Errorf("failed to flush AOF before switch: %w", err)
		}
	}
	if w.file != nil {
		if err := w.file.Close(); err != nil {
			return fmt.Errorf("failed to close AOF before switch: %w", err)
		}
	}
	w.file = nil
	w.writer = nil
	return nil
}

// openAt attaches (creating if necessary) the file at filename for appended
// writes. It is used both to activate the rewritten AOF and to restore the
// original log when a rename fails after detachment.
func (w *AOFWriter) openAt(filename string) error {
	w.mu.Lock()
	defer w.mu.Unlock()

	if w.file != nil {
		// Already attached; nothing to do.
		return nil
	}
	file, err := os.OpenFile(filename, os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0644)
	if err != nil {
		return fmt.Errorf("failed to open AOF file %s: %w", filename, err)
	}
	w.file = file
	w.writer = bufio.NewWriter(file)
	return nil
}

// Close flushes any buffered data, stops the background fsync goroutine,
// and closes the underlying file. It is idempotent and safe for concurrent
// use.
func (w *AOFWriter) Close() error {
	w.closeOnce.Do(func() {
		close(w.done)
	})

	w.mu.Lock()
	defer w.mu.Unlock()

	var closeErr error
	if w.writer != nil {
		if err := w.writer.Flush(); err != nil {
			closeErr = err
		}
	}
	if w.file != nil {
		if err := w.file.Close(); err != nil && closeErr == nil {
			closeErr = err
		}
	}
	w.file = nil
	w.writer = nil
	return closeErr
}

// Filename returns the path to the AOF file.
func (w *AOFWriter) Filename() string {
	return w.filename
}

// FsyncPolicy returns the current durability policy of the writer.
func (w *AOFWriter) FsyncPolicy() FsyncPolicy {
	return w.fsyncPolicy
}

// parseTTLArgs interprets an optional TTL suffix in a SET/restore command.
// Supported forms (case-insensitive keyword):
//
//	SET key value EX  <seconds>   (relative, legacy)
//	SET key value PX  <millis>    (relative)
//	SET key value EXAT <unix-sec> (absolute)
//	SET key value PXAT <unix-ms>  (absolute, emitted by current rewrites/logs)
//
// It returns the absolute expiration time and true when a valid TTL suffix
// was present.
func parseTTLArgs(args []string) (*time.Time, bool) {
	if len(args) < 5 {
		return nil, false
	}
	value, err := strconv.ParseInt(args[4], 10, 64)
	if err != nil {
		return nil, false
	}
	switch strings.ToUpper(args[3]) {
	case "EX":
		if value < 0 {
			return nil, false
		}
		t := time.Now().Add(time.Duration(value) * time.Second)
		return &t, true
	case "PX":
		if value < 0 {
			return nil, false
		}
		t := time.Now().Add(time.Duration(value) * time.Millisecond)
		return &t, true
	case "EXAT":
		t := time.Unix(value, 0)
		return &t, true
	case "PXAT":
		t := time.UnixMilli(value)
		return &t, true
	default:
		return nil, false
	}
}

// LoadAOF replays operations from the AOF file to reconstruct the store state.
// It parses RESP arrays from the file and invokes the corresponding store
// methods (SET, DEL, HSET, LPUSH, etc.). If the file does not exist, LoadAOF
// returns nil without error.
func (s *Store) LoadAOF(filename string) error {
	file, err := os.Open(filename)
	if err != nil {
		if os.IsNotExist(err) {
			return nil
		}
		return fmt.Errorf("failed to open AOF file: %w", err)
	}
	defer file.Close()

	reader := bufio.NewReader(file)
	count := 0
	for {
		value, err := resp.Parse(reader)
		if err == io.EOF {
			break
		}
		if err != nil {
			return fmt.Errorf("failed to parse AOF entry: %w", err)
		}

		if value.Type != resp.Array {
			continue
		}

		args := make([]string, len(value.Array))
		for i, v := range value.Array {
			args[i] = v.Str
		}

		if len(args) == 0 {
			continue
		}

		count++

		replay := func(cmd string, fn func() error) {
			if err := fn(); err != nil {
				slog.Warn("aof replay: failed to execute command", "command", cmd, "error", err)
			}
		}

		switch strings.ToUpper(args[0]) {
		case "SET":
			if expiry, ok := parseTTLArgs(args); ok {
				replay("SET", func() error { return s.Set(args[1], args[2], expiry) })
			} else if len(args) >= 3 {
				replay("SET", func() error { return s.Set(args[1], args[2], nil) })
			}
		case "DEL":
			if len(args) >= 2 {
				replay("DEL", func() error { _, err := s.Del(args[1:]...); return err })
			}
		case "HSET":
			if len(args) >= 4 {
				replay("HSET", func() error { _, err := s.HSet(args[1], args[2], args[3]); return err })
			}
		case "HDEL":
			if len(args) >= 3 {
				replay("HDEL", func() error { _, err := s.HDel(args[1], args[2:]...); return err })
			}
		case "INCR":
			if len(args) >= 2 {
				replay("INCR", func() error { _, err := s.Incr(args[1]); return err })
			}
		case "EXPIRE":
			if len(args) >= 3 {
				seconds, _ := strconv.Atoi(args[2])
				replay("EXPIRE", func() error {
					s.Expire(args[1], time.Duration(seconds)*time.Second)
					return nil
				})
			}
		case "PEXPIRE":
			if len(args) >= 3 {
				millis, _ := strconv.ParseInt(args[2], 10, 64)
				replay("PEXPIRE", func() error {
					s.Expire(args[1], time.Duration(millis)*time.Millisecond)
					return nil
				})
			}
		case "EXPIREAT":
			if len(args) >= 3 {
				seconds, _ := strconv.ParseInt(args[2], 10, 64)
				at := time.Unix(seconds, 0)
				replay("EXPIREAT", func() error {
					s.ExpireAt(args[1], at)
					return nil
				})
			}
		case "PEXPIREAT":
			if len(args) >= 3 {
				millis, _ := strconv.ParseInt(args[2], 10, 64)
				at := time.UnixMilli(millis)
				replay("PEXPIREAT", func() error {
					s.ExpireAt(args[1], at)
					return nil
				})
			}
		case "LPUSH":
			if len(args) >= 3 {
				replay("LPUSH", func() error { _, err := s.LPush(args[1], args[2:]...); return err })
			}
		case "RPUSH":
			if len(args) >= 3 {
				replay("RPUSH", func() error { _, err := s.RPush(args[1], args[2:]...); return err })
			}
		case "LPOP":
			if len(args) >= 2 {
				replay("LPOP", func() error { _, err := s.LPop(args[1]); return err })
			}
		case "RPOP":
			if len(args) >= 2 {
				replay("RPOP", func() error { _, err := s.RPop(args[1]); return err })
			}
		case "LTRIM":
			if len(args) >= 4 {
				start, _ := strconv.Atoi(args[2])
				stop, _ := strconv.Atoi(args[3])
				replay("LTRIM", func() error { return s.LTrim(args[1], start, stop) })
			}
		}
	}

	slog.Info("aof file loaded", "commands", count, "path", filename, "component", "aof")
	return nil
}

// EnableAOF creates a new AOFWriter and attaches it to the store.
// Subsequent mutating operations will be logged to the AOF.
func (s *Store) EnableAOF(filename string, policy FsyncPolicy) error {
	writer, err := NewAOFWriter(filename, policy)
	if err != nil {
		return err
	}

	s.logMu.Lock()
	old := s.aof
	s.aof = writer
	s.logMu.Unlock()

	if old != nil {
		if err := old.Close(); err != nil {
			slog.Warn("failed to close previous AOF writer", "error", err)
		}
	}

	slog.Info("aof persistence enabled", "path", filename, "fsync_policy", policy.String(), "component", "aof")
	return nil
}

// DisableAOF closes the current AOF writer and detaches it from the store.
// Any in-flight rewrite is allowed to finish first so the two subsystems
// never tear the log down concurrently.
func (s *Store) DisableAOF() error {
	s.rewriteMu.Lock()
	defer s.rewriteMu.Unlock()

	s.logMu.Lock()
	writer := s.aof
	s.aof = nil
	s.logMu.Unlock()

	if writer != nil {
		return writer.Close()
	}
	return nil
}
