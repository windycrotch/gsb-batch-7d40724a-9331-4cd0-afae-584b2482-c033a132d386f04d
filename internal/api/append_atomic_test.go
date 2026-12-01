package api

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/artie-labs/ducktape/api/pkg/ducktape"
	_ "github.com/duckdb/duckdb-go/v2"
)

// resetLifecycleForTest restores the lifecycle to a non-draining, zero in-flight state and restores
// it on cleanup so tests that flip draining cannot leak state into each other.
func resetLifecycleForTest(t *testing.T) {
	t.Helper()
	SetDraining(false)
	t.Cleanup(func() { SetDraining(false) })
	if remaining := WaitForAppends(contextWithTimeout(t, 5*time.Second)); remaining != 0 {
		t.Fatalf("test started with %d in-flight appends", remaining)
	}
}

func createAppendTable(t *testing.T, dsn, table string, ddl ...string) {
	t.Helper()
	statement := fmt.Sprintf(`CREATE TABLE %s (id INTEGER, name VARCHAR)`, table)
	if len(ddl) > 0 {
		statement = ddl[0]
	}
	if _, err := Execute(context.Background(), dsn, ducktape.ExecuteRequest{
		Statements: []ducktape.ExecuteStatement{{Query: statement}},
	}); err != nil {
		t.Fatalf("failed to create table %s: %v", table, err)
	}
}

// catalogFor returns the DuckDB catalog name for a file DSN, which is the file base name without
// its extension (e.g. "foo.db" -> "foo"). This is the value the /api/append database header carries.
func catalogFor(dsn string) string {
	base := dsn
	if i := strings.LastIndex(base, string(os.PathSeparator)); i >= 0 {
		base = base[i+1:]
	}
	if i := strings.LastIndex(base, "."); i >= 0 {
		base = base[:i]
	}
	return base
}

func tableCount(t *testing.T, dsn, table string) int64 {
	t.Helper()
	rows, err := Query(context.Background(), dsn, ducktape.QueryRequest{
		Query: fmt.Sprintf("SELECT COUNT(*) AS c FROM %s", table),
	})
	if err != nil {
		t.Fatalf("failed to count rows: %v", err)
	}
	count, ok := rows[0]["c"].(int64)
	if !ok {
		t.Fatalf("expected int64 count, got %T", rows[0]["c"])
	}
	return count
}

// asAppendError asserts err is an *AppendError and returns it.
func asAppendError(t *testing.T, err error) *AppendError {
	t.Helper()
	if err == nil {
		t.Fatal("expected an append error, got nil")
	}
	var appendErr *AppendError
	if !errors.As(err, &appendErr) {
		t.Fatalf("expected *AppendError, got %T: %v", err, err)
	}
	return appendErr
}

// TestAppendAtomicRollback covers the core invariant: every failure mode leaves the whole batch
// invisible, including rows already pushed through an intermediate flush.
func TestAppendAtomicRollback(t *testing.T) {
	resetLifecycleForTest(t)
	ctx := context.Background()

	t.Run("malformed row after a flush leaves zero rows", func(t *testing.T) {
		dsn := "test_rollback_badjson.db"
		table := "test_rollback_badjson"
		t.Cleanup(func() { os.Remove(dsn) })
		createAppendTable(t, dsn, table)

		// Force a flush after the first row so data has already moved into the transaction.
		origFlush := flushInterval
		flushInterval = 1
		t.Cleanup(func() { flushInterval = origFlush })

		ndjson := `{"rv":[1,"first"]}` + "\n" + `{not valid json}` + "\n"
		_, _, err := Append(ctx, dsn, catalogFor(dsn), "main", table, strings.NewReader(ndjson))
		appendErr := asAppendError(t, err)
		if appendErr.Status != ducktape.AppendStatusNotCommitted {
			t.Fatalf("status = %q, want %q", appendErr.Status, ducktape.AppendStatusNotCommitted)
		}
		if !appendErr.Retryable || appendErr.CommittedRows != 0 {
			t.Fatalf("unexpected append error: %+v", appendErr)
		}
		if got := tableCount(t, dsn, table); got != 0 {
			t.Fatalf("expected 0 visible rows after rollback, got %d", got)
		}
	})

	t.Run("column count mismatch after a flush leaves zero rows", func(t *testing.T) {
		dsn := "test_rollback_mismatch.db"
		table := "test_rollback_mismatch"
		t.Cleanup(func() { os.Remove(dsn) })
		createAppendTable(t, dsn, table)

		origFlush := flushInterval
		flushInterval = 1
		t.Cleanup(func() { flushInterval = origFlush })

		ndjson := `{"rv":[1,"first"]}` + "\n" + `{"rv":[2,"second","extra"]}` + "\n"
		_, _, err := Append(ctx, dsn, catalogFor(dsn), "main", table, strings.NewReader(ndjson))
		appendErr := asAppendError(t, err)
		if appendErr.Status != ducktape.AppendStatusNotCommitted {
			t.Fatalf("status = %q, want not_committed", appendErr.Status)
		}
		if !strings.Contains(appendErr.Error(), "exceeds number of columns") {
			t.Fatalf("expected column count error, got %v", appendErr)
		}
		if got := tableCount(t, dsn, table); got != 0 {
			t.Fatalf("expected 0 visible rows after rollback, got %d", got)
		}
	})

	t.Run("scanner buffer overflow after a flush leaves zero rows", func(t *testing.T) {
		dsn := "test_rollback_overflow.db"
		table := "test_rollback_overflow"
		t.Cleanup(func() { os.Remove(dsn) })
		createAppendTable(t, dsn, table)

		origFlush := flushInterval
		flushInterval = 1
		t.Cleanup(func() { flushInterval = origFlush })
		origBuf := maxScannerBuffer
		maxScannerBuffer = 16
		t.Cleanup(func() { maxScannerBuffer = origBuf })

		ndjson := `{"rv":[1,"ok"]}` + "\n" + `{"rv":[2,"this line is definitely longer than sixteen bytes"]}` + "\n"
		_, _, err := Append(ctx, dsn, catalogFor(dsn), "main", table, strings.NewReader(ndjson))
		appendErr := asAppendError(t, err)
		if appendErr.Status != ducktape.AppendStatusNotCommitted {
			t.Fatalf("status = %q, want not_committed", appendErr.Status)
		}
		if !strings.Contains(appendErr.Error(), "exceeded the scanner buffer limit") {
			t.Fatalf("expected scanner overflow error, got %v", appendErr)
		}
		if got := tableCount(t, dsn, table); got != 0 {
			t.Fatalf("expected 0 visible rows after rollback, got %d", got)
		}
	})

	t.Run("value conversion error leaves zero rows", func(t *testing.T) {
		dsn := "test_rollback_convert.db"
		table := "test_rollback_convert"
		t.Cleanup(func() { os.Remove(dsn) })
		createAppendTable(t, dsn, table, `CREATE TABLE `+table+` (id INTEGER, age INTEGER)`)

		// "not-a-number" cannot convert into an INTEGER column.
		ndjson := `{"rv":[1,"not-a-number"]}` + "\n"
		_, _, err := Append(ctx, dsn, catalogFor(dsn), "main", table, strings.NewReader(ndjson))
		appendErr := asAppendError(t, err)
		if appendErr.Status != ducktape.AppendStatusNotCommitted {
			t.Fatalf("status = %q, want not_committed", appendErr.Status)
		}
		if got := tableCount(t, dsn, table); got != 0 {
			t.Fatalf("expected 0 visible rows after rollback, got %d", got)
		}
	})

	t.Run("retry after rollback commits exactly one batch", func(t *testing.T) {
		dsn := "test_rollback_retry.db"
		table := "test_rollback_retry"
		t.Cleanup(func() { os.Remove(dsn) })
		createAppendTable(t, dsn, table)

		origFlush := flushInterval
		flushInterval = 1
		t.Cleanup(func() { flushInterval = origFlush })

		ndjson := `{"rv":[1,"a"]}` + "\n" + `{"rv":[2,"b"]}` + "\n" + `{bad}` + "\n"

		// First attempt fails atomically.
		_, _, err := Append(ctx, dsn, catalogFor(dsn), "main", table, strings.NewReader(ndjson))
		if err == nil {
			t.Fatal("expected first attempt to fail")
		}
		if got := tableCount(t, dsn, table); got != 0 {
			t.Fatalf("expected 0 rows after failed attempt, got %d", got)
		}

		// Retry with corrected data succeeds and leaves no duplicates.
		good := `{"rv":[1,"a"]}` + "\n" + `{"rv":[2,"b"]}` + "\n"
		rows, _, err := Append(ctx, dsn, catalogFor(dsn), "main", table, strings.NewReader(good))
		if err != nil {
			t.Fatalf("retry failed: %v", err)
		}
		if rows != 2 {
			t.Fatalf("expected 2 committed rows, got %d", rows)
		}
		if got := tableCount(t, dsn, table); got != 2 {
			t.Fatalf("expected 2 rows after retry, got %d", got)
		}
	})
}

// TestAppendCancellationRollsBack verifies that a cancelled request context stops the stream,
// rolls the whole batch back and does not leak the connection/appender (repeated runs keep working).
func TestAppendCancellationRollsBack(t *testing.T) {
	resetLifecycleForTest(t)
	dsn := "test_cancel_append.db"
	table := "test_cancel_append"
	t.Cleanup(func() { os.Remove(dsn) })
	createAppendTable(t, dsn, table)

	origFlush := flushInterval
	flushInterval = 1
	t.Cleanup(func() { flushInterval = origFlush })

	for run := 0; run < 5; run++ {
		pr, pw := io.Pipe()
		ctx, cancel := context.WithCancel(context.Background())

		errCh := make(chan error, 1)
		go func() {
			_, _, err := Append(ctx, dsn, catalogFor(dsn), "main", table, pr)
			errCh <- err
		}()

		// Write a few rows (each triggers a flush because flushInterval=1), then cancel while the
		// stream is still open and blocked waiting for more data.
		for i := 0; i < 10; i++ {
			if _, err := fmt.Fprintf(pw, `{"rv":[%d,"row-%d"]}`+"\n", i, i); err != nil {
				t.Fatalf("pipe write failed: %v", err)
			}
		}
		// Give the appender time to consume and flush the rows.
		time.Sleep(100 * time.Millisecond)
		cancel()
		pw.CloseWithError(io.ErrClosedPipe)

		select {
		case err := <-errCh:
			appendErr := asAppendError(t, err)
			if appendErr.Status != ducktape.AppendStatusNotCommitted {
				t.Fatalf("run %d: status = %q, want not_committed", run, appendErr.Status)
			}
		case <-time.After(10 * time.Second):
			t.Fatalf("run %d: Append did not return after cancellation", run)
		}

		if got := tableCount(t, dsn, table); got != 0 {
			t.Fatalf("run %d: expected 0 rows after cancellation, got %d", run, got)
		}
	}

	// The connector used by the cancelled runs is closed; a fresh append must still succeed, which
	// proves no connection or appender handle leaked into a broken state.
	rows, _, err := Append(context.Background(), dsn, catalogFor(dsn), "main", table,
		strings.NewReader(`{"rv":[100,"final"]}`+"\n"))
	if err != nil {
		t.Fatalf("append after cancellations failed: %v", err)
	}
	if rows != 1 || tableCount(t, dsn, table) != 1 {
		t.Fatalf("expected exactly 1 surviving row, got rows=%d count=%d", rows, tableCount(t, dsn, table))
	}
}

// TestAppendCancellationMidFlush interrupts a flush in flight and asserts the batch still rolls
// back as a single unit.
func TestAppendCancellationMidFlush(t *testing.T) {
	resetLifecycleForTest(t)
	dsn := "test_cancel_flush.db"
	table := "test_cancel_flush"
	t.Cleanup(func() { os.Remove(dsn) })
	createAppendTable(t, dsn, table)

	// A large batch crosses the byte flush threshold many times while the context is already
	// cancelled, exercising the FlushWithCancel interruption path.
	pr, pw := io.Pipe()
	ctx, cancel := context.WithCancel(context.Background())

	errCh := make(chan error, 1)
	go func() {
		_, _, err := Append(ctx, dsn, catalogFor(dsn), "main", table, pr)
		errCh <- err
	}()

	large := strings.Repeat("x", 4096)
	writerDone := make(chan struct{})
	go func() {
		defer close(writerDone)
		for i := 0; i < 500; i++ {
			if _, err := fmt.Fprintf(pw, `{"rv":[%d,"%s"]}`+"\n", i, large); err != nil {
				return
			}
		}
	}()

	// Cancel after some data has flowed but while the writer is still producing, then close the pipe
	// so the writer (and any blocked read) is released instead of deadlocking on the unbuffered pipe.
	time.Sleep(150 * time.Millisecond)
	cancel()
	_ = pw.Close()

	select {
	case err := <-errCh:
		appendErr := asAppendError(t, err)
		if appendErr.Status != ducktape.AppendStatusNotCommitted {
			t.Fatalf("status = %q, want not_committed", appendErr.Status)
		}
	case <-time.After(30 * time.Second):
		t.Fatal("Append did not return after mid-flush cancellation")
	}
	if got := tableCount(t, dsn, table); got != 0 {
		t.Fatalf("expected 0 rows after mid-flush cancellation, got %d", got)
	}
	select {
	case <-writerDone:
	case <-time.After(5 * time.Second):
		t.Fatal("writer goroutine did not exit after pipe close")
	}
}

// TestAppendDoesNotLeakGoroutines asserts repeated cancelled appends do not accumulate blocked
// goroutines (connection/appender leak symptom).
func TestAppendDoesNotLeakGoroutines(t *testing.T) {
	resetLifecycleForTest(t)
	dsn := "test_goroutine_leak.db"
	table := "test_goroutine_leak"
	t.Cleanup(func() { os.Remove(dsn) })
	createAppendTable(t, dsn, table)

	countGoroutines := func() int {
		// Settle pending goroutines before sampling.
		time.Sleep(200 * time.Millisecond)
		runtime.GC()
		return runtime.NumGoroutine()
	}

	baseline := countGoroutines()
	for run := 0; run < 8; run++ {
		pr, pw := io.Pipe()
		ctx, cancel := context.WithCancel(context.Background())
		done := make(chan error, 1)
		go func() {
			_, _, err := Append(ctx, dsn, catalogFor(dsn), "main", table, pr)
			done <- err
		}()
		_, _ = fmt.Fprintf(pw, `{"rv":[1,"x"]}`+"\n")
		time.Sleep(50 * time.Millisecond)
		cancel()
		_ = pw.Close()
		select {
		case <-done:
		case <-time.After(10 * time.Second):
			t.Fatalf("run %d hung after cancellation", run)
		}
	}

	after := countGoroutines()
	// A real leak grows with the number of runs (one blocked goroutine per cancelled append). Allow
	// generous headroom for unrelated background goroutines, but fail if the count tracks the run count.
	if after > baseline+8 {
		t.Fatalf("goroutine count grew from %d to %d; possible connection/appender leak", baseline, after)
	}
}

// TestAppendSuccessReportsExactRows verifies the success row count equals committed rows, including
// a multi-flush batch.
func TestAppendSuccessReportsExactRows(t *testing.T) {
	resetLifecycleForTest(t)
	dsn := "test_exact_rows.db"
	table := "test_exact_rows"
	t.Cleanup(func() { os.Remove(dsn) })
	createAppendTable(t, dsn, table)

	origFlush := flushInterval
	flushInterval = 5
	t.Cleanup(func() { flushInterval = origFlush })

	var sb strings.Builder
	const total = 37
	for i := 0; i < total; i++ {
		fmt.Fprintf(&sb, `{"rv":[%d,"name-%d"]}`+"\n", i, i)
	}
	rows, _, err := Append(context.Background(), dsn, catalogFor(dsn), "main", table, strings.NewReader(sb.String()))
	if err != nil {
		t.Fatalf("append failed: %v", err)
	}
	if rows != total {
		t.Fatalf("reported rows = %d, want %d", rows, total)
	}
	if got := tableCount(t, dsn, table); got != total {
		t.Fatalf("table count = %d, want %d", got, total)
	}
}
