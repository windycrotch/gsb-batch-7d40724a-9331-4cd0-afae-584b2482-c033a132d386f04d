package api

import (
	"bufio"
	"cmp"
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"os"
	"strconv"
	"time"

	"github.com/artie-labs/ducktape/api/pkg/ducktape"
	"github.com/artie-labs/ducktape/internal/utils"
	"github.com/duckdb/duckdb-go/v2"
)

var (
	// flushInterval is the maximum number of rows the Appender buffers before flushing.
	// Tunable via DUCKTAPE_FLUSH_ROWS.
	flushInterval = envIntDefault("DUCKTAPE_FLUSH_ROWS", 100_000)

	// flushBytesLimit is the maximum payload size the Appender buffers before flushing.
	// Tunable via DUCKTAPE_FLUSH_BYTES. Larger values amortise round-trip cost to remote
	// destinations (e.g. MotherDuck) at the price of more in-process memory per stream.
	flushBytesLimit = envIntDefault("DUCKTAPE_FLUSH_BYTES", 32*1024*1024)

	// maxScannerBuffer caps the size of a single NDJSON line read by the bufio.Scanner.
	// Tunable via DUCKTAPE_SCANNER_BUFFER for tables with large text/blob columns.
	maxScannerBuffer = envIntDefault("DUCKTAPE_SCANNER_BUFFER", 4*1024*1024)
)

func envIntDefault(key string, fallback int) int {
	v := os.Getenv(key)
	if v == "" {
		return fallback
	}
	n, err := strconv.Atoi(v)
	if err != nil {
		slog.Warn(fmt.Sprintf("Invalid value for environment variable %q: %q, using fallback %d", key, v, fallback))
		return fallback
	}
	if n <= 0 {
		slog.Warn(fmt.Sprintf("Non-positive value for environment variable %q: %q, using fallback %d", key, v, fallback))
		return fallback
	}
	return n
}

// AppendError is the typed completion error returned by Append for every failed request. It carries
// the completion semantics the HTTP layer turns into an AppendResponse:
//
//   - Status ducktape.AppendStatusNotCommitted: the whole batch was rolled back, no row is visible,
//     the request is safe to retry from row 0.
//   - Status ducktape.AppendStatusCommittedPartial: CommittedRows rows are already durable; a retry
//     must skip the first CommittedRows rows to avoid duplicates.
type AppendError struct {
	Status        string
	CommittedRows int64
	Retryable     bool
	Err           error
}

func (e *AppendError) Error() string {
	if e == nil {
		return ""
	}
	return e.Err.Error()
}

func (e *AppendError) Unwrap() error {
	if e == nil {
		return nil
	}
	return e.Err
}

// notCommitted wraps err as a fully-rolled-back, retryable failure.
func notCommitted(err error) *AppendError {
	return &AppendError{Status: ducktape.AppendStatusNotCommitted, Retryable: true, Err: err}
}

// committedPartial wraps err as a failure where rows rows are already durable.
func committedPartial(rows int64, err error) *AppendError {
	return &AppendError{Status: ducktape.AppendStatusCommittedPartial, CommittedRows: rows, Retryable: true, Err: err}
}

// cancelableReader wraps an io.Reader so a blocked Read returns promptly when the context is done.
// The underlying read keeps running until the underlying reader closes (the HTTP server closes
// request bodies on disconnect), but the caller is unblocked immediately and can roll back instead
// of waiting for more rows. A successful read's result is only consumed if the context is still
// alive, so no data is silently dropped mid-line.
//
// Buffer safety: when the context fires while a read is blocked, this Read returns without waiting
// for the goroutine. The bufio.Scanner that owns the buffer then stops for good (its Scan returned
// false), so nothing else ever touches that buffer while the lingering goroutine writes into it; the
// buffered result channel means the goroutine never blocks and always exits once the read returns.
type cancelableReader struct {
	ctx    context.Context
	reader io.Reader
}

func (c *cancelableReader) Read(p []byte) (int, error) {
	if err := c.ctx.Err(); err != nil {
		return 0, err
	}
	type readResult struct {
		n   int
		err error
	}
	resultCh := make(chan readResult, 1)
	go func() {
		n, err := c.reader.Read(p)
		resultCh <- readResult{n: n, err: err}
	}()
	select {
	case <-c.ctx.Done():
		return 0, c.ctx.Err()
	case result := <-resultCh:
		return result.n, result.err
	}
}

func handleAppend(w http.ResponseWriter, r *http.Request) {
	start := time.Now()
	if r.ProtoMajor != 2 {
		err := fmt.Errorf("HTTP/2 is required, got %s", r.Proto)
		errMsg := err.Error()
		handleBadRequestJSON(w, ducktape.AppendResponse{Status: ducktape.AppendStatusNotCommitted, Error: &errMsg}, err)
		return
	}

	dsn := r.Header.Get(ducktape.DuckDBConnectionStringHeader)
	if dsn == "" {
		err := fmt.Errorf("%q header is required", ducktape.DuckDBConnectionStringHeader)
		errMsg := err.Error()
		handleBadRequestJSON(w, ducktape.AppendResponse{Status: ducktape.AppendStatusNotCommitted, Error: &errMsg}, err)
		return
	}

	database := r.Header.Get(ducktape.DuckDBDatabaseHeader)
	if database == "" {
		err := fmt.Errorf("%q header is required", ducktape.DuckDBDatabaseHeader)
		errMsg := err.Error()
		handleBadRequestJSON(w, ducktape.AppendResponse{Status: ducktape.AppendStatusNotCommitted, Error: &errMsg}, err)
		return
	}

	schema := cmp.Or(r.Header.Get(ducktape.DuckDBSchemaHeader), "main")

	table := r.Header.Get(ducktape.DuckDBTableHeader)
	if table == "" {
		err := fmt.Errorf("%q header is required", ducktape.DuckDBTableHeader)
		errMsg := err.Error()
		handleBadRequestJSON(w, ducktape.AppendResponse{Status: ducktape.AppendStatusNotCommitted, Error: &errMsg}, err)
		return
	}

	// Reject new work the instant the service is draining, before opening any DuckDB resource.
	// /ready has already flipped, and no write from this request can land after shutdown.
	if !lifecycle.admit() {
		err := errors.New("service is draining and no longer accepts append requests")
		errMsg := err.Error()
		handleServiceUnavailableJSON(w, ducktape.AppendResponse{
			Status:    ducktape.AppendStatusNotCommitted,
			Retryable: true,
			Error:     &errMsg,
		}, err)
		return
	}
	defer lifecycle.finish()

	ctx := r.Context()

	rowsAppended, bytesRead, err := Append(ctx, dsn, database, schema, table, r.Body)
	if err != nil {
		writeAppendError(w, err)
		return
	}

	body, err := json.Marshal(ducktape.AppendResponse{
		RowsAppended: rowsAppended,
		Status:       ducktape.AppendStatusCommitted,
	})
	if err != nil {
		marshalErr := fmt.Errorf("failed to marshal response: %w", err)
		writeAppendError(w, committedPartial(rowsAppended, marshalErr))
		return
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	if _, err := w.Write(body); err != nil {
		// The commit is durable; only the response delivery failed. A caller that retries must treat
		// the already-committed rows as its boundary to avoid duplicates.
		slog.Warn("failed to deliver append response after commit",
			slog.Int64("rowsAppended", rowsAppended), slog.Any("error", err))
		return
	}
	slog.Info(fmt.Sprintf("append complete for table %s.%s.%s", database, schema, table), slog.Int64("totalRowsAppended", rowsAppended), slog.Uint64("totalBytesRead", bytesRead), slog.Duration("elapsed", time.Since(start)))
}

// writeAppendError translates a typed AppendError into the documented failure response.
func writeAppendError(w http.ResponseWriter, err error) {
	var appendErr *AppendError
	if !errors.As(err, &appendErr) {
		// Defensive: any unclassified error is treated as a fully uncommitted, retryable failure.
		appendErr = notCommitted(err)
	}
	errMsg := appendErr.Error()
	resp := ducktape.AppendResponse{
		RowsAppended: appendErr.CommittedRows,
		Status:       appendErr.Status,
		Retryable:    appendErr.Retryable,
		Error:        &errMsg,
	}
	if appendErr.Status == ducktape.AppendStatusCommittedPartial {
		// The batch partly committed. It remains an unsuccessful request, but the body carries the
		// committed row count and status so callers can find their retry boundary instead of blindly
		// resending the whole batch.
		slog.Error("append ended with a partial commit", slog.Any("error", appendErr.Err), slog.Int64("committedRows", appendErr.CommittedRows))
	}
	handleInternalServerErrorJSON(w, resp, appendErr.Err)
}

// Append streams NDJSON rows from input into the target table with per-request atomic completion.
//
// The whole batch runs inside one DuckDB transaction. Periodic Appender flushes only move rows into
// the open transaction, so a failure on any row, a scanner-buffer overflow, a column-count mismatch
// or context cancellation rolls the entire request back: either every row commits together or none
// is visible. On success the returned rowsAppended equals the number of rows durably committed.
//
// A non-nil error is always an *AppendError describing the completion status and retry boundary.
// The request context is honoured for reading, row conversion and intermediate flushes; after the
// final commit starts it is deliberately detached so an acknowledged batch cannot be torn down.
func Append(ctx context.Context, dsn string, database string, schema string, table string, input io.Reader) (rowsAppended int64, bytesRead uint64, err error) {
	connector, err := utils.NewConnector(ctx, dsn)
	if err != nil {
		return 0, 0, notCommitted(fmt.Errorf("failed to start a SQL client for append(%q): %w", "duckdb", err))
	}
	defer connector.Close()

	db := connector.GetDB()

	if err = db.PingContext(ctx); err != nil {
		return 0, 0, notCommitted(fmt.Errorf("failed to validate the DB connection for append(%q): %w", "duckdb", err))
	}

	conn, err := db.Conn(ctx)
	if err != nil {
		return 0, 0, notCommitted(fmt.Errorf("failed to get a connection for append(%q): %w", "duckdb", err))
	}
	defer conn.Close()

	columnMetadata, err := utils.GetColumnMetadata(ctx, conn, database, schema, table)
	if err != nil {
		return 0, 0, notCommitted(fmt.Errorf("failed to get column metadata for append(%q): %w", "duckdb", err))
	}

	// One transaction wraps the entire request. Every Appender flush below stays inside it, so no
	// row becomes visible to other connections until tx.Commit succeeds.
	tx, err := conn.BeginTx(ctx, nil)
	if err != nil {
		return 0, 0, notCommitted(fmt.Errorf("failed to begin a transaction for append(%q): %w", "duckdb", err))
	}
	committed := false
	defer func() {
		if !committed {
			// Discard the whole batch on any exit path other than a successful commit. ROLLBACK also
			// undoes rows already pushed through intermediate flushes.
			if rollbackErr := tx.Rollback(); rollbackErr != nil && !errors.Is(rollbackErr, sql.ErrTxDone) {
				slog.Error("failed to roll back append transaction", slog.Any("error", rollbackErr))
			}
		}
	}()

	var appender *duckdb.Appender
	if rawErr := conn.Raw(func(driverConn any) error {
		var appErr error
		appender, appErr = duckdb.NewAppender(driverConn.(driver.Conn), database, schema, table)
		return appErr
	}); rawErr != nil {
		return 0, 0, notCommitted(fmt.Errorf("failed to create an appender(%q): %w", "duckdb", rawErr))
	}

	// cleanupAppender guarantees the native appender never leaks. On failure it first clears any
	// buffered (unflushed) rows, then closes with a detached context so no residual buffer is flushed
	// into the transaction that is about to roll back.
	appenderClosed := false
	cleanupAppender := func() {
		// appender is nil if NewAppender failed; the transaction rollback below handles that path.
		if appender == nil || appenderClosed {
			return
		}
		appenderClosed = true
		if clearErr := appender.Clear(); clearErr != nil {
			slog.Warn("failed to clear appender during cleanup", slog.Any("error", clearErr))
		}
		if closeErr := appender.CloseWithCancel(context.WithoutCancel(ctx)); closeErr != nil {
			slog.Warn("failed to close appender during cleanup", slog.Any("error", closeErr))
		}
	}
	defer cleanupAppender()

	// A blocked body Read does not unblock on context cancellation by itself; the cancelableReader
	// races each read against ctx.Done so a client disconnect stops the stream promptly.
	scanner := bufio.NewScanner(&cancelableReader{ctx: ctx, reader: input})
	// Per-line scanner buffer; tunable via DUCKTAPE_SCANNER_BUFFER for unusually wide rows.
	// Initial capacity is capped at maxScannerBuffer so the two values stay consistent.
	scanner.Buffer(make([]byte, 0, min(64*1024, maxScannerBuffer)), maxScannerBuffer)
	var bytesSinceFlush uint64

	flush := func() error {
		// A client that disconnected or a request whose context was cancelled must not drive any more
		// data into DuckDB. Check before every flush, and make the flush itself interruptible.
		if ctxErr := ctx.Err(); ctxErr != nil {
			return ctxErr
		}
		slog.Info(fmt.Sprintf("flushing appender for database %s, schema %s, table %s", database, schema, table), slog.Int64("rowsAppended", rowsAppended), slog.Uint64("bytesRead", bytesRead), slog.Uint64("bytesSinceFlush", bytesSinceFlush))
		if flushErr := appender.FlushWithCancel(ctx); flushErr != nil {
			return flushErr
		}
		bytesSinceFlush = 0 // Reset counter after flush
		return nil
	}

	for scanner.Scan() {
		line := scanner.Bytes()
		if len(line) == 0 {
			continue // Skip empty lines
		}

		lineBytes := uint64(len(line))
		bytesRead += lineBytes
		bytesSinceFlush += lineBytes

		var rowMsg ducktape.RowMessage
		if unmarshalErr := json.Unmarshal(line, &rowMsg); unmarshalErr != nil {
			return 0, bytesRead, notCommitted(fmt.Errorf("failed to unmarshal row message for database %s, schema %s, table %s: %w", database, schema, table, unmarshalErr))
		}

		values := make([]driver.Value, len(rowMsg.Values))
		for i, v := range rowMsg.Values {
			if i >= len(columnMetadata) {
				return 0, bytesRead, notCommitted(fmt.Errorf("value index %d exceeds number of columns %d for database %s, schema %s, table %s", i, len(columnMetadata), database, schema, table))
			}
			convertedValue, convertErr := utils.ConvertValue(v, columnMetadata[i])
			if convertErr != nil {
				return 0, bytesRead, notCommitted(fmt.Errorf("failed to convert value while appending for database %s, schema %s, table %s: %w", database, schema, table, convertErr))
			}
			values[i] = convertedValue
		}

		if appendErr := appender.AppendRow(values...); appendErr != nil {
			return 0, bytesRead, notCommitted(fmt.Errorf("failed to append row for database %s, schema %s, table %s: %w", database, schema, table, appendErr))
		}

		rowsAppended++

		// Flush if we've reached row limit OR bytes limit
		if rowsAppended%int64(flushInterval) == 0 || bytesSinceFlush >= uint64(flushBytesLimit) {
			if flushErr := flush(); flushErr != nil {
				return 0, bytesRead, notCommitted(fmt.Errorf("failed to flush appender for database %s, schema %s, table %s: %w", database, schema, table, classifyFlushError(ctx, flushErr)))
			}
		}
	}

	if scanErr := scanner.Err(); scanErr != nil && !errors.Is(scanErr, io.EOF) {
		if errors.Is(scanErr, bufio.ErrTooLong) {
			return 0, bytesRead, notCommitted(fmt.Errorf(
				"failed to read request stream for database %s, schema %s, table %s: row %d exceeded the scanner buffer limit of %d bytes; set DUCKTAPE_SCANNER_BUFFER env var to a larger value",
				database, schema, table, rowsAppended+1, maxScannerBuffer,
			))
		}
		if ctxErr := ctx.Err(); ctxErr != nil {
			return 0, bytesRead, notCommitted(fmt.Errorf("append cancelled for database %s, schema %s, table %s after %d row(s): %w", database, schema, table, rowsAppended, ctxErr))
		}
		return 0, bytesRead, notCommitted(fmt.Errorf("failed to read request stream for database %s, schema %s, table %s: %w", database, schema, table, scanErr))
	}

	// The whole stream was read and every row accepted. Close the appender (its final flush) and
	// commit the transaction using a detached context: once we reach this point the batch is complete
	// and must not be torn down because the HTTP client happened to disconnect during commit.
	detachedCtx := context.WithoutCancel(ctx)
	appenderClosed = true
	if closeErr := appender.CloseWithCancel(detachedCtx); closeErr != nil {
		return 0, bytesRead, notCommitted(fmt.Errorf("failed to close appender for database %s, schema %s, table %s: %w", database, schema, table, closeErr))
	}

	if commitErr := tx.Commit(); commitErr != nil {
		return 0, bytesRead, notCommitted(fmt.Errorf("failed to commit append transaction for database %s, schema %s, table %s: %w", database, schema, table, commitErr))
	}
	committed = true

	return rowsAppended, bytesRead, nil
}

// classifyFlushError surfaces request cancellation distinctly from a DuckDB flush failure.
func classifyFlushError(ctx context.Context, flushErr error) error {
	if ctxErr := ctx.Err(); ctxErr != nil {
		return errors.Join(ctxErr, flushErr)
	}
	return flushErr
}
