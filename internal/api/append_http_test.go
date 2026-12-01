package api

import (
	"context"
	"crypto/tls"
	stdjson "encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/artie-labs/ducktape/api/pkg/ducktape"
	"github.com/artie-labs/ducktape/internal/auth"
	_ "github.com/duckdb/duckdb-go/v2"
	"golang.org/x/net/http2"
	"golang.org/x/net/http2/h2c"
)

// newHTTP2TestServer builds a full-stack test server (h2c + real routes) and returns its base URL.
func newHTTP2TestServer(t *testing.T) string {
	t.Helper()
	mux := http.NewServeMux()
	RegisterApiRoutes(mux)
	RegisterHealthCheckRoutes(mux)
	server := httptest.NewServer(h2c.NewHandler(mux, &http2.Server{}))
	t.Cleanup(server.Close)
	return server.URL
}

// appendNDJSON sends raw NDJSON lines verbatim, including malformed ones, so the server's parsing
// and atomic-rollback behaviour is exercised end to end rather than short-circuited by the client.
func appendNDJSON(t *testing.T, ctx context.Context, client *ducktape.Client, baseURL, dsn, table string, lines ...string) (*ducktape.AppendResponse, error) {
	t.Helper()
	rows := func(yield func(ducktape.RowMessageResult) bool) {
		for _, line := range lines {
			// Carry the raw line inside RowMessage.Values; the custom marshaler below ignores it and
			// emits the raw bytes, preserving malformed payloads.
			if !yield(ducktape.RowMessageResult{Row: ducktape.RowMessage{Values: []any{line}}}) {
				return
			}
		}
	}
	rawLines := lines
	return client.Append(ctx, dsn, catalogFor(dsn), "main", table, rows,
		func(_ ducktape.RowMessage) ([]byte, error) {
			// Pop the corresponding raw line. Marshal is invoked exactly once per yielded row.
			next := rawLines[0]
			rawLines = rawLines[1:]
			return []byte(next), nil
		},
		func(b []byte) (*ducktape.AppendResponse, error) {
			var resp ducktape.AppendResponse
			return &resp, stdjson.Unmarshal(b, &resp)
		})
}

// TestHTTPAppendSuccessContract verifies the 200 response reports committed status and the exact
// committed row count, and that the table really contains that many rows.
func TestHTTPAppendSuccessContract(t *testing.T) {
	resetLifecycleForTest(t)
	dsn := "test_http_contract.db"
	table := "test_http_contract"
	t.Cleanup(func() { os.Remove(dsn) })
	createAppendTable(t, dsn, table)
	baseURL := newHTTP2TestServer(t)
	client := ducktape.NewClient(baseURL)

	lines := []string{
		`{"rv":[1,"a"]}`,
		`{"rv":[2,"b"]}`,
		`{"rv":[3,"c"]}`,
	}
	resp, err := appendNDJSON(t, context.Background(), client, baseURL, dsn, table, lines...)
	if err != nil {
		t.Fatalf("append failed: %v", err)
	}
	if !resp.Committed() {
		t.Fatalf("expected a committed response, got %+v", resp)
	}
	if resp.Status != ducktape.AppendStatusCommitted {
		t.Fatalf("status = %q, want %q", resp.Status, ducktape.AppendStatusCommitted)
	}
	if resp.RowsAppended != 3 || resp.Retryable {
		t.Fatalf("unexpected response: %+v", resp)
	}
	if got := tableCount(t, dsn, table); got != 3 {
		t.Fatalf("expected 3 rows in table, got %d", got)
	}
}

// TestHTTPAppendFailureContract verifies a malformed batch answers 500 with a retryable,
// not_committed body and leaves the table empty.
func TestHTTPAppendFailureContract(t *testing.T) {
	resetLifecycleForTest(t)
	dsn := "test_http_failure.db"
	table := "test_http_failure"
	t.Cleanup(func() { os.Remove(dsn) })
	createAppendTable(t, dsn, table)
	baseURL := newHTTP2TestServer(t)
	client := ducktape.NewClient(baseURL)

	resp, err := appendNDJSON(t, context.Background(), client, baseURL, dsn, table,
		`{"rv":[1,"a"]}`, `{broken json}`)
	if err != nil {
		t.Fatalf("expected a decoded error response, not a transport error: %v", err)
	}
	if resp.Error == nil {
		t.Fatal("expected an error in the response body")
	}
	if resp.Status != ducktape.AppendStatusNotCommitted || !resp.Retryable || resp.RowsAppended != 0 {
		t.Fatalf("unexpected failure response: %+v", resp)
	}
	if resp.RetryBoundary() != 0 {
		t.Fatalf("retry boundary must be 0 for not_committed, got %d", resp.RetryBoundary())
	}
	if got := tableCount(t, dsn, table); got != 0 {
		t.Fatalf("expected 0 rows after failed batch, got %d", got)
	}
}

// TestHTTPAppendMidStreamCancel cancels the request context while rows are streaming. The server
// must roll the whole batch back and leave no rows, and the connection must remain reusable.
func TestHTTPAppendMidStreamCancel(t *testing.T) {
	resetLifecycleForTest(t)
	dsn := "test_http_cancel.db"
	table := "test_http_cancel"
	t.Cleanup(func() { os.Remove(dsn) })
	createAppendTable(t, dsn, table)
	baseURL := newHTTP2TestServer(t)
	client := ducktape.NewClient(baseURL)

	for run := 0; run < 3; run++ {
		ctx, cancel := context.WithCancel(context.Background())
		proceed := make(chan struct{})
		rows := func(yield func(ducktape.RowMessageResult) bool) {
			i := 0
			for {
				if !yield(ducktape.RowMessageResult{Row: ducktape.RowMessage{Values: []any{i, fmt.Sprintf("row-%d", i)}}}) {
					return
				}
				i++
				if i == 5 {
					// Block the stream with the request still open, then let the client cancel.
					<-proceed
					return
				}
			}
		}

		done := make(chan struct{})
		var resp *ducktape.AppendResponse
		var callErr error
		go func() {
			defer close(done)
			resp, callErr = client.Append(ctx, dsn, catalogFor(dsn), "main", table, rows,
				func(r ducktape.RowMessage) ([]byte, error) { return stdjson.Marshal(r) },
				func(b []byte) (*ducktape.AppendResponse, error) {
					var r ducktape.AppendResponse
					return &r, stdjson.Unmarshal(b, &r)
				})
		}()

		time.Sleep(150 * time.Millisecond)
		cancel()
		close(proceed)

		select {
		case <-done:
		case <-time.After(15 * time.Second):
			t.Fatalf("run %d: client Append did not return after cancellation", run)
		}
		// A transport-level cancellation surfaces as an error; the important server-side guarantee is
		// that nothing committed.
		_ = resp
		_ = callErr

		// Give the server a moment to finish its rollback path after the disconnect.
		deadline := time.Now().Add(10 * time.Second)
		for time.Now().Before(deadline) && tableCount(t, dsn, table) != 0 {
			time.Sleep(50 * time.Millisecond)
		}
		if got := tableCount(t, dsn, table); got != 0 {
			t.Fatalf("run %d: expected 0 rows after client cancel, got %d", run, got)
		}
		if remaining := WaitForAppends(contextWithTimeout(t, 10*time.Second)); remaining != 0 {
			t.Fatalf("run %d: %d appends still in flight after cancel (leak)", run, remaining)
		}
	}

	// The connection must still work after the cancellations: a normal append commits successfully.
	resp, err := appendNDJSON(t, context.Background(), client, baseURL, dsn, table, `{"rv":[99,"final"]}`)
	if err != nil || !resp.Committed() || tableCount(t, dsn, table) != 1 {
		t.Fatalf("append after cancels failed: resp=%+v err=%v count=%d", resp, err, tableCount(t, dsn, table))
	}
}

// TestHTTPAppendOversizedRow drives a scanner-buffer overflow through the real HTTP/2 path and
// asserts the whole batch stays invisible even though earlier rows were flushed.
func TestHTTPAppendOversizedRow(t *testing.T) {
	resetLifecycleForTest(t)
	dsn := "test_http_overflow.db"
	table := "test_http_overflow"
	t.Cleanup(func() { os.Remove(dsn) })
	createAppendTable(t, dsn, table)
	baseURL := newHTTP2TestServer(t)
	client := ducktape.NewClient(baseURL)

	origFlush := flushInterval
	flushInterval = 1
	t.Cleanup(func() { flushInterval = origFlush })
	origBuf := maxScannerBuffer
	maxScannerBuffer = 32
	t.Cleanup(func() { maxScannerBuffer = origBuf })

	big := strings.Repeat("z", 256)
	resp, err := appendNDJSON(t, context.Background(), client, baseURL, dsn, table,
		`{"rv":[1,"ok"]}`, fmt.Sprintf(`{"rv":[2,"%s"]}`, big))
	if err != nil {
		t.Fatalf("expected decoded response, got transport error: %v", err)
	}
	if resp.Error == nil || resp.Status != ducktape.AppendStatusNotCommitted || !resp.Retryable {
		t.Fatalf("unexpected response: %+v", resp)
	}
	if !strings.Contains(*resp.Error, "exceeded the scanner buffer limit") {
		t.Fatalf("expected scanner overflow error, got %v", resp.Error)
	}
	if got := tableCount(t, dsn, table); got != 0 {
		t.Fatalf("expected 0 rows after overflow, got %d", got)
	}
}

// TestHTTPConcurrentAppendsNoInterference fires many concurrent batches at one server and verifies
// each batch is atomic and counted exactly once.
func TestHTTPConcurrentAppendsNoInterference(t *testing.T) {
	resetLifecycleForTest(t)
	dsn := "test_http_concurrent.db"
	table := "test_http_concurrent"
	t.Cleanup(func() { os.Remove(dsn) })
	createAppendTable(t, dsn, table)
	baseURL := newHTTP2TestServer(t)
	client := ducktape.NewClient(baseURL)

	const workers, perWorker = 8, 25
	var wg sync.WaitGroup
	errCh := make(chan error, workers)
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func(worker int) {
			defer wg.Done()
			lines := make([]string, 0, perWorker)
			for i := 0; i < perWorker; i++ {
				lines = append(lines, fmt.Sprintf(`{"rv":[%d,"w%d-%d"]}`, worker*perWorker+i, worker, i))
			}
			resp, err := appendNDJSON(t, context.Background(), client, baseURL, dsn, table, lines...)
			if err != nil {
				errCh <- err
				return
			}
			if !resp.Committed() || resp.RowsAppended != perWorker {
				errCh <- fmt.Errorf("worker %d bad response: %+v", worker, resp)
			}
		}(w)
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatalf("concurrent append error: %v", err)
	}
	if got := tableCount(t, dsn, table); got != workers*perWorker {
		t.Fatalf("expected %d rows, got %d", workers*perWorker, got)
	}
}

// TestHTTPSameBatchRetryNoDuplicates fails a batch, then retries the same corrected batch and
// confirms no duplicate rows are produced.
func TestHTTPSameBatchRetryNoDuplicates(t *testing.T) {
	resetLifecycleForTest(t)
	dsn := "test_http_retry.db"
	table := "test_http_retry"
	t.Cleanup(func() { os.Remove(dsn) })
	createAppendTable(t, dsn, table)
	baseURL := newHTTP2TestServer(t)
	client := ducktape.NewClient(baseURL)

	origFlush := flushInterval
	flushInterval = 1
	t.Cleanup(func() { flushInterval = origFlush })

	// First attempt includes a bad trailing row.
	bad := []string{`{"rv":[1,"a"]}`, `{"rv":[2,"b"]}`, `{bad}`}
	resp, err := appendNDJSON(t, context.Background(), client, baseURL, dsn, table, bad...)
	if err != nil {
		t.Fatalf("expected decoded response: %v", err)
	}
	if resp.Status != ducktape.AppendStatusNotCommitted || tableCount(t, dsn, table) != 0 {
		t.Fatalf("expected empty table after failed attempt, resp=%+v count=%d", resp, tableCount(t, dsn, table))
	}

	// Retry the same batch without the bad row.
	good := []string{`{"rv":[1,"a"]}`, `{"rv":[2,"b"]}`}
	resp, err = appendNDJSON(t, context.Background(), client, baseURL, dsn, table, good...)
	if err != nil || !resp.Committed() {
		t.Fatalf("retry failed: resp=%+v err=%v", resp, err)
	}
	if got := tableCount(t, dsn, table); got != 2 {
		t.Fatalf("expected exactly 2 rows after retry, got %d", got)
	}

	// Retrying the committed batch once more would duplicate; instead verify the partial boundary
	// helper points at the full row count when a partial commit is reported.
	partial := ducktape.AppendResponse{RowsAppended: 2, Status: ducktape.AppendStatusCommittedPartial}
	if partial.RetryBoundary() != 2 {
		t.Fatalf("expected retry boundary 2, got %d", partial.RetryBoundary())
	}
}

// TestHTTPDrainingFlipsReadyAndRejectsAppends drives the shared state axis: once draining starts,
// /ready is immediately unavailable and new appends are rejected before touching DuckDB, while an
// append admitted before draining still completes and reports its rows.
func TestHTTPDrainingFlipsReadyAndRejectsAppends(t *testing.T) {
	resetLifecycleForTest(t)
	dsn := "test_http_drain.db"
	table := "test_http_drain"
	t.Cleanup(func() { os.Remove(dsn) })
	createAppendTable(t, dsn, table)
	baseURL := newHTTP2TestServer(t)
	client := ducktape.NewClient(baseURL)

	// /ready is healthy before draining.
	readyResp, err := http.Get(baseURL + "/ready")
	if err != nil {
		t.Fatalf("ready request failed: %v", err)
	}
	if readyResp.StatusCode != http.StatusOK {
		t.Fatalf("expected 200 before drain, got %d", readyResp.StatusCode)
	}
	readyResp.Body.Close()

	// Start an append that blocks mid-stream, admitted while still healthy.
	ctx, cancel := context.WithCancel(context.Background())
	release := make(chan struct{})
	rows := func(yield func(ducktape.RowMessageResult) bool) {
		for i := 0; ; i++ {
			if !yield(ducktape.RowMessageResult{Row: ducktape.RowMessage{Values: []any{i, "drain"}}}) {
				return
			}
			if i == 2 {
				<-release
				return
			}
		}
	}
	appendDone := make(chan struct{})
	var appendResp *ducktape.AppendResponse
	var appendErr error
	go func() {
		defer close(appendDone)
		appendResp, appendErr = client.Append(ctx, dsn, catalogFor(dsn), "main", table, rows,
			func(r ducktape.RowMessage) ([]byte, error) { return stdjson.Marshal(r) },
			func(b []byte) (*ducktape.AppendResponse, error) {
				var r ducktape.AppendResponse
				return &r, stdjson.Unmarshal(b, &r)
			})
	}()

	// Wait until the in-flight append is registered, then enter drain.
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) && InFlightAppends() == 0 {
		time.Sleep(10 * time.Millisecond)
	}
	if InFlightAppends() != 1 {
		cancel()
		close(release)
		t.Fatalf("expected 1 in-flight append, got %d", InFlightAppends())
	}

	SetDraining(true)

	// /ready must flip immediately.
	readyResp, err = http.Get(baseURL + "/ready")
	if err != nil {
		t.Fatalf("ready request during drain failed: %v", err)
	}
	if readyResp.StatusCode != http.StatusServiceUnavailable {
		t.Fatalf("expected 503 during drain, got %d", readyResp.StatusCode)
	}
	readyResp.Body.Close()

	// A brand-new append is rejected with 503 and writes nothing.
	rejected, err := appendNDJSON(t, context.Background(), client, baseURL, dsn, table, `{"rv":[100,"nope"]}`)
	if err != nil {
		t.Fatalf("expected a decoded 503 body, got transport error: %v", err)
	}
	if rejected.Status != ducktape.AppendStatusNotCommitted || !rejected.Retryable || rejected.Error == nil {
		t.Fatalf("unexpected drain rejection: %+v", rejected)
	}

	// The in-flight append is allowed to finish and must report its true row count.
	close(release)
	select {
	case <-appendDone:
	case <-time.After(15 * time.Second):
		cancel()
		t.Fatal("in-flight append did not finish during drain")
	}
	cancel()
	if appendErr != nil || !appendResp.Committed() || appendResp.RowsAppended != 3 {
		t.Fatalf("in-flight append should commit 3 rows: resp=%+v err=%v", appendResp, appendErr)
	}
	if remaining := WaitForAppends(contextWithTimeout(t, 10*time.Second)); remaining != 0 {
		t.Fatalf("expected zero in-flight appends after drain, got %d", remaining)
	}
	if got := tableCount(t, dsn, table); got != 3 {
		t.Fatalf("expected 3 committed rows, got %d (rejected append must not have written)", got)
	}
}

// TestHTTPDrainCancelsInflightAppend verifies that an append whose client disconnects during drain
// is rolled back and never leaves a half batch.
func TestHTTPDrainCancelsInflightAppend(t *testing.T) {
	resetLifecycleForTest(t)
	dsn := "test_http_drain_cancel.db"
	table := "test_http_drain_cancel"
	t.Cleanup(func() { os.Remove(dsn) })
	createAppendTable(t, dsn, table)
	baseURL := newHTTP2TestServer(t)
	client := ducktape.NewClient(baseURL)

	origFlush := flushInterval
	flushInterval = 1
	t.Cleanup(func() { flushInterval = origFlush })

	ctx, cancel := context.WithCancel(context.Background())
	release := make(chan struct{})
	rows := func(yield func(ducktape.RowMessageResult) bool) {
		for i := 0; ; i++ {
			if !yield(ducktape.RowMessageResult{Row: ducktape.RowMessage{Values: []any{i, "x"}}}) {
				return
			}
			if i == 4 {
				<-release
				return
			}
		}
	}
	done := make(chan struct{})
	go func() {
		defer close(done)
		_, _ = client.Append(ctx, dsn, catalogFor(dsn), "main", table, rows,
			func(r ducktape.RowMessage) ([]byte, error) { return stdjson.Marshal(r) },
			func(b []byte) (*ducktape.AppendResponse, error) {
				var r ducktape.AppendResponse
				return &r, stdjson.Unmarshal(b, &r)
			})
	}()

	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) && InFlightAppends() == 0 {
		time.Sleep(10 * time.Millisecond)
	}
	SetDraining(true)
	cancel()
	close(release)

	select {
	case <-done:
	case <-time.After(15 * time.Second):
		t.Fatal("cancelled append did not return")
	}
	if remaining := WaitForAppends(contextWithTimeout(t, 10*time.Second)); remaining != 0 {
		t.Fatalf("expected no in-flight appends, got %d", remaining)
	}
	if got := tableCount(t, dsn, table); got != 0 {
		t.Fatalf("expected 0 rows after drain-time cancel, got %d", got)
	}
}

// TestHTTPAppendRequiresHTTP2 confirms the protocol guard is unchanged.
func TestHTTPAppendRequiresHTTP2(t *testing.T) {
	resetLifecycleForTest(t)
	baseURL := newHTTP2TestServer(t)

	// Force an HTTP/1.1 request.
	http1Client := &http.Client{Transport: &http.Transport{}}
	req, err := http.NewRequest(http.MethodPost, baseURL+ducktape.AppendRoute, strings.NewReader(`{"rv":[1]}`))
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set(ducktape.DuckDBConnectionStringHeader, ":memory:")
	req.Header.Set(ducktape.DuckDBDatabaseHeader, "memory")
	req.Header.Set(ducktape.DuckDBTableHeader, "t")
	resp, err := http1Client.Do(req)
	if err != nil {
		t.Fatalf("request failed: %v", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusBadRequest {
		t.Fatalf("expected 400 for HTTP/1.1, got %d", resp.StatusCode)
	}
	body, _ := io.ReadAll(resp.Body)
	var decoded ducktape.AppendResponse
	if err := stdjson.Unmarshal(body, &decoded); err != nil {
		t.Fatalf("failed to decode body %q: %v", string(body), err)
	}
	if decoded.Status != ducktape.AppendStatusNotCommitted || decoded.Error == nil {
		t.Fatalf("unexpected body: %+v", decoded)
	}
}

// TestHTTPAppendAuthUnchanged verifies auth still gates the append route exactly like the others.
func TestHTTPAppendAuthUnchanged(t *testing.T) {
	resetLifecycleForTest(t)
	mux := http.NewServeMux()
	RegisterApiRoutesWithAuth(mux, authConfigForTest("secret", true))
	RegisterHealthCheckRoutes(mux)
	server := httptest.NewServer(h2c.NewHandler(mux, &http2.Server{}))
	t.Cleanup(server.Close)

	// An h2c client so the request actually reaches the auth middleware over HTTP/2.
	h2cClient := &http.Client{Transport: &http2.Transport{
		AllowHTTP: true,
		DialTLSContext: func(ctx context.Context, network, addr string, _ *tls.Config) (net.Conn, error) {
			var d net.Dialer
			return d.DialContext(ctx, network, addr)
		},
	}}

	postAppend := func(token string) int {
		req, err := http.NewRequest(http.MethodPost, server.URL+ducktape.AppendRoute, strings.NewReader(`{"rv":[1]}`+"\n"))
		if err != nil {
			t.Fatal(err)
		}
		// :memory: opens no on-disk file, so this test leaves no database artifact behind.
		req.Header.Set(ducktape.DuckDBConnectionStringHeader, ":memory:")
		req.Header.Set(ducktape.DuckDBDatabaseHeader, "memory")
		req.Header.Set(ducktape.DuckDBTableHeader, "t")
		if token != "" {
			req.Header.Set("Authorization", "Bearer "+token)
		}
		resp, err := h2cClient.Do(req)
		if err != nil {
			t.Fatalf("request failed: %v", err)
		}
		resp.Body.Close()
		return resp.StatusCode
	}

	if code := postAppend(""); code != http.StatusUnauthorized {
		t.Fatalf("expected 401 without token, got %d", code)
	}
	if code := postAppend("wrong"); code != http.StatusUnauthorized {
		t.Fatalf("expected 401 with wrong token, got %d", code)
	}
	if code := postAppend("secret"); code == http.StatusUnauthorized {
		// With a valid token auth passes; the request then fails on the in-memory "memory"/"t"
		// target, but it must not be a 401, proving the token was accepted.
		t.Fatalf("valid token must not be rejected with 401, got %d", code)
	}
}

// authConfigForTest builds an auth config without touching environment variables.
func authConfigForTest(token string, required bool) auth.Config {
	return auth.Config{Token: token, Required: required}
}
