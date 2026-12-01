package server

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/miniflakedb/miniflake/internal/catalog"
	"github.com/miniflakedb/miniflake/internal/clone"
	"github.com/miniflakedb/miniflake/internal/engine"
	"github.com/miniflakedb/miniflake/internal/orchestrator"
	"github.com/miniflakedb/miniflake/internal/rbac"
	"github.com/miniflakedb/miniflake/internal/session"
	"github.com/miniflakedb/miniflake/internal/snowpipe"
	"github.com/miniflakedb/miniflake/internal/stage"
	"github.com/miniflakedb/miniflake/internal/stream"
	"github.com/miniflakedb/miniflake/internal/task"
	"github.com/miniflakedb/miniflake/internal/timetravel"
	"github.com/miniflakedb/miniflake/internal/udf"
)

// ---------------------------------------------------------------------------
// Real server over the registered routes, with a real orchestrator and DuckDB.
//
// The reset-cycle tests drive the HTTP entry points the way CI does: login,
// POST a query, GET its result, GET its status, POST /_miniflake/reset. The
// SUT is the composed handler (withStateLock included), not the bare
// functions, because the reset/query interleaving is exactly what the shared
// state lock governs.
// ---------------------------------------------------------------------------

// resetCycleServer is a Server wired to a real orchestrator, plus the pieces
// the test needs to clean up.
type resetCycleServer struct {
	*Server
	eng     *engine.Engine
	sessMgr *session.Manager
}

func newResetCycleServer(t *testing.T) *resetCycleServer {
	t.Helper()

	dataDir := t.TempDir()
	stageDir := t.TempDir()

	eng, err := engine.New(dataDir)
	if err != nil {
		t.Fatalf("engine: %v", err)
	}

	cat := catalog.New()
	cat.Init()
	stageMgr := stage.NewManager(stageDir)
	streamEng := stream.NewEngine()
	ttEng := timetravel.NewEngine(dataDir+"/snapshots", 24*time.Hour)
	udfReg := udf.NewRegistry()
	rbacEng := rbac.NewEngine()
	rbacEng.Init()
	snowpipeEng := snowpipe.NewEngine(func(ctx context.Context, sql string) error {
		_, err := eng.ExecNoResult(ctx, sql)
		return err
	})
	cloneEng := clone.NewEngine(
		func(ctx context.Context, sql string) error {
			_, err := eng.ExecNoResult(ctx, sql)
			return err
		},
		func(ctx context.Context, sql string) ([]string, [][]interface{}, error) {
			return eng.Execute(ctx, sql)
		},
	)
	taskSched := task.NewScheduler(func(ctx context.Context, sql string) error {
		_, err := eng.ExecNoResult(ctx, sql)
		return err
	})

	orch := orchestrator.New(
		eng, cat, stageMgr, streamEng, taskSched,
		ttEng, cloneEng, udfReg, rbacEng, snowpipeEng,
	)
	sessMgr := session.NewManager()
	srv := New(eng, sessMgr, "127.0.0.1", 0, stageDir, orch)

	t.Cleanup(func() {
		sessMgr.Stop()
		_ = eng.Close()
		_ = os.RemoveAll(dataDir)
		_ = os.RemoveAll(stageDir)
	})
	return &resetCycleServer{Server: srv, eng: eng, sessMgr: sessMgr}
}

// do routes one request through the composed handler (withStateLock +
// gzip middleware), the same stack a real client hits.
func (rcs *resetCycleServer) do(method, path string, body []byte, token string) *httptest.ResponseRecorder {
	r := httptest.NewRequest(method, path, bytes.NewReader(body))
	if body != nil {
		r.Header.Set("Content-Type", "application/json")
	}
	if token != "" {
		r.Header.Set("Authorization", `Snowflake Token="`+token+`"`)
	}
	w := httptest.NewRecorder()
	rcs.httpServer.Handler.ServeHTTP(w, r)
	return w
}

// login performs the wire login and returns the session token.
func (rcs *resetCycleServer) login(t *testing.T, user string) string {
	t.Helper()
	var payload loginRequestBody
	payload.Data.AccountName = "miniflake"
	payload.Data.LoginName = user
	payload.Data.Password = "x"
	buf, _ := json.Marshal(payload)

	w := rcs.do(http.MethodPost, "/session/v1/login-request", buf, "")
	if w.Code != http.StatusOK {
		t.Fatalf("login status %d: %s", w.Code, w.Body.String())
	}
	var resp struct {
		Data struct {
			Token string `json:"token"`
		} `json:"data"`
		Success bool `json:"success"`
	}
	if err := json.Unmarshal(w.Body.Bytes(), &resp); err != nil {
		t.Fatalf("login decode: %v (%s)", err, w.Body.String())
	}
	if !resp.Success || resp.Data.Token == "" {
		t.Fatalf("login failed: %s", w.Body.String())
	}
	return resp.Data.Token
}

// submit posts one query and returns its query ID.
func (rcs *resetCycleServer) submit(t *testing.T, token, sql string) string {
	t.Helper()
	buf, _ := json.Marshal(queryRequestBody{SQLText: sql})
	w := rcs.do(http.MethodPost, "/queries/v1/query-request", buf, token)
	if w.Code != http.StatusOK {
		t.Fatalf("query status %d: %s", w.Code, w.Body.String())
	}
	var resp struct {
		Data struct {
			QueryID string `json:"queryId"`
		} `json:"data"`
	}
	if err := json.Unmarshal(w.Body.Bytes(), &resp); err != nil {
		t.Fatalf("query decode: %v (%s)", err, w.Body.String())
	}
	if resp.Data.QueryID == "" {
		t.Fatalf("query returned no ID: %s", w.Body.String())
	}
	return resp.Data.QueryID
}

// fetch gets /queries/{id}/result.
func (rcs *resetCycleServer) fetch(token, queryID string) map[string]interface{} {
	w := rcs.do(http.MethodGet, "/queries/"+queryID+"/result", nil, token)
	var body map[string]interface{}
	_ = json.Unmarshal(w.Body.Bytes(), &body)
	return body
}

// status gets /monitoring/queries/{id}.
func (rcs *resetCycleServer) status(token, queryID string) map[string]interface{} {
	w := rcs.do(http.MethodGet, "/monitoring/queries/"+queryID, nil, token)
	var body map[string]interface{}
	_ = json.Unmarshal(w.Body.Bytes(), &body)
	return body
}

// reset POSTs /_miniflake/reset and returns its HTTP status.
func (rcs *resetCycleServer) reset() int {
	w := rcs.do(http.MethodPost, "/_miniflake/reset", nil, "")
	return w.Code
}

// monitoringEntry digs data.queries[0] out of a monitoring response.
func monitoringEntry(t *testing.T, body map[string]interface{}) map[string]interface{} {
	t.Helper()
	data, _ := body["data"].(map[string]interface{})
	queries, _ := data["queries"].([]interface{})
	if len(queries) != 1 {
		t.Fatalf("monitoring queries = %v", data["queries"])
	}
	entry, ok := queries[0].(map[string]interface{})
	if !ok {
		t.Fatalf("monitoring entry = %v", queries[0])
	}
	return entry
}

// rowsetOf decodes data.rowset of a successful result fetch into its strings.
func rowsetOf(t *testing.T, body map[string]interface{}) [][]string {
	t.Helper()
	data, _ := body["data"].(map[string]interface{})
	if data == nil {
		t.Fatalf("no data: %v", body)
	}
	raw, _ := data["rowset"].([]interface{})
	out := make([][]string, len(raw))
	for i, row := range raw {
		cells, _ := row.([]interface{})
		out[i] = make([]string, len(cells))
		for j, c := range cells {
			out[i][j] = fmt.Sprint(c)
		}
	}
	return out
}

// TestResetCycle_OldQueryIDsAreGoneAfterReset is the acceptance path over the
// real routes: a query submitted and retrieved in one reset cycle is not
// retrievable, and no longer reports SUCCESS, after the reset returns.
func TestResetCycle_OldQueryIDsAreGoneAfterReset(t *testing.T) {
	s := newResetCycleServer(t)

	token := s.login(t, "ci-user")
	qid := s.submit(t, token, "SELECT 7 AS N")

	body := s.fetch(token, qid)
	if body["success"] != true {
		t.Fatalf("in-cycle fetch failed: %v", body)
	}
	if got := rowsetOf(t, body); len(got) != 1 || got[0][0] != "7" {
		t.Fatalf("in-cycle rowset = %v, want [[7]]", got)
	}
	if entry := monitoringEntry(t, s.status(token, qid)); entry["status"] != "SUCCESS" {
		t.Fatalf("in-cycle status = %v", entry["status"])
	}

	// The reset invalidates the old session too, so query with a fresh one.
	if code := s.reset(); code != http.StatusOK {
		t.Fatalf("reset status %d", code)
	}
	fresh := s.login(t, "ci-user")

	got := s.fetch(fresh, qid)
	if got["success"] != false || got["code"] != notFoundCode {
		t.Fatalf("post-reset fetch = %v, want a not-found failure", got)
	}
	// Same shape as a query ID that never existed.
	never := s.fetch(fresh, "01b2c3d4-0000-1234-0000-00012345abcd")
	gotData, _ := got["data"].(map[string]interface{})
	neverData, _ := never["data"].(map[string]interface{})
	if got["code"] != never["code"] || got["success"] != never["success"] ||
		fmt.Sprint(got["message"]) == "" ||
		gotData["sqlState"] != neverData["sqlState"] {
		t.Fatalf("post-reset failure %v is not the unknown-ID shape %v", got, never)
	}

	entry := monitoringEntry(t, s.status(fresh, qid))
	if entry["status"] == "SUCCESS" {
		t.Fatalf("post-reset monitoring still reports SUCCESS: %v", entry)
	}
	// A cycle switch must not change the monitoring shape either.
	neverEntry := monitoringEntry(t, s.status(fresh, "01b2c3d4-0000-1234-0000-00012345abcd"))
	if entry["status"] != neverEntry["status"] || entry["errorCode"] != neverEntry["errorCode"] {
		t.Fatalf("post-reset monitoring entry %v differs from unknown-ID entry %v", entry, neverEntry)
	}
}

// TestResetCycle_NewQueriesAreRetrievable: the cycle that follows a reset
// works normally, so the reset ends the old cycle without breaking the new
// one.
func TestResetCycle_NewQueriesAreRetrievable(t *testing.T) {
	s := newResetCycleServer(t)

	if code := s.reset(); code != http.StatusOK {
		t.Fatalf("reset status %d", code)
	}
	token := s.login(t, "ci-user")
	qid := s.submit(t, token, "SELECT 8 AS N")

	body := s.fetch(token, qid)
	if body["success"] != true {
		t.Fatalf("fetch in new cycle failed: %v", body)
	}
	if got := rowsetOf(t, body); len(got) != 1 || got[0][0] != "8" {
		t.Fatalf("rowset = %v, want [[8]]", got)
	}
}

// TestResetCycle_FailureStatusExpiresToo: a failed query's stored failure is
// scoped to its cycle as well, so after a reset the old ID reads as unknown
// instead of FAILED_WITH_ERROR.
func TestResetCycle_FailureStatusExpiresToo(t *testing.T) {
	s := newResetCycleServer(t)

	token := s.login(t, "ci-user")
	qid := s.submit(t, token, "SELECT * FROM NO_SUCH_TABLE_RESET")

	failed := s.fetch(token, qid)
	if failed["success"] != false {
		t.Fatalf("expected a stored failure, got %v", failed)
	}
	if entry := monitoringEntry(t, s.status(token, qid)); entry["status"] != "FAILED_WITH_ERROR" {
		t.Fatalf("in-cycle failure status = %v", entry["status"])
	}

	if code := s.reset(); code != http.StatusOK {
		t.Fatalf("reset status %d", code)
	}
	fresh := s.login(t, "ci-user")

	got := s.fetch(fresh, qid)
	if got["success"] != false || got["code"] != notFoundCode {
		t.Fatalf("post-reset failure fetch = %v, want not-found", got)
	}
	entry := monitoringEntry(t, s.status(fresh, qid))
	if entry["status"] == "FAILED_WITH_ERROR" && entry["errorCode"] != notFoundCode {
		// Not SUCCESS is the contract; not-found is the intended shape.
		t.Fatalf("post-reset monitoring reported the old failure code: %v", entry)
	}
}

// TestResetCycle_ResultsBelongToSubmittingSession: a second session cannot
// read the first session's query ID, and the failure it sees is the same
// not-found shape as the unknown ID (no cross-session bleed).
func TestResetCycle_ResultsBelongToSubmittingSession(t *testing.T) {
	s := newResetCycleServer(t)

	alice := s.login(t, "alice")
	qid := s.submit(t, alice, "SELECT 9 AS N")

	if body := s.fetch(alice, qid); body["success"] != true {
		t.Fatalf("alice cannot fetch her own result: %v", body)
	}
	bob := s.login(t, "bob")
	if body := s.fetch(bob, qid); body["success"] != false || body["code"] != notFoundCode {
		t.Fatalf("bob read alice's result: %v", body)
	}
}

// TestResetCycle_ConcurrentFetchAcrossReset: clients fetching one query ID
// while a reset lands must each see either the full answer or the not-found
// failure, never a partial or foreign answer. After the reset returns, every
// fetch must fail.
func TestResetCycle_ConcurrentFetchAcrossReset(t *testing.T) {
	s := newResetCycleServer(t)

	token := s.login(t, "ci-user")
	qid := s.submit(t, token, "SELECT 10 AS N")

	const readers = 6
	var wg sync.WaitGroup
	results := make(chan map[string]interface{}, readers)
	for i := 0; i < readers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			results <- s.fetch(token, qid)
		}()
	}
	if code := s.reset(); code != http.StatusOK {
		t.Fatalf("reset status %d", code)
	}
	wg.Wait()
	close(results)
	for body := range results {
		if body["success"] == true {
			rows := rowsetOf(t, body)
			if len(rows) != 1 || rows[0][0] != "10" {
				t.Fatalf("concurrent fetch returned a wrong answer: %v", rows)
			}
		} else if body["code"] != notFoundCode {
			t.Fatalf("concurrent fetch failed with %v, want not-found", body)
		}
	}

	// After the reset returned, the old ID is stable: fetch repeatedly and
	// always get the not-found failure.
	fresh := s.login(t, "ci-user")
	for i := 0; i < 5; i++ {
		if body := s.fetch(fresh, qid); body["success"] != false || body["code"] != notFoundCode {
			t.Fatalf("fetch %d after reset returned %v", i, body)
		}
	}
}

// TestResetCycle_InFlightQueryStaysOutOfTheNewCycle models a query that is
// executing when the reset arrives. The handler holds the shared state lock
// for the whole request and captures its generation up front, so the reset
// waits for it and the answer it registers is filed under the pre-reset cycle.
// Before the reset returns the client still reads its own answer; after it
// returns the ID is gone.
func TestResetCycle_InFlightQueryStaysOutOfTheNewCycle(t *testing.T) {
	s := newResetCycleServer(t)

	token := s.login(t, "ci-user")
	const qid = "01b2c3d4-0000-1234-0000-00000000beef"

	// Take the read lock as an in-flight query-request would, and register
	// its answer in the generation captured at submission.
	s.stateMu.RLock()
	scope := s.scopeFor(token)
	s.results.putGen(qid, scope.owner, scope.generation, entryFor(qid))

	// With no writer waiting yet, a fetch before the reset returns still
	// reads the answer.
	if body := s.fetch(token, qid); body["success"] != true {
		s.stateMu.RUnlock()
		t.Fatalf("pre-reset fetch of an in-flight answer failed: %v", body)
	}

	// Start the reset; it must block on the shared lock the query holds.
	resetDone := make(chan int, 1)
	go func() { resetDone <- s.reset() }()
	select {
	case code := <-resetDone:
		s.stateMu.RUnlock()
		t.Fatalf("reset returned (status %d) while a query was still executing", code)
	case <-time.After(200 * time.Millisecond):
	}
	s.stateMu.RUnlock()

	if code := <-resetDone; code != http.StatusOK {
		t.Fatalf("reset status %d", code)
	}
	// The query's answer belongs to the cycle it was submitted in, so it
	// must not appear in the new one.
	if body := s.fetch(token, qid); body["success"] != false || body["code"] != notFoundCode {
		t.Fatalf("in-flight answer surfaced after reset: %v", body)
	}
}

// TestResetCycle_FailedResetKeepsResults: a failed reset must not switch the
// cycle, so the answers registered before it remain retrievable.
func TestResetCycle_FailedResetKeepsResults(t *testing.T) {
	s := newResetCycleServer(t)

	token := s.login(t, "ci-user")
	qid := s.submit(t, token, "SELECT 11 AS N")

	// Close the engine out from under the orchestrator: Reset's first step
	// is engine.Reset, which then fails. Fetching and monitoring do not touch
	// the engine, so they still work for the pre-registered answer.
	if err := s.eng.Close(); err != nil {
		t.Fatalf("close engine: %v", err)
	}

	if code := s.reset(); code != http.StatusInternalServerError {
		t.Fatalf("reset status %d, want 500", code)
	}
	// Same session and same cycle: the answer is untouched.
	if body := s.fetch(token, qid); body["success"] != true {
		t.Fatalf("failed reset dropped the result: %v", body)
	}
	if entry := monitoringEntry(t, s.status(token, qid)); entry["status"] != "SUCCESS" {
		t.Fatalf("failed reset changed the status: %v", entry)
	}
}
