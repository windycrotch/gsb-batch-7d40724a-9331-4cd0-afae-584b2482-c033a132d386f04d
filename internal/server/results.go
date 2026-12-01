package server

import (
	"fmt"
	"math"
	"strings"
	"sync"
	"time"
)

// maxStoredResults bounds how many finished query answers are kept for
// GET /queries/{id}/result and /monitoring/queries/{id}. Older ones are
// evicted first. Snowflake keeps results for 24 hours; an emulator only
// needs to cover the "submit now, fetch shortly after" pattern of async
// clients.
const maxStoredResults = 1000

type storedResult struct {
	// generation is the reset cycle the answer was registered in. An answer
	// is only visible while that generation is current, so a reset makes
	// every earlier query ID unretrievable in one step.
	generation uint64
	// owner identifies the session that submitted the query. A result is
	// only returned to that same session.
	owner     string
	resp      snowflakeResponse
	sqlText   string
	startTime int64
	endTime   int64
}

// queryStatusEntry is one element of data.queries in a monitoring response,
// the shape gosnowflake and snowflake-sdk decode.
type queryStatusEntry struct {
	ID           string `json:"id"`
	Status       string `json:"status"`
	SQLText      string `json:"sqlText"`
	StartTime    int64  `json:"startTime"`
	EndTime      int64  `json:"endTime"`
	ErrorCode    string `json:"errorCode,omitempty"`
	ErrorMessage string `json:"errorMessage,omitempty"`
}

func (r storedResult) status() queryStatusEntry {
	e := queryStatusEntry{
		SQLText:   r.sqlText,
		StartTime: r.startTime,
		EndTime:   r.endTime,
		Status:    "SUCCESS",
	}
	switch d := r.resp.Data.(type) {
	case queryResponseData:
		e.ID = d.QueryID
	case map[string]interface{}:
		e.ID, _ = d["queryId"].(string)
	}
	if !r.resp.Success {
		e.Status = "FAILED_WITH_ERROR"
		if r.resp.Code != nil {
			e.ErrorCode = *r.resp.Code
		}
		if r.resp.Message != nil {
			e.ErrorMessage = *r.resp.Message
		}
	}
	return e
}

// resultStore is a bounded, insertion-ordered map of query ID to answer,
// scoped to one reset cycle ("generation"). Every answer records the
// generation it was registered in and the session that submitted the query;
// a lookup only succeeds while both still match. Resetting bumps the
// generation, which invalidates the whole table in one atomic step. Answers
// that were already being executed when the reset happened are filed under
// the pre-reset generation (the server captures it before executing), so they
// can never surface in the new cycle. Capacity is enforced within the current
// generation only: stale entries are invisible and do not crowd out live
// ones. An evicted ID behaves exactly like one that never existed.
type resultStore struct {
	mu         sync.Mutex
	max        int
	generation uint64
	order      []string
	byID       map[string]storedResult
}

func newResultStore(max int) *resultStore {
	return &resultStore{max: max, byID: make(map[string]storedResult)}
}

// put registers an answer in the store's current generation for an
// unidentified (empty) owner. It exists for tests and callers that do not
// track sessions; the server always goes through putGen with a captured
// generation and the submitting session's token.
func (s *resultStore) put(queryID string, resp snowflakeResponse) {
	s.putGen(queryID, "", s.currentGeneration(), resp)
}

// putGen registers an answer for queryID under the given generation and
// owner. The server captures the generation before executing the query so an
// answer that finishes after a reset stays in the cycle the query was
// submitted in and is never visible in the new one.
func (s *resultStore) putGen(queryID, owner string, generation uint64, resp snowflakeResponse) {
	if s == nil || queryID == "" {
		return
	}
	now := time.Now().UnixMilli()
	r := storedResult{generation: generation, owner: owner, resp: resp, startTime: now, endTime: now}
	switch d := resp.Data.(type) {
	case queryResponseData:
		r.sqlText = d.SQLText
	case map[string]interface{}:
		r.sqlText, _ = d["sqlText"].(string)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	// An entry from a previous generation can be replaced by a same-ID
	// registration in the current one; the old order slot is stale.
	if _, exists := s.byID[queryID]; !exists {
		s.order = append(s.order, queryID)
	}
	s.byID[queryID] = r
	s.evictLocked()
}

// currentGeneration returns the store's current reset cycle. The server
// captures it before executing a query and passes it back to putGen so the
// answer is filed under the cycle it was submitted in, not whichever cycle
// happens to be current when it finishes.
func (s *resultStore) currentGeneration() uint64 {
	if s == nil {
		return 0
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.generation
}

// get returns the answer for queryID in the current generation for an
// unidentified (empty) owner.
func (s *resultStore) get(queryID string) (storedResult, bool) {
	return s.getOwned(queryID, "")
}

// getOwned returns the answer for queryID in the current generation, owned by
// owner. Entries from an earlier generation, entries registered by another
// session, and evicted entries all report "not found" so callers produce the
// same response shape as for a query ID that never existed.
func (s *resultStore) getOwned(queryID, owner string) (storedResult, bool) {
	if s == nil {
		return storedResult{}, false
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.getLocked(queryID, owner)
}

func (s *resultStore) getLocked(queryID, owner string) (storedResult, bool) {
	r, ok := s.byID[queryID]
	if !ok || r.generation != s.generation {
		return storedResult{}, false
	}
	if r.owner != owner {
		return storedResult{}, false
	}
	return r, true
}

// evictLocked drops entries from superseded generations and then trims
// insertion order down to max, oldest first. Only entries in the current
// generation count against the limit: stale entries are never visible (so
// they cannot be the answer to a lookup) and must not crowd out live answers.
// Removing them here also keeps the order slice proportional to the live table
// instead of growing with every reset cycle.
func (s *resultStore) evictLocked() {
	kept := s.order[:0]
	for _, id := range s.order {
		r, ok := s.byID[id]
		if !ok {
			continue
		}
		if r.generation != s.generation {
			delete(s.byID, id)
			continue
		}
		kept = append(kept, id)
	}
	s.order = kept
	if s.max <= 0 {
		// A non-positive bound keeps nothing, as before.
		for _, id := range s.order {
			delete(s.byID, id)
		}
		s.order = nil
		return
	}
	for len(s.order) > s.max {
		delete(s.byID, s.order[0])
		s.order = s.order[1:]
	}
}

// reset starts a new generation and drops every entry the store holds.
// Answers from the previous generation become unreachable immediately, and
// clearing the table keeps memory proportional to one cycle's worth of answers
// no matter how often CI resets. Clearing is safe even for a put racing with
// the reset: putGen files the answer under the generation the caller captured
// before executing, so a late write lands in the old generation and is
// filtered out by get. An entry from the new generation is never in the map
// yet when reset runs, because reset holds the server's exclusive state lock.
func (s *resultStore) reset() {
	if s == nil {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.generation++
	s.order = nil
	s.byID = make(map[string]storedResult)
}

// ---------------------------------------------------------------------------
// Typed result columns
// ---------------------------------------------------------------------------

// wireTypeFromDeclared maps a DuckDB column type to the Snowflake wire type
// for the types whose Go value alone is ambiguous: DATE, TIME and the
// timestamps all scan into time.Time. Other types return "" and are
// inferred from the value.
func wireTypeFromDeclared(duckType string) string {
	switch t := strings.ToUpper(strings.TrimSpace(duckType)); {
	case t == "DATE":
		return "date"
	case t == "TIME" || strings.HasPrefix(t, "TIME("):
		return "time"
	case t == "TIMESTAMPTZ" || t == "TIMESTAMP WITH TIME ZONE":
		return "timestamp_ltz"
	case strings.HasPrefix(t, "TIMESTAMP"):
		return "timestamp_ntz"
	}
	return ""
}

// wireColumnTypes picks the Snowflake wire type of every result column: the
// declared DuckDB type when it settles the question, otherwise the first
// row's value.
func wireColumnTypes(cols, declared []string, rows [][]interface{}) []string {
	out := make([]string, len(cols))
	for i := range cols {
		if i < len(declared) {
			if t := wireTypeFromDeclared(declared[i]); t != "" {
				out[i] = t
				continue
			}
		}
		out[i] = "text"
		if len(rows) > 0 && i < len(rows[0]) {
			out[i] = snowflakeTypeName(rows[0][i])
		}
	}
	return out
}

func buildRowType(cols, wireTypes []string) []rowTypeField {
	rowType := make([]rowTypeField, len(cols))
	for i, col := range cols {
		typeName := wireTypes[i]
		length, precision, scale, byteLength := snowflakeColumnMetadata(typeName)
		rowType[i] = rowTypeField{
			Name:       col,
			Type:       typeName,
			Length:     length,
			Precision:  precision,
			Scale:      scale,
			ByteLength: byteLength,
			Nullable:   true,
		}
	}
	return rowType
}

// buildRowSetTyped is buildRowSet with per-column wire types, so DATE and
// TIME values use their own encodings: epoch days for date, seconds since
// midnight for time (both with the drivers' expected formatting).
func buildRowSetTyped(rows [][]interface{}, wireTypes []string) [][]interface{} {
	out := make([][]interface{}, len(rows))
	for i, row := range rows {
		outRow := make([]interface{}, len(row))
		for j, cell := range row {
			if cell == nil {
				continue
			}
			wt := ""
			if j < len(wireTypes) {
				wt = wireTypes[j]
			}
			outRow[j] = cellToWire(cell, wt)
		}
		out[i] = outRow
	}
	return out
}

func cellToWire(v interface{}, wireType string) string {
	t, ok := v.(time.Time)
	if !ok {
		return cellToString(v)
	}
	switch wireType {
	case "date":
		// Days since the epoch. Floor so dates before 1970 stay correct.
		days := int64(math.Floor(float64(t.Unix()) / 86400))
		return fmt.Sprintf("%d", days)
	case "time":
		secs := t.Hour()*3600 + t.Minute()*60 + t.Second()
		return fmt.Sprintf("%d.%09d", secs, t.Nanosecond())
	}
	return cellToString(v)
}
