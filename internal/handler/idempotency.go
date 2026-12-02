package handler

import (
	"bytes"
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"sync"

	"github.com/attisvalentin/supacraft/internal/pipeline"
	"github.com/attisvalentin/supacraft/internal/tenant"
)

// IdempotencyKeyHeader names the header a client sets to make a function call
// idempotent: repeating the request with the same key returns the first
// response instead of running the function again.
const IdempotencyKeyHeader = "Idempotency-Key"

// idempotencyTable records one row per idempotency key: the fingerprint of
// the request that claimed the key and the response that request produced.
// Only successful (2xx) responses are stored, so a failed attempt never
// poisons its key — the client can fix the request and retry.
const idempotencyTable = `_supacraft_idempotency`

func ensureIdempotencyTable(ctx context.Context, db tenant.Querier) error {
	_, err := db.Exec(ctx, `CREATE TABLE IF NOT EXISTS `+idempotencyTable+` (
  key TEXT PRIMARY KEY,
  fingerprint TEXT NOT NULL,
  status INTEGER NOT NULL,
  body TEXT NOT NULL,
  created_at TEXT NOT NULL DEFAULT (datetime('now'))
)`)
	return err
}

// idemLocks serializes requests that share an idempotency key, so a
// concurrent duplicate waits for the first request to finish and then replays
// its stored response instead of racing it.
var idemLocks = &keyedLocker{m: map[string]*keyedLock{}}

type keyedLocker struct {
	mu sync.Mutex
	m  map[string]*keyedLock
}

type keyedLock struct {
	mu  sync.Mutex
	ref int
}

// Lock blocks until the key is free and returns the unlock function.
func (s *keyedLocker) Lock(key string) func() {
	s.mu.Lock()
	l := s.m[key]
	if l == nil {
		l = &keyedLock{}
		s.m[key] = l
	}
	l.ref++
	s.mu.Unlock()

	l.mu.Lock()
	return func() {
		l.mu.Unlock()
		s.mu.Lock()
		l.ref--
		if l.ref == 0 {
			delete(s.m, key)
		}
		s.mu.Unlock()
	}
}

// fingerprintRequest identifies "the same request" for idempotency: same
// method, same target and a canonically equal JSON body (key order and
// whitespace don't matter).
func fingerprintRequest(r *http.Request, body []byte) string {
	canonical := body
	var decoded any
	if err := json.Unmarshal(body, &decoded); err == nil {
		if sorted, err := json.Marshal(decoded); err == nil {
			canonical = sorted
		}
	}
	sum := sha256.Sum256([]byte(r.Method + "\n" + r.URL.RequestURI() + "\n" + string(canonical)))
	return hex.EncodeToString(sum[:])
}

// captureWriter buffers the response a function produces so the idempotency
// layer can store it before flushing it to the client.
type captureWriter struct {
	header http.Header
	status int
	buf    bytes.Buffer
}

func newCaptureWriter() *captureWriter {
	return &captureWriter{header: http.Header{}}
}

func (c *captureWriter) Header() http.Header { return c.header }

func (c *captureWriter) WriteHeader(status int) { c.status = status }

func (c *captureWriter) Write(p []byte) (int, error) { return c.buf.Write(p) }

// flush replays the captured response onto w.
func (c *captureWriter) flush(w http.ResponseWriter) {
	for k, vs := range c.header {
		for _, v := range vs {
			w.Header().Add(k, v)
		}
	}
	status := c.status
	if status == 0 {
		status = http.StatusOK
	}
	w.WriteHeader(status)
	_, _ = w.Write(c.buf.Bytes())
}

// serveIdempotent serves a function request that carries an idempotency key.
//
// The first request with a key executes normally and its successful response
// is stored against the key in the tenant database. A later request with the
// same key and the same payload gets the stored response without
// re-executing; the same key with a different payload is rejected with 409.
// Requests holding the same key are serialized per tenant, so concurrent
// duplicates execute the function exactly once.
func serveIdempotent(w http.ResponseWriter, r *http.Request, cfg *tenant.TenantConfig, pool *tenant.PoolManager, key string) {
	matchedFuncID, matchedFunc, pathParams := pipeline.MatchFunction(cfg.Functions, r.Method, r.URL.EscapedPath())
	if matchedFunc == nil {
		writeJSON(w, http.StatusNotFound, map[string]string{"error": "not found"})
		return
	}

	// Authorize before touching stored responses: a replay must not leak the
	// first caller's result to someone who wouldn't pass the route's check.
	claims, ok := authorize(w, r, cfg, pool, matchedFunc.Route.AuthRequired, matchedFunc.Route.Roles)
	if !ok {
		return
	}

	// Read the body once: it feeds both the fingerprint and the function.
	var raw []byte
	if r.Body != nil {
		var err error
		raw, err = io.ReadAll(r.Body)
		r.Body.Close()
		var tooLarge *http.MaxBytesError
		if errors.As(err, &tooLarge) {
			writeJSON(w, http.StatusRequestEntityTooLarge, map[string]string{"error": "request body too large"})
			return
		}
		if err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": "could not read request body"})
			return
		}
		r.Body = io.NopCloser(bytes.NewReader(raw))
	}
	fingerprint := fingerprintRequest(r, raw)

	dbPool, err := pool.GetPool(r.Context(), cfg)
	if err != nil {
		writeErrorJSON(w, r, http.StatusInternalServerError, fmt.Sprintf("database connection failed: %v", err))
		return
	}
	if err := ensureIdempotencyTable(r.Context(), dbPool); err != nil {
		writeErrorJSON(w, r, http.StatusInternalServerError, fmt.Sprintf("idempotency store unavailable: %v", err))
		return
	}

	// Serialize on (tenant, key) so a concurrent duplicate of an in-flight
	// request replays the stored response instead of re-executing.
	lockKey := cfg.DBName
	if lockKey == "" {
		lockKey = cfg.Schema.TenantID
	}
	unlock := idemLocks.Lock(lockKey + "\x00" + key)
	defer unlock()

	var storedFingerprint, storedBody string
	var storedStatus int
	row := dbPool.QueryRow(r.Context(),
		`SELECT fingerprint, status, body FROM `+idempotencyTable+` WHERE key = ?`, key)
	scanErr := row.Scan(&storedFingerprint, &storedStatus, &storedBody)
	switch {
	case scanErr == nil:
		if storedFingerprint != fingerprint {
			writeJSON(w, http.StatusConflict, map[string]string{
				"error": "idempotency key was already used with a different request",
			})
			return
		}
		w.Header().Set("Content-Type", "application/json")
		w.Header().Set("X-Idempotent-Replay", "true")
		w.WriteHeader(storedStatus)
		_, _ = io.WriteString(w, storedBody)
		return
	case !errors.Is(scanErr, sql.ErrNoRows):
		writeErrorJSON(w, r, http.StatusInternalServerError, fmt.Sprintf("idempotency lookup failed: %v", scanErr))
		return
	}

	// First request with this key: execute, then store the response if it
	// succeeded. Failures are not stored — a retry with the same key runs
	// the function again.
	capture := newCaptureWriter()
	executeFunction(capture, r, cfg, pool, matchedFuncID, matchedFunc, pathParams, claims)
	if capture.status >= 200 && capture.status < 300 {
		if _, err := dbPool.Exec(r.Context(),
			`INSERT INTO `+idempotencyTable+` (key, fingerprint, status, body) VALUES (?, ?, ?, ?)`,
			key, fingerprint, capture.status, capture.buf.String()); err != nil {
			writeErrorJSON(w, r, http.StatusInternalServerError, fmt.Sprintf("could not record idempotency key: %v", err))
			return
		}
	}
	capture.flush(w)
}
