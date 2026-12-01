package test

import (
	"bufio"
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/hoangNguyenDev3/kache/pubsub"
	"github.com/hoangNguyenDev3/kache/resp"
	"github.com/hoangNguyenDev3/kache/server"
	"github.com/hoangNguyenDev3/kache/store"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// krwRESPConn is a persistent RESP connection used by a single writer
// goroutine. Reusing one connection per worker avoids thousands of short-lived
// sockets (and the resulting ephemeral-port/TIME_WAIT pressure) under load.
type krwRESPConn struct {
	conn net.Conn
	r    *bufio.Reader
}

func krwDialRESP(addr string) (*krwRESPConn, error) {
	conn, err := net.Dial("tcp", addr)
	if err != nil {
		return nil, err
	}
	return &krwRESPConn{conn: conn, r: bufio.NewReader(conn)}, nil
}

func (c *krwRESPConn) close() { _ = c.conn.Close() }

func (c *krwRESPConn) cmd(args ...string) (resp.Value, error) {
	var b strings.Builder
	fmt.Fprintf(&b, "*%d\r\n", len(args))
	for _, a := range args {
		fmt.Fprintf(&b, "$%d\r\n%s\r\n", len(a), a)
	}
	if _, err := c.conn.Write([]byte(b.String())); err != nil {
		return resp.Value{}, err
	}
	return resp.Parse(c.r)
}

// krwRespCmd encodes arguments as a RESP array of bulk strings. All arguments
// used by these tests are ASCII, so len(a) is the byte length.
func krwRespCmd(args ...string) string {
	var b strings.Builder
	fmt.Fprintf(&b, "*%d\r\n", len(args))
	for _, a := range args {
		fmt.Fprintf(&b, "$%d\r\n%s\r\n", len(a), a)
	}
	return b.String()
}

// krwStartTCPServer starts a real RESP server backed by the given AOF store
// on an ephemeral port and returns the address plus an idempotent stop func.
func krwStartTCPServer(t *testing.T, s *store.Store) (string, func()) {
	t.Helper()
	tcpCfg := &server.Config{ClientTimeout: 30 * time.Second}
	tcpSrv := server.NewTCPServer(s, tcpCfg, pubsub.New())

	ln, err := net.Listen("tcp", ":0")
	require.NoError(t, err)
	addr := ln.Addr().String()
	require.NoError(t, ln.Close())

	go func() { _ = tcpSrv.Start(addr) }()

	require.Eventually(t, func() bool {
		c, dialErr := net.Dial("tcp", addr)
		if dialErr != nil {
			return false
		}
		_ = c.Close()
		return true
	}, 5*time.Second, 10*time.Millisecond)

	var stopOnce sync.Once
	stop := func() { stopOnce.Do(func() { _ = tcpSrv.Stop() }) }
	t.Cleanup(stop)
	return addr, stop
}

// krwRewriteExpect records every write that returned success during a rewrite
// window so the post-restart state can be checked exhaustively.
type krwRewriteExpect struct {
	mu      sync.Mutex
	str     map[string]string
	ttl     map[string]struct{}
	deleted map[string]struct{}
}

func newKrwRewriteExpect() *krwRewriteExpect {
	return &krwRewriteExpect{
		str:     make(map[string]string),
		ttl:     make(map[string]struct{}),
		deleted: make(map[string]struct{}),
	}
}

func (e *krwRewriteExpect) addStr(k, v string) {
	e.mu.Lock()
	e.str[k] = v
	e.mu.Unlock()
}

func (e *krwRewriteExpect) addTTL(k string) {
	e.mu.Lock()
	e.ttl[k] = struct{}{}
	e.mu.Unlock()
}

func (e *krwRewriteExpect) addDeleted(k string) {
	e.mu.Lock()
	e.deleted[k] = struct{}{}
	e.mu.Unlock()
}

// TestKacheAOFRewriteWindowTCPAndHTTP is the acceptance-style scenario: a rewrite
// is triggered (via the real BGREWRITEAOF RESP command and a second synchronous
// rewrite) while TCP and HTTP writers continuously mutate the store. After a
// simulated process restart (fresh Store + LoadAOF) every successful write,
// list ordering, hash fields, deletions and TTL semantics must be reproduced.
func TestKacheAOFRewriteWindowTCPAndHTTP(t *testing.T) {
	dir := t.TempDir()
	aofPath := filepath.Join(dir, "appendonly.aof")

	s := store.New(&store.StoreConfig{AOFPath: aofPath, GCInterval: 24 * time.Hour})
	require.NoError(t, s.EnableAOF(aofPath, store.FsyncEverySec))
	t.Cleanup(s.Stop)

	addr, stopTCP := krwStartTCPServer(t, s)

	httpSrv := httptest.NewServer(server.NewHTTPServer(s, "").Engine())
	defer httpSrv.Close()
	httpClient := httpSrv.Client()
	httpClient.Timeout = 10 * time.Second

	// Large baseline dataset so the rewrite snapshot spans a measurable window.
	for i := 0; i < 2000; i++ {
		require.NoError(t, s.Set(fmt.Sprintf("base-%05d", i), strings.Repeat("x", 48), nil))
	}
	baseTTL := time.Now().Add(3600 * time.Second)
	require.NoError(t, s.Set("base-ttl", "base-ttl-value", &baseTTL))

	exp := newKrwRewriteExpect()
	var failCount atomic.Int64
	const writers = 3
	const iters = 120

	var wg sync.WaitGroup

	// TCP (RESP) writers exercising SET/INCR/LPUSH/RPUSH/HSET/DEL with TTL.
	for w := 0; w < writers; w++ {
		wg.Add(1)
		go func(wid int) {
			defer wg.Done()
			conn, dialErr := krwDialRESP(addr)
			if dialErr != nil {
				failCount.Add(1)
				t.Errorf("TCP writer %d dial: %v", wid, dialErr)
				return
			}
			defer conn.close()

			counterKey := fmt.Sprintf("tcp-cnt-%d", wid)
			lpKey := fmt.Sprintf("tcp-lp-%d", wid)
			rpKey := fmt.Sprintf("tcp-rp-%d", wid)
			hashKey := fmt.Sprintf("tcp-hash-%d", wid)

			// send runs one command on the persistent connection and reports
			// a protocol-level failure; a transport error aborts the worker.
			send := func(want byte, args ...string) bool {
				r, err := conn.cmd(args...)
				if err != nil {
					failCount.Add(1)
					t.Errorf("TCP writer %d command %v: transport error %v", wid, args, err)
					return false
				}
				if r.Type != want {
					failCount.Add(1)
					t.Errorf("TCP writer %d command %v: expected type %q got %+v", wid, args, want, r)
					return false
				}
				return true
			}

			for i := 0; i < iters; i++ {
				ii := fmt.Sprintf("%03d", i)

				sk := fmt.Sprintf("tcp-str-%d-%s", wid, ii)
				sv := fmt.Sprintf("tcp-str-val-%d-%s", wid, ii)
				if r, err := conn.cmd("SET", sk, sv); err != nil {
					failCount.Add(1)
					t.Errorf("TCP SET %s: %v", sk, err)
					return
				} else if r.Type != '+' || r.Str != "OK" {
					failCount.Add(1)
					t.Errorf("TCP SET %s failed: type=%c str=%q", sk, r.Type, r.Str)
				} else {
					exp.addStr(sk, sv)
				}

				tk := fmt.Sprintf("tcp-ttl-%d-%s", wid, ii)
				if r, err := conn.cmd("SET", tk, "ttl-value", "EX", "600"); err != nil {
					failCount.Add(1)
					t.Errorf("TCP SET EX %s: %v", tk, err)
					return
				} else if r.Type != '+' || r.Str != "OK" {
					failCount.Add(1)
					t.Errorf("TCP SET EX %s failed: %+v", tk, r)
				} else {
					exp.addTTL(tk)
				}

				if !send(':', "INCR", counterKey) {
					return
				}

				elem := "e-" + ii
				if !send(':', "LPUSH", lpKey, elem) {
					return
				}
				if !send(':', "RPUSH", rpKey, elem) {
					return
				}

				field := "f-" + ii
				hv := fmt.Sprintf("tcp-hv-%d-%s", wid, ii)
				if !send(':', "HSET", hashKey, field, hv) {
					return
				}

				dk := fmt.Sprintf("tcp-del-%d-%s", wid, ii)
				if !send('+', "SET", dk, "ghost") {
					return
				}
				if send(':', "DEL", dk) {
					exp.addDeleted(dk)
				} else {
					return
				}
			}
		}(w)
	}

	// HTTP writers exercising the REST write endpoints.
	const httpWriters = 2
	for w := 0; w < httpWriters; w++ {
		wg.Add(1)
		go func(wid int) {
			defer wg.Done()
			counterPath := fmt.Sprintf("/v1/kv/http-cnt-%d/incr", wid)
			lpPath := fmt.Sprintf("/v1/list/http-lp-%d/lpush", wid)
			rpPath := fmt.Sprintf("/v1/list/http-rp-%d/rpush", wid)
			hashPath := fmt.Sprintf("/v1/hash/http-hash-%d", wid)

			for i := 0; i < iters; i++ {
				ii := fmt.Sprintf("%03d", i)

				sk := fmt.Sprintf("http-str-%d-%s", wid, ii)
				sv := fmt.Sprintf("http-str-val-%d-%s", wid, ii)
				if code, _ := krwHTTPPostJSON(t, httpClient, httpSrv.URL, "/v1/kv/"+sk, sv); code != http.StatusOK {
					failCount.Add(1)
					t.Errorf("HTTP SET %s status=%d", sk, code)
				} else {
					exp.addStr(sk, sv)
				}

				if code, _ := krwHTTPPostJSON(t, httpClient, httpSrv.URL, counterPath, nil); code != http.StatusOK {
					failCount.Add(1)
					t.Errorf("HTTP INCR status=%d", code)
				}

				elem := "e-" + ii
				if code, _ := krwHTTPPostJSON(t, httpClient, httpSrv.URL, lpPath, map[string]any{"values": []string{elem}}); code != http.StatusOK {
					failCount.Add(1)
				}
				if code, _ := krwHTTPPostJSON(t, httpClient, httpSrv.URL, rpPath, map[string]any{"values": []string{elem}}); code != http.StatusOK {
					failCount.Add(1)
				}

				field := "f-" + ii
				hv := fmt.Sprintf("http-hv-%d-%s", wid, ii)
				if code, _ := krwHTTPPostJSON(t, httpClient, httpSrv.URL, hashPath, map[string]string{"field": field, "value": hv}); code != http.StatusOK {
					failCount.Add(1)
				}

				dk := fmt.Sprintf("http-del-%d-%s", wid, ii)
				if code, _ := krwHTTPPostJSON(t, httpClient, httpSrv.URL, "/v1/kv/"+dk, "ghost"); code != http.StatusOK {
					failCount.Add(1)
				}
				req, _ := http.NewRequest(http.MethodDelete, httpSrv.URL+"/v1/kv/"+dk, nil)
				resp, err := httpClient.Do(req)
				if err != nil {
					failCount.Add(1)
					t.Errorf("HTTP DELETE %s: %v", dk, err)
				} else {
					_ = resp.Body.Close()
					if resp.StatusCode != http.StatusOK {
						failCount.Add(1)
					} else {
						exp.addDeleted(dk)
					}
				}
			}
		}(w)
	}

	// Let traffic build up, then trigger the real BGREWRITEAOF over TCP.
	time.Sleep(250 * time.Millisecond)

	beforeRuns := s.RewriteRunCount()
	bgResp := sendCommand(t, addr, "*1\r\n$12\r\nBGREWRITEAOF\r\n")
	assert.Equal(t, byte('+'), bgResp.Type, "BGREWRITEAOF must return a simple string")
	assert.Contains(t, bgResp.Str, "rewriting started")

	require.Eventually(t, func() bool { return s.RewriteRunCount() > beforeRuns },
		5*time.Second, 5*time.Millisecond, "background rewrite never started")
	require.Eventually(t, func() bool { return !s.RewriteInProgress() },
		30*time.Second, 5*time.Millisecond, "background rewrite did not finish")

	// A second rewrite driven directly while writers are still active exercises
	// the synchronous entry point and the single-flight release between runs.
	require.NoError(t, s.RewriteAOF())

	wg.Wait()
	assert.Zero(t, failCount.Load(), "some concurrent write requests failed")

	// A write after the rewrite window through TCP must also be recoverable.
	postResp := sendCommand(t, addr, krwRespCmd("SET", "after-window", "after-value"))
	assert.Equal(t, byte('+'), postResp.Type)

	// ---- Simulate process restart: stop servers/store, replay the AOF ----
	stopTCP()
	httpSrv.Close()
	s.Stop()

	s2 := store.New(&store.StoreConfig{GCInterval: 24 * time.Hour})
	require.NoError(t, s2.LoadAOF(aofPath))
	defer s2.Stop()

	// Baseline dataset.
	for i := 0; i < 2000; i++ {
		v, err := s2.Get(fmt.Sprintf("base-%05d", i))
		require.NoError(t, err, "baseline key missing: %d", i)
		assert.Equal(t, strings.Repeat("x", 48), fmt.Sprintf("%v", v))
	}
	v, err := s2.Get("base-ttl")
	require.NoError(t, err)
	assert.Equal(t, "base-ttl-value", fmt.Sprintf("%v", v))
	assert.Greater(t, s2.TTL("base-ttl"), 3000*time.Second, "baseline TTL not preserved")

	// All tracked string writes (TCP + HTTP) and TTL keys.
	exp.mu.Lock()
	strs := make(map[string]string, len(exp.str))
	for k, v := range exp.str {
		strs[k] = v
	}
	ttls := make([]string, 0, len(exp.ttl))
	for k := range exp.ttl {
		ttls = append(ttls, k)
	}
	deleted := make(map[string]struct{}, len(exp.deleted))
	for k := range exp.deleted {
		deleted[k] = struct{}{}
	}
	exp.mu.Unlock()

	for key, want := range strs {
		got, err := s2.Get(key)
		require.NoError(t, err, "window write missing after restart: %s", key)
		assert.Equal(t, want, fmt.Sprintf("%v", got), "value mismatch: %s", key)
	}
	for _, key := range ttls {
		got, err := s2.Get(key)
		require.NoError(t, err, "TTL window key missing after restart: %s", key)
		assert.Equal(t, "ttl-value", fmt.Sprintf("%v", got))
		ttl := s2.TTL(key)
		assert.Greater(t, ttl, 300*time.Second, "TTL lost its absolute deadline for %s: %v", key, ttl)
		assert.LessOrEqual(t, ttl, 601*time.Second)
	}
	for key := range deleted {
		_, err := s2.Get(key)
		assert.ErrorIs(t, err, store.ErrKeyNotFound, "deleted key resurrected: %s", key)
	}

	// Counters (INCR either replayed as INCR or compacted as SET).
	for w := 0; w < writers; w++ {
		got, err := s2.Get(fmt.Sprintf("tcp-cnt-%d", w))
		require.NoError(t, err)
		assert.Equal(t, fmt.Sprintf("%d", iters), fmt.Sprintf("%v", got), "tcp counter %d", w)
	}
	for w := 0; w < httpWriters; w++ {
		got, err := s2.Get(fmt.Sprintf("http-cnt-%d", w))
		require.NoError(t, err)
		assert.Equal(t, fmt.Sprintf("%d", iters), fmt.Sprintf("%v", got), "http counter %d", w)
	}

	// List ordering after replay.
	for w := 0; w < writers; w++ {
		lp, err := s2.LRange(fmt.Sprintf("tcp-lp-%d", w), 0, -1)
		require.NoError(t, err)
		require.Len(t, lp, iters)
		for i := 0; i < iters; i++ {
			assert.Equal(t, fmt.Sprintf("e-%03d", iters-1-i), lp[i], "tcp lp order w=%d i=%d", w, i)
		}
		rp, err := s2.LRange(fmt.Sprintf("tcp-rp-%d", w), 0, -1)
		require.NoError(t, err)
		require.Len(t, rp, iters)
		for i := 0; i < iters; i++ {
			assert.Equal(t, fmt.Sprintf("e-%03d", i), rp[i], "tcp rp order w=%d i=%d", w, i)
		}

		hashKey := fmt.Sprintf("tcp-hash-%d", w)
		all, err := s2.HGetAll(hashKey)
		require.NoError(t, err)
		assert.Len(t, all, iters)
		for i := 0; i < iters; i++ {
			assert.Equal(t, fmt.Sprintf("tcp-hv-%d-%03d", w, i), all["f-"+fmt.Sprintf("%03d", i)])
		}
	}
	for w := 0; w < httpWriters; w++ {
		lp, err := s2.LRange(fmt.Sprintf("http-lp-%d", w), 0, -1)
		require.NoError(t, err)
		require.Len(t, lp, iters)
		for i := 0; i < iters; i++ {
			assert.Equal(t, fmt.Sprintf("e-%03d", iters-1-i), lp[i])
		}
		rp, err := s2.LRange(fmt.Sprintf("http-rp-%d", w), 0, -1)
		require.NoError(t, err)
		require.Len(t, rp, iters)
		for i := 0; i < iters; i++ {
			assert.Equal(t, fmt.Sprintf("e-%03d", i), rp[i])
		}
		all, err := s2.HGetAll(fmt.Sprintf("http-hash-%d", w))
		require.NoError(t, err)
		assert.Len(t, all, iters)
		for i := 0; i < iters; i++ {
			assert.Equal(t, fmt.Sprintf("http-hv-%d-%03d", w, i), all["f-"+fmt.Sprintf("%03d", i)])
		}
	}

	// Post-window write.
	got, err := s2.Get("after-window")
	require.NoError(t, err)
	assert.Equal(t, "after-value", fmt.Sprintf("%v", got))
}

// TestKacheAOFRewriteFailureOldLogRecovers constructs a failed rewrite (the temp
// path is occupied by a directory so temp creation fails), keeps writing via
// TCP and HTTP, then restarts and verifies the original AOF recovers every
// write from before and after the failure.
func TestKacheAOFRewriteFailureOldLogRecovers(t *testing.T) {
	dir := t.TempDir()
	aofPath := filepath.Join(dir, "appendonly.aof")

	s := store.New(&store.StoreConfig{AOFPath: aofPath, GCInterval: 24 * time.Hour})
	require.NoError(t, s.EnableAOF(aofPath, store.FsyncAlways))
	t.Cleanup(s.Stop)

	addr, stopTCP := krwStartTCPServer(t, s)
	httpSrv := httptest.NewServer(server.NewHTTPServer(s, "").Engine())
	defer httpSrv.Close()

	// Data that must survive via the old log.
	for i := 0; i < 10; i++ {
		r := sendCommand(t, addr, krwRespCmd("SET", fmt.Sprintf("fail-pre-%02d", i), "pre"))
		require.Equal(t, byte('+'), r.Type)
	}
	if code, _ := krwHTTPPostJSON(t, httpSrv.Client(), httpSrv.URL, "/v1/kv/http-pre", "http-pre-value"); code != http.StatusOK {
		t.Fatalf("HTTP pre-failure write status=%d", code)
	}

	// Fault injection: the temp file path is an existing directory, so
	// os.Create(tmp) fails on every platform.
	tmpPath := aofPath + ".tmp"
	require.NoError(t, os.Mkdir(tmpPath, 0o755))
	t.Cleanup(func() { _ = os.RemoveAll(tmpPath) })

	// Synchronous rewrite must report the failure...
	err := s.RewriteAOF()
	require.Error(t, err)
	assert.False(t, s.RewriteInProgress())

	// ...and the real BGREWRITEAOF command path must still answer OK while the
	// background attempt fails harmlessly.
	beforeRuns := s.RewriteRunCount()
	bgResp := sendCommand(t, addr, "*1\r\n$12\r\nBGREWRITEAOF\r\n")
	assert.Equal(t, byte('+'), bgResp.Type)
	require.Eventually(t, func() bool { return s.RewriteRunCount() > beforeRuns },
		5*time.Second, 5*time.Millisecond)
	require.Eventually(t, func() bool { return !s.RewriteInProgress() },
		10*time.Second, 5*time.Millisecond)

	// Service keeps accepting writes after the failed rewrite.
	for i := 0; i < 10; i++ {
		r := sendCommand(t, addr, krwRespCmd("SET", fmt.Sprintf("fail-post-%02d", i), "post"))
		assert.Equal(t, byte('+'), r.Type, "post-failure TCP write %d", i)
	}
	if code, _ := krwHTTPPostJSON(t, httpSrv.Client(), httpSrv.URL, "/v1/kv/http-post", "http-post-value"); code != http.StatusOK {
		t.Fatalf("HTTP post-failure write status=%d", code)
	}
	require.NoError(t, s.Set("direct-post", "direct-post-value", nil))

	// Restart.
	stopTCP()
	httpSrv.Close()
	s.Stop()

	s2 := store.New(&store.StoreConfig{GCInterval: 24 * time.Hour})
	require.NoError(t, s2.LoadAOF(aofPath))
	defer s2.Stop()

	for i := 0; i < 10; i++ {
		v, err := s2.Get(fmt.Sprintf("fail-pre-%02d", i))
		require.NoError(t, err, "pre-failure key missing after recovery: %d", i)
		assert.Equal(t, "pre", fmt.Sprintf("%v", v))

		v, err = s2.Get(fmt.Sprintf("fail-post-%02d", i))
		require.NoError(t, err, "post-failure key missing after recovery: %d", i)
		assert.Equal(t, "post", fmt.Sprintf("%v", v))
	}
	for key, want := range map[string]string{
		"http-pre":    "http-pre-value",
		"http-post":   "http-post-value",
		"direct-post": "direct-post-value",
	} {
		v, err := s2.Get(key)
		require.NoError(t, err, "key %s missing after failed rewrite", key)
		assert.Equal(t, want, fmt.Sprintf("%v", v))
	}
}

// krwHTTPPostJSON POSTs body encoded as JSON to url+path. A nil body sends no
// payload (used by parameter-less increment endpoints).
func krwHTTPPostJSON(t *testing.T, client *http.Client, baseURL, path string, body any) (int, []byte) {
	t.Helper()
	var reader io.Reader
	if body != nil {
		data, err := json.Marshal(body)
		require.NoError(t, err)
		reader = bytes.NewReader(data)
	}
	req, err := http.NewRequest(http.MethodPost, baseURL+path, reader)
	require.NoError(t, err)
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	resp, err := client.Do(req)
	if err != nil {
		return 0, nil
	}
	defer resp.Body.Close()
	data, _ := io.ReadAll(resp.Body)
	return resp.StatusCode, data
}
