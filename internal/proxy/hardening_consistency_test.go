// Copyright 2026 CloudBlue LLC
// SPDX-License-Identifier: Apache-2.0

package proxy_test

// hardening_consistency_test.go covers the main-chain state-consistency
// hardening called for in the task:
//
//   - A1: a request routed to a named forward target takes ONLY the forward
//     branch — the credential plugin is never invoked and the X-Connect-*
//     transaction context headers are stripped before the target sees it.
//   - A2: a route naming an unconfigured target fails with a diagnosable 5xx
//     and never falls through to credential injection / the vendor call.
//   - A3: plugin credential fetch timeout (504) and client departure (499)
//     are distinguishable, and neither path ever calls the upstream.
//   - A4/A8: upstream unreachability yields 502 with exactly one proxy-error
//     log line; plugin ModifyResponse failures do not prevent response
//     header stripping or core error normalization.
//   - A5: shutdown latches a 503 rejection gate for new /proxy requests,
//     drains in-flight work within the timeout, force-closes past it, and
//     logs each request completion exactly once.
//   - A6: health, version, and allow-list rejection behavior is unchanged.
//   - A7: route and credential branches stay mutually exclusive under
//     concurrency.
//
// These tests live in package proxy_test and reuse the package's shared
// helpers (testConfig, mustNewServer, captureLogs, ...). Log-capturing tests
// deliberately do NOT call t.Parallel(): slog.Default is process-global.

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/cloudblue/chaperone/internal/config"
	chaperoneCtx "github.com/cloudblue/chaperone/internal/context"
	"github.com/cloudblue/chaperone/internal/proxy"
	"github.com/cloudblue/chaperone/sdk"
)

// hardeningRouter is a configurable sdk.Plugin + sdk.RequestRouter double
// that records every capability invocation with atomics so the mutual
// exclusion of the routing and credential branches can be asserted even
// under concurrent requests.
type hardeningRouter struct {
	// Fixed route decision used when routeAction is non-nil or routeErr set.
	routeAction *sdk.RouteAction
	routeErr    error

	// Dynamic routing: requests whose TransactionContext.VendorID equals
	// routeVendor get ForwardTo=routeTarget; all others fall through.
	routeVendor string
	routeTarget string

	credCalls  atomic.Int64
	routeCalls atomic.Int64
	modCalls   atomic.Int64

	// modErr is returned by ModifyResponse when set (A8).
	modErr error

	// credFn, when set, replaces the default no-op GetCredentials.
	credFn func(ctx context.Context, tx sdk.TransactionContext, req *http.Request) (*sdk.Credential, error)

	// credStarted is closed (once) when GetCredentials enters; used by the
	// real-connection disconnect test to synchronize cancellation.
	credStarted chan struct{}
	credOnce    sync.Once
}

func (r *hardeningRouter) RouteRequest(_ context.Context, tx sdk.TransactionContext, _ *http.Request) (*sdk.RouteAction, error) {
	r.routeCalls.Add(1)
	if r.routeAction != nil || r.routeErr != nil {
		return r.routeAction, r.routeErr
	}
	if r.routeVendor != "" && tx.VendorID == r.routeVendor {
		return &sdk.RouteAction{ForwardTo: r.routeTarget}, nil
	}
	return nil, nil
}

func (r *hardeningRouter) GetCredentials(ctx context.Context, tx sdk.TransactionContext, req *http.Request) (*sdk.Credential, error) {
	r.credCalls.Add(1)
	if r.credStarted != nil {
		r.credOnce.Do(func() { close(r.credStarted) })
	}
	if r.credFn != nil {
		return r.credFn(ctx, tx, req)
	}
	return nil, nil
}

func (r *hardeningRouter) SignCSR(_ context.Context, _ []byte) ([]byte, error) {
	return nil, errors.New("hardeningRouter: SignCSR not implemented")
}

func (r *hardeningRouter) ModifyResponse(_ context.Context, _ sdk.TransactionContext, _ *http.Response) (*sdk.ResponseAction, error) {
	r.modCalls.Add(1)
	if r.modErr != nil {
		return nil, r.modErr
	}
	return nil, nil
}

var _ sdk.Plugin = (*hardeningRouter)(nil)
var _ sdk.RequestRouter = (*hardeningRouter)(nil)

// hardeningProxyRequest builds a /proxy request with the standard context
// headers and a controllable trace ID.
func hardeningProxyRequest(t *testing.T, targetURL, vendorID, traceID string) *http.Request {
	t.Helper()
	req := httptest.NewRequestWithContext(context.Background(), http.MethodPost, "/proxy", nil)
	req.Header.Set("X-Connect-Target-URL", targetURL)
	if vendorID != "" {
		req.Header.Set("X-Connect-Vendor-ID", vendorID)
	}
	if traceID != "" {
		req.Header.Set("Connect-Request-ID", traceID)
	}
	return req
}

// waitForHardeningCompletion polls until exactly the request-completed log
// line for traceID (and optionally the expected status) has been emitted.
// It returns the captured buffer at that point (or the last buffer on
// timeout). Waiting on the completion line specifically avoids racing the
// earlier domain log lines (e.g. "client disconnected" / "proxy error") that
// also carry the trace ID.
func waitForHardeningCompletion(t *testing.T, getLogs func() string, traceID, wantStatus string, timeout time.Duration) string {
	t.Helper()
	deadline := time.Now().Add(timeout)
	var out string
	for time.Now().Before(deadline) {
		out = getLogs()
		for _, line := range strings.Split(out, "\n") {
			if !strings.Contains(line, `"msg":"request completed"`) || !strings.Contains(line, `"trace_id":"`+traceID+`"`) {
				continue
			}
			if wantStatus == "" || strings.Contains(line, `"status":`+wantStatus) {
				return out
			}
		}
		time.Sleep(10 * time.Millisecond)
	}
	return out
}

// countHardeningLogLines counts JSON log lines containing every needle.
func countHardeningLogLines(out string, needles ...string) int {
	n := 0
	for _, line := range strings.Split(out, "\n") {
		if line == "" {
			continue
		}
		ok := true
		for _, needle := range needles {
			if !strings.Contains(line, needle) {
				ok = false
				break
			}
		}
		if ok {
			n++
		}
	}
	return n
}

// startProxyServer starts srv on an ephemeral port and waits for readiness.
// It returns the errCh carrying Start's return value.
func startHardeningServer(t *testing.T, srv *proxy.Server) <-chan error {
	t.Helper()
	errCh := make(chan error, 1)
	go func() { errCh <- srv.Start() }()
	if !srv.WaitForReady(2 * time.Second) {
		t.Fatal("proxy server did not become ready within 2s")
	}
	return errCh
}

// =============================================================================
// A1: named-target route is exclusive with credential injection and strips
// context headers on the forward leg.
// =============================================================================

func TestHardening_A1_RoutedRequest_StripsContextHeaders_AndSkipsCredentials(t *testing.T) {
	var (
		targetHits  atomic.Int32
		mu          sync.Mutex
		seenHeaders http.Header
		seenTraceID string
		seenAuth    string
	)
	target := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		targetHits.Add(1)
		mu.Lock()
		seenHeaders = r.Header.Clone()
		seenTraceID = r.Header.Get("Connect-Request-ID")
		seenAuth = r.Header.Get("Authorization")
		mu.Unlock()
		w.WriteHeader(http.StatusOK)
		_, _ = io.WriteString(w, "forward-ok")
	}))
	defer target.Close()

	router := &hardeningRouter{
		routeVendor: "route-me",
		routeTarget: "company-b",
	}
	cfg := testConfig()
	cfg.Plugin = router
	cfg.AllowList = map[string][]string{
		"api.vendor.example":              {"/**"}, // the original Target-URL host (never dialed)
		mustTargetHostPort(t, target.URL): {"/**"},
	}
	cfg.ForwardTargets = map[string]config.ForwardTargetConfig{
		"company-b": {
			URL:  target.URL,
			Auth: config.ForwardTargetAuthConfig{Type: config.ForwardAuthBearer, Token: "fwd-token"},
		},
	}
	srv := mustNewServer(t, cfg)

	req := hardeningProxyRequest(t, "https://api.vendor.example/v1/foo", "route-me", "hardening-a1-trace")
	req.Header.Set("X-Connect-Marketplace-ID", "mp-1")
	req.Header.Set("X-Connect-Product-ID", "prd-1")
	req.Header.Set("X-Connect-Context-Data", "eyJ2IjoxfQ==")
	req.Header.Set("Authorization", "Bearer connect-original")
	rec := httptest.NewRecorder()

	srv.Handler().ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200; body=%s", rec.Code, rec.Body.String())
	}
	if got := targetHits.Load(); got != 1 {
		t.Fatalf("forward target hits = %d, want 1", got)
	}
	if got := router.credCalls.Load(); got != 0 {
		t.Errorf("GetCredentials called %d time(s) on routed branch; want 0", got)
	}
	if got := router.routeCalls.Load(); got != 1 {
		t.Errorf("RouteRequest calls = %d, want 1", got)
	}

	mu.Lock()
	defer mu.Unlock()
	for _, suffix := range chaperoneCtx.HeaderSuffixes() {
		hdr := "X-Connect" + suffix
		if got := seenHeaders.Get(hdr); got != "" {
			t.Errorf("context header %s reached named target: %q", hdr, got)
		}
	}
	if got := seenTraceID; got != "hardening-a1-trace" {
		t.Errorf("trace header at target = %q, want hardening-a1-trace", got)
	}
	if got := seenAuth; got != "Bearer fwd-token" {
		t.Errorf("Authorization at target = %q, want configured bearer; inbound must be replaced", got)
	}
}

// =============================================================================
// A2: route to an unconfigured target is a diagnosable terminal 5xx with no
// credential call and no vendor/upstream request.
// =============================================================================

func TestHardening_A2_UnknownForwardTarget_Diagnosable5xx_NoSideEffects(t *testing.T) {
	var vendorHits atomic.Int32
	vendor := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		vendorHits.Add(1)
		w.WriteHeader(http.StatusOK)
	}))
	defer vendor.Close()

	router := &hardeningRouter{
		routeAction: &sdk.RouteAction{ForwardTo: "ghost-target"},
	}
	cfg := testConfig()
	cfg.Plugin = router
	// Allow-list permits the (never-dialed) vendor URL; no ForwardTargets at all.
	cfg.AllowList = map[string][]string{mustTargetHostPort(t, vendor.URL): {"/**"}}
	srv := mustNewServer(t, cfg)

	req := hardeningProxyRequest(t, vendor.URL+"/v1/foo", "any-vendor", "hardening-a2-trace")
	rec := httptest.NewRecorder()
	srv.Handler().ServeHTTP(rec, req)

	if rec.Code < 500 || rec.Code >= 600 {
		t.Fatalf("status = %d, want 5xx", rec.Code)
	}
	body := rec.Body.String()
	if !strings.Contains(body, "ghost-target") {
		t.Errorf("error body %q should diagnose the unconfigured target name", body)
	}
	if ct := rec.Header().Get("Content-Type"); !strings.Contains(ct, "application/json") {
		t.Errorf("Content-Type = %q, want application/json", ct)
	}
	if got := router.credCalls.Load(); got != 0 {
		t.Errorf("GetCredentials called %d time(s) after unknown route; want 0", got)
	}
	if got := vendorHits.Load(); got != 0 {
		t.Errorf("vendor upstream hit %d time(s); unknown route must not fall through", got)
	}
}

// =============================================================================
// A3: plugin timeout vs client departure produce distinct statuses and never
// call the upstream.
// =============================================================================

func TestHardening_A3_PluginTimeout_Returns504_NoUpstream(t *testing.T) {
	var upstreamHits atomic.Int32
	backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		upstreamHits.Add(1)
		w.WriteHeader(http.StatusOK)
	}))
	defer backend.Close()

	plugin := &mockPlugin{
		getCredentialsFn: func(ctx context.Context, _ sdk.TransactionContext, _ *http.Request) (*sdk.Credential, error) {
			select {
			case <-ctx.Done():
				return nil, ctx.Err()
			case <-time.After(5 * time.Second):
				return nil, errors.New("plugin should have timed out")
			}
		},
	}
	cfg := testConfig()
	cfg.Plugin = plugin
	cfg.PluginTimeout = 50 * time.Millisecond
	srv := mustNewServerForTarget(t, cfg, backend.URL)

	rec := httptest.NewRecorder()
	srv.Handler().ServeHTTP(rec, hardeningProxyRequest(t, backend.URL, "timeout-vendor", "hardening-a3-504"))

	if rec.Code != http.StatusGatewayTimeout {
		t.Fatalf("status = %d, want 504; body=%s", rec.Code, rec.Body.String())
	}
	if got := upstreamHits.Load(); got != 0 {
		t.Errorf("upstream called %d time(s) after plugin timeout; want 0", got)
	}
}

// TestHardening_A3_CanceledRequestContext_Returns499 drives the exact
// server-side condition of a disconnected client (the inbound request
// context is canceled) through the full handler chain with a recorder.
func TestHardening_A3_CanceledRequestContext_Returns499(t *testing.T) {
	var upstreamHits atomic.Int32
	backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		upstreamHits.Add(1)
		w.WriteHeader(http.StatusOK)
	}))
	defer backend.Close()

	plugin := &mockPlugin{
		getCredentialsFn: func(ctx context.Context, _ sdk.TransactionContext, _ *http.Request) (*sdk.Credential, error) {
			// The derived plugin context is already canceled because the
			// inbound request context was canceled before dispatch.
			<-ctx.Done()
			return nil, ctx.Err()
		},
	}
	cfg := testConfig()
	cfg.Plugin = plugin
	cfg.PluginTimeout = 5 * time.Second
	srv := mustNewServerForTarget(t, cfg, backend.URL)

	reqCtx, cancel := context.WithCancel(context.Background())
	cancel() // client has already left
	req := httptest.NewRequestWithContext(reqCtx, http.MethodPost, "/proxy", nil)
	req.Header.Set("X-Connect-Target-URL", backend.URL)
	req.Header.Set("X-Connect-Vendor-ID", "gone-vendor")
	req.Header.Set("Connect-Request-ID", "hardening-a3-499")

	rec := httptest.NewRecorder()
	srv.Handler().ServeHTTP(rec, req)

	if rec.Code != proxy.StatusClientClosedRequest {
		t.Fatalf("status = %d, want 499", rec.Code)
	}
	if rec.Body.Len() != 0 {
		t.Errorf("499 response must carry no body, got %q", rec.Body.String())
	}
	if got := upstreamHits.Load(); got != 0 {
		t.Errorf("upstream called %d time(s) after client disconnect; want 0", got)
	}
}

// TestHardening_A3_ClientCancelPrecedence_OverDeadline pins the race
// resolution: when the client is gone AND the plugin surfaces a deadline
// error, the outcome is 499 (client departed), not 504.
func TestHardening_A3_ClientCancelPrecedence_OverDeadline(t *testing.T) {
	plugin := &mockPlugin{
		getCredentialsFn: func(_ context.Context, _ sdk.TransactionContext, _ *http.Request) (*sdk.Credential, error) {
			// Synthetic: plugin reports timeout even though the request ctx
			// was canceled first (deadline/disconnect race).
			return nil, context.DeadlineExceeded
		},
	}
	cfg := testConfig()
	cfg.Plugin = plugin
	srv := mustNewServer(t, cfg)

	reqCtx, cancel := context.WithCancel(context.Background())
	cancel()
	req := httptest.NewRequestWithContext(reqCtx, http.MethodPost, "/proxy", nil)
	req.Header.Set("X-Connect-Target-URL", "https://example.com/v1")
	req.Header.Set("Connect-Request-ID", "hardening-a3-race")

	rec := httptest.NewRecorder()
	srv.Handler().ServeHTTP(rec, req)

	if rec.Code != proxy.StatusClientClosedRequest {
		t.Errorf("status = %d, want 499 (client-departure precedence)", rec.Code)
	}
}

// TestHardening_A3_ClientDisconnect_RealConnection_Returns499 exercises the
// real network path: a live server, a real client that cancels mid-plugin,
// and asserts the server records 499 and never dials the vendor.
func TestHardening_A3_ClientDisconnect_RealConnection_Returns499(t *testing.T) {
	getLogs := captureLogs(t)

	var upstreamHits atomic.Int32
	backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		upstreamHits.Add(1)
		w.WriteHeader(http.StatusOK)
	}))
	defer backend.Close()

	credStarted := make(chan struct{})
	router := &hardeningRouter{
		credStarted: credStarted,
		credFn: func(ctx context.Context, _ sdk.TransactionContext, _ *http.Request) (*sdk.Credential, error) {
			<-ctx.Done() // block until the client disconnect cancels the request context
			return nil, ctx.Err()
		},
	}
	cfg := testConfig()
	cfg.Addr = "127.0.0.1:0"
	cfg.Plugin = router
	cfg.PluginTimeout = 5 * time.Second // core timeout must not win the race
	srv := mustNewServerForTarget(t, cfg, backend.URL)
	errCh := startHardeningServer(t, srv)
	t.Cleanup(func() { srv.Shutdown(context.Background()) })

	reqCtx, cancel := context.WithCancel(context.Background())
	defer cancel()
	req, err := http.NewRequestWithContext(reqCtx, http.MethodPost, "http://"+srv.Addr()+"/proxy", nil)
	if err != nil {
		t.Fatalf("NewRequest: %v", err)
	}
	req.Header.Set("X-Connect-Target-URL", backend.URL)
	req.Header.Set("X-Connect-Vendor-ID", "real-disconnect")
	req.Header.Set("Connect-Request-ID", "hardening-a3-real-499")

	doErr := make(chan error, 1)
	go func() {
		resp, doErr2 := http.DefaultClient.Do(req)
		if resp != nil {
			_ = resp.Body.Close()
		}
		doErr <- doErr2
	}()

	select {
	case <-credStarted:
	case <-time.After(2 * time.Second):
		t.Fatal("plugin GetCredentials never started")
	}

	cancel() // client leaves mid-credential-fetch

	select {
	case err := <-doErr:
		if err == nil {
			t.Fatal("expected the client Do to fail after context cancel")
		}
	case <-time.After(5 * time.Second):
		t.Fatal("client Do did not return after cancellation")
	}

	// The server-side completion log must report 499 exactly once for this trace.
	out := waitForHardeningCompletion(t, getLogs, "hardening-a3-real-499", "499", 3*time.Second)
	if n := countHardeningLogLines(out, `"msg":"request completed"`, `"trace_id":"hardening-a3-real-499"`); n != 1 {
		t.Fatalf("expected exactly one 499 request-completed line for trace; logs:\n%s", out)
	}
	if !strings.Contains(out, `"status":499`) {
		t.Fatalf("expected a 499 request-completed log, got:\n%s", out)
	}
	if got := upstreamHits.Load(); got != 0 {
		t.Errorf("vendor upstream received %d request(s) after disconnect; want 0", got)
	}

	// Server must still be healthy enough to shut down cleanly.
	select {
	case err := <-errCh:
		t.Fatalf("Start returned unexpectedly before cleanup: %v", err)
	default:
	}
}

// =============================================================================
// A4: upstream unreachable -> 502 and exactly one "proxy error" log line.
// =============================================================================

func TestHardening_A4_UpstreamUnreachable_502_SingleProxyErrorLog(t *testing.T) {
	getLogs := captureLogs(t)

	closed := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {}))
	deadURL := closed.URL
	closed.Close() // guaranteed-closed port

	cfg := testConfig()
	cfg.AllowList = map[string][]string{mustTargetHostPort(t, deadURL): {"/**"}}
	srv := mustNewServer(t, cfg)

	rec := httptest.NewRecorder()
	srv.Handler().ServeHTTP(rec, hardeningProxyRequest(t, deadURL, "unreach-vendor", "hardening-a4-trace"))

	if rec.Code != http.StatusBadGateway {
		t.Fatalf("status = %d, want 502; body=%s", rec.Code, rec.Body.String())
	}
	out := getLogs()
	if n := countHardeningLogLines(out, `"msg":"proxy error"`); n != 1 {
		t.Errorf("proxy error log lines = %d, want exactly 1; logs:\n%s", n, out)
	}
	if n := countHardeningLogLines(out, `"msg":"request completed"`, `"trace_id":"hardening-a4-trace"`); n != 1 {
		t.Errorf("request-completed lines for trace = %d, want 1", n)
	}
	// The 502 error response itself must not echo any sensitive headers.
	for _, hdr := range []string{"Authorization", "Set-Cookie", "Cookie"} {
		if got := rec.Header().Get(hdr); got != "" {
			t.Errorf("error response carried sensitive header %s: %q", hdr, got)
		}
	}
}

// =============================================================================
// A8: plugin ModifyResponse failure is logged but the response chain still
// strips injected/reflected headers and applies core error normalization.
// =============================================================================

func TestHardening_A8_ModifyResponseError_StillStripsHeaders_AndNormalizes(t *testing.T) {
	getLogs := captureLogs(t)

	const injectedToken = "x-hardening-token-secret"
	backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		// Misbehaving upstream reflects both static and dynamic credentials.
		w.Header().Set("Authorization", "Bearer reflected-static-secret")
		w.Header().Set("Set-Cookie", "session=reflected-cookie")
		w.Header().Set("X-Hardening-Token", "reflected-dynamic-secret")
		w.Header().Set("Content-Type", "text/plain")
		w.WriteHeader(http.StatusInternalServerError)
		_, _ = io.WriteString(w, "panic: internal stack trace with details")
	}))
	defer backend.Close()

	plugin := &mockPlugin{
		getCredentialsFn: func(_ context.Context, _ sdk.TransactionContext, _ *http.Request) (*sdk.Credential, error) {
			return &sdk.Credential{
				Headers:   map[string]string{"X-Hardening-Token": injectedToken},
				ExpiresAt: time.Now().Add(time.Hour),
			}, nil
		},
		modifyResponseFn: func(_ context.Context, _ sdk.TransactionContext, _ *http.Response) (*sdk.ResponseAction, error) {
			return nil, errors.New("plugin response rewrite failed")
		},
	}
	cfg := testConfig()
	cfg.Plugin = plugin
	srv := mustNewServerForTarget(t, cfg, backend.URL)

	rec := httptest.NewRecorder()
	srv.Handler().ServeHTTP(rec, hardeningProxyRequest(t, backend.URL+"/api", "rewrite-fail-vendor", "hardening-a8-trace"))

	if rec.Code != http.StatusInternalServerError {
		t.Fatalf("status = %d, want 500 (upstream status preserved for normalization); body=%s", rec.Code, rec.Body.String())
	}
	for _, hdr := range []string{"Authorization", "Set-Cookie", "X-Hardening-Token"} {
		if got := rec.Header().Get(hdr); got != "" {
			t.Errorf("sensitive/injected header %s reached client: %q", hdr, got)
		}
	}
	body := rec.Body.String()
	if strings.Contains(body, "stack trace") || strings.Contains(body, "reflected") {
		t.Errorf("original upstream error body leaked through normalization: %q", body)
	}
	if !strings.Contains(body, "Upstream service error") {
		t.Errorf("expected normalized error envelope, got: %s", body)
	}
	if !strings.Contains(body, "hardening-a8-trace") {
		t.Errorf("normalized body should carry trace id, got: %s", body)
	}
	out := getLogs()
	if !strings.Contains(out, `"msg":"plugin ModifyResponse error"`) ||
		!strings.Contains(out, "plugin response rewrite failed") {
		t.Errorf("plugin ModifyResponse failure should be logged once; logs:\n%s", out)
	}
}

// =============================================================================
// A5: shutdown gate, drain within timeout, force-close past timeout, and
// exactly-once completion logging.
// =============================================================================

// TestHardening_A5_ShutdownGate_RejectsNewProxyRequests verifies that once
// Shutdown has started, new /proxy requests receive 503 while operational
// endpoints on the same server keep answering.
func TestHardening_A5_ShutdownGate_RejectsNewProxyRequests(t *testing.T) {
	getLogs := captureLogs(t)

	cfg := testConfig()
	cfg.Addr = "127.0.0.1:0"
	srv := mustNewServer(t, cfg)
	errCh := startHardeningServer(t, srv)

	// Drain an idle server immediately.
	srv.Shutdown(context.Background())
	select {
	case err := <-errCh:
		if err != nil {
			t.Fatalf("Start returned error after Shutdown: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("Start did not return after Shutdown")
	}
	if !srv.ShuttingDown() {
		t.Fatal("ShuttingDown() = false after Shutdown")
	}

	h := srv.Handler()

	// New proxy request after shutdown -> explicit 503.
	rec := httptest.NewRecorder()
	req := hardeningProxyRequest(t, "https://api.vendor.example/v1", "late-vendor", "hardening-a5-503")
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusServiceUnavailable {
		t.Errorf("post-shutdown /proxy status = %d, want 503; body=%s", rec.Code, rec.Body.String())
	}
	if !strings.Contains(rec.Body.String(), "shutting down") {
		t.Errorf("503 body should be diagnosable, got %q", rec.Body.String())
	}
	if n := countHardeningLogLines(getLogs(), `"msg":"request completed"`, `"trace_id":"hardening-a5-503"`); n != 1 {
		t.Errorf("completion log lines for rejected trace = %d, want 1", n)
	}

	// Operational health endpoint is not behind the proxy gate.
	healthRec := httptest.NewRecorder()
	h.ServeHTTP(healthRec, httptest.NewRequestWithContext(context.Background(), http.MethodGet, "/_ops/health", nil))
	if healthRec.Code != http.StatusOK {
		t.Errorf("health after shutdown = %d, want 200", healthRec.Code)
	}
}

// TestHardening_A5_DrainsInFlightWithinTimeout verifies an in-flight request
// that finishes inside the shutdown budget completes with its full response.
func TestHardening_A5_DrainsInFlightWithinTimeout(t *testing.T) {
	entered := make(chan struct{})
	var enterOnce sync.Once
	backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		enterOnce.Do(func() { close(entered) })
		select {
		case <-time.After(200 * time.Millisecond):
		case <-r.Context().Done():
		}
		w.WriteHeader(http.StatusOK)
		_, _ = io.WriteString(w, "drained-ok")
	}))
	defer backend.Close()

	cfg := testConfig()
	cfg.Addr = "127.0.0.1:0"
	srv := mustNewServerForTarget(t, cfg, backend.URL)
	startHardeningServer(t, srv)
	t.Cleanup(func() { srv.Shutdown(context.Background()) })

	type clientResult struct {
		status int
		body   string
		err    error
	}
	resultCh := make(chan clientResult, 1)
	go func() {
		req, _ := http.NewRequestWithContext(context.Background(), http.MethodGet,
			"http://"+srv.Addr()+"/proxy", nil)
		req.Header.Set("X-Connect-Target-URL", backend.URL)
		req.Header.Set("X-Connect-Vendor-ID", "drain-vendor")
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			resultCh <- clientResult{err: err}
			return
		}
		body, _ := io.ReadAll(resp.Body)
		_ = resp.Body.Close()
		resultCh <- clientResult{status: resp.StatusCode, body: string(body)}
	}()

	select {
	case <-entered:
	case <-time.After(2 * time.Second):
		t.Fatal("in-flight backend handler never started")
	}

	shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	start := time.Now()
	srv.Shutdown(shutdownCtx)
	elapsed := time.Since(start)
	if elapsed > 3*time.Second {
		t.Errorf("Shutdown took %v; expected the 200ms in-flight request to drain promptly", elapsed)
	}

	select {
	case res := <-resultCh:
		if res.err != nil {
			t.Fatalf("in-flight client request failed during drain: %v", res.err)
		}
		if res.status != http.StatusOK || res.body != "drained-ok" {
			t.Errorf("drained response = status %d body %q, want 200/drained-ok", res.status, res.body)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("in-flight request did not complete after Shutdown")
	}
}

// TestHardening_A5_ShutdownTimeout_ForceCloses_OneCompletionLog verifies the
// hard stop: a request stuck past the shutdown budget is force-closed, the
// client sees the connection torn down, and the request is logged exactly
// once.
func TestHardening_A5_ShutdownTimeout_ForceCloses_OneCompletionLog(t *testing.T) {
	getLogs := captureLogs(t)

	entered := make(chan struct{})
	var enterOnce sync.Once
	backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		enterOnce.Do(func() { close(entered) })
		// Hang until the proxy cancels the upstream context (force-close
		// propagates cancellation) or the test's outer safety timer.
		select {
		case <-r.Context().Done():
		case <-time.After(5 * time.Second):
		}
		w.WriteHeader(http.StatusOK)
	}))
	defer backend.Close()

	cfg := testConfig()
	cfg.Addr = "127.0.0.1:0"
	cfg.ReadTimeout = 10 * time.Second // transport header timeout must not preempt the shutdown test
	srv := mustNewServerForTarget(t, cfg, backend.URL)
	errCh := startHardeningServer(t, srv)

	doErr := make(chan error, 1)
	go func() {
		req, _ := http.NewRequestWithContext(context.Background(), http.MethodGet,
			"http://"+srv.Addr()+"/proxy", nil)
		req.Header.Set("X-Connect-Target-URL", backend.URL)
		req.Header.Set("X-Connect-Vendor-ID", "force-close-vendor")
		req.Header.Set("Connect-Request-ID", "hardening-a5-force-trace")
		resp, err := http.DefaultClient.Do(req)
		if resp != nil {
			_ = resp.Body.Close()
		}
		doErr <- err
	}()

	select {
	case <-entered:
	case <-time.After(2 * time.Second):
		t.Fatal("hung backend handler never started")
	}

	shutdownCtx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
	defer cancel()
	start := time.Now()
	srv.Shutdown(shutdownCtx)
	elapsed := time.Since(start)
	if elapsed > 2*time.Second {
		t.Errorf("Shutdown did not return promptly after the drain budget: %v", elapsed)
	}
	if !strings.Contains(getLogs(), `"msg":"shutdown drain exceeded timeout, forcing close"`) {
		t.Error("expected the force-close log line after drain timeout")
	}

	// The client connection must be torn down by the forced Close.
	select {
	case err := <-doErr:
		if err == nil {
			t.Error("expected the in-flight client request to fail after force close")
		}
	case <-time.After(5 * time.Second):
		t.Fatal("client request remained blocked after force close")
	}

	// The server-side completion log for the forced request must appear
	// exactly once (no duplicate request completed lines). Wait for the
	// completion line itself — the "proxy error" domain line carries the same
	// trace and appears earlier.
	out := waitForHardeningCompletion(t, getLogs, "hardening-a5-force-trace", "", 5*time.Second)
	if n := countHardeningLogLines(out, `"msg":"request completed"`, `"trace_id":"hardening-a5-force-trace"`); n != 1 {
		t.Errorf("request-completed lines for forced trace = %d, want exactly 1; logs:\n%s", n, out)
	}

	// Start must have returned after the server was closed.
	select {
	case err := <-errCh:
		if err != nil {
			t.Errorf("Start returned error after forced shutdown: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("Start did not return after forced shutdown")
	}
}

// TestHardening_A5_ShutdownDuringCredentialFetch_ForceCloses covers the I2
// interaction: shutdown budget expires while a credential plugin is still
// blocked, Close() tears down the client connection, cancellation reaches the
// plugin, and the request finishes with a single 499 completion log — no
// duplicate log, no upstream call.
func TestHardening_A5_ShutdownDuringCredentialFetch_ForceCloses_OneCompletionLog(t *testing.T) {
	getLogs := captureLogs(t)

	var upstreamHits atomic.Int32
	backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		upstreamHits.Add(1)
		w.WriteHeader(http.StatusOK)
	}))
	defer backend.Close()

	credStarted := make(chan struct{})
	router := &hardeningRouter{
		credStarted: credStarted,
		credFn: func(ctx context.Context, _ sdk.TransactionContext, _ *http.Request) (*sdk.Credential, error) {
			<-ctx.Done() // blocked in credential fetch until shutdown/close cancels it
			return nil, ctx.Err()
		},
	}
	cfg := testConfig()
	cfg.Addr = "127.0.0.1:0"
	cfg.Plugin = router
	cfg.PluginTimeout = 30 * time.Second // must not fire before the shutdown budget
	srv := mustNewServerForTarget(t, cfg, backend.URL)
	errCh := startHardeningServer(t, srv)

	doErr := make(chan error, 1)
	go func() {
		req, _ := http.NewRequestWithContext(context.Background(), http.MethodPost,
			"http://"+srv.Addr()+"/proxy", nil)
		req.Header.Set("X-Connect-Target-URL", backend.URL)
		req.Header.Set("X-Connect-Vendor-ID", "shutdown-cred-vendor")
		req.Header.Set("Connect-Request-ID", "hardening-a5-cred-force-trace")
		resp, err := http.DefaultClient.Do(req)
		if resp != nil {
			_ = resp.Body.Close()
		}
		doErr <- err
	}()

	select {
	case <-credStarted:
	case <-time.After(2 * time.Second):
		t.Fatal("credential plugin never started")
	}

	shutdownCtx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
	defer cancel()
	start := time.Now()
	srv.Shutdown(shutdownCtx)
	if elapsed := time.Since(start); elapsed > 2*time.Second {
		t.Errorf("Shutdown took %v; expected prompt timeout+force-close", elapsed)
	}

	select {
	case err := <-doErr:
		if err == nil {
			t.Error("expected the client request to fail when the connection was force-closed")
		}
	case <-time.After(5 * time.Second):
		t.Fatal("client request remained blocked after forced shutdown")
	}

	out := waitForHardeningCompletion(t, getLogs, "hardening-a5-cred-force-trace", "499", 5*time.Second)
	if n := countHardeningLogLines(out, `"msg":"request completed"`, `"trace_id":"hardening-a5-cred-force-trace"`); n != 1 {
		t.Errorf("request-completed lines for shutdown-during-cred trace = %d, want 1; logs:\n%s", n, out)
	}
	if got := upstreamHits.Load(); got != 0 {
		t.Errorf("upstream called %d time(s) during shutdown/credential failure; want 0", got)
	}

	select {
	case err := <-errCh:
		if err != nil {
			t.Errorf("Start returned error after forced shutdown: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("Start did not return after forced shutdown")
	}
}

// =============================================================================
// A7: route and credential branches remain mutually exclusive under
// concurrent mixed traffic.
// =============================================================================

func TestHardening_A7_ConcurrentRoutesAndCredentials_NoCrossBranch(t *testing.T) {
	const routedN = 12
	const credentialN = 12

	var (
		fwdHits     atomic.Int32
		vendorHits  atomic.Int32
		fwdCtxLeaks atomic.Int32
	)
	fwdTarget := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		fwdHits.Add(1)
		for _, suffix := range chaperoneCtx.HeaderSuffixes() {
			if r.Header.Get("X-Connect"+suffix) != "" {
				fwdCtxLeaks.Add(1)
				return
			}
		}
		w.WriteHeader(http.StatusOK)
	}))
	defer fwdTarget.Close()

	vendorBackend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		vendorHits.Add(1)
		if r.Header.Get("Authorization") != "Bearer concurrency-token" {
			t.Errorf("vendor request missing injected credential: %q", r.Header.Get("Authorization"))
		}
		w.WriteHeader(http.StatusOK)
	}))
	defer vendorBackend.Close()

	router := &hardeningRouter{
		routeVendor: "route-me",
		routeTarget: "fwd",
		credFn: func(_ context.Context, _ sdk.TransactionContext, _ *http.Request) (*sdk.Credential, error) {
			return &sdk.Credential{
				Headers:   map[string]string{"Authorization": "Bearer concurrency-token"},
				ExpiresAt: time.Now().Add(time.Hour),
			}, nil
		},
	}
	cfg := testConfig()
	cfg.Plugin = router
	cfg.AllowList = map[string][]string{
		"api.vendor.example":                     {"/**"}, // original Target-URL for routed requests (never dialed)
		mustTargetHostPort(t, fwdTarget.URL):     {"/**"},
		mustTargetHostPort(t, vendorBackend.URL): {"/**"},
	}
	cfg.ForwardTargets = map[string]config.ForwardTargetConfig{
		"fwd": {URL: fwdTarget.URL, Auth: config.ForwardTargetAuthConfig{Type: config.ForwardAuthNone}},
	}
	srv := mustNewServer(t, cfg)
	handler := srv.Handler()

	var wg sync.WaitGroup
	errCh := make(chan error, 40)
	serve := func(vendorID, targetURL, traceID string) {
		defer wg.Done()
		req := hardeningProxyRequest(t, targetURL, vendorID, traceID)
		rec := httptest.NewRecorder()
		handler.ServeHTTP(rec, req)
		if rec.Code != http.StatusOK {
			errCh <- fmt.Errorf("%s: status %d body %s", traceID, rec.Code, rec.Body.String())
		}
	}

	wg.Add(routedN + credentialN)
	for i := 0; i < routedN; i++ {
		go serve("route-me", "https://api.vendor.example/v1", "a7-route-"+itoaHardening(i))
	}
	for i := 0; i < credentialN; i++ {
		go serve("plain-vendor", vendorBackend.URL, "a7-cred-"+itoaHardening(i))
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		if err != nil {
			t.Error(err)
		}
	}

	if got := fwdHits.Load(); got != routedN {
		t.Errorf("forward target hits = %d, want %d", got, routedN)
	}
	if got := vendorHits.Load(); got != credentialN {
		t.Errorf("vendor backend hits = %d, want %d", got, credentialN)
	}
	if got := router.credCalls.Load(); got != credentialN {
		t.Errorf("GetCredentials calls = %d, want %d (only credential branch)", got, credentialN)
	}
	if got := router.routeCalls.Load(); got != routedN+credentialN {
		t.Errorf("RouteRequest calls = %d, want %d (every request is judged)", got, routedN+credentialN)
	}
	if got := fwdCtxLeaks.Load(); got != 0 {
		t.Errorf("forward target observed context-header leaks on %d request(s)", got)
	}
}

// =============================================================================
// A6: baseline endpoints and allow-list denial remain unchanged.
// =============================================================================

func TestHardening_A6_HealthVersionAndAllowList_Unchanged(t *testing.T) {
	cfg := testConfig()
	cfg.Version = "hardening-baseline-v1"
	srv := mustNewServer(t, cfg)
	h := srv.Handler()

	healthRec := httptest.NewRecorder()
	h.ServeHTTP(healthRec, httptest.NewRequestWithContext(context.Background(), http.MethodGet, "/_ops/health", nil))
	if healthRec.Code != http.StatusOK {
		t.Errorf("health status = %d, want 200", healthRec.Code)
	}
	if body := healthRec.Body.String(); !strings.Contains(body, `"status": "alive"`) {
		t.Errorf("health body = %q, want alive envelope", body)
	}

	versionRec := httptest.NewRecorder()
	h.ServeHTTP(versionRec, httptest.NewRequestWithContext(context.Background(), http.MethodGet, "/_ops/version", nil))
	if versionRec.Code != http.StatusOK {
		t.Errorf("version status = %d, want 200", versionRec.Code)
	}
	if body := versionRec.Body.String(); !strings.Contains(body, "hardening-baseline-v1") {
		t.Errorf("version body = %q, want configured version", body)
	}

	// Allow-list denial is still a 403 JSON envelope before the handler runs.
	denyCfg := testConfig()
	denyCfg.AllowList = map[string][]string{"allowed.example": {"/**"}}
	denySrv := mustNewServer(t, denyCfg)
	denyReq := httptest.NewRequestWithContext(context.Background(), http.MethodPost, "/proxy", nil)
	denyReq.Header.Set("X-Connect-Target-URL", "https://denied.example.com/secret")
	denyRec := httptest.NewRecorder()
	denySrv.Handler().ServeHTTP(denyRec, denyReq)
	if denyRec.Code != http.StatusForbidden {
		t.Errorf("allow-list denial status = %d, want 403", denyRec.Code)
	}
	if body := denyRec.Body.String(); !strings.Contains(body, "host not allowed") {
		t.Errorf("denial body = %q, want host-not-allowed envelope", body)
	}
}

// itoaHardening is a tiny integer-to-string helper avoiding a strconv import
// in the test's hot closure setup.
func itoaHardening(n int) string {
	if n == 0 {
		return "0"
	}
	var buf [20]byte
	i := len(buf)
	for n > 0 {
		i--
		buf[i] = byte('0' + n%10)
		n /= 10
	}
	return string(buf[i:])
}
