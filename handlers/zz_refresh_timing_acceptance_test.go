package handlers

// zz_refresh_timing_acceptance_test.go is the unified timing acceptance
// suite for the refresh-rotation boundary rework (task 62543, A1–A8).
// Every scenario drives the REAL handlers.Token HTTP entry point with
// real (MemoryStore / miniredis Redis) shared storage and, where the
// cancellation contract is involved, a real httptest server plus a
// cancelable client. Names carry the zzUT prefix so they cannot collide
// with the benchmark's injected suite or existing helpers.

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/google/uuid"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"go.uber.org/zap"

	"github.com/babs/mcp-auth-proxy/metrics"
	"github.com/babs/mcp-auth-proxy/replay"
	"github.com/babs/mcp-auth-proxy/token"
)

// zzUTForm builds the refresh-grant form for a token.
func zzUTForm(encClientID, refreshToken string) url.Values {
	return url.Values{
		"grant_type":    {"refresh_token"},
		"refresh_token": {refreshToken},
		"client_id":     {encClientID},
	}
}

// zzUTPostRecorder invokes the handler through httptest, returning the
// recorder (the same in-process HTTP boundary the repo's other tests
// use).
func zzUTPostRecorder(t *testing.T, h http.HandlerFunc, encClientID, rt string) *httptest.ResponseRecorder {
	t.Helper()
	req := httptest.NewRequestWithContext(context.Background(), http.MethodPost, "/token", strings.NewReader(zzUTForm(encClientID, rt).Encode()))
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	rr := httptest.NewRecorder()
	h(rr, req)
	return rr
}

// zzUTDecodeTokens decodes a token-response body without a recorder.
func zzUTDecodeTokens(t *testing.T, body string) (accessToken, refreshToken string, expiresIn int) {
	t.Helper()
	var tr struct {
		AccessToken  string `json:"access_token"`
		RefreshToken string `json:"refresh_token"`
		ExpiresIn    int    `json:"expires_in"`
	}
	if err := json.Unmarshal([]byte(body), &tr); err != nil {
		t.Fatalf("decode token response: %v (%s)", err, body)
	}
	return tr.AccessToken, tr.RefreshToken, tr.ExpiresIn
}

// zzUTSealRefresh mints a refresh with an explicit expiry so TTL
// boundaries can be driven without waiting days.
func zzUTSealRefresh(t *testing.T, tm *token.Manager, clientUUID, familyID string, expiresAt time.Time, idpRT string) (string, sealedRefresh) {
	t.Helper()
	now := time.Now()
	sr := sealedRefresh{
		TokenID:         uuid.NewString(),
		FamilyID:        familyID,
		Subject:         "user-sub",
		Email:           "user@example.com",
		Groups:          []string{"staff"},
		ClientID:        clientUUID,
		Typ:             token.PurposeRefresh,
		Audience:        testBaseURL,
		IssuedAt:        now,
		FamilyIssuedAt:  now,
		ExpiresAt:       expiresAt,
		IdPRefreshToken: idpRT,
	}
	tok, err := tm.SealJSON(sr, token.PurposeRefresh)
	if err != nil {
		t.Fatalf("SealJSON: %v", err)
	}
	return tok, sr
}

func zzUTTokenHandler(t *testing.T, tm *token.Manager, store replay.Store, grace time.Duration, fwd *refreshFixture) http.HandlerFunc {
	t.Helper()
	cfg := TokenConfig{RefreshRaceGrace: grace}
	if fwd != nil {
		cfg.ForwardIdPToken = true
		cfg.IdPRefresher = fwd.idp.refresher()
		cfg.VerifyIDToken = fakeVerifyIDToken
	}
	return Token(tm, zap.NewNop(), testBaseURL, time.Time{}, store, cfg)
}

// A1: two truly concurrent submissions of the same refresh inside the
// competition window resolve to exactly one 200 and one 429 with
// Retry-After; the family stays usable and the NEW token refreshes.
func TestZZUTA1_ConcurrentPairOneWinner(t *testing.T) {
	tm := newTestTokenManager(t)
	store := replay.NewMemoryStore()
	defer store.Close()
	encClientID, internalID := registerClient(t, tm, []string{"https://app.example.com/callback"})
	familyID := uuid.NewString()
	rt, _ := zzUTSealRefresh(t, tm, internalID, familyID, time.Now().Add(7*24*time.Hour), "")

	h := zzUTTokenHandler(t, tm, store, 5*time.Second, nil)

	raceBefore := testutil.ToFloat64(metrics.AccessDenied.WithLabelValues("refresh_concurrent_submit"))
	revokedBefore := testutil.ToFloat64(metrics.AccessDenied.WithLabelValues("refresh_family_revoked"))
	reuseBefore := testutil.ToFloat64(metrics.ReplayDetected.WithLabelValues("refresh"))
	issuedBefore := testutil.ToFloat64(metrics.TokensIssued.WithLabelValues("refresh_token"))

	type result struct {
		code int
		ra   string
		body string
	}
	results := make([]result, 2)
	var wg sync.WaitGroup
	start := make(chan struct{})
	for i := range 2 {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			<-start
			rr := zzUTPostRecorder(t, h, encClientID, rt)
			results[i] = result{code: rr.Code, ra: rr.Header().Get("Retry-After"), body: rr.Body.String()}
		}(i)
	}
	close(start)
	wg.Wait()

	var okCount, raceCount int
	var raceRA, winnerBody string
	for _, r := range results {
		switch r.code {
		case http.StatusOK:
			okCount++
			winnerBody = r.body
		case http.StatusTooManyRequests:
			raceCount++
			raceRA = r.ra
			var oe OAuthError
			if err := json.Unmarshal([]byte(r.body), &oe); err != nil {
				t.Fatalf("decode 429 body: %v (%s)", err, r.body)
			}
			if oe.ErrorCode != codeRefreshConcurrent {
				t.Fatalf("429 error_code = %q, want %s", oe.ErrorCode, codeRefreshConcurrent)
			}
		default:
			t.Fatalf("unexpected status %d: %s", r.code, r.body)
		}
	}
	if okCount != 1 || raceCount != 1 {
		t.Fatalf("concurrent pair: ok=%d race=%d, want exactly one 200 and one 429 (results=%+v)", okCount, raceCount, results)
	}
	if raceRA != "5" {
		t.Errorf("racing Retry-After = %q, want the configured grace seconds %q (window/header must share one bound)", raceRA, "5")
	}

	if got := testutil.ToFloat64(metrics.AccessDenied.WithLabelValues("refresh_concurrent_submit")) - raceBefore; got != 1 {
		t.Errorf("refresh_concurrent_submit delta = %v, want 1", got)
	}
	if got := testutil.ToFloat64(metrics.AccessDenied.WithLabelValues("refresh_family_revoked")) - revokedBefore; got != 0 {
		t.Errorf("refresh_family_revoked delta = %v, want 0", got)
	}
	if got := testutil.ToFloat64(metrics.ReplayDetected.WithLabelValues("refresh")) - reuseBefore; got != 0 {
		t.Errorf("ReplayDetected{refresh} delta = %v, want 0", got)
	}
	if got := testutil.ToFloat64(metrics.TokensIssued.WithLabelValues("refresh_token")) - issuedBefore; got != 1 {
		t.Errorf("TokensIssued{refresh_token} delta = %v, want exactly 1 winner issuance", got)
	}

	// The winner's NEW token must refresh successfully — the family is
	// alive and the rotation lineage is intact.
	_, newRT, _ := zzUTDecodeTokens(t, winnerBody)
	if newRT == "" {
		t.Fatal("winner 200 body carried no refresh_token")
	}
	again := zzUTPostRecorder(t, h, encClientID, newRT)
	if again.Code != http.StatusOK {
		t.Fatalf("refresh with the winner's new token: %d %s, want 200", again.Code, again.Body.String())
	}
}

// A2: a duplicate past the competition window is reuse: 400
// refresh_reuse_detected and the whole family — including the rotated
// sibling — is refused afterwards.
func TestZZUTA2_OutOfWindowRevokesFamily(t *testing.T) {
	tm := newTestTokenManager(t)
	store := replay.NewMemoryStore()
	defer store.Close()
	encClientID, internalID := registerClient(t, tm, []string{"https://app.example.com/callback"})
	familyID := uuid.NewString()
	rt, _ := zzUTSealRefresh(t, tm, internalID, familyID, time.Now().Add(7*24*time.Hour), "")

	const grace = 120 * time.Millisecond
	h := zzUTTokenHandler(t, tm, store, grace, nil)

	first := zzUTPostRecorder(t, h, encClientID, rt)
	if first.Code != http.StatusOK {
		t.Fatalf("first rotation: %d %s", first.Code, first.Body.String())
	}
	_, newRT, _ := decodeTokenResponse(t, first)

	reuseBefore := testutil.ToFloat64(metrics.ReplayDetected.WithLabelValues("refresh"))

	// Wait strictly past the grace boundary with a generous margin for
	// slow CI / -race scheduling.
	time.Sleep(grace + 250*time.Millisecond)

	replayRR := zzUTPostRecorder(t, h, encClientID, rt)
	if replayRR.Code != http.StatusBadRequest {
		t.Fatalf("post-window replay: want 400, got %d: %s", replayRR.Code, replayRR.Body.String())
	}
	var oe OAuthError
	if err := json.Unmarshal(replayRR.Body.Bytes(), &oe); err != nil {
		t.Fatalf("decode: %v", err)
	}
	if oe.Error != "invalid_grant" || oe.ErrorCode != codeRefreshReuse {
		t.Fatalf("post-window replay: want invalid_grant/%s, got %+v", codeRefreshReuse, oe)
	}
	if ra := replayRR.Header().Get("Retry-After"); ra != "" {
		t.Errorf("reuse rejection must not carry a retryable Retry-After, got %q", ra)
	}
	if got := testutil.ToFloat64(metrics.ReplayDetected.WithLabelValues("refresh")) - reuseBefore; got != 1 {
		t.Errorf("ReplayDetected{refresh} delta = %v, want 1", got)
	}

	// The rotated sibling belongs to the same family: the atomic marker
	// must refuse it too.
	sibling := zzUTPostRecorder(t, h, encClientID, newRT)
	if sibling.Code != http.StatusBadRequest {
		t.Fatalf("sibling after family revoke: want 400, got %d: %s", sibling.Code, sibling.Body.String())
	}
	var sibErr OAuthError
	_ = json.Unmarshal(sibling.Body.Bytes(), &sibErr)
	if sibErr.ErrorCode != codeRefreshFamilyRevoked {
		t.Errorf("sibling error_code = %q, want %s (body %s)", sibErr.ErrorCode, codeRefreshFamilyRevoked, sibling.Body.String())
	}
}

// A3: IdP transient unavailable releases the occupation; the same
// token retries to 200 and no replay metric moves. Runs with a NONZERO
// grace to prove the released retry is a fresh claim, not a race.
func TestZZUTA3_IdpOutageReleaseRetry(t *testing.T) {
	f := newRefreshFixture(t)
	f.idp.fail(http.StatusServiceUnavailable, "server_error")
	h := zzUTTokenHandler(t, f.tm, f.store, 2*time.Second, f)

	rt, sr := sealForwardingRefresh(t, f.tm, f.clientUUID, "rt-2", time.Now())
	claimKey := replay.NamespacedKey("refresh", sr.TokenID)

	reuseBefore := testutil.ToFloat64(metrics.ReplayDetected.WithLabelValues("refresh"))
	unavailBefore := testutil.ToFloat64(metrics.IdPRefresh.WithLabelValues("unavailable"))

	first := zzUTPostRecorder(t, h, f.encClientID, rt)
	if first.Code != http.StatusServiceUnavailable {
		t.Fatalf("outage first hit: want 503, got %d: %s", first.Code, first.Body.String())
	}
	var oe OAuthError
	_ = json.Unmarshal(first.Body.Bytes(), &oe)
	if oe.Error != "temporarily_unavailable" || oe.ErrorCode != codeIdPRefreshUnavailable {
		t.Fatalf("outage response = %+v, want temporarily_unavailable/%s", oe, codeIdPRefreshUnavailable)
	}
	if first.Header().Get("Retry-After") == "" {
		t.Error("503 must carry Retry-After")
	}
	if got := testutil.ToFloat64(metrics.IdPRefresh.WithLabelValues("unavailable")) - unavailBefore; got != 1 {
		t.Errorf("IdPRefresh{unavailable} delta = %v, want 1", got)
	}
	if exists, err := f.store.Exists(context.Background(), claimKey); err != nil || exists {
		t.Fatalf("claim after transient failure: exists=%v err=%v, want released", exists, err)
	}

	// IdP recovers; the SAME token must succeed.
	f.idp.respond.Store(idpAnswer("at-2", "rt-3", "", 3600))
	retry := zzUTPostRecorder(t, h, f.encClientID, rt)
	if retry.Code != http.StatusOK {
		t.Fatalf("same-token retry after outage: %d %s, want 200", retry.Code, retry.Body.String())
	}
	if got := testutil.ToFloat64(metrics.ReplayDetected.WithLabelValues("refresh")) - reuseBefore; got != 0 {
		t.Errorf("ReplayDetected{refresh} delta = %v across outage+retry, want 0", got)
	}
	if n := f.idp.calls.Load(); n != 2 {
		t.Errorf("IdP calls = %d, want 2 (failed attempt + recovered retry)", n)
	}
}

// A4: an explicit IdP rejection (and an unusable-token failure) leaves
// the token spent. An immediate retry is a definitive 400 even when the
// operator configured a wide race window — it must not be answered with
// the retryable 429 racing branch.
func TestZZUTA4_TerminalRejectionStaysSpent(t *testing.T) {
	cases := []struct {
		name   string
		answer func(f *refreshFixture)
		code   string
	}{
		{
			name:   "rejected_with_grace",
			answer: func(f *refreshFixture) { f.idp.fail(http.StatusBadRequest, "invalid_grant") },
			code:   codeIdPRefreshRejected,
		},
		{
			name:   "failed_unusable_with_grace",
			answer: func(f *refreshFixture) { f.idp.fail(http.StatusBadRequest, "invalid_request") },
			code:   codeIdPRefreshFailed,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			f := newRefreshFixture(t)
			tc.answer(f)
			// Production-like nonzero grace: the pollution this rework
			// removes is a terminal retry being misread as a race.
			h := zzUTTokenHandler(t, f.tm, f.store, 5*time.Second, f)
			rt, _ := sealForwardingRefresh(t, f.tm, f.clientUUID, "rt-2", time.Now())

			first := zzUTPostRecorder(t, h, f.encClientID, rt)
			if first.Code != http.StatusBadRequest {
				t.Fatalf("first: want 400, got %d: %s", first.Code, first.Body.String())
			}
			var firstErr OAuthError
			_ = json.Unmarshal(first.Body.Bytes(), &firstErr)
			if firstErr.ErrorCode != tc.code {
				t.Fatalf("first error_code = %q, want %s", firstErr.ErrorCode, tc.code)
			}

			second := zzUTPostRecorder(t, h, f.encClientID, rt)
			if second.Code != http.StatusBadRequest {
				t.Fatalf("terminal retry: want 400 invalid_grant, got %d (%s) — a retryable 429/503 means terminal state leaked into the race branch",
					second.Code, second.Body.String())
			}
			var secondErr OAuthError
			if err := json.Unmarshal(second.Body.Bytes(), &secondErr); err != nil {
				t.Fatalf("decode second: %v", err)
			}
			if secondErr.Error != "invalid_grant" {
				t.Errorf("second error = %q, want invalid_grant", secondErr.Error)
			}
			if second.Header().Get("Retry-After") != "" {
				t.Errorf("terminal retry must not carry Retry-After, got %q", second.Header().Get("Retry-After"))
			}
			// The second hit is intercepted by the replay guard and never
			// reaches the IdP: the terminal claim forced strict reuse.
			if n := f.idp.calls.Load(); n != 1 {
				t.Errorf("IdP calls = %d, want 1 (terminal retry must be stopped by the claim guard)", n)
			}
		})
	}

	// Strict wiring (grace=0), as the existing forwarding fixtures use:
	// both attempts are 400 and the second is the reuse decision.
	t.Run("strict_grace_zero", func(t *testing.T) {
		f := newRefreshFixture(t)
		f.idp.fail(http.StatusBadRequest, "interaction_required")
		h := f.handler(zap.NewNop(), nil)
		rt, _ := sealForwardingRefresh(t, f.tm, f.clientUUID, "rt-2", time.Now())
		if rr := postRefreshGrant(t, h, f.encClientID, rt); rr.Code != http.StatusBadRequest {
			t.Fatalf("first: %d %s", rr.Code, rr.Body.String())
		}
		second := postRefreshGrant(t, h, f.encClientID, rt)
		if second.Code != http.StatusBadRequest {
			t.Fatalf("second strict retry: want 400, got %d: %s", second.Code, second.Body.String())
		}
		var oe OAuthError
		_ = json.Unmarshal(second.Body.Bytes(), &oe)
		if oe.Error != "invalid_grant" || oe.ErrorCode != codeRefreshReuse {
			t.Errorf("second = %+v, want invalid_grant/%s", oe, codeRefreshReuse)
		}
	})
}

// A5: the client disconnects while the IdP leg is failing; the detached
// release still completes (observable via the store), and a later retry
// with the same token succeeds. Drives a real httptest server and a
// cancelable client request.
func TestZZUTA5_DisconnectDuringOutageStillReleases(t *testing.T) {
	f := newRefreshFixture(t)
	var releaseIDP sync.Once
	idpBlock := make(chan struct{})
	t.Cleanup(func() { releaseIDP.Do(func() { close(idpBlock) }) })
	f.idp.respond.Store(func(w http.ResponseWriter) {
		// Hold the IdP answer until the test has canceled the client
		// connection, so the proxy's IdP call is genuinely in flight.
		select {
		case <-idpBlock:
		case <-time.After(5 * time.Second):
		}
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusServiceUnavailable)
		_ = json.NewEncoder(w).Encode(map[string]string{"error": "server_error"})
	})

	h := zzUTTokenHandler(t, f.tm, f.store, 2*time.Second, f)
	srv := httptest.NewServer(h)
	t.Cleanup(srv.Close)

	rt, sr := sealForwardingRefresh(t, f.tm, f.clientUUID, "rt-2", time.Now())
	claimKey := replay.NamespacedKey("refresh", sr.TokenID)

	ctx, cancel := context.WithCancel(context.Background())
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, srv.URL+"/token",
		strings.NewReader(zzUTForm(f.encClientID, rt).Encode()))
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")

	done := make(chan error, 1)
	go func() {
		resp, derr := http.DefaultClient.Do(req)
		if resp != nil {
			_, _ = io.Copy(io.Discard, resp.Body)
			_ = resp.Body.Close()
		}
		done <- derr
	}()

	// Wait until the proxy has reached the IdP.
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) && f.idp.calls.Load() == 0 {
		time.Sleep(5 * time.Millisecond)
	}
	if f.idp.calls.Load() == 0 {
		t.Fatal("IdP was never called")
	}

	// Client hangs up; then let the blocked IdP answer finish.
	cancel()
	releaseIDP.Do(func() { close(idpBlock) })
	select {
	case err := <-done:
		if err == nil {
			t.Fatal("canceled client request unexpectedly succeeded")
		}
	case <-time.After(2 * time.Second):
		t.Fatal("canceled client request did not return")
	}

	// The release is detached from the request context and runs in the
	// proxy handler goroutine; poll the shared store for the claim going
	// away rather than assuming ordering.
	deadline = time.Now().Add(2 * time.Second)
	released := false
	for time.Now().Before(deadline) {
		exists, exErr := f.store.Exists(context.Background(), claimKey)
		if exErr == nil && !exists {
			released = true
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if !released {
		exists, _ := f.store.Exists(context.Background(), claimKey)
		t.Fatalf("claim %s still present after client disconnect (exists=%v); release must be cancellation-independent", claimKey, exists)
	}

	// IdP recovers; same token through the real server now succeeds.
	f.idp.respond.Store(idpAnswer("at-2", "rt-3", "", 3600))
	status, respBody := zzUTPostURL(t, srv.URL, f.encClientID, rt)
	if status != http.StatusOK {
		t.Fatalf("retry after disconnect-release: status %d body %s, want 200", status, respBody)
	}
}

// zzUTPostURL performs a refresh POST against a real base URL and returns
// status + body.
func zzUTPostURL(t *testing.T, baseURL, encClientID, rt string) (int, string) {
	t.Helper()
	resp, err := http.Post(baseURL+"/token", "application/x-www-form-urlencoded",
		strings.NewReader(zzUTForm(encClientID, rt).Encode()))
	if err != nil {
		t.Fatalf("POST %s/token: %v", baseURL, err)
	}
	defer resp.Body.Close()
	raw, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatalf("read response: %v", err)
	}
	return resp.StatusCode, string(raw)
}

// A6: two proxy instances sharing one Redis (two RedisStore clients to
// the same miniredis, same signing manager) processing the same refresh
// concurrently: exactly one 200, the other 429, family marker absent,
// and the winning new token still refreshes.
func TestZZUTA6_TwoSharedRedisInstancesOneWinner(t *testing.T) {
	mr, err := miniredis.Run()
	if err != nil {
		t.Fatalf("miniredis: %v", err)
	}
	defer mr.Close()

	const prefix = "zzut6:"
	s1, err := replay.NewRedisStore("redis://"+mr.Addr(), prefix)
	if err != nil {
		t.Fatalf("store1: %v", err)
	}
	defer s1.Close()
	s2, err := replay.NewRedisStore("redis://"+mr.Addr(), prefix)
	if err != nil {
		t.Fatalf("store2: %v", err)
	}
	defer s2.Close()

	tm := newTestTokenManager(t)
	encClientID, internalID := registerClient(t, tm, []string{"https://app.example.com/callback"})
	familyID := uuid.NewString()
	rt, _ := zzUTSealRefresh(t, tm, internalID, familyID, time.Now().Add(7*24*time.Hour), "")

	h1 := Token(tm, zap.NewNop(), testBaseURL, time.Time{}, s1, TokenConfig{RefreshRaceGrace: 5 * time.Second})
	h2 := Token(tm, zap.NewNop(), testBaseURL, time.Time{}, s2, TokenConfig{RefreshRaceGrace: 5 * time.Second})

	type out struct {
		code int
		ra   string
		body string
	}
	outs := make([]out, 2)
	var wg sync.WaitGroup
	start := make(chan struct{})
	launch := func(i int, h http.HandlerFunc) {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			rr := zzUTPostRecorder(t, h, encClientID, rt)
			outs[i] = out{code: rr.Code, ra: rr.Header().Get("Retry-After"), body: rr.Body.String()}
		}()
	}
	launch(0, h1)
	launch(1, h2)
	close(start)
	wg.Wait()

	var okBody, raceRA string
	oks, races := 0, 0
	for _, o := range outs {
		switch o.code {
		case http.StatusOK:
			oks++
			okBody = o.body
		case http.StatusTooManyRequests:
			races++
			raceRA = o.ra
		default:
			t.Fatalf("cross-instance pair: unexpected %d: %s", o.code, o.body)
		}
	}
	if oks != 1 || races != 1 {
		t.Fatalf("cross-instance: ok=%d race=%d want 1/1: %+v", oks, races, outs)
	}
	if raceRA != "5" {
		t.Errorf("cross-instance racing Retry-After = %q, want 5", raceRA)
	}
	if mr.Exists(prefix + "refresh_family_revoked:" + familyID) {
		t.Error("racing collision across replicas must not write the family-revoked marker")
	}

	var win struct {
		RefreshToken string `json:"refresh_token"`
	}
	if err := json.Unmarshal([]byte(okBody), &win); err != nil {
		t.Fatalf("decode winner: %v", err)
	}
	// The winner's new token is claimable through the OTHER store too
	// (shared Redis) and must rotate successfully.
	again := zzUTPostRecorder(t, h2, encClientID, win.RefreshToken)
	if again.Code != http.StatusOK {
		t.Fatalf("winner new token via peer store: %d %s", again.Code, again.Body.String())
	}
}

// TestZZUTA6_RealRedis is the same cross-replica scenario against a real
// Redis (set ZZ_UT_REDIS_URL=redis://127.0.0.1:PORT to run; skipped
// otherwise). It guards the Lua script against miniredis emulation
// differences under real concurrency.
func TestZZUTA6_RealRedis(t *testing.T) {
	raw := os.Getenv("ZZ_UT_REDIS_URL")
	if raw == "" {
		t.Skip("set ZZ_UT_REDIS_URL to a real Redis to run the cross-replica script check")
	}
	addr := strings.TrimPrefix(raw, "redis://")
	s1, err := replay.NewRedisStore("redis://"+addr, "zzut6real:")
	if err != nil {
		t.Fatalf("store1: %v", err)
	}
	defer s1.Close()
	s2, err := replay.NewRedisStore("redis://"+addr, "zzut6real:")
	if err != nil {
		t.Fatalf("store2: %v", err)
	}
	defer s2.Close()

	tm := newTestTokenManager(t)
	encClientID, internalID := registerClient(t, tm, []string{"https://app.example.com/callback"})
	familyID := uuid.NewString()
	rt, _ := zzUTSealRefresh(t, tm, internalID, familyID, time.Now().Add(7*24*time.Hour), "")
	h1 := Token(tm, zap.NewNop(), testBaseURL, time.Time{}, s1, TokenConfig{RefreshRaceGrace: 5 * time.Second})
	h2 := Token(tm, zap.NewNop(), testBaseURL, time.Time{}, s2, TokenConfig{RefreshRaceGrace: 5 * time.Second})

	var codes [8]int
	var wg sync.WaitGroup
	start := make(chan struct{})
	for i := range codes {
		h := h1
		if i%2 == 1 {
			h = h2
		}
		wg.Add(1)
		go func(i int, h http.HandlerFunc) {
			defer wg.Done()
			<-start
			rr := zzUTPostRecorder(t, h, encClientID, rt)
			codes[i] = rr.Code
		}(i, h)
	}
	close(start)
	wg.Wait()
	oks, races, other := 0, 0, 0
	for _, c := range codes {
		switch c {
		case http.StatusOK:
			oks++
		case http.StatusTooManyRequests:
			races++
		default:
			other++
		}
	}
	// With 8 near-simultaneous submitters and a 5s window: exactly one
	// winner; every other collision is racing (no revocation).
	if oks != 1 || races != 7 || other != 0 {
		t.Fatalf("real Redis 8-way: ok=%d race=%d other=%d codes=%v", oks, races, other, codes)
	}
}

// A7: the family-revocation marker TTL must cover the presented
// refresh token's remaining lifetime. A token sealed with a 30-day
// expiry forces the marker to ~30d (the baseline hardcoded the 7d
// refreshTTL), and the rotated sibling stays refused afterwards.
func TestZZUTA7_FamilyMarkerTTLCoversRemainingLife(t *testing.T) {
	mr, err := miniredis.Run()
	if err != nil {
		t.Fatalf("miniredis: %v", err)
	}
	defer mr.Close()
	const prefix = "zzut7:"
	store, err := replay.NewRedisStore("redis://"+mr.Addr(), prefix)
	if err != nil {
		t.Fatalf("store: %v", err)
	}
	defer store.Close()

	tm := newTestTokenManager(t)
	encClientID, internalID := registerClient(t, tm, []string{"https://app.example.com/callback"})
	familyID := uuid.NewString()
	longTTL := 30 * 24 * time.Hour
	rt, _ := zzUTSealRefresh(t, tm, internalID, familyID, time.Now().Add(longTTL), "")
	h := Token(tm, zap.NewNop(), testBaseURL, time.Time{}, store, TokenConfig{RefreshRaceGrace: 0})

	first := zzUTPostRecorder(t, h, encClientID, rt)
	if first.Code != http.StatusOK {
		t.Fatalf("first rotation: %d %s", first.Code, first.Body.String())
	}
	_, newRT, _ := decodeTokenResponse(t, first)

	replayRR := zzUTPostRecorder(t, h, encClientID, rt)
	if replayRR.Code != http.StatusBadRequest || oauthErrorOf(t, replayRR).ErrorCode != codeRefreshReuse {
		t.Fatalf("reuse: %d %s", replayRR.Code, replayRR.Body.String())
	}

	markerKey := prefix + "refresh_family_revoked:" + familyID
	ttl := mr.TTL(markerKey)
	if ttl < longTTL-2*time.Second {
		t.Errorf("family marker TTL = %v, want >= %v (marker must cover the refresh token remaining life)", ttl, longTTL)
	}
	if ttl > longTTL+5*time.Second {
		t.Errorf("family marker TTL = %v, unexpectedly far above the token horizon %v", ttl, longTTL)
	}

	// The rotated sibling (standard 7d life) is still refused by the
	// marker — no resurrection.
	sibling := zzUTPostRecorder(t, h, encClientID, newRT)
	if sibling.Code != http.StatusBadRequest || oauthErrorOf(t, sibling).ErrorCode != codeRefreshFamilyRevoked {
		t.Fatalf("sibling after revoke: %d %s", sibling.Code, sibling.Body.String())
	}
}

// A8: a single normal refresh rotates and the old token is spent.
func TestZZUTA8_BaselineSingleRefreshRotates(t *testing.T) {
	tm := newTestTokenManager(t)
	store := replay.NewMemoryStore()
	defer store.Close()
	encClientID, internalID := registerClient(t, tm, []string{"https://app.example.com/callback"})
	rt, sr := zzUTSealRefresh(t, tm, internalID, uuid.NewString(), time.Now().Add(7*24*time.Hour), "")
	h := Token(tm, zap.NewNop(), testBaseURL, time.Time{}, store, TokenConfig{})

	rr := zzUTPostRecorder(t, h, encClientID, rt)
	if rr.Code != http.StatusOK {
		t.Fatalf("baseline refresh: %d %s", rr.Code, rr.Body.String())
	}
	at, newRT, expiresIn := decodeTokenResponse(t, rr)
	if at == "" || newRT == "" || expiresIn != 3600 {
		t.Fatalf("token response incomplete: at=%q newRT=%q expiresIn=%d", at, newRT, expiresIn)
	}
	var rotated sealedRefresh
	if err := tm.OpenJSON(newRT, &rotated, token.PurposeRefresh); err != nil {
		t.Fatalf("open new refresh: %v", err)
	}
	if rotated.TokenID == sr.TokenID || rotated.FamilyID != sr.FamilyID {
		t.Errorf("rotation did not issue a fresh TokenID in the same family: old=%s new=%s fam match=%v",
			sr.TokenID, rotated.TokenID, rotated.FamilyID == sr.FamilyID)
	}
	// Old token is now a replay (grace disabled in this config).
	again := zzUTPostRecorder(t, h, encClientID, rt)
	if again.Code != http.StatusBadRequest || oauthErrorOf(t, again).ErrorCode != codeRefreshReuse {
		t.Fatalf("old token after rotation: %d %s want 400 %s", again.Code, again.Body.String(), codeRefreshReuse)
	}
}

// The Retry-After derivation is the single window/header bound.
func TestZZUT_RaceRetryAfterSeconds(t *testing.T) {
	cases := []struct {
		grace time.Duration
		want  string
	}{
		{2 * time.Second, "2"}, // production default stays wire-identical
		{5 * time.Second, "5"},
		{10 * time.Second, "10"}, // config ceiling
		{1500 * time.Millisecond, "2"},
		{200 * time.Millisecond, "1"},
		{0, "1"}, // branch unreachable with grace=0; floor keeps it sane
	}
	for _, tc := range cases {
		if got := raceRetryAfterSeconds(tc.grace); got != tc.want {
			t.Errorf("raceRetryAfterSeconds(%v) = %q, want %q", tc.grace, got, tc.want)
		}
	}
}

// Terminal claims force strict reuse inside the grace window on both
// built-in stores.
func TestZZUT_TerminalClaimForcesReuse(t *testing.T) {
	ctx := context.Background()

	t.Run("memory", func(t *testing.T) {
		s := replay.NewMemoryStore()
		defer s.Close()
		grace := 10 * time.Second
		if rev, race, claimed, err := s.ClaimOrCheckFamily(ctx, "fam", "tid", time.Minute, time.Hour, grace); err != nil || rev || race || claimed {
			t.Fatalf("fresh: rev=%v race=%v claimed=%v err=%v", rev, race, claimed, err)
		}
		if err := s.FinalizeClaim(ctx, "tid", time.Minute); err != nil {
			t.Fatalf("FinalizeClaim: %v", err)
		}
		rev, race, claimed, err := s.ClaimOrCheckFamily(ctx, "fam", "tid", time.Minute, time.Hour, grace)
		if err != nil {
			t.Fatalf("collision: %v", err)
		}
		if race || !claimed || rev {
			t.Fatalf("terminal collision must be strict alreadyClaimed: rev=%v race=%v claimed=%v", rev, race, claimed)
		}
		if ok, _ := s.Exists(ctx, "fam"); !ok {
			t.Error("terminal reuse must atomically write the family marker")
		}
	})

	t.Run("redis_miniredis", func(t *testing.T) {
		mr, err := miniredis.Run()
		if err != nil {
			t.Fatalf("miniredis: %v", err)
		}
		defer mr.Close()
		s, err := replay.NewRedisStore("redis://"+mr.Addr(), "zzterm:")
		if err != nil {
			t.Fatalf("store: %v", err)
		}
		defer s.Close()
		grace := 10 * time.Second
		if rev, race, claimed, err := s.ClaimOrCheckFamily(ctx, "fam", "tid", time.Minute, time.Hour, grace); err != nil || rev || race || claimed {
			t.Fatalf("fresh: rev=%v race=%v claimed=%v err=%v", rev, race, claimed, err)
		}
		if err := s.FinalizeClaim(ctx, "tid", time.Minute); err != nil {
			t.Fatalf("FinalizeClaim: %v", err)
		}
		if got, _ := mr.Get("zzterm:tid"); !strings.HasPrefix(got, "terminal:") {
			t.Fatalf("terminal claim value = %q, want terminal: prefix", got)
		}
		rev, race, claimed, err := s.ClaimOrCheckFamily(ctx, "fam", "tid", time.Minute, time.Hour, grace)
		if err != nil {
			t.Fatalf("collision: %v", err)
		}
		if race || !claimed || rev {
			t.Fatalf("terminal Redis collision must be strict alreadyClaimed: rev=%v race=%v claimed=%v", rev, race, claimed)
		}
		if !mr.Exists("zzterm:fam") {
			t.Error("terminal reuse must atomically write the family marker in Redis")
		}
	})
}
