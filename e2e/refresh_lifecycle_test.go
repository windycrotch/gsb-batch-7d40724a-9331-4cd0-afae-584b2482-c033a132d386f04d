package e2e

import (
	"context"
	"net/http"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/require"
)

// refreshRequest is the POST /auth/token body for the refresh grant.
type refreshRequest struct {
	GrantType    string `json:"grant_type"`
	RefreshToken string `json:"refresh_token"`
}

// session is one login's token pair plus the identity it belongs to, so the
// refresh-lifecycle tests can act as several independent devices of the same
// user without re-deriving the email.
type session struct {
	Email   string
	UserID  string
	Login   authResponse // the original pair, already rotated away
	Rotated authResponse // the live successor after one refresh
}

// newRotatedSession registers a throwaway user, logs in, and refreshes once,
// so callers start from a rotated-away original plus one live successor.
func newRotatedSession(t *testing.T, client *http.Client, baseURL, label string) session {
	t.Helper()

	email := newE2EEmail(label)
	registered := registerUser(t, client, email, fakeUserPassword)
	login := loginUser(t, client, email, fakeUserPassword)
	require.NotEmpty(t, login.RefreshToken, "login must issue a refresh token")

	status, rotated := doRefresh(t, client, baseURL, login.RefreshToken)
	require.Equal(t, http.StatusOK, status, "initial refresh status")
	require.NotEmpty(t, rotated.RefreshToken, "refresh must issue a new token")
	require.NotEqual(t, login.RefreshToken, rotated.RefreshToken, "refresh must rotate the token")

	return session{Email: email, UserID: registered.ID, Login: login, Rotated: rotated}
}

// loginAgain opens a second independent session for an existing user.
func loginAgain(t *testing.T, client *http.Client, email string) authResponse {
	t.Helper()
	login := loginUser(t, client, email, fakeUserPassword)
	require.NotEmpty(t, login.RefreshToken)
	require.NotEqual(t, "", login.UserID)
	return login
}

// doRefresh presents refreshToken at POST /auth/token and returns the HTTP
// status plus the decoded result (zero on failure).
func doRefresh(t *testing.T, client *http.Client, baseURL, refreshToken string) (int, authResponse) {
	t.Helper()
	var out authResponse
	status, _ := postJSON(t, client, baseURL+"/auth/token", refreshRequest{
		GrantType:    "refresh_token",
		RefreshToken: refreshToken,
	}, &out)
	return status, out
}

// requireReuseAudit asserts — by polling Postgres directly, the same way
// TestWiring_AuditLogsGrowAfterAdminAction does — that a refresh_token_reuse
// revocation event was persisted for userID. Audit writes are batched
// asynchronously, so this waits up to the flush interval plus slack.
func requireReuseAudit(ctx context.Context, t *testing.T, userID string) {
	t.Helper()

	pool, err := pgxpool.New(ctx, suite.PostgresDSN)
	require.NoError(t, err, "connect to postgres")
	t.Cleanup(pool.Close)

	var found bool
	require.Eventually(t, func() bool {
		var n int
		err := pool.QueryRow(ctx,
			`SELECT count(*) FROM audit_logs
			 WHERE event_type = $1 AND target_id = $2 AND metadata->>'reason' = $3`,
			"token_revoke", userID, "refresh_token_reuse",
		).Scan(&n)
		found = err == nil && n > 0
		return found
	}, 15*time.Second, 250*time.Millisecond,
		"a copied refresh token must persist a token_revoke/refresh_token_reuse audit row")
}

// requireNoReuseAudit asserts that a benign in-window retry left no reuse
// revocation event for userID.
func requireNoReuseAudit(ctx context.Context, t *testing.T, userID string) {
	t.Helper()

	pool, err := pgxpool.New(ctx, suite.PostgresDSN)
	require.NoError(t, err, "connect to postgres")
	t.Cleanup(pool.Close)

	// Give the async audit pipeline a chance to flush a spurious event before
	// concluding there is none.
	time.Sleep(time.Second)

	var n int
	err = pool.QueryRow(ctx,
		`SELECT count(*) FROM audit_logs
		 WHERE event_type = $1 AND target_id = $2 AND metadata->>'reason' = $3`,
		"token_revoke", userID, "refresh_token_reuse",
	).Scan(&n)
	require.NoError(t, err)
	require.Zero(t, n, "an in-window retry must not audit a reuse revocation")
}

// TestRefreshRetry_WithinLeewayOnlyRejectsThatRequest proves the weak-network
// retry semantics over real HTTP: re-presenting the just-rotated token is
// rejected (401) without revoking the rotated successor or the user's other
// sessions, and no reuse audit event appears.
func TestRefreshRetry_WithinLeewayOnlyRejectsThatRequest(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping e2e test in short mode (requires Docker)")
	}

	ctx := ctxForTest(t)
	client := suite.HTTPClient
	s := newRotatedSession(t, client, suite.PublicBaseURL, "retry-leeway")
	sibling := loginAgain(t, client, s.Email)

	status, _ := doRefresh(t, client, suite.PublicBaseURL, s.Login.RefreshToken)
	require.Equal(t, http.StatusUnauthorized, status, "re-presenting the rotated token must be rejected")

	status, _ = doRefresh(t, client, suite.PublicBaseURL, s.Rotated.RefreshToken)
	require.Equal(t, http.StatusOK, status, "an in-window retry must not end the rotated session")

	status, _ = doRefresh(t, client, suite.PublicBaseURL, sibling.RefreshToken)
	require.Equal(t, http.StatusOK, status, "an in-window retry must not touch other sessions")

	requireNoReuseAudit(ctx, t, s.UserID)
}

// TestRefreshReplay_AfterLeewayRevokesAllSessionsAndAudits drives the copied-
// token verdict against a secondary SUT whose leeway is shortened to 1s: after
// the window, replaying a rotated token kills every refresh token of the user
// and leaves an auditable token_revoke/refresh_token_reuse row in Postgres.
func TestRefreshReplay_AfterLeewayRevokesAllSessionsAndAudits(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping e2e test in short mode (requires Docker)")
	}

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	defer cancel()

	sut, teardown, err := startSecondarySUT(ctx, suite, map[string]string{
		"REFRESH_REUSE_LEEWAY": "1s",
	})
	require.NoError(t, err, "start short-leeway SUT")
	t.Cleanup(teardown)

	client := sut.HTTPClient
	s := newRotatedSession(t, client, sut.PublicBaseURL, "replay-leeway")
	sibling := loginAgain(t, client, s.Email)

	// Wait out the 1s window so the replay is unambiguously a copy.
	time.Sleep(2500 * time.Millisecond)

	status, _ := doRefresh(t, client, sut.PublicBaseURL, s.Login.RefreshToken)
	require.Equal(t, http.StatusUnauthorized, status, "post-leeway replay must be rejected")

	for _, tok := range []string{s.Rotated.RefreshToken, sibling.RefreshToken} {
		status, _ := doRefresh(t, client, sut.PublicBaseURL, tok)
		require.Equal(t, http.StatusUnauthorized, status, "replay must revoke every session of the user")
	}

	requireReuseAudit(ctx, t, s.UserID)
}

// TestRefreshRevocation_LogoutAllRevokesOldButNotNew proves the revocation
// side over HTTP: logout-all invalidates every previously issued refresh token
// (even unconsumed ones) while tokens issued after it keep working.
func TestRefreshRevocation_LogoutAllRevokesOldButNotNew(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping e2e test in short mode (requires Docker)")
	}

	client := suite.HTTPClient
	s := newRotatedSession(t, client, suite.PublicBaseURL, "revoke-all")

	status, _ := doAuthedJSON(t, client, http.MethodPost, suite.PublicBaseURL+"/auth/logout/all", s.Rotated.AccessToken, nil, nil)
	require.Equal(t, http.StatusOK, status, "logout-all status")

	// Both pre-revocation refresh tokens (consumed original and live successor)
	// must be dead.
	for _, tok := range []string{s.Login.RefreshToken, s.Rotated.RefreshToken} {
		status, _ := doRefresh(t, client, suite.PublicBaseURL, tok)
		require.Equal(t, http.StatusUnauthorized, status, "logout-all must kill tokens issued before it")
	}

	// A fresh login afterwards keeps working: revocation is not a permanent flag.
	fresh := loginAgain(t, client, s.Email)
	status, _ = doRefresh(t, client, suite.PublicBaseURL, fresh.RefreshToken)
	require.Equal(t, http.StatusOK, status, "a token issued after logout-all must work")
}

// TestRefreshRevocation_SingleTokenRevokesOnlyItsChain proves POST /auth/revoke
// is family-scoped: revoking the already-rotated original kills its live
// descendant, while a sibling session of the same user stays usable.
func TestRefreshRevocation_SingleTokenRevokesOnlyItsChain(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping e2e test in short mode (requires Docker)")
	}

	client := suite.HTTPClient
	s := newRotatedSession(t, client, suite.PublicBaseURL, "single-revoke")

	status, _ := doAuthedJSON(t, client, http.MethodPost, suite.PublicBaseURL+"/auth/revoke", s.Rotated.AccessToken, map[string]string{
		"token": s.Login.RefreshToken,
	}, nil)
	require.Equal(t, http.StatusOK, status, "revoke status")

	status, _ = doRefresh(t, client, suite.PublicBaseURL, s.Rotated.RefreshToken)
	require.Equal(t, http.StatusUnauthorized, status, "single-token revoke must revoke the rotated descendant")

	sibling := loginAgain(t, client, s.Email)
	status, _ = doRefresh(t, client, suite.PublicBaseURL, sibling.RefreshToken)
	require.Equal(t, http.StatusOK, status, "single-token revoke must not affect other sessions")
}

// TestConcurrentRefresh_OneWinsAndNoOrphans proves concurrent submissions of a
// single refresh token over real HTTP yield exactly one success, all others
// failing, and the winner's chain is the only one left usable.
func TestConcurrentRefresh_OneWinsAndNoOrphans(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping e2e test in short mode (requires Docker)")
	}

	client := suite.HTTPClient
	s := newRotatedSession(t, client, suite.PublicBaseURL, "concurrent")
	// Present the live successor; the original in s.Login is already consumed.
	contested := s.Rotated.RefreshToken

	const n = 12
	var wg sync.WaitGroup
	var mu sync.Mutex
	var winners []authResponse
	failures := 0
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			status, out := doRefresh(t, client, suite.PublicBaseURL, contested)
			mu.Lock()
			defer mu.Unlock()
			if status == http.StatusOK {
				winners = append(winners, out)
				return
			}
			failures++
		}()
	}
	wg.Wait()

	require.Len(t, winners, 1, "exactly one concurrent refresh may succeed")
	require.Equal(t, n-1, failures, "every other concurrent refresh must fail")

	// The winning token is a single live chain: rotating it works exactly once.
	status, _ := doRefresh(t, client, suite.PublicBaseURL, winners[0].RefreshToken)
	require.Equal(t, http.StatusOK, status, "the winning token must be live")
	status, _ = doRefresh(t, client, suite.PublicBaseURL, winners[0].RefreshToken)
	require.Equal(t, http.StatusUnauthorized, status, "the winning token must rotate exactly once")

	// No orphan: the contested original stays dead and no loser-minted token
	// works.
	status, _ = doRefresh(t, client, suite.PublicBaseURL, contested)
	require.Equal(t, http.StatusUnauthorized, status, "the contested token must stay consumed")
}

// ctxForTest returns a bounded context tied to the test's lifetime.
func ctxForTest(t *testing.T) context.Context {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	t.Cleanup(cancel)
	return ctx
}
