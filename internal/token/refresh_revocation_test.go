package token_test

import (
	"context"
	"encoding/json"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/qf-studio/auth-service/internal/api"
	"github.com/qf-studio/auth-service/internal/audit"
	"github.com/qf-studio/auth-service/internal/domain"
	"github.com/qf-studio/auth-service/internal/token"
)

// recordingAuditor captures audit events synchronously (unlike audit.Service,
// which drains asynchronously) so tests can assert on revocation records
// immediately after the call returns.
type recordingAuditor struct {
	mu     sync.Mutex
	events []audit.Event
}

func (a *recordingAuditor) LogEvent(_ context.Context, ev audit.Event) {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.events = append(a.events, ev)
}

func (a *recordingAuditor) snapshot() []audit.Event {
	a.mu.Lock()
	defer a.mu.Unlock()
	out := make([]audit.Event, len(a.events))
	copy(out, a.events)
	return out
}

// newAuditingService builds an ES256 service with an explicit reuse leeway and
// a synchronous auditor.
func newAuditingService(t *testing.T, leeway time.Duration) (*token.Service, *miniredis.Miniredis, *recordingAuditor) {
	t.Helper()
	key := generateES256Key(t)
	mr, rc := newTestRedis(t)
	cfg := defaultCfg()
	cfg.RefreshReuseLeeway = leeway
	auditor := &recordingAuditor{}
	svc, err := token.NewServiceFromKey(cfg, defaultOIDCCfg(), key, rc, testLogger(), auditor)
	require.NoError(t, err)
	return svc, mr, auditor
}

// reuseAuditEvents filters the auditor's events down to the reuse-revocation
// records the acceptance criteria require.
func reuseAuditEvents(events []audit.Event) []audit.Event {
	var out []audit.Event
	for i := range events {
		ev := &events[i]
		if ev.Type == audit.EventTokenRevoke && ev.Metadata["reason"] == "refresh_token_reuse" {
			out = append(out, *ev)
		}
	}
	return out
}

// staleGeneration says whether the subject's revocation generation has moved
// past want.
func staleGeneration(t *testing.T, mr *miniredis.Miniredis, subject string) int64 {
	t.Helper()
	raw, err := mr.Get("rt_gen:" + subject)
	if err != nil {
		return 0
	}
	gen, err := strconv.ParseInt(raw, 10, 64)
	require.NoError(t, err)
	return gen
}

func TestConcurrentRefresh_ProducesExactlyOneChain(t *testing.T) {
	svc, mr := newES256Service(t)
	ctx := context.Background()

	// Two pre-existing sessions for the same user: a bystander that must
	// survive, and the one we are going to race.
	pair, err := svc.IssueTokenPair(ctx, "user-race", nil, nil, domain.ClientTypeUser)
	require.NoError(t, err)
	bystander, err := svc.IssueTokenPair(ctx, "user-race", nil, nil, domain.ClientTypeUser)
	require.NoError(t, err)

	const n = 16
	var wg sync.WaitGroup
	var mu sync.Mutex
	var winners []string
	var losers int32
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			res, err := svc.Refresh(ctx, pair.RefreshToken)
			if err == nil {
				mu.Lock()
				winners = append(winners, res.RefreshToken)
				mu.Unlock()
				return
			}
			atomic.AddInt32(&losers, 1)
		}()
	}
	wg.Wait()

	require.Len(t, winners, 1, "exactly one concurrent refresh may succeed")
	assert.Equal(t, int32(n-1), losers)

	// The winner's new refresh token must be a live record.
	winnerKey := refreshKey(t, winners[0])
	assert.True(t, mr.Exists("rt_sig:"+winnerKey), "winner's token is live")
	assert.True(t, mr.Exists("rt_used:"+refreshKey(t, pair.RefreshToken)), "consumed token has a tombstone")

	// Every rt_sig record present must belong to a token we know about: the
	// winner and the bystander. Losing requests left no orphan records.
	var liveKeys []string
	for _, k := range mr.Keys() {
		if strings.HasPrefix(k, "rt_sig:") {
			liveKeys = append(liveKeys, strings.TrimPrefix(k, "rt_sig:"))
		}
	}
	assert.ElementsMatch(t,
		[]string{winnerKey, refreshKey(t, bystander.RefreshToken)},
		liveKeys, "only the winner and the untouched bystander may have live records")

	_, err = svc.Refresh(ctx, bystander.RefreshToken)
	assert.NoError(t, err, "a concurrent race on one token must not end the user's other sessions")
}

func TestReuseAfterLeeway_RevokesAllFamilySessionsAndAudits(t *testing.T) {
	svc, mr, auditor := newAuditingService(t, 50*time.Millisecond)
	ctx := context.Background()

	pair, err := svc.IssueTokenPair(ctx, "user-copied", nil, nil, domain.ClientTypeUser)
	require.NoError(t, err)
	rotated, err := svc.Refresh(ctx, pair.RefreshToken)
	require.NoError(t, err)
	other, err := svc.IssueTokenPair(ctx, "user-copied", nil, nil, domain.ClientTypeUser)
	require.NoError(t, err)

	// Age the tombstone past the (short) leeway.
	ageTombstone(t, mr, "rt_used:"+refreshKey(t, pair.RefreshToken), time.Minute)

	_, err = svc.Refresh(ctx, pair.RefreshToken)
	assert.ErrorIs(t, err, api.ErrUnauthorized)

	_, err = svc.Refresh(ctx, rotated.RefreshToken)
	assert.ErrorIs(t, err, api.ErrUnauthorized, "replay must end the rotated successor")
	_, err = svc.Refresh(ctx, other.RefreshToken)
	assert.ErrorIs(t, err, api.ErrUnauthorized, "replay must end every session of the user")

	events := reuseAuditEvents(auditor.snapshot())
	require.NotEmpty(t, events, "a copied token must leave an auditable revocation event")
	assert.Equal(t, "user-copied", events[0].ActorID)
	assert.Equal(t, "user-copied", events[0].TargetID)
	assert.Equal(t, "refresh", events[0].Metadata["token_type"])
}

func TestReuseWithinLeeway_DoesNotRevokeOtherSessions(t *testing.T) {
	svc, _, auditor := newAuditingService(t, 5*time.Second)
	ctx := context.Background()

	pair, err := svc.IssueTokenPair(ctx, "user-retry", nil, nil, domain.ClientTypeUser)
	require.NoError(t, err)
	rotated, err := svc.Refresh(ctx, pair.RefreshToken)
	require.NoError(t, err)
	other, err := svc.IssueTokenPair(ctx, "user-retry", nil, nil, domain.ClientTypeUser)
	require.NoError(t, err)

	_, err = svc.Refresh(ctx, pair.RefreshToken)
	assert.ErrorIs(t, err, api.ErrUnauthorized)

	_, err = svc.Refresh(ctx, rotated.RefreshToken)
	assert.NoError(t, err, "an in-window retry must not end the session")
	_, err = svc.Refresh(ctx, other.RefreshToken)
	assert.NoError(t, err, "an in-window retry must not touch other sessions")
	assert.Empty(t, reuseAuditEvents(auditor.snapshot()), "an in-window retry must not audit a reuse revocation")
}

func TestReplayAfterRevokeAll_IsNotEscalatedToReuse(t *testing.T) {
	svc, mr, auditor := newAuditingService(t, 50*time.Millisecond)
	ctx := context.Background()

	pair, err := svc.IssueTokenPair(ctx, "user-logout", nil, nil, domain.ClientTypeUser)
	require.NoError(t, err)
	_, err = svc.Refresh(ctx, pair.RefreshToken)
	require.NoError(t, err)

	// Simulate a logout-all after the rotation, then age the tombstone beyond
	// the leeway: replaying the old token must be classified as revoked, not as
	// a copy, and must not bump the generation a second time.
	require.NoError(t, svc.RevokeAllRefreshTokens(ctx, "user-logout"))
	ageTombstone(t, mr, "rt_used:"+refreshKey(t, pair.RefreshToken), time.Minute)

	_, err = svc.Refresh(ctx, pair.RefreshToken)
	assert.ErrorIs(t, err, api.ErrUnauthorized)

	assert.Equal(t, int64(1), staleGeneration(t, mr, "user-logout"),
		"an already-revoked replay must not bump the generation")
	assert.Empty(t, reuseAuditEvents(auditor.snapshot()),
		"an explanation already covered by revoke-all must not masquerade as token theft")
}

func TestRevokeSingleToken_RevokesRotatedDescendantOnly(t *testing.T) {
	svc, _ := newES256Service(t)
	ctx := context.Background()

	first, err := svc.IssueTokenPair(ctx, "user-single", nil, nil, domain.ClientTypeUser)
	require.NoError(t, err)
	second, err := svc.Refresh(ctx, first.RefreshToken)
	require.NoError(t, err)
	third, err := svc.Refresh(ctx, second.RefreshToken)
	require.NoError(t, err)
	sibling, err := svc.IssueTokenPair(ctx, "user-single", nil, nil, domain.ClientTypeUser)
	require.NoError(t, err)

	// Revoke the rotated middle token: its descendant dies, the sibling family
	// and other users stay live.
	require.NoError(t, svc.Revoke(ctx, second.RefreshToken))

	_, err = svc.Refresh(ctx, third.RefreshToken)
	assert.ErrorIs(t, err, api.ErrUnauthorized, "descendant of a revoked token must die")
	_, err = svc.Refresh(ctx, sibling.RefreshToken)
	assert.NoError(t, err, "another family of the same user keeps working")
}

func TestRevokeSingleToken_RevokedTokenCannotBeRotated(t *testing.T) {
	svc, _ := newES256Service(t)
	ctx := context.Background()

	pair, err := svc.IssueTokenPair(ctx, "user-live", nil, nil, domain.ClientTypeUser)
	require.NoError(t, err)
	require.NoError(t, svc.Revoke(ctx, pair.RefreshToken))
	_, err = svc.Refresh(ctx, pair.RefreshToken)
	assert.ErrorIs(t, err, api.ErrUnauthorized)
}

func TestRevokeAll_GenerationIsMonotonic(t *testing.T) {
	svc, mr := newES256Service(t)
	ctx := context.Background()

	for i := 1; i <= 5; i++ {
		require.NoError(t, svc.RevokeAllRefreshTokens(ctx, "user-gen"))
		assert.Equal(t, int64(i), staleGeneration(t, mr, "user-gen"))
	}

	after, err := svc.IssueTokenPair(ctx, "user-gen", nil, nil, domain.ClientTypeUser)
	require.NoError(t, err)
	_, err = svc.Refresh(ctx, after.RefreshToken)
	assert.NoError(t, err, "a token issued after the final revoke must work")

	before, err := svc.IssueTokenPair(ctx, "user-gen", nil, nil, domain.ClientTypeUser)
	require.NoError(t, err)
	// Rotate the fresh token, then revoke all: the successor must die too.
	rotated, err := svc.Refresh(ctx, before.RefreshToken)
	require.NoError(t, err)
	require.NoError(t, svc.RevokeAllRefreshTokens(ctx, "user-gen"))
	_, err = svc.Refresh(ctx, rotated.RefreshToken)
	assert.ErrorIs(t, err, api.ErrUnauthorized)
}

func TestRevokeAll_IssuedAndRevokedInSameClockTick(t *testing.T) {
	// Regression: a timestamp epoch compared with `<=` cannot order a revoke and
	// a subsequent issuance that land in the same UnixNano tick (the Windows
	// clock ticks every ~0.5ms, so this is routine, not rare). The generation
	// counter has no such tie.
	svc, _ := newES256Service(t)
	ctx := context.Background()

	for i := 0; i < 50; i++ {
		_, err := svc.IssueTokenPair(ctx, "user-tick", nil, nil, domain.ClientTypeUser)
		require.NoError(t, err)
		require.NoError(t, svc.RevokeAllRefreshTokens(ctx, "user-tick"))
		after, err := svc.IssueTokenPair(ctx, "user-tick", nil, nil, domain.ClientTypeUser)
		require.NoError(t, err)
		_, err = svc.Refresh(ctx, after.RefreshToken)
		require.NoError(t, err, "iteration %d: token issued after revoke-all must work", i)
	}
}

func TestConsumeStoreFailureIsReportedAndRecordPreserved(t *testing.T) {
	svc, mr := newES256Service(t)
	ctx := context.Background()

	pair, err := svc.IssueTokenPair(ctx, "user-store", nil, nil, domain.ClientTypeUser)
	require.NoError(t, err)
	original, err := mr.Get("rt_sig:" + refreshKey(t, pair.RefreshToken))
	require.NoError(t, err)

	// Fail all Redis commands: the refresh must report an internal error, not a
	// token verdict, and must not consume or tombstone the record.
	mr.SetError("redis down")
	_, err = svc.Refresh(ctx, pair.RefreshToken)
	assert.ErrorIs(t, err, api.ErrInternalError, "a lifecycle-store failure must surface as 500, not 401")

	mr.SetError("")
	assert.True(t, mr.Exists("rt_sig:"+refreshKey(t, pair.RefreshToken)), "the record survived the failed attempt")
	assert.False(t, mr.Exists("rt_used:"+refreshKey(t, pair.RefreshToken)), "no tombstone was written on failure")
	now, err := mr.Get("rt_sig:" + refreshKey(t, pair.RefreshToken))
	require.NoError(t, err)
	assert.Equal(t, original, now)

	_, err = svc.Refresh(ctx, pair.RefreshToken)
	assert.NoError(t, err, "the record must still be consumable after the failure cleared")
}

func TestRevokeAllWriteFailureIsReturned(t *testing.T) {
	svc, mr := newES256Service(t)
	mr.SetError("redis down")
	assert.Error(t, svc.RevokeAllRefreshTokens(context.Background(), "user-x"))
}

func TestRevokeSingleTokenMarkerFailureIsReturned(t *testing.T) {
	svc, mr := newES256Service(t)
	ctx := context.Background()

	pair, err := svc.IssueTokenPair(ctx, "user-marker", nil, nil, domain.ClientTypeUser)
	require.NoError(t, err)

	mr.SetError("redis down")
	assert.Error(t, svc.Revoke(ctx, pair.RefreshToken), "a failed revocation-marker write must not be swallowed")

	mr.SetError("")
	_, err = svc.Refresh(ctx, pair.RefreshToken)
	assert.NoError(t, err, "the token was not revoked after the failed write")
}

// ageTombstone rewrites an rt_used tombstone so its rotation happened long
// enough ago to fall outside the leeway, preserving subject/family/generation.
func ageTombstone(t *testing.T, mr *miniredis.Miniredis, key string, age time.Duration) {
	t.Helper()
	raw, err := mr.Get(key)
	require.NoError(t, err)
	var rec map[string]any
	require.NoError(t, json.Unmarshal([]byte(raw), &rec))
	rec["used_at"] = time.Now().Add(-age).UnixNano()
	aged, err := json.Marshal(rec)
	require.NoError(t, err)
	require.NoError(t, mr.Set(key, string(aged)))
}
