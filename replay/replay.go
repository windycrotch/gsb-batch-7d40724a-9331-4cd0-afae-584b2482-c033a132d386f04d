// Package replay provides a pluggable store for enforcing single-use semantics
// on authorization codes. A Redis-backed implementation is provided; when no
// store is wired, the proxy retains its stateless behavior (codes are unique,
// audience-bound and short-lived, but replayable within their TTL).
package replay

import (
	"context"
	"errors"
	"time"
)

// ErrAlreadyClaimed indicates that the key has already been consumed.
var ErrAlreadyClaimed = errors.New("already claimed")

// Store persists one-time claims and revocation markers with a TTL.
// Implementations must make ClaimOnce atomic so that concurrent attempts
// to redeem the same key resolve to exactly one success.
type Store interface {
	// ClaimOnce returns nil the first time a key is seen, and
	// ErrAlreadyClaimed on any subsequent attempt within the TTL window.
	// Other returned errors indicate backend failures and the caller
	// SHOULD fail closed.
	ClaimOnce(ctx context.Context, key string, ttl time.Duration) error

	// Mark unconditionally sets a key with a TTL. Used for revocation
	// markers (e.g. refresh token family revocation). Idempotent: a
	// second call with the same key resets the TTL and is not an error.
	Mark(ctx context.Context, key string, ttl time.Duration) error

	// Exists returns true if the key is currently set.
	Exists(ctx context.Context, key string) (bool, error)

	// ClaimOrCheckFamily atomically performs four operations as one
	// linearizable step:
	//   1. If familyKey is present, return familyRevoked=true.
	//   2. Else, attempt SET NX on claimKey with claimTTL, recording the
	//      claim's set time. On success return all-false (fresh claim).
	//   3. Else (claim collision) AND the claim is not terminal AND
	//      graceWindow > 0 AND the existing claim was set within
	//      graceWindow ago, return racing=true WITHOUT revoking the
	//      family — this is the benign-concurrent-submit case
	//      (parallel tab refresh, double-submit on slow network) and a
	//      legit caller MAY surface a 4xx racing-error to its peer
	//      without losing the session.
	//   4. Else (collision past the grace window, grace disabled, or a
	//      claim finalized terminal via ClaimTerminalizer): atomically
	//      set familyKey with familyTTL, return alreadyClaimed=true.
	//
	// Callers MUST pass familyTTL long enough to cover the remaining
	// lifetime of every token in the family (the handler passes
	// max(refreshTokenTTL, the presented token's remaining TTL)) so
	// the revocation marker cannot expire and resurrect the lineage.
	//
	// Steps 3-4 split the prior "any collision = reuse" rule into
	// "fresh racing claim" vs "stale replay". The grace window is the
	// load-bearing security/UX trade-off — set it too wide and an
	// attacker has more time to ride a stolen token; set it to 0 to
	// keep the strict "every collision revokes the family" behavior.
	// A terminal claim (a definitively rejected/unusable upstream
	// outcome) bypasses step 3 so an immediate same-token retry is a
	// strict reuse rather than a retryable race answer.
	//
	// Step 4 closes the fail-open edge where a caller observed
	// alreadyClaimed and then tried to Mark the family in a second
	// round trip — a client disconnect or Redis blip between steps
	// would leave the family unrevoked and every sibling refresh
	// still usable. Here the revocation is part of the same EVAL, so
	// the invariant "alreadyClaimed ⇒ family revoked" holds without
	// handler cooperation.
	//
	// Returns:
	//   familyRevoked=true  → family marker present; caller MUST refuse.
	//   racing=true         → benign concurrent submit within grace
	//                          window; family NOT revoked. Caller MAY
	//                          surface a transient error and let the
	//                          legit peer proceed.
	//   alreadyClaimed=true → stale reuse past the grace window (or a
	//                          terminal claim); family is NOW revoked
	//                          atomically. Caller MUST refuse.
	//   all three false     → fresh claim; caller MAY proceed.
	//
	// Implementations: at most one of {familyRevoked, racing,
	// alreadyClaimed} is true on a given call.
	ClaimOrCheckFamily(ctx context.Context, familyKey, claimKey string, claimTTL, familyTTL, graceWindow time.Duration) (familyRevoked bool, racing bool, alreadyClaimed bool, err error)

	// Release deletes a claim taken by ClaimOnce or ClaimOrCheckFamily so
	// the key can be claimed again; an absent key is not an error. Only
	// for a claim whose guarded work failed transiently BEFORE anything
	// was issued. Never call it once tokens were handed out.
	Release(ctx context.Context, key string) error

	// Close releases any underlying resources (connections, goroutines).
	Close() error
}

// ClaimTerminalizer is an OPTIONAL Store capability for marking a claim
// as terminally consumed. A store that implements it lets the refresh
// flow distinguish the two ways a single-use claim ends:
//
//   - Transient upstream failure (IdP unavailable / throttled): the
//     handler calls Release, deleting the claim so the client retries
//     with the SAME token as a fresh claim — the retry must never read
//     as a replay.
//   - Terminal upstream outcome (IdP explicitly rejected the grant, or
//     returned an unusable token response): the client's token is dead
//     and must be re-authenticated. The handler calls FinalizeClaim,
//     which flips the claim into a terminal state; a later collision is
//     classified as stale reuse by ClaimOrCheckFamily EVEN INSIDE the
//     grace window, so the atomic reuse branch revokes the family and
//     the retry gets 400 invalid_grant instead of a retryable 429.
//
// Stores that do not implement this interface keep the time-based grace
// classification for every collision (the pre-unification behavior);
// the built-in Redis and Memory stores both implement it.
type ClaimTerminalizer interface {
	// FinalizeClaim overwrites an existing claim slot with a terminal
	// marker that keeps the claim's protection horizon (ttl is the
	// claimed token's remaining lifetime). It is a single atomic write;
	// the subsequent ClaimOrCheckFamily EVAL/mutex step is what turns
	// the terminal marker into the reuse decision and family revocation.
	FinalizeClaim(ctx context.Context, key string, ttl time.Duration) error
}

// NamespacedKey prefixes a key so different consumers of the same Store
// don't collide. Callers should use a stable prefix per use-case.
func NamespacedKey(prefix, id string) string {
	return prefix + ":" + id
}
