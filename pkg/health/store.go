// Package health coordinates router reachability probes across multiple
// server replicas sharing one Redis store.
//
// At any moment at most one replica probes a given router: the probe slot
// is a Redis key claimed with SET NX PX (a lease). The lease value carries
// a monotonically increasing fencing token. Probe outcomes are published
// with a compare-and-swap Lua script so a slower holder whose lease
// expired can never overwrite a newer outcome, even after another replica
// took over. Non-holders adopt the newest published outcome on their next
// sweep; stale outcomes (older than the freshness window) are ignored and
// trigger takeover attempts instead of being applied to local state.
package health

import (
	"context"
	"encoding/json"
	"errors"
	"strconv"
	"time"

	"github.com/redis/go-redis/v9"
)

// Default timing knobs. They are deliberately a little longer than the
// one-minute sweep interval so a healthy holder renews its lease well
// before expiry while a crashed holder is taken over within roughly two
// sweeps.
const (
	// DefaultLeaseTTL is the lifetime of a probe lease when not renewed.
	DefaultLeaseTTL = 70 * time.Second
	// DefaultStateTTL bounds how long a published outcome stays readable.
	DefaultStateTTL = 5 * time.Minute
	// DefaultFreshness is the max age an adopted outcome may have.
	DefaultFreshness = 2 * time.Minute
	// DefaultInterval is the time between full sweeps.
	DefaultInterval = time.Minute
	// DefaultConcurrency bounds probes run within one sweep.
	DefaultConcurrency = 8
)

// Sentinel errors surfaced by [Store].
var (
	// ErrNotHeld means the lease was lost or never acquired.
	ErrNotHeld = errors.New("health: probe lease not held")
	// ErrStalePublish means another holder already published a newer outcome.
	ErrStalePublish = errors.New("health: stale probe outcome rejected")
	// ErrNoState means no outcome has been published yet.
	ErrNoState = errors.New("health: no published state")
)

// Outcome is one reachability verdict for a router.
type Outcome struct {
	// Healthy is the final verdict after every override (e.g. BMP).
	Healthy bool `json:"healthy"`
	// Checked is when the probe completed, using the holder's wall clock.
	Checked time.Time `json:"checked"`
	// Source is the nodeID of the replica that produced the outcome.
	Source string `json:"source"`
	// Fence is the fencing token of the lease under which it was produced.
	Fence int64 `json:"fence"`
}

// Lease represents an acquired probe slot for one router.
type Lease struct {
	// Router is the catalogue name the lease was acquired for.
	Router string
	// Fence is the monotonic token associated with this lease generation.
	Fence int64
	ttl   time.Duration
}

// Store is the Redis-backed coordination primitive set. A nil client is
// valid and disables coordination: every method degrades to the
// single-process semantics documented on each method.
type Store struct {
	rdb       *redis.Client
	leaseTTL  time.Duration
	stateTTL  time.Duration
	now       func() time.Time
	keyPrefix string
}

// StoreOption customises a [Store].
type StoreOption func(*Store)

// WithLeaseTTL overrides the probe-lease lifetime.
func WithLeaseTTL(d time.Duration) StoreOption {
	return func(s *Store) { s.leaseTTL = d }
}

// WithStateTTL overrides the published-outcome lifetime.
func WithStateTTL(d time.Duration) StoreOption {
	return func(s *Store) { s.stateTTL = d }
}

// WithClock injects a clock, used by tests to drive TTLs deterministically.
func WithClock(now func() time.Time) StoreOption {
	return func(s *Store) { s.now = now }
}

// WithKeyPrefix overrides the Redis key namespace.
func WithKeyPrefix(p string) StoreOption {
	return func(s *Store) { s.keyPrefix = p }
}

// NewStore builds a coordination Store. A nil rdb yields an uncoordinated
// store: [Store.AcquireLease] always succeeds locally and no state is
// shared, which preserves single-replica behaviour.
func NewStore(rdb *redis.Client, opts ...StoreOption) *Store {
	s := &Store{
		rdb:       rdb,
		leaseTTL:  DefaultLeaseTTL,
		stateTTL:  DefaultStateTTL,
		now:       time.Now,
		keyPrefix: "lg:health",
	}
	for _, o := range opts {
		o(s)
	}
	return s
}

// Coordinated reports whether the store shares state with other replicas.
func (s *Store) Coordinated() bool { return s.rdb != nil }

// LeaseTTL exposes the configured lease lifetime.
func (s *Store) LeaseTTL() time.Duration { return s.leaseTTL }

// StateTTL exposes the configured published-state lifetime.
func (s *Store) StateTTL() time.Duration { return s.stateTTL }

func (s *Store) leaseKey(router string) string {
	return s.keyPrefix + ":lease:" + router
}

func (s *Store) stateKey(router string) string {
	return s.keyPrefix + ":state:" + router
}

// acquireScript is the SET NX PX + token bookkeeping pair. The fencing
// counter is kept in a dedicated key whose TTL tracks the (longer) state
// TTL rather than the lease TTL: it must survive lease expiry so that a
// take-over holder's token is strictly greater than the dead holder's,
// even across many ownership changes. Both keys are written atomically.
var acquireScript = redis.NewScript(`
local lease = KEYS[1]
local tokenKey = KEYS[2]
local node = ARGV[1]
local leaseTTL = tonumber(ARGV[2])
local tokenTTL = tonumber(ARGV[3])
local got = redis.call('SET', lease, node, 'NX', 'PX', leaseTTL)
if not got then
	return {0, 0}
end
local fence = redis.call('INCR', tokenKey)
redis.call('PEXPIRE', tokenKey, tokenTTL)
return {1, fence}
`)

// AcquireLease claims the probe slot for router. The returned lease's
// Fence token must be presented to [Store.Publish] and [Store.Release].
// On an uncoordinated store a synthetic lease with fence 0 is returned so
// callers can run one uniform code path.
func (s *Store) AcquireLease(ctx context.Context, router, nodeID string) (Lease, error) {
	if s.rdb == nil {
		return Lease{Router: router, Fence: 0, ttl: s.leaseTTL}, nil
	}
	res, err := acquireScript.Run(ctx, s.rdb,
		[]string{s.leaseKey(router), s.tokenKey(router)},
		nodeID, s.leaseTTL.Milliseconds(), s.stateTTL.Milliseconds()).Slice()
	if err != nil {
		return Lease{}, err
	}
	if len(res) < 2 || res[0] == nil || res[0].(int64) == 0 {
		return Lease{}, ErrNotHeld
	}
	return Lease{Router: router, Fence: res[1].(int64), ttl: s.leaseTTL}, nil
}

func (s *Store) tokenKey(router string) string {
	return s.keyPrefix + ":fence:" + router
}

// renewScript extends the lease only while its value still names nodeID.
// A failure means the lease was lost (expired and re-acquired by a peer)
// and the holder must stop probing. The fencing counter is deliberately
// untouched: it outlives the lease so takeover generations stay monotonic.
var renewScript = redis.NewScript(`
local lease = KEYS[1]
local node = ARGV[1]
local ttl = tonumber(ARGV[2])
if redis.call('GET', lease) == node then
	redis.call('PEXPIRE', lease, ttl)
	return 1
end
return 0
`)

// RenewLease extends l while this node still owns it. ErrNotHeld is
// returned when ownership was lost. On an uncoordinated store it is a
// no-op success.
func (s *Store) RenewLease(ctx context.Context, l Lease, nodeID string) error {
	if s.rdb == nil {
		return nil
	}
	ok, err := renewScript.Run(ctx, s.rdb,
		[]string{s.leaseKey(l.Router)},
		nodeID, l.ttl.Milliseconds()).Int64()
	if err != nil {
		return err
	}
	if ok == 0 {
		return ErrNotHeld
	}
	return nil
}

// releaseScript deletes the lease only when this node still owns it, so a
// lease already taken over by a peer is never touched.
var releaseScript = redis.NewScript(`
local lease = KEYS[1]
local node = ARGV[1]
if redis.call('GET', lease) == node then
	return redis.call('DEL', lease)
end
return 0
`)

// ReleaseLease frees l when this node owns it. Best-effort: callers may
// ignore the error during shutdown.
func (s *Store) ReleaseLease(ctx context.Context, l Lease, nodeID string) error {
	if s.rdb == nil {
		return nil
	}
	return releaseScript.Run(ctx, s.rdb,
		[]string{s.leaseKey(l.Router)}, nodeID).Err()
}

// publishScript is the compare-and-swap at the heart of the safety
// guarantee: the outcome is written only when no newer fencing token has
// been published yet. The state key also carries a TTL so an abandoned
// router stops advertising a verdict on its own.
var publishScript = redis.NewScript(`
local state = KEYS[1]
local fence = tonumber(ARGV[1])
local payload = ARGV[2]
local ttl = tonumber(ARGV[3])
local raw = redis.call('GET', state)
if raw then
	local prev = cjson.decode(raw)
	if tonumber(prev.fence) > fence then
		return 0
	end
end
redis.call('SET', state, payload, 'PX', ttl)
return 1
`)

// Publish stores o under router's state key, rejecting outcomes older than
// the currently published one. ErrStalePublish means another holder won
// the race; the caller must keep (or re-adopt) the published value rather
// than apply its own.
func (s *Store) Publish(ctx context.Context, router string, o Outcome) error {
	if s.rdb == nil {
		return nil
	}
	buf, err := json.Marshal(o)
	if err != nil {
		return err
	}
	ok, err := publishScript.Run(ctx, s.rdb,
		[]string{s.stateKey(router)},
		o.Fence, string(buf), s.stateTTL.Milliseconds()).Int64()
	if err != nil {
		return err
	}
	if ok == 0 {
		return ErrStalePublish
	}
	return nil
}

// ReadOutcome returns the most recently published outcome for router.
// ErrNoState is returned when the key is missing.
func (s *Store) ReadOutcome(ctx context.Context, router string) (Outcome, error) {
	var o Outcome
	if s.rdb == nil {
		return o, ErrNoState
	}
	raw, err := s.rdb.Get(ctx, s.stateKey(router)).Bytes()
	if errors.Is(err, redis.Nil) {
		return o, ErrNoState
	}
	if err != nil {
		return o, err
	}
	if err := json.Unmarshal(raw, &o); err != nil {
		return o, err
	}
	return o, nil
}

// ForcePublishForTest writes o without the fencing compare-and-swap. It is
// intended for tests that need to seed an out-of-band state representing a
// peer's publication; production code must use [Store.Publish].
func (s *Store) ForcePublishForTest(ctx context.Context, router string, o Outcome) error {
	buf, err := json.Marshal(o)
	if err != nil {
		return err
	}
	return s.rdb.Set(ctx, s.stateKey(router), buf, s.stateTTL).Err()
}

// Fresh reports whether o is still within the freshness window relative
// to the store clock. Outcomes outside the window must not overwrite
// fresher local knowledge and signal that takeover is needed.
func (s *Store) Fresh(o Outcome, window time.Duration) bool {
	if o.Checked.IsZero() {
		return false
	}
	return s.now().Sub(o.Checked) <= window
}

// debugFence reads the current fencing counter; tests use it to prove
// takeover increments the generation.
func (s *Store) debugFence(ctx context.Context, router string) (int64, error) {
	if s.rdb == nil {
		return 0, nil
	}
	raw, err := s.rdb.Get(ctx, s.tokenKey(router)).Result()
	if errors.Is(err, redis.Nil) {
		return 0, nil
	}
	if err != nil {
		return 0, err
	}
	return strconv.ParseInt(raw, 10, 64)
}
