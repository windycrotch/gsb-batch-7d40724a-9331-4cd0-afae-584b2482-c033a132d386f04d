package chainservice

import (
	"context"
	"errors"
	"fmt"
	"math/big"
	"sync"
	"testing"
	"time"

	"github.com/chainbound/apollo/dsl"
	"github.com/chainbound/apollo/generate"
	apolloTypes "github.com/chainbound/apollo/types"

	"github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/core/types"
)

// testService builds a ChainService wired with sensible test defaults. The
// fake client is injected per chain by the caller.
func testService(t *testing.T) *ChainService {
	t.Helper()
	svc := NewChainService(time.Second, 1000, 1, nil).
		WithShardSize(5).
		WithShardRetries(3).
		WithReconnects(3, 10*time.Millisecond).
		WithPollInterval(25 * time.Millisecond)
	return svc
}

func eventQuery(t *testing.T) *dsl.QuerySchema {
	t.Helper()
	schema, err := dsl.NewSchema("../test")
	if err != nil {
		t.Fatalf("loading test schema: %v", err)
	}
	for _, q := range schema.QuerySchemas {
		if q.HasContractEvents() {
			return q
		}
	}
	t.Fatal("no event query found in test schema")
	return nil
}

func transferTopic(t *testing.T, q *dsl.QuerySchema) common.Hash {
	t.Helper()
	cs := q.ContractSchemas[0]
	ev := cs.Events[0]
	topic, err := generate.GetTopic(ev.Name(), cs.Abi)
	if err != nil {
		t.Fatal(err)
	}
	return topic
}

// makeLog builds a Transfer-style log with non-empty data.
func makeLog(addr common.Address, block, txIndex, index uint64, topic common.Hash) types.Log {
	return types.Log{
		Address:     addr,
		Topics:      []common.Hash{topic, common.HexToHash("0x1"), common.HexToHash("0x2")},
		Data:        common.Hex2Bytes("0000000000000000000000000000000000000000000000000000000000000003"),
		BlockNumber: block,
		TxIndex:     uint(txIndex),
		Index:       uint(index),
		TxHash:      common.BigToHash(big.NewInt(int64(block*100 + txIndex))),
		BlockHash:   common.BigToHash(big.NewInt(int64(block))),
	}
}

// collect drains a result channel into a slice until it is closed.
func collect(ch <-chan apolloTypes.CallResult) []apolloTypes.CallResult {
	var out []apolloTypes.CallResult
	for r := range ch {
		out = append(out, r)
	}
	return out
}

func successfulResults(rs []apolloTypes.CallResult) []apolloTypes.CallResult {
	var ok []apolloTypes.CallResult
	for _, r := range rs {
		if r.Err == nil {
			ok = append(ok, r)
		}
	}
	return ok
}

// TestBackfillHistoricalRunsAllShards verifies a historical-only event query
// processes every shard exactly once per unique log and then stops.
func TestBackfillHistoricalRunsAllShards(t *testing.T) {
	svc := testService(t)
	q := eventQuery(t)
	addr := q.ContractSchemas[0].Address()
	topic := transferTopic(t, q)

	client := newFakeClient()
	for b := int64(100); b <= 130; b++ {
		client.addHeader(b)
	}
	// One log every other block.
	for b := uint64(100); b <= 130; b += 2 {
		client.addLog(makeLog(addr, b, 0, 0, topic))
	}
	svc.clients[q.Chain] = client

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	out := make(chan apolloTypes.CallResult, 128)

	err := svc.runEventQuery(ctx, q, apolloTypes.ApolloOpts{ /* historical */ }, out)
	close(out)
	if err != nil {
		t.Fatalf("runEventQuery: %v", err)
	}

	got := successfulResults(collect(out))
	if want := uint64(16); uint64(len(got)) != want { // blocks 100..130 step 2
		t.Fatalf("expected %d results, got %d", want, len(got))
	}

	// Blocks must be delivered in ascending order.
	for i := 1; i < len(got); i++ {
		if got[i].BlockNumber < got[i-1].BlockNumber {
			t.Fatalf("results out of order at %d", i)
		}
	}
}

// TestBackfillShardRetryNoDupes verifies that a shard which fails and retries
// still produces every log exactly once (no duplicates), and that the query
// does not restart from the beginning.
func TestBackfillShardRetryNoDupes(t *testing.T) {
	svc := testService(t)
	q := eventQuery(t)
	addr := q.ContractSchemas[0].Address()
	topic := transferTopic(t, q)

	client := newFakeClient()
	for b := int64(100); b <= 130; b++ {
		client.addHeader(b)
	}
	for b := uint64(100); b <= 130; b++ {
		client.addLog(makeLog(addr, b, 0, 0, topic))
	}
	// Fail the first shard [100,104] twice, then succeed.
	client.failRange = [2]int64{100, 104}
	client.failCount = 2
	client.filterErr = errors.New("node timeout")
	svc.clients[q.Chain] = client

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	out := make(chan apolloTypes.CallResult, 256)

	err := svc.runEventQuery(ctx, q, apolloTypes.ApolloOpts{}, out)
	close(out)
	if err != nil {
		t.Fatalf("expected shard retry to recover, got %v", err)
	}

	got := successfulResults(collect(out))
	if want := uint64(31); uint64(len(got)) != want { // 100..130 inclusive
		t.Fatalf("expected %d unique results after retries, got %d", want, len(got))
	}

	seen := map[string]bool{}
	for _, r := range got {
		key := fmt.Sprintf("%d-%d", r.BlockNumber, r.LogIndex)
		if seen[key] {
			t.Fatalf("duplicate row emitted for %s", key)
		}
		seen[key] = true
	}

	// The first shard must have been requested more than once; later shards
	// should not restart from block 100 beyond the retried one.
	if client.filterCalls <= 1 {
		t.Fatalf("expected repeated filter calls due to retry, got %d", client.filterCalls)
	}
}

// TestShardRetriesExhaustedFailsQuery verifies that exceeding the retry limit
// fails the query fatally (the runner returns an error) instead of looping.
func TestShardRetriesExhaustedFailsQuery(t *testing.T) {
	svc := testService(t)
	q := eventQuery(t)
	addr := q.ContractSchemas[0].Address()
	topic := transferTopic(t, q)

	client := newFakeClient()
	for b := int64(100); b <= 130; b++ {
		client.addHeader(b)
	}
	client.addLog(makeLog(addr, 100, 0, 0, topic))
	// Every request touching the first shard fails no matter how far it is
	// split, so the bounded retries must eventually give up.
	client.failRange = [2]int64{0, 1 << 30}
	client.failCount = 100000
	client.filterErr = errors.New("permanent node failure")
	svc.clients[q.Chain] = client

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	out := make(chan apolloTypes.CallResult, 64)

	err := svc.runEventQuery(ctx, q, apolloTypes.ApolloOpts{}, out)
	close(out)
	if err == nil {
		t.Fatal("expected fatal error after exhausting shard retries")
	}
}

// TestHybridHandoffNoGapNoDuplicate drives a backfill query into realtime,
// then delivers live logs (some in the overlapping catch-up window) and asserts
// every block is seen exactly once.
func TestHybridHandoffNoGapNoDuplicate(t *testing.T) {
	svc := testService(t)
	q := eventQuery(t)
	addr := q.ContractSchemas[0].Address()
	topic := transferTopic(t, q)

	client := newFakeClient()
	// Pin the head at 110 until the first subscription exists. The very first
	// realtime catch-up therefore sees head == lastConfirmed and does nothing;
	// once subscribed the head advances to 116 and the next head-poll must
	// recover blocks 111..115 via the catch-up filter.
	head := int64(110)
	advanced := int64(116)
	client.headOverride = &head
	client.headAfterSubscribe = &advanced
	for b := int64(100); b <= 116; b++ {
		client.addHeader(b)
	}
	for b := uint64(100); b <= 115; b++ {
		client.addLog(makeLog(addr, b, 0, 0, topic))
	}
	svc.clients[q.Chain] = client

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	out := make(chan apolloTypes.CallResult, 256)

	var wg sync.WaitGroup
	wg.Add(1)
	var runErr error
	go func() {
		defer wg.Done()
		runErr = svc.runEventQuery(ctx, q, apolloTypes.ApolloOpts{Backfill: true}, out)
	}()

	// Wait until the first subscription is established (backfill done).
	waitFor(t, func() bool { return client.latestSub() != nil }, time.Second)

	// The head has advanced to 116; the head-poll catch-up recovers blocks
	// 111..115 first. Wait until that range has actually been requested.
	waitFor(t, func() bool {
		client.mu.Lock()
		defer client.mu.Unlock()
		return client.catchUpCalls > 0 && client.catchUpMinFrom >= 111 && client.catchUpMinFrom < 1<<40
	}, time.Second)
	time.Sleep(50 * time.Millisecond)

	// Only after the gap has been filled does block 116 arrive live through
	// the subscription, mirroring how a node delivers blocks in order.
	client.deliver(makeLog(addr, 116, 0, 0, topic))
	time.Sleep(50 * time.Millisecond)
	cancel()
	wg.Wait()
	close(out)
	if runErr != nil {
		t.Fatalf("hybrid run: %v", runErr)
	}

	got := successfulResults(collect(out))
	blocks := map[uint64]int{}
	for _, r := range got {
		blocks[r.BlockNumber]++
	}
	for b := uint64(100); b <= 116; b++ {
		if blocks[b] != 1 {
			t.Fatalf("block %d emitted %d times, want exactly 1", b, blocks[b])
		}
	}
}

// TestRealtimeReconnectCatchUp verifies that after a subscription drop, the
// runner re-filters from the last confirmed block and re-subscribes, without
// losing or duplicating events.
func TestRealtimeReconnectCatchUp(t *testing.T) {
	svc := testService(t)
	q := eventQuery(t)
	addr := q.ContractSchemas[0].Address()
	topic := transferTopic(t, q)

	client := newFakeClient()
	// Pin the head at 100 at startup, so lastConfirmed starts at 100 and the
	// blocks produced later are all strictly above it.
	head := int64(100)
	client.headOverride = &head
	for b := int64(100); b <= 106; b++ {
		client.addHeader(b)
	}
	svc.clients[q.Chain] = client

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	out := make(chan apolloTypes.CallResult, 256)

	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		_ = svc.runEventQuery(ctx, q, apolloTypes.ApolloOpts{Realtime: true}, out)
	}()

	waitFor(t, func() bool { return client.latestSub() != nil }, time.Second)

	// Live log at block 101 processed by the subscription.
	head = 101
	client.addLog(makeLog(addr, 101, 0, 0, topic))
	client.deliver(makeLog(addr, 101, 0, 0, topic))

	// Drop the subscription first, then produce blocks while down, so the
	// reconnect catch-up is guaranteed to be what recovers them.
	client.latestSub().drop(errors.New("connection reset by peer"))
	head = 104
	for b := int64(102); b <= 104; b++ {
		client.addLog(makeLog(addr, uint64(b), 0, 0, topic))
	}

	// After reconnect, a fresh live log.
	waitFor(t, func() bool {
		client.mu.Lock()
		defer client.mu.Unlock()
		return len(client.subs) >= 2
	}, time.Second)

	head = 105
	client.addLog(makeLog(addr, 105, 0, 0, topic))
	client.deliver(makeLog(addr, 105, 0, 0, topic))

	time.Sleep(100 * time.Millisecond)
	cancel()
	wg.Wait()
	close(out)

	got := successfulResults(collect(out))
	blocks := map[uint64]int{}
	for _, r := range got {
		blocks[r.BlockNumber]++
	}
	for _, b := range []uint64{101, 102, 103, 104, 105} {
		if blocks[b] != 1 {
			t.Fatalf("block %d emitted %d times after reconnect, want 1", b, blocks[b])
		}
	}
	if len(client.subs) < 2 {
		t.Fatalf("expected a re-subscription, got %d", len(client.subs))
	}
}

// TestReconnectLimitExceededFails verifies the runner gives up with an error
// after the configured number of reconnect attempts rather than looping forever.
func TestReconnectLimitExceededFails(t *testing.T) {
	svc := testService(t)
	q := eventQuery(t)
	client := newFakeClient()
	for b := int64(100); b <= 102; b++ {
		client.addHeader(b)
	}
	// Every subscription attempt fails.
	client.subFailures = 100
	client.subErr = errors.New("subscription rejected")
	svc.clients[q.Chain] = client

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	out := make(chan apolloTypes.CallResult, 64)

	err := svc.runEventQuery(ctx, q, apolloTypes.ApolloOpts{Realtime: true}, out)
	close(out)
	if err == nil {
		t.Fatal("expected fatal error after reconnect limit exceeded")
	}
	if client.subAttempts < svc.maxReconnects {
		t.Fatalf("expected at least %d subscription attempts, got %d", svc.maxReconnects, client.subAttempts)
	}
}

// TestQueryIsolation verifies one query failing does not close or block another
// query's channel and the shared fan-in still delivers the healthy query's rows.
func TestQueryIsolation(t *testing.T) {
	svc := testService(t)
	q := eventQuery(t)
	addr := q.ContractSchemas[0].Address()
	topic := transferTopic(t, q)

	good := newFakeClient()
	bad := newFakeClient()
	for b := int64(100); b <= 104; b++ {
		good.addHeader(b)
		bad.addHeader(b)
	}
	for b := uint64(100); b <= 104; b++ {
		good.addLog(makeLog(addr, b, 0, 0, topic))
	}
	bad.failRange = [2]int64{0, 1 << 30}
	bad.failCount = 100000
	bad.filterErr = errors.New("boom")

	goodQuery := *q
	goodQuery.Name = "good_query"
	badQuery := *q
	badQuery.Name = "bad_query"

	svc.clients["ethereum-good"] = good
	svc.clients["ethereum-bad"] = bad
	goodQuery.Chain = "ethereum-good"
	badQuery.Chain = "ethereum-bad"

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	shared := make(chan apolloTypes.CallResult, 256)

	var wg sync.WaitGroup
	wg.Add(2)
	var badErr error
	go func() { defer wg.Done(); _ = svc.runEventQuery(ctx, &goodQuery, apolloTypes.ApolloOpts{}, shared) }()
	go func() { defer wg.Done(); badErr = svc.runEventQuery(ctx, &badQuery, apolloTypes.ApolloOpts{}, shared) }()
	wg.Wait()
	close(shared)

	if badErr == nil {
		t.Fatal("expected bad query to fail")
	}

	goodRows := 0
	for _, cr := range collect(shared) {
		if cr.Err == nil && cr.QueryName == "good_query" {
			goodRows++
		}
	}
	if goodRows != 5 {
		t.Fatalf("healthy query should still deliver 5 rows, got %d", goodRows)
	}
}

// TestGracefulShutdownDrainsResults verifies that cancelling the context stops
// new work and lets the runner return without error.
func TestGracefulShutdownDrainsResults(t *testing.T) {
	svc := testService(t)
	q := eventQuery(t)
	addr := q.ContractSchemas[0].Address()
	topic := transferTopic(t, q)

	client := newFakeClient()
	for b := int64(100); b <= 120; b++ {
		client.addHeader(b)
	}
	for b := uint64(100); b <= 120; b++ {
		client.addLog(makeLog(addr, b, 0, 0, topic))
	}
	svc.clients[q.Chain] = client

	ctx, cancel := context.WithCancel(context.Background())
	out := make(chan apolloTypes.CallResult, 256)

	errCh := make(chan error, 1)
	go func() { errCh <- svc.runEventQuery(ctx, q, apolloTypes.ApolloOpts{}, out) }()

	time.Sleep(30 * time.Millisecond)
	cancel()
	select {
	case err := <-errCh:
		if err != nil {
			t.Fatalf("shutdown should not be an error, got %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("runner did not stop after context cancellation")
	}
}

func waitFor(t *testing.T, cond func() bool, timeout time.Duration) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatal("condition not met before timeout")
}
