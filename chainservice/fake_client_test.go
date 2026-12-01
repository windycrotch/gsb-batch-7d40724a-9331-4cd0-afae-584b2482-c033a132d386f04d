package chainservice

import (
	"context"
	"math/big"
	"sync"

	"github.com/ethereum/go-ethereum"
	"github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/core/types"
)

// fakeSubscription is a test ethereum.Subscription. Logs are delivered by
// sending on Logs(); Err() is closed (or receives CloseErr) to signal a drop.
type fakeSubscription struct {
	errChan chan error
	logs    chan types.Log
	closed  bool
	mu      sync.Mutex
}

func newFakeSubscription(buffer int) *fakeSubscription {
	return &fakeSubscription{
		errChan: make(chan error, 1),
		logs:    make(chan types.Log, buffer),
	}
}

func (f *fakeSubscription) Unsubscribe() {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.closed {
		return
	}
	f.closed = true
	close(f.errChan)
}

func (f *fakeSubscription) Err() <-chan error { return f.errChan }

// drop simulates the node dropping the subscription.
func (f *fakeSubscription) drop(err error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.closed {
		return
	}
	f.errChan <- err
}

// fakeClient is an in-memory ChainClient for tests. FilterLogs returns the
// stored logs in a range and can be programmed to fail a configurable number
// of times for a given range to exercise shard splitting and retries.
type fakeClient struct {
	mu sync.Mutex

	allLogs     []types.Log
	headers     map[int64]*types.Header
	subs        []*fakeSubscription
	subLogChans []chan<- types.Log
	subAttempts int
	subFailures int // number of SubscribeFilterLogs calls that fail before succeeding
	subErr      error
	filterCalls int
	// catchUpCalls counts FilterLogs requests made after the first
	// subscription was established (i.e. realtime catch-up requests).
	catchUpCalls int
	// catchUpMinFrom records the smallest FromBlock seen in a
	// post-subscription catch-up request, so a test can wait until the runner
	// has actually reached the advanced chain head.
	catchUpMinFrom int64
	failRange      [2]int64 // inclusive range whose requests fail
	failCount      int      // how many times the failing range errors
	filterErr      error
	callContract   []byte
	// headOverride, when non-nil, is returned for a nil (latest) block request.
	// Tests flip it to simulate the chain head advancing after backfill.
	headOverride *int64
	// headAfterSubscribe, when non-nil, is returned for nil (latest) block
	// requests made after the first subscription exists. This lets a test keep
	// the head pinned during the initial catch-up, then deterministically
	// advance it for subsequent polls.
	headAfterSubscribe *int64
}

func newFakeClient() *fakeClient {
	return &fakeClient{
		headers:        make(map[int64]*types.Header),
		failRange:      [2]int64{-1, -1},
		catchUpMinFrom: 1 << 62,
	}
}

func (f *fakeClient) addHeader(number int64) {
	f.headers[number] = &types.Header{Number: big.NewInt(number), Time: uint64(1000 + number)}
}

func (f *fakeClient) addLog(l types.Log) { f.allLogs = append(f.allLogs, l) }

func (f *fakeClient) CallContract(ctx context.Context, msg ethereum.CallMsg, blockNumber *big.Int) ([]byte, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.callContract, nil
}

func (f *fakeClient) HeaderByNumber(ctx context.Context, number *big.Int) (*types.Header, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if number == nil {
		if f.headAfterSubscribe != nil && len(f.subs) > 0 {
			n := *f.headAfterSubscribe
			return &types.Header{Number: big.NewInt(n), Time: uint64(1000 + n)}, nil
		}
		if f.headOverride != nil {
			n := *f.headOverride
			return &types.Header{Number: big.NewInt(n), Time: uint64(1000 + n)}, nil
		}
		var max int64
		for n := range f.headers {
			if n > max {
				max = n
			}
		}
		return f.headers[max], nil
	}
	h, ok := f.headers[number.Int64()]
	if !ok {
		return &types.Header{Number: big.NewInt(number.Int64()), Time: uint64(1000 + number.Int64())}, nil
	}
	return h, nil
}

func (f *fakeClient) SubscribeFilterLogs(ctx context.Context, query ethereum.FilterQuery, ch chan<- types.Log) (ethereum.Subscription, error) {
	f.mu.Lock()
	f.subAttempts++
	if f.subFailures > 0 {
		f.subFailures--
		err := f.subErr
		f.mu.Unlock()
		return nil, err
	}
	sub := newFakeSubscription(32)
	f.subs = append(f.subs, sub)
	f.subLogChans = append(f.subLogChans, ch)
	f.mu.Unlock()
	return sub, nil
}

// deliver pushes a log through every active subscription channel.
func (f *fakeClient) deliver(l types.Log) {
	f.mu.Lock()
	chans := append([]chan<- types.Log(nil), f.subLogChans...)
	f.mu.Unlock()
	for _, ch := range chans {
		ch <- l
	}
}

func (f *fakeClient) latestSub() *fakeSubscription {
	f.mu.Lock()
	defer f.mu.Unlock()
	if len(f.subs) == 0 {
		return nil
	}
	return f.subs[len(f.subs)-1]
}

func (f *fakeClient) FilterLogs(ctx context.Context, query ethereum.FilterQuery) ([]types.Log, error) {
	f.mu.Lock()
	f.filterCalls++
	if len(f.subs) > 0 {
		f.catchUpCalls++
		if from := query.FromBlock.Int64(); from < f.catchUpMinFrom {
			f.catchUpMinFrom = from
		}
	}

	from := query.FromBlock.Int64()
	to := query.ToBlock.Int64()
	if f.failCount > 0 && from >= f.failRange[0] && to <= f.failRange[1] {
		f.failCount--
		err := f.filterErr
		f.mu.Unlock()
		return nil, err
	}
	logs := append([]types.Log(nil), f.allLogs...)
	f.mu.Unlock()

	var out []types.Log
	for _, l := range logs {
		if int64(l.BlockNumber) < from || int64(l.BlockNumber) > to {
			continue
		}
		if len(query.Addresses) > 0 && l.Address != query.Addresses[0] {
			continue
		}
		if len(query.Topics) > 0 && len(query.Topics[0]) > 0 && (len(l.Topics) == 0 || l.Topics[0] != query.Topics[0][0]) {
			continue
		}
		out = append(out, l)
	}
	sortLogs(out)
	return out, nil
}

func (f *fakeClient) SmartFilterLogs(ctx context.Context, addresses []common.Address, topics [][]common.Hash, fromBlock, toBlock *big.Int) ([]types.Log, error) {
	// Mirror the real range-splitting implementation against the fake
	// FilterLogs so splitting/backoff behavior is exercised end to end.
	return fakeSmartFilter(ctx, f, addresses, topics, fromBlock.Int64(), toBlock.Int64())
}

// fakeSmartFilter mirrors CachedClient.SmartFilterLogs but uses the fake's
// FilterLogs as the transport.
func fakeSmartFilter(ctx context.Context, f *fakeClient, addresses []common.Address, topics [][]common.Hash, from, to int64) ([]types.Log, error) {
	type rng struct{ from, to int64 }
	queue := []rng{{from, to}}
	var logs []types.Log

	for len(queue) > 0 {
		r := queue[0]
		queue = queue[1:]
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		res, err := f.FilterLogs(ctx, ethereum.FilterQuery{
			Addresses: addresses,
			Topics:    topics,
			FromBlock: big.NewInt(r.from),
			ToBlock:   big.NewInt(r.to),
		})
		if err != nil {
			if r.from == r.to {
				return nil, err
			}
			mid := r.from + (r.to-r.from)/2
			queue = append([]rng{{r.from, mid}, {mid + 1, r.to}}, queue...)
			continue
		}
		logs = append(logs, res...)
	}
	sortLogs(logs)
	return logs, nil
}
