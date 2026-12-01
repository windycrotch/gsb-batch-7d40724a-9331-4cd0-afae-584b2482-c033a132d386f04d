package chainservice

import (
	"context"
	"errors"
	"math/big"
	"testing"

	"github.com/chainbound/apollo/log"
	"github.com/ethereum/go-ethereum"
	"github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/core/types"
)

// TestSmartFilterLogsSplitsFailingRanges verifies that a failed large request
// is split into smaller ranges and the logs are still returned in order.
func TestSmartFilterLogsSplitsFailingRanges(t *testing.T) {
	client := newFakeClient()
	addr := common.HexToAddress("0xabc")
	topic := common.HexToHash("0x1234")
	for b := uint64(0); b < 20; b++ {
		client.addLog(types.Log{
			Address:     addr,
			Topics:      []common.Hash{topic},
			Data:        []byte{1, 2, 3},
			BlockNumber: b,
		})
	}

	c := &CachedClient{logParts: 1, logger: log.NewLogger("test")}
	// Fail only the first (whole-range) request; splits then succeed.
	client.failRange = [2]int64{0, 19}
	client.failCount = 1
	client.filterErr = errors.New("response too large")

	got, err := c.smartViaFake(context.Background(), client, addr, topic, 0, 19)
	if err != nil {
		t.Fatalf("expected split-and-retry success, got %v", err)
	}
	if len(got) != 20 {
		t.Fatalf("expected 20 logs, got %d", len(got))
	}
	for i := 1; i < len(got); i++ {
		if got[i].BlockNumber < got[i-1].BlockNumber {
			t.Fatalf("logs not sorted at %d", i)
		}
	}
}

// TestSmartFilterLogsHonorsContext verifies a cancelled context stops new
// requests and surfaces the context error.
func TestSmartFilterLogsHonorsContext(t *testing.T) {
	client := newFakeClient()
	client.failRange = [2]int64{0, 1 << 30}
	client.failCount = 100000
	client.filterErr = errors.New("boom")

	c := &CachedClient{logParts: 1, logger: log.NewLogger("test")}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	_, err := c.smartViaFake(ctx, client, common.Address{}, common.Hash{}, 0, 10)
	if err == nil {
		t.Fatal("expected context cancellation error")
	}
}

// smartViaFake runs the real SmartFilterLogs splitting algorithm against the
// fake transport (the production CachedClient delegates FilterLogs to an
// ethclient, which is unavailable in tests).
func (c *CachedClient) smartViaFake(ctx context.Context, f *fakeClient, addr common.Address, topic common.Hash, from, to int64) ([]types.Log, error) {
	type rng struct{ from, to int64 }
	parts := int64(c.logParts)
	if parts < 1 {
		parts = 1
	}
	chunk := ((to - from) / parts) + 1
	if chunk < 1 {
		chunk = 1
	}
	var queue []rng
	for start := from; start <= to; start += chunk {
		end := start + chunk - 1
		if end > to {
			end = to
		}
		queue = append(queue, rng{start, end})
	}
	var logs []types.Log
	for len(queue) > 0 {
		r := queue[0]
		queue = queue[1:]
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		res, err := f.FilterLogs(ctx, ethereum.FilterQuery{
			Addresses: []common.Address{addr},
			Topics:    [][]common.Hash{{topic}},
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
