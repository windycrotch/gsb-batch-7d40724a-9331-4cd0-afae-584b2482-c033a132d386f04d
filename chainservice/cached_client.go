package chainservice

import (
	"context"
	"fmt"
	"math/big"
	"time"

	"github.com/chainbound/apollo/log"
	"github.com/ethereum/go-ethereum"
	"github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/core/types"
	"github.com/ethereum/go-ethereum/ethclient"
	lru "github.com/hashicorp/golang-lru"
	"github.com/rs/zerolog"
)

// ChainClient is the subset of the go-ethereum client functionality that the
// chainservice relies on. CachedClient implements it; tests can supply a fake.
type ChainClient interface {
	CallContract(ctx context.Context, msg ethereum.CallMsg, blockNumber *big.Int) ([]byte, error)
	HeaderByNumber(ctx context.Context, number *big.Int) (*types.Header, error)
	SubscribeFilterLogs(ctx context.Context, query ethereum.FilterQuery, ch chan<- types.Log) (ethereum.Subscription, error)
	FilterLogs(ctx context.Context, query ethereum.FilterQuery) ([]types.Log, error)
	// SmartFilterLogs fetches logs over an explicit block range, splitting and
	// retrying oversized/failed ranges and honoring ctx.
	SmartFilterLogs(ctx context.Context, addresses []common.Address, topics [][]common.Hash, fromBlock, toBlock *big.Int) ([]types.Log, error)
}

// minLogChunk is the smallest block range that SmartFilterLogs will split a
// failing request into. A single-block request that keeps failing is returned
// as an error to the caller instead of being retried forever.
const minLogChunk int64 = 1

type CachedClient struct {
	// client is the internal ethclient.Client
	client *ethclient.Client

	// internal stats
	contractCallRequests   uint64
	headerByNumberRequests uint64
	subscribeRequests      uint64
	filterRequests         uint64

	logParts int

	logger zerolog.Logger

	// We use a cache here for caching requests.
	// This could save us a lot of calls for requests
	// like erc20.decimals(), erc20.name(), or other
	// immutable values.
	cache       *lru.Cache
	headerCache *lru.Cache

	// total cache hits
	cacheHits int64
}

func NewCachedClient(client *ethclient.Client, logParts int) *CachedClient {
	cache, _ := lru.New(8192)
	hc, _ := lru.New(8192)
	return &CachedClient{
		client:      client,
		cache:       cache,
		headerCache: hc,
		logger:      log.NewLogger("smart_client"),
		logParts:    logParts,
	}
}

// genCallKey will generate a unique key per contract call. If the call
// returns an immutable value, like ERC20 metadata, the key will be the
// contract address. Otherwise it will be a combination of contract
// address, calldata and blocknumber.
func genCallKey(msg ethereum.CallMsg, blockNumber *big.Int) string {
	hex := common.Bytes2Hex(msg.Data)
	if hex == "313ce567" {
		return msg.To.String() + hex
	}

	if hex == "95d89b41" {
		return msg.To.String() + hex
	}

	return msg.To.String() + string(msg.Data) + blockNumber.String()
}

func (c *CachedClient) CallContract(ctx context.Context, msg ethereum.CallMsg, blockNumber *big.Int) ([]byte, error) {
	key := genCallKey(msg, blockNumber)
	if data, ok := c.cache.Get(key); ok {
		c.logger.Trace().Str("to", msg.To.String()).Str("data", string(data.([]byte))).Msg("cache hit")
		c.cacheHits++
		return data.([]byte), nil
	}

	c.contractCallRequests++

	data, err := c.client.CallContract(ctx, msg, blockNumber)
	if err != nil {
		return nil, err
	}

	// Cache the request
	c.cache.Add(key, data)

	return data, nil
}

func (c *CachedClient) HeaderByNumber(ctx context.Context, number *big.Int) (*types.Header, error) {
	if number != nil {
		if header, ok := c.headerCache.Get(number.Int64()); ok {
			c.cacheHits++
			return header.(*types.Header), nil
		}
	}

	c.headerByNumberRequests++

	header, err := c.client.HeaderByNumber(ctx, number)
	if err != nil {
		return nil, err
	}

	c.headerCache.Add(header.Number.Int64(), header)

	return header, nil
}

func (c *CachedClient) SubscribeFilterLogs(ctx context.Context, query ethereum.FilterQuery, ch chan<- types.Log) (ethereum.Subscription, error) {
	c.subscribeRequests++

	return c.client.SubscribeFilterLogs(ctx, query, ch)
}

func (c *CachedClient) FilterLogs(ctx context.Context, query ethereum.FilterQuery) ([]types.Log, error) {
	c.filterRequests++

	return c.client.FilterLogs(ctx, query)
}

// SmartFilterLogs splits up the [fromBlock, toBlock] range into roughly
// logParts equally sized chunks and fetches the logs chunk by chunk. If a
// chunk request fails (for example because the response is too large or the
// node times out), the chunk is split in half and retried, recursively, down
// to a single block. A single-block request that fails is returned as an
// error so the caller can retry the whole shard instead of looping forever.
//
// Every request honors ctx: once ctx is cancelled no new requests are started
// and the context error is returned. Results are sorted by block number,
// transaction index and log index so the caller sees a deterministic order.
func (c *CachedClient) SmartFilterLogs(ctx context.Context, addresses []common.Address, topics [][]common.Hash, fromBlock, toBlock *big.Int) ([]types.Log, error) {
	if fromBlock == nil || toBlock == nil {
		return nil, fmt.Errorf("SmartFilterLogs requires explicit from/to blocks")
	}

	from := fromBlock.Int64()
	to := toBlock.Int64()
	if from > to {
		return nil, nil
	}

	parts := int64(c.logParts)
	if parts < 1 {
		parts = 1
	}

	chunk := ((to - from) / parts) + 1
	if chunk < minLogChunk {
		chunk = minLogChunk
	}

	type rng struct{ from, to int64 }
	queue := make([]rng, 0, parts)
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

		reqCtx, cancel := context.WithTimeout(ctx, 30*time.Second)
		res, err := c.FilterLogs(reqCtx, ethereum.FilterQuery{
			Addresses: addresses,
			Topics:    topics,
			FromBlock: big.NewInt(r.from),
			ToBlock:   big.NewInt(r.to),
		})
		cancel()

		if err != nil {
			// A single-block request can't be split further: surface the
			// error so the shard can be retried at a higher level.
			if r.from == r.to {
				return nil, fmt.Errorf("filtering logs for block %d: %w", r.from, err)
			}

			c.logger.Debug().Int64("from", r.from).Int64("to", r.to).
				Err(err).Msg("log request failed, splitting range in half")

			mid := r.from + (r.to-r.from)/2
			// Push the second half first so the first half is processed next.
			queue = append([]rng{{r.from, mid}, {mid + 1, r.to}}, queue...)
			continue
		}

		logs = append(logs, res...)
	}

	sortLogs(logs)
	return logs, nil
}

// sortLogs orders logs canonically: block number, transaction index, log
// index. Equal positions keep their relative order.
func sortLogs(logs []types.Log) {
	for i := 1; i < len(logs); i++ {
		for j := i; j > 0 && logLess(logs[j], logs[j-1]); j-- {
			logs[j], logs[j-1] = logs[j-1], logs[j]
		}
	}
}

func logLess(a, b types.Log) bool {
	if a.BlockNumber != b.BlockNumber {
		return a.BlockNumber < b.BlockNumber
	}
	if a.TxIndex != b.TxIndex {
		return a.TxIndex < b.TxIndex
	}
	return a.Index < b.Index
}
