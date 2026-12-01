package chainservice

import (
	"context"
	"errors"
	"fmt"
	"math/big"
	"sync"
	"time"

	"github.com/chainbound/apollo/bindings/erc20"
	"github.com/chainbound/apollo/dsl"
	"github.com/chainbound/apollo/log"
	apolloTypes "github.com/chainbound/apollo/types"

	"github.com/ethereum/go-ethereum/accounts/abi/bind"
	"github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/ethclient"
	"github.com/rs/zerolog"
	"go.uber.org/ratelimit"
)

// defaultShardSize is the default amount of blocks a single historical
// backfill shard spans. A failing shard is retried independently, so smaller
// shards mean less rework on failure at the cost of more requests.
const defaultShardSize int64 = 10000

type ChainService struct {
	logger zerolog.Logger

	// clients is a map that keeps a ChainClient per chain
	clients map[apolloTypes.Chain]ChainClient
	// rawClients keeps the underlying ethclient per chain, used for the
	// non-cached convenience calls (Balance, TokenBalance).
	rawClients map[apolloTypes.Chain]*ethclient.Client
	// blockDaters is a map that keeps a BlockDater per chain
	blockDaters map[apolloTypes.Chain]BlockDater

	// actionsPerSecond defines how many atomic actions can be executed per second.
	// It acts as an internal rate-limiter and can be set with the --rate-limit option.
	actionsPerSecond int
	// rateLimiter is the actual rate limiter which uses actionsPerSecond. Every time an atomic that contains
	// network requests is started, we call rateLimiter.Take(), which will block if the bucket is full.
	rateLimiter ratelimit.Limiter

	// rpcs is a map from a chain to an api url.
	rpcs map[apolloTypes.Chain]string

	// defaultTimeout is the default timeout after which any network request
	// that the chainservice makes will time out.
	defaultTimeout time.Duration

	// shardSize is the block range of a single historical backfill shard.
	shardSize int64
	// shardRetries bounds how often a failing shard is retried.
	shardRetries int
	// maxReconnects bounds how often a dropped realtime subscription is
	// re-established before the query fails fatally.
	maxReconnects int
	// reconnectBackoff is the base delay between reconnect attempts.
	reconnectBackoff time.Duration
	// pollInterval is how often a healthy realtime subscription polls the
	// chain head to recover blocks the node did not push.
	pollInterval time.Duration

	// shutdown is closed when the service should stop initiating new work
	// (interrupt signal). In-flight requests are still allowed to finish.
	shutdown chan struct{}

	// startTime is populated when chainservice.Start is called. Used by metrics.
	startTime time.Time

	// processingTime is populated when the schema is completed.
	processingTime time.Duration

	logParts int
}

func NewChainService(defaultTimeout time.Duration, actionsPerSecond, logParts int, rpcs map[apolloTypes.Chain]string) *ChainService {
	return &ChainService{
		defaultTimeout:   defaultTimeout,
		actionsPerSecond: actionsPerSecond,
		rpcs:             rpcs,
		clients:          make(map[apolloTypes.Chain]ChainClient),
		rawClients:       make(map[apolloTypes.Chain]*ethclient.Client),
		blockDaters:      make(map[apolloTypes.Chain]BlockDater),
		rateLimiter:      ratelimit.New(actionsPerSecond),
		logger:           log.NewLogger("chainservice"),
		logParts:         logParts,
		shardSize:        defaultShardSize,
		shutdown:         make(chan struct{}),
	}
}

// Shutdown signals the service to stop initiating new requests. In-flight
// requests are allowed to complete and their results are drained.
func (c *ChainService) Shutdown() {
	select {
	case <-c.shutdown:
		// Already closed.
	default:
		close(c.shutdown)
	}
}

// ctxDone returns a channel that is closed on shutdown.
func (c *ChainService) ctxDone() <-chan struct{} {
	return c.shutdown
}

// WithShardRetries configures the maximum amount of retries for a single
// historical shard and returns the service.
func (c *ChainService) WithShardRetries(n int) *ChainService {
	c.shardRetries = n
	return c
}

// WithReconnects configures the maximum amount of subscription reconnect
// attempts and the base backoff between them, and returns the service.
func (c *ChainService) WithReconnects(maxAttempts int, backoff time.Duration) *ChainService {
	c.maxReconnects = maxAttempts
	c.reconnectBackoff = backoff
	return c
}

// WithPollInterval overrides the head-poll interval used while a realtime
// subscription is healthy. Mainly useful for tests.
func (c *ChainService) WithPollInterval(d time.Duration) *ChainService {
	if d > 0 {
		c.pollInterval = d
	}
	return c
}

// WithShardSize overrides the default historical shard size (blocks per shard)
// and returns the service. Mainly useful for tests.
func (c *ChainService) WithShardSize(size int64) *ChainService {
	if size > 0 {
		c.shardSize = size
	}
	return c
}

// Connect will create a CachedClient and a BlockDater for the given chain
// and store them in the maps.
func (c *ChainService) Connect(ctx context.Context, chain apolloTypes.Chain) (*ChainService, error) {
	client, err := ethclient.DialContext(ctx, c.rpcs[chain])
	if err != nil {
		return nil, fmt.Errorf("Connect: %w", err)
	}

	c.logger.Debug().Str("rpc", c.rpcs[chain]).Msg("connected to rpc")

	cached := NewCachedClient(client, c.logParts)
	c.clients[chain] = cached
	c.rawClients[chain] = client
	c.blockDaters[chain] = NewBlockDater(client)
	return c, nil
}

// Start sets up and runs every query in the schema concurrently. Each query
// gets its own goroutine and result channel, so a query ending or failing can
// never close or block another query's channel. Results from every query are
// fanned into the single `out` channel, which is closed once all queries have
// stopped. The returned error is nil when every query completed successfully;
// otherwise it joins the fatal query errors (for example exhausted shard
// retries or reconnect attempts). Results that were already written are
// retained regardless of the returned error.
//
// Start blocks until every query has finished or ctx is cancelled. When ctx is
// cancelled (interrupt signal) no new network requests are started, in-flight
// requests are allowed to finish and their results are drained before return.
func (c *ChainService) Start(ctx context.Context, schema *dsl.DynamicSchema, opts apolloTypes.ApolloOpts, out chan<- apolloTypes.CallResult) (err error) {
	c.startTime = time.Now()
	if c.shardRetries == 0 {
		c.shardRetries = opts.ShardRetries
	}
	if c.maxReconnects == 0 {
		c.maxReconnects = opts.MaxReconnects
	}
	if c.reconnectBackoff == 0 {
		c.reconnectBackoff = opts.ReconnectBackoff
	}
	if c.pollInterval == 0 {
		c.pollInterval = defaultPollInterval
	}

	// The output channel is closed on every return path (including early
	// connection/resolution failures) so the consumer's range loop never
	// blocks waiting on a channel that will never be closed.
	var closeOnce sync.Once
	defer closeOnce.Do(func() { close(out) })

	c.logger.Info().Msgf("running with %d queries", len(schema.QuerySchemas))

	// Connect every chain first. A connection failure is fatal for the
	// queries on that chain but does not touch any other chain.
	for _, query := range schema.QuerySchemas {
		if _, ok := c.clients[query.Chain]; !ok {
			if _, err := c.Connect(ctx, query.Chain); err != nil {
				return err
			}
		}
	}

	var (
		wg        sync.WaitGroup
		errMu     sync.Mutex
		queryErrs []error
	)

	addErr := func(err error) {
		if err == nil {
			return
		}
		errMu.Lock()
		queryErrs = append(queryErrs, err)
		errMu.Unlock()
	}

	for i, query := range schema.QuerySchemas {
		query.StartBlock = schema.StartBlock
		query.EndBlock = schema.EndBlock
		query.BlockInterval = schema.BlockInterval

		// In pure realtime mode there is no historical range to resolve.
		if !opts.Realtime {
			if schema.StartBlock == 0 && schema.StartTime != 0 {
				start, err := c.BlockByTimestamp(ctx, query.Chain, schema.StartTime)
				if err != nil {
					return err
				}
				query.StartBlock = start
			}

			if schema.EndBlock == 0 && schema.EndTime != 0 {
				end, err := c.BlockByTimestamp(ctx, query.Chain, schema.EndTime)
				if err != nil {
					return err
				}
				query.EndBlock = end
			}

			if schema.BlockInterval == 0 && schema.TimeInterval != 0 {
				interval, err := c.SecondsToBlockInterval(ctx, query.Chain, schema.TimeInterval)
				if err != nil {
					return err
				}
				query.BlockInterval = interval
			}
		}

		wg.Add(1)
		go func(idx int, q *dsl.QuerySchema) {
			defer wg.Done()

			queryKey := fmt.Sprintf("%d-%s", idx, q.Name)
			// Every query owns its channel. It is only ever closed by this
			// goroutine, never by the fan-in, which guarantees that one
			// query can't close another query's channel.
			queryOut := make(chan apolloTypes.CallResult, 256)
			done := make(chan struct{})

			// Fan-in: forward this query's results to the shared output.
			go func() {
				defer close(done)
				for msg := range queryOut {
					select {
					case out <- msg:
					case <-ctx.Done():
						// Keep draining the query until it closes so no
						// goroutine blocks on a full channel, but stop
						// forwarding after shutdown.
						for range queryOut {
						}
						return
					}
				}
			}()

			c.logger.Debug().Str("query", queryKey).Msg("starting query")
			if err := c.runQuery(ctx, q, opts, queryOut); err != nil {
				c.logger.Error().Str("query", queryKey).Err(err).Msg("query failed")
				addErr(fmt.Errorf("query %q: %w", queryKey, err))
			} else {
				c.logger.Debug().Str("query", queryKey).Msg("query completed")
			}
			close(queryOut)
			<-done
		}(i, query)
	}

	wg.Wait()
	c.processingTime = time.Since(c.startTime)

	return errors.Join(queryErrs...)
}

// runQuery dispatches a single query to the right runner based on its kind
// (contract methods vs. events) and the run mode (historical / realtime /
// backfill). The runner owns all retries; a returned error is fatal for this
// query only.
func (c *ChainService) runQuery(ctx context.Context, query *dsl.QuerySchema, opts apolloTypes.ApolloOpts, out chan<- apolloTypes.CallResult) error {
	switch {
	case query.HasContractMethods():
		return c.runMethodQuery(ctx, query, opts, out)

	case query.HasGlobalEvents(), query.HasContractEvents():
		return c.runEventQuery(ctx, query, opts, out)

	default:
		c.logger.Warn().Str("query", query.Name).Msg("query has no methods or events, skipping")
		return nil
	}
}

func (c ChainService) BlockByTimestamp(ctx context.Context, chain apolloTypes.Chain, timestamp int64) (int64, error) {
	blockDater := c.blockDaters[chain]
	c.logger.Info().Int64("timestamp", timestamp).Msg("finding block number")
	n, err := blockDater.BlockNumberByTimestamp(ctx, timestamp)
	if err != nil {
		return 0, err
	}

	c.logger.Info().Int64("timestamp", timestamp).Int64("block_number", n).Msg("blocknumber found")
	return n, nil
}

func (c ChainService) SecondsToBlockInterval(ctx context.Context, chain apolloTypes.Chain, seconds int64) (int64, error) {
	blockDater := c.blockDaters[chain]
	c.logger.Info().Int64("seconds", seconds).Msg("converting seconds to block interval")
	n, err := blockDater.SecondsToBlockInterval(ctx, seconds)
	if err != nil {
		return 0, err
	}

	c.logger.Info().Int64("seconds", seconds).Int64("blocks", n).Msg("set block interval")
	return n, nil
}

func (c ChainService) Balance(chain apolloTypes.Chain, address common.Address, block *big.Int) (float64, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	rawInt, err := c.rawClients[chain].BalanceAt(ctx, address, block)
	if err != nil {
		return 0, err
	}

	raw := new(big.Float).SetInt(rawInt)

	decimals := new(big.Int).Exp(big.NewInt(10), big.NewInt(18), nil)

	parsed, _ := raw.Quo(raw, new(big.Float).SetInt(decimals)).Float64()

	return parsed, nil
}

func (c ChainService) TokenBalance(chain apolloTypes.Chain, address, tokenAddress common.Address, block *big.Int) (float64, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	client := c.rawClients[chain]

	tokenCaller, err := erc20.NewErc20Caller(tokenAddress, client)
	if err != nil {
		return 0, fmt.Errorf("creating erc20 caller: %w", err)
	}

	opts := &bind.CallOpts{Context: ctx, BlockNumber: block}
	rawDecimals, err := tokenCaller.Decimals(opts)
	// rawInt, err := .BalanceAt(ctx, address, block)
	if err != nil {
		return 0, fmt.Errorf("reading erc20 decimals (block: %d): %w", block, err)
	}

	rawInt, err := tokenCaller.BalanceOf(opts, address)
	if err != nil {
		return 0, fmt.Errorf("reading erc20 balanceOf (block: %d): %w", block, err)
	}

	raw := new(big.Float).SetInt(rawInt)

	decimals := new(big.Int).Exp(big.NewInt(10), big.NewInt(int64(rawDecimals)), nil)

	parsed, _ := raw.Quo(raw, new(big.Float).SetInt(decimals)).Float64()

	return parsed, nil
}

func (c *ChainService) DumpMetrics() {
	for chain, client := range c.clients {
		if cached, ok := client.(*CachedClient); ok {
			c.logger.Info().Str("chain", string(chain)).Msgf("contract_calls: %d requests", cached.contractCallRequests)
			c.logger.Info().Str("chain", string(chain)).Msgf("header_by_number: %d requests", cached.headerByNumberRequests)
			c.logger.Info().Str("chain", string(chain)).Msgf("subscribe_logs: %d requests", cached.subscribeRequests)
			c.logger.Info().Str("chain", string(chain)).Msgf("filter_logs: %d requests", cached.filterRequests)
			c.logger.Info().Str("chain", string(chain)).Msgf("cache_hits: %d requests", cached.cacheHits)
		}

		if c.processingTime == 0 {
			c.logger.Info().Str("chain", string(chain)).Msgf("processing_time: %s", time.Since(c.startTime))
		} else {
			c.logger.Info().Str("chain", string(chain)).Msgf("processing_time: %s", c.processingTime)
		}
	}
}
