package chainservice

import (
	"context"
	"fmt"
	"math/big"
	"strings"
	"sync"
	"time"

	"github.com/chainbound/apollo/dsl"
	"github.com/chainbound/apollo/generate"
	apolloTypes "github.com/chainbound/apollo/types"

	"github.com/ethereum/go-ethereum/accounts/abi"
	"github.com/ethereum/go-ethereum/common"
)

// runMethodQuery drives a contract-method query.
//
//   - Pure realtime: calls the methods on the latest block every BlockInterval.
//   - Historical: walks the block range one interval step at a time. Each block
//     step is retried independently up to shardRetries; a re-emitted row is
//     de-duplicated at the output layer.
//   - Backfill: runs the historical walk first and then continues with the
//     realtime interval loop.
//
// A failure of this query never affects any other query; a fatal error after
// exhausted retries is returned to the service level.
func (c *ChainService) runMethodQuery(ctx context.Context, query *dsl.QuerySchema, opts apolloTypes.ApolloOpts, out chan<- apolloTypes.CallResult) error {
	client := c.clients[query.Chain]

	if !opts.Realtime {
		from := query.StartBlock
		to := query.EndBlock
		if to == 0 {
			head, err := c.latestBlock(ctx, client)
			if err != nil {
				return fmt.Errorf("resolving chain head: %w", err)
			}
			to = head
		}

		interval := query.BlockInterval
		if interval <= 0 {
			interval = 1
		}

		for block := from; block < to; block += interval {
			if err := ctx.Err(); err != nil {
				// Shutdown: not a failure.
				return nil
			}

			if err := c.runMethodBlockWithRetries(ctx, client, query, big.NewInt(block), false, out); err != nil {
				return err
			}
		}

		if !opts.Backfill {
			return nil
		}

		c.logger.Info().Str("query", query.Name).
			Msg("method backfill complete, switching to realtime polling")
	}

	return c.runMethodRealtime(ctx, client, query, out)
}

// runMethodRealtime polls the latest block every BlockInterval until ctx is
// cancelled. Transient per-tick errors are reported as soft results and never
// stop the loop.
func (c *ChainService) runMethodRealtime(ctx context.Context, client ChainClient, query *dsl.QuerySchema, out chan<- apolloTypes.CallResult) error {
	interval := query.BlockInterval
	if interval <= 0 {
		interval = 1
	}

	ticker := time.NewTicker(time.Duration(interval) * time.Second)
	defer ticker.Stop()

	for {
		// nil block => latest block.
		if err := c.execMethodBlock(ctx, client, query, nil, true, out); err != nil {
			c.softError(out, query, fmt.Errorf("realtime method call: %w", err))
		}

		select {
		case <-ctx.Done():
			return nil
		case <-ticker.C:
		}
	}
}

// runMethodBlockWithRetries executes one historical block step, retrying it up
// to shardRetries times. Because a step may partially succeed before failing,
// retries may re-emit rows; those are de-duplicated at the output layer.
func (c *ChainService) runMethodBlockWithRetries(ctx context.Context, client ChainClient, query *dsl.QuerySchema, block *big.Int, live bool, out chan<- apolloTypes.CallResult) error {
	var lastErr error
	for attempt := 0; attempt <= c.shardRetries; attempt++ {
		if err := ctx.Err(); err != nil {
			return nil
		}

		if attempt > 0 {
			c.logger.Warn().Str("query", query.Name).Str("block", block.String()).
				Int("attempt", attempt).Err(lastErr).Msg("retrying method block")
			if !sleepCtx(ctx, retryBackoff(c.reconnectBackoff, attempt)) {
				return nil
			}
		}

		lastErr = c.execMethodBlock(ctx, client, query, block, live, out)
		if lastErr == nil {
			return nil
		}
	}

	return fmt.Errorf("method block %s failed after %d retries: %w", block.String(), c.shardRetries, lastErr)
}

// execMethodBlock executes every contract method concurrently for one block
// and emits one aggregated CallResult per contract that returned values.
func (c *ChainService) execMethodBlock(ctx context.Context, client ChainClient, query *dsl.QuerySchema, blockNumber *big.Int, live bool, out chan<- apolloTypes.CallResult) error {
	var (
		wg       sync.WaitGroup
		errMu    sync.Mutex
		firstErr error
	)

	for _, contract := range query.ContractSchemas {
		wg.Add(1)
		go func(contract *dsl.ContractSchema) {
			defer wg.Done()

			var (
				wg2     sync.WaitGroup
				mu      sync.Mutex
				results []*apolloTypes.CallResult
			)

			for _, method := range contract.Methods {
				wg2.Add(1)
				go func(method *dsl.MethodSchema) {
					defer wg2.Done()
					result, err := c.callMethod(client, query.Chain, contract.Address(), contract.Abi, method, blockNumber)
					if err != nil {
						errMu.Lock()
						if firstErr == nil {
							firstErr = err
						}
						errMu.Unlock()
						return
					}

					mu.Lock()
					results = append(results, result)
					mu.Unlock()
				}(method)
			}

			wg2.Wait()

			if len(results) == 0 {
				return
			}

			callResult := aggregateCallResults(results...)
			if live {
				callResult.Timestamp = uint64(time.Now().Unix())
			}
			callResult.QueryName = query.Name

			select {
			case out <- *callResult:
			case <-ctx.Done():
			}
		}(contract)
	}

	wg.Wait()
	return firstErr
}

func (c *ChainService) latestBlock(ctx context.Context, client ChainClient) (int64, error) {
	c.rateLimiter.Take()
	reqCtx, cancel := context.WithTimeout(ctx, c.defaultTimeout)
	defer cancel()

	header, err := client.HeaderByNumber(reqCtx, nil)
	if err != nil {
		return 0, err
	}
	return header.Number.Int64(), nil
}

func (c *ChainService) softError(out chan<- apolloTypes.CallResult, query *dsl.QuerySchema, err error) {
	select {
	case out <- apolloTypes.CallResult{Err: err, Chain: query.Chain, QueryName: query.Name}:
	case <-c.ctxDone():
	}
}

// callMethod executes all the methods on the contract, and aggregates their results into a CallResult
func (c *ChainService) callMethod(client ChainClient, chain apolloTypes.Chain, address common.Address, ab abi.ABI, method *dsl.MethodSchema, blockNumber *big.Int) (*apolloTypes.CallResult, error) {
	inputs := make(map[string]any)
	outputs := make(map[string]any)

	c.rateLimiter.Take()

	// If there are no methods on the contract, return
	ctx, cancel := context.WithTimeout(context.Background(), c.defaultTimeout)
	defer cancel()

	msg, err := generate.BuildCallMsg(address, method, ab)
	if err != nil {
		return nil, fmt.Errorf("building call message: %w", err)
	}
	c.logger.Trace().Str("to", msg.To.String()).Str("input", common.Bytes2Hex(msg.Data)).Str("method", method.Name()).Msg("built call message")

	raw, err := client.CallContract(ctx, msg, blockNumber)
	if err != nil {
		c.logger.Debug().Str("method", method.Name()).Str("to", address.String()).Msgf("calling contract method (%s): %s", method.Name(), err)
		return nil, fmt.Errorf("calling contract method (%s): %w", method.Name(), err)
	}
	c.logger.Trace().Str("to", msg.To.String()).Str("method", method.Name()).Str("block_number", blockNumberString(blockNumber)).Msg("called method")

	// We only want the correct value here (specified in the schema)
	results, err := ab.Unpack(method.Name(), raw)
	if err != nil {
		if strings.Contains(err.Error(), "32") {
			// Sometimes unpacking strings will give an error because our slice is not big enough.
			// We left pad it here to 64 bytes to fix that.
			raw = common.LeftPadBytes(raw, 64)
			results, err = ab.Unpack(method.Name(), raw)
			if err != nil {
				return nil, fmt.Errorf("unpacking abi for %s: %w", method.Name(), err)
			}
		} else {
			return nil, fmt.Errorf("unpacking abi for %s: %w", method.Name(), err)
		}
	}

	for _, o := range method.Outputs {
		result := matchABIValue(o, ab.Methods[method.Name()].Outputs, results)
		outputs[o] = result
	}

	for k, v := range method.Inputs() {
		inputs[k] = v
	}

	actualBlockNumber := uint64(0)
	block, err := client.HeaderByNumber(ctx, blockNumber)
	if err != nil {
		return nil, fmt.Errorf("getting block number %w", err)
	}
	c.logger.Trace().Msg("got block header")

	if blockNumber == nil {
		actualBlockNumber = block.Number.Uint64()
	} else {
		actualBlockNumber = blockNumber.Uint64()
	}

	return &apolloTypes.CallResult{
		Type:            apolloTypes.Method,
		BlockNumber:     actualBlockNumber,
		BlockHash:       block.Hash(),
		Timestamp:       block.Time,
		Chain:           chain,
		Identifier:      address.String(),
		ContractAddress: address,
		Inputs:          inputs,
		Outputs:         outputs,
	}, nil
}

func blockNumberString(n *big.Int) string {
	if n == nil {
		return "latest"
	}
	return n.String()
}
