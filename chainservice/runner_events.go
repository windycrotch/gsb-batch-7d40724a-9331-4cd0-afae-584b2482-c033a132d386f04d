package chainservice

import (
	"context"
	"errors"
	"fmt"
	"math/big"
	"time"

	"github.com/chainbound/apollo/dsl"
	"github.com/chainbound/apollo/generate"
	apolloTypes "github.com/chainbound/apollo/types"

	"github.com/ethereum/go-ethereum"
	"github.com/ethereum/go-ethereum/accounts/abi"
	"github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/core/types"
)

// eventSource describes a single subscribed / filtered event stream inside a
// query. Global events have no address filter (addresses == nil); contract
// events filter on one contract address.
type eventSource struct {
	// addresses is the address filter for the logs. Nil means global.
	addresses []common.Address
	// topic is the first log topic (event signature hash).
	topic common.Hash
	// abi used to decode the logs.
	abi abi.ABI
	// event is the DSL event definition.
	event *dsl.EventSchema
	// contract is the owning contract schema, nil for global events.
	contract *dsl.ContractSchema
	// indexed maps indexed output names to their topic position.
	indexed map[string]int
	// isGlobal marks top-level global events.
	isGlobal bool
}

// eventRunner drives one event query through its lifecycle: historical
// backfill (sharded, per-shard retries) followed by a realtime subscription
// (bounded reconnects, catch-up filtering from the last confirmed block).
// All overlap between phases and retries is de-duplicated at the output layer,
// which is what makes the handoff gapless and duplicate-free.
type eventRunner struct {
	svc     *ChainService
	query   *dsl.QuerySchema
	opts    apolloTypes.ApolloOpts
	client  ChainClient
	sources []eventSource
	out     chan<- apolloTypes.CallResult
	ctx     context.Context

	// lastConfirmed is the highest block we have requested and processed
	// (inclusive). Catch-up filtering always starts at this block, so one
	// block is re-fetched and de-duplicated rather than risking a gap.
	lastConfirmed int64
}

func (c *ChainService) runEventQuery(ctx context.Context, query *dsl.QuerySchema, opts apolloTypes.ApolloOpts, out chan<- apolloTypes.CallResult) error {
	sources, err := buildEventSources(query)
	if err != nil {
		return err
	}

	r := &eventRunner{
		svc:     c,
		query:   query,
		opts:    opts,
		client:  c.clients[query.Chain],
		sources: sources,
		out:     out,
		ctx:     ctx,
	}

	return r.run()
}

func buildEventSources(query *dsl.QuerySchema) ([]eventSource, error) {
	var sources []eventSource

	for _, cs := range query.ContractSchemas {
		for _, event := range cs.Events {
			topic, err := generate.GetTopic(event.Name(), cs.Abi)
			if err != nil {
				return nil, fmt.Errorf("generating topic id: %w", err)
			}
			sources = append(sources, eventSource{
				addresses: []common.Address{cs.Address()},
				topic:     topic,
				abi:       cs.Abi,
				event:     event,
				contract:  cs,
				indexed:   indexedOutputs(cs.Abi.Events[event.Name()], event.Outputs()),
			})
		}
	}

	for _, event := range query.EventSchemas {
		topic, err := generate.GetTopic(event.Name(), event.Abi)
		if err != nil {
			return nil, fmt.Errorf("generating topic id: %w", err)
		}
		sources = append(sources, eventSource{
			addresses: nil,
			topic:     topic,
			abi:       event.Abi,
			event:     event,
			isGlobal:  true,
			indexed:   indexedOutputs(event.Abi.Events[event.Name()], event.Outputs()),
		})
	}

	return sources, nil
}

// indexedOutputs collects the topic position for every indexed event input
// that the query wants to save. Position 0 is the event signature topic.
func indexedOutputs(abiEvent abi.Event, outputs []string) map[string]int {
	indexed := make(map[string]int)
	for i, arg := range abiEvent.Inputs {
		if !arg.Indexed {
			continue
		}
		for _, o := range outputs {
			if arg.Name == o {
				indexed[arg.Name] = i + 1
			}
		}
	}
	return indexed
}

func (r *eventRunner) run() error {
	// Pure realtime: no historical range, subscribe starting at the head.
	if r.opts.Realtime {
		head, err := r.headBlock()
		if err != nil {
			return fmt.Errorf("resolving chain head: %w", err)
		}
		r.lastConfirmed = head
		return r.runRealtime()
	}

	// Historical (and the backfill phase of hybrid mode).
	from := r.query.StartBlock
	to := r.query.EndBlock
	if to == 0 {
		head, err := r.headBlock()
		if err != nil {
			return fmt.Errorf("resolving chain head: %w", err)
		}
		to = head
	}

	if from <= to {
		if err := r.runBackfill(from, to); err != nil {
			return err
		}
	}

	// Pure historical mode stops at the end of the range.
	if !r.opts.Backfill {
		return nil
	}

	// Hybrid mode: hand off to the live subscription without a gap.
	r.svc.logger.Info().Str("query", r.query.Name).
		Int64("last_confirmed_block", r.lastConfirmed).
		Msg("backfill complete, switching to realtime subscription")
	return r.runRealtime()
}

// runBackfill walks [from, to] in fixed-size shards. Each shard is retried
// independently, so a transient node failure never forces the whole query to
// start over; successfully written shards stay written and any re-fetched
// rows are de-duplicated downstream.
func (r *eventRunner) runBackfill(from, to int64) error {
	size := r.svc.shardSize
	for start := from; start <= to; start += size {
		if err := r.ctx.Err(); err != nil {
			return nil
		}

		end := start + size - 1
		if end > to {
			end = to
		}

		if err := r.runShardWithRetries(start, end); err != nil {
			return err
		}
		r.lastConfirmed = end
	}
	return nil
}

// runShardWithRetries fetches and processes every event source for the block
// range [from, to], retrying the whole shard up to shardRetries times.
func (r *eventRunner) runShardWithRetries(from, to int64) error {
	var lastErr error
	for attempt := 0; attempt <= r.svc.shardRetries; attempt++ {
		if err := r.ctx.Err(); err != nil {
			return nil
		}

		if attempt > 0 {
			r.svc.logger.Warn().
				Str("query", r.query.Name).Int64("from", from).Int64("to", to).
				Int("attempt", attempt).Err(lastErr).Msg("retrying historical shard")
			if !sleepCtx(r.ctx, retryBackoff(r.svc.reconnectBackoff, attempt)) {
				return nil
			}
		}

		lastErr = r.fetchShard(from, to)
		if lastErr == nil {
			return nil
		}
	}

	return fmt.Errorf("historical shard [%d, %d] failed after %d retries: %w",
		from, to, r.svc.shardRetries, lastErr)
}

// fetchShard requests the logs for every event source in [from, to] and
// processes them. It returns the first request/processing error encountered.
func (r *eventRunner) fetchShard(from, to int64) error {
	for _, src := range r.sources {
		logs, err := r.client.SmartFilterLogs(r.ctx, src.addresses,
			[][]common.Hash{{src.topic}}, big.NewInt(from), big.NewInt(to))
		if err != nil {
			return fmt.Errorf("getting logs from node: %w", err)
		}

		r.svc.logger.Trace().Str("query", r.query.Name).
			Int64("from", from).Int64("to", to).Int("n_logs", len(logs)).Msg("filtered logs")

		for i := range logs {
			if err := r.ctx.Err(); err != nil {
				return nil
			}
			if err := r.processLog(src, logs[i], false); err != nil {
				r.softError(fmt.Errorf("handling log: %w", err))
			}
		}
	}
	return nil
}

// runRealtime maintains a live subscription over all event sources. On every
// disconnect or node error it re-filters the gap starting at lastConfirmed
// (overlapping one block, de-duplicated downstream) before re-subscribing.
// After maxReconnects consecutive failures the query fails fatally.
func (r *eventRunner) runRealtime() error {
	failures := 0

	for {
		if err := r.ctx.Err(); err != nil {
			// Shutdown: not a failure.
			return nil
		}

		// Close any gap between the last confirmed block and the current
		// head. On the first iteration this also covers the backfill ->
		// subscription handoff window.
		if err := r.catchUp(); err != nil {
			r.svc.logger.Warn().Err(err).Str("query", r.query.Name).Msg("realtime catch-up failed")
			if failures++; failures > r.svc.maxReconnects {
				return fmt.Errorf("realtime catch-up failed after %d attempts: %w", failures, err)
			}
			if !sleepCtx(r.ctx, retryBackoff(r.svc.reconnectBackoff, failures)) {
				return nil
			}
			continue
		}

		logChan := make(chan types.Log, 64)
		subs, err := r.subscribeAll(logChan)
		if err != nil {
			r.svc.logger.Warn().Err(err).Str("query", r.query.Name).Msg("subscribing to logs failed")
			if failures++; failures > r.svc.maxReconnects {
				return fmt.Errorf("subscribing failed after %d attempts: %w", failures, err)
			}
			if !sleepCtx(r.ctx, retryBackoff(r.svc.reconnectBackoff, failures)) {
				return nil
			}
			continue
		}

		r.svc.logger.Debug().Str("query", r.query.Name).
			Int("subscriptions", len(subs)).Msg("subscribed to events")

		// A healthy (re)subscription resets the consecutive-failure counter.
		failures = 0
		disconnectErr := r.consume(logChan, subs)
		unsubscribeAll(subs)

		if r.ctx.Err() != nil {
			return nil
		}

		failures++
		r.svc.logger.Warn().Err(disconnectErr).Str("query", r.query.Name).
			Int64("last_confirmed_block", r.lastConfirmed).
			Msg("subscription disconnected, reconnecting with catch-up")
		if failures > r.svc.maxReconnects {
			return fmt.Errorf("subscription disconnected after %d reconnect attempts: %w", failures, disconnectErr)
		}
		if !sleepCtx(r.ctx, retryBackoff(r.svc.reconnectBackoff, failures)) {
			return nil
		}
	}
}

// defaultPollInterval is the default cadence at which a healthy realtime
// subscription polls the chain head to catch up blocks the node did not push
// (some providers only deliver new logs intermittently over websockets).
const defaultPollInterval = 2 * time.Second

// consume forwards subscription logs until the context is cancelled or one
// of the subscriptions reports an error. It also polls the chain head so that
// blocks the node fails to push are recovered by a catch-up filter.
func (r *eventRunner) consume(logChan <-chan types.Log, subs []ethereum.Subscription) error {
	errCh := make(chan error, len(subs))
	for _, sub := range subs {
		go func(s ethereum.Subscription) {
			err, ok := <-s.Err()
			if ok {
				errCh <- err
			}
		}(sub)
	}

	poll := time.NewTicker(r.svc.pollInterval)
	defer poll.Stop()

	for {
		select {
		case <-r.ctx.Done():
			return r.ctx.Err()
		case err := <-errCh:
			if err == nil {
				err = errors.New("subscription closed without an error")
			}
			return err
		case <-poll.C:
			// Recover any blocks between the last confirmed one and the head.
			if err := r.catchUp(); err != nil {
				r.svc.logger.Warn().Err(err).Str("query", r.query.Name).
					Msg("head-poll catch-up failed")
			}
		case lg := <-logChan:
			src := r.matchSource(lg)
			if src == nil {
				continue
			}
			if err := r.processLog(*src, lg, true); err != nil {
				r.softError(fmt.Errorf("handling log: %w", err))
			}
			if int64(lg.BlockNumber) > r.lastConfirmed {
				r.lastConfirmed = int64(lg.BlockNumber)
			}
		}
	}
}

// catchUp re-filters (lastConfirmed, head] so that blocks produced while the
// subscription was down (or during the backfill -> realtime handoff) are not
// missed. lastConfirmed is always an inclusive, fully-processed block, so
// starting one block after it leaves no gap and needs no overlap (and thus no
// duplicate) in the common path. On success lastConfirmed advances to head, so
// repeated polls do not re-fetch an unchanged range.
func (r *eventRunner) catchUp() error {
	head, err := r.headBlock()
	if err != nil {
		return err
	}

	from := r.lastConfirmed + 1
	if from > head {
		return nil
	}

	if err := r.runShardWithRetries(from, head); err != nil {
		return err
	}

	// Every block up to head has now been requested and processed, so advance
	// the watermark. Any row delivered twice across this boundary is
	// de-duplicated at the output layer.
	r.lastConfirmed = head
	return nil
}

func (r *eventRunner) subscribeAll(logChan chan<- types.Log) ([]ethereum.Subscription, error) {
	var subs []ethereum.Subscription

	for _, src := range r.sources {
		reqCtx, cancel := context.WithTimeout(r.ctx, r.svc.defaultTimeout)
		sub, err := r.client.SubscribeFilterLogs(reqCtx, ethereum.FilterQuery{
			Addresses: src.addresses,
			Topics:    [][]common.Hash{{src.topic}},
		}, logChan)
		cancel()
		if err != nil {
			unsubscribeAll(subs)
			return nil, err
		}
		subs = append(subs, sub)
	}

	return subs, nil
}

// matchSource finds the event source a streamed log belongs to by topic and
// address. Global sources match on topic alone.
func (r *eventRunner) matchSource(lg types.Log) *eventSource {
	if len(lg.Topics) == 0 {
		return nil
	}
	for i := range r.sources {
		s := &r.sources[i]
		if lg.Topics[0] != s.topic {
			continue
		}
		if len(s.addresses) == 0 || lg.Address == s.addresses[0] {
			return s
		}
	}
	return nil
}

// processLog decodes one log, runs any event-attached method calls and sends
// the aggregated result. live=true timestamps the row with the current time
// (realtime), otherwise the block timestamp is kept (backfill).
func (r *eventRunner) processLog(src eventSource, lg types.Log, live bool) error {
	identifier := src.event.OutputName()
	methodAddress := lg.Address
	if src.contract != nil {
		identifier = src.contract.Address().String()
		methodAddress = src.contract.Address()
	}

	result, err := r.svc.HandleLog(r.client, lg, r.query.Chain, identifier, src.abi, src.event, src.indexed)
	if err != nil {
		return err
	}
	if result == nil {
		return nil
	}
	result.LogIndex = uint(lg.Index)

	results := []*apolloTypes.CallResult{result}
	for _, method := range src.event.Methods {
		r.svc.logger.Trace().Int64("block_offset", method.BlockOffset).
			Str("chain", string(r.query.Chain)).Msg("calling method at event")
		callResult, err := r.svc.callMethod(r.client, r.query.Chain, methodAddress, src.abi, method,
			big.NewInt(int64(lg.BlockNumber)+method.BlockOffset))
		if err != nil {
			return fmt.Errorf("calling method on event: %w", err)
		}
		results = append(results, callResult)
	}

	callResult := aggregateCallResults(results...)
	if src.isGlobal {
		callResult.Type = apolloTypes.GlobalEvent
	} else {
		callResult.Type = apolloTypes.Event
	}
	callResult.QueryName = r.query.Name
	if live {
		callResult.Timestamp = uint64(time.Now().Unix())
	}

	r.send(*callResult)
	return nil
}

func (r *eventRunner) headBlock() (int64, error) {
	r.svc.rateLimiter.Take()
	ctx, cancel := context.WithTimeout(r.ctx, r.svc.defaultTimeout)
	defer cancel()

	header, err := r.client.HeaderByNumber(ctx, nil)
	if err != nil {
		return 0, fmt.Errorf("getting latest block header: %w", err)
	}
	return header.Number.Int64(), nil
}

func (r *eventRunner) send(cr apolloTypes.CallResult) {
	select {
	case r.out <- cr:
	case <-r.ctx.Done():
	}
}

// softError forwards a non-fatal processing error to the output, matching the
// historical behavior where a single bad log doesn't kill the query.
func (r *eventRunner) softError(err error) {
	r.send(apolloTypes.CallResult{Err: err, Chain: r.query.Chain, QueryName: r.query.Name})
}

func unsubscribeAll(subs []ethereum.Subscription) {
	for _, s := range subs {
		s.Unsubscribe()
	}
}

// sleepCtx waits for d to elapse and returns true, or returns false when ctx
// is cancelled first.
func sleepCtx(ctx context.Context, d time.Duration) bool {
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-timer.C:
		return true
	case <-ctx.Done():
		return false
	}
}

// retryBackoff returns the exponential backoff duration for the given
// 1-based attempt, capped at 30 seconds.
func retryBackoff(base time.Duration, attempt int) time.Duration {
	if base <= 0 {
		base = time.Second
	}
	const cap = 30 * time.Second
	d := base
	for i := 1; i < attempt && d < cap; i++ {
		d *= 2
	}
	if d > cap {
		d = cap
	}
	return d
}
