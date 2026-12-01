package types

import (
	"time"

	"github.com/ethereum/go-ethereum/common"
)

type Chain string

const (
	ETHEREUM Chain = "ethereum"
	AVAX     Chain = "avax"
	ARBITRUM Chain = "arbitrum"
	OPTIMISM Chain = "optimism"
	POLYGON  Chain = "polygon"
	FANTOM   Chain = "fantom"
)

// Main program options, provided as cli arguments
type ApolloOpts struct {
	// Realtime runs only the live subscription / polling loop, without
	// any historical backfill.
	Realtime bool
	// Backfill runs the historical part of every query first and, once the
	// chain head is reached, seamlessly switches to realtime. It combines
	// historical and realtime mode.
	Backfill   bool
	Db         bool
	Csv        bool
	Stdout     bool
	Interval   int64
	StartBlock int64
	EndBlock   int64
	RateLimit  int
	Chain      string
	LogLevel   int
	LogParts   int
	// ShardRetries is the maximum amount of times a single historical
	// shard (block range) is retried before the query fails.
	ShardRetries int
	// MaxReconnects is the maximum amount of times a realtime subscription
	// is re-established after a disconnect or a node error.
	MaxReconnects int
	// ReconnectBackoff is the base delay between subscription reconnect
	// attempts. It doubles on every attempt (exponential backoff).
	ReconnectBackoff time.Duration
}

type ResultType int

const (
	Event ResultType = iota
	GlobalEvent
	Method
)

type CallResult struct {
	Err        error
	Chain      Chain
	Type       ResultType
	QueryName  string
	Identifier string
	// EventName can be used to differentiate between events
	// in the final output when recording multiple events
	EventName       string
	ContractAddress common.Address
	BlockNumber     uint64
	BlockHash       common.Hash

	Timestamp uint64
	TxSender  common.Address
	TxIndex   uint
	TxHash    common.Hash
	// LogIndex is the index of the log inside its block. Together with the
	// chain, block number and transaction hash it uniquely identifies an
	// event, which is used for de-duplicating results across retries and
	// the backfill -> realtime switch.
	LogIndex uint
	Inputs   map[string]any
	Outputs  map[string]any
}
