package chainservice

import (
	"context"
	"fmt"
	"math/big"
	"strings"

	"github.com/chainbound/apollo/dsl"
	apolloTypes "github.com/chainbound/apollo/types"

	"github.com/ethereum/go-ethereum/accounts/abi"
	"github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/core/types"
)

// HandleLog unpacks the raw log.Data into our desired output, and it requests the timestamp over the network.
// It returns (nil, nil) when the log does not match the requested event shape.
func (c *ChainService) HandleLog(client ChainClient, log types.Log, chain apolloTypes.Chain, queryName string, ab abi.ABI, event *dsl.EventSchema, indexedEvents map[string]int) (*apolloTypes.CallResult, error) {
	if len(log.Data) == 0 {
		return nil, nil
	}

	if len(indexedEvents) > len(log.Topics) {
		return nil, nil
	}

	c.rateLimiter.Take()

	ctx, cancel := context.WithTimeout(context.Background(), c.defaultTimeout)
	defer cancel()

	h, err := client.HeaderByNumber(ctx, big.NewInt(int64(log.BlockNumber)))
	if err != nil {
		return nil, fmt.Errorf("getting block header: %w", err)
	}

	c.logger.Trace().Str("event", event.Name_).Uint64("block_number", log.BlockNumber).Msg("handling log")

	outputs := make(map[string]any, len(event.Outputs_))

	for _, event := range event.Outputs_ {
		if idx, ok := indexedEvents[event]; ok {
			if idx >= len(log.Topics) {
				return nil, nil
			}
			outputs[event] = fmt.Sprint(common.BytesToAddress(log.Topics[idx][:]))
		}
	}

	tmp := make(map[string]any)
	if len(outputs) < len(event.Outputs_) {
		err := ab.UnpackIntoMap(tmp, event.Name(), log.Data)
		if err != nil {
			if strings.Contains(err.Error(), "32") {
				// Sometimes unpacking strings will give an error because our slice is not big enough.
				// We left pad it here to 64 bytes to fix that.
				log.Data = common.LeftPadBytes(log.Data, 64)
				err = ab.UnpackIntoMap(tmp, event.Name(), log.Data)
				if err != nil {
					c.logger.Debug().Str("chain", string(chain)).Str("tx_hash", log.TxHash.String()).Str("log.Data", common.Bytes2Hex(log.Data)).Msg("problem unpacking log.Data")
					return nil, fmt.Errorf("unpacking log.Data: %w", err)
				}
			} else {
				c.logger.Debug().Str("chain", string(chain)).Str("tx_hash", log.TxHash.String()).Str("log.Data", common.Bytes2Hex(log.Data)).Msg("problem unpacking log.Data")
				return nil, fmt.Errorf("unpacking log.Data: %w", err)
			}
		}
		if err != nil {
			c.logger.Debug().Str("chain", string(chain)).Str("tx_hash", log.TxHash.String()).Str("log.Data", common.Bytes2Hex(log.Data)).Msg("problem unpacking log.Data")
			return nil, fmt.Errorf("unpacking log.Data: %w", err)
		}
	}

	for k, v := range tmp {
		outputs[k] = v
	}

	return &apolloTypes.CallResult{
		Type:            apolloTypes.Event,
		Chain:           chain,
		Identifier:      queryName,
		EventName:       event.Name(),
		ContractAddress: log.Address,
		BlockNumber:     log.BlockNumber,
		BlockHash:       log.BlockHash,
		TxHash:          log.TxHash,
		TxIndex:         log.TxIndex,
		LogIndex:        uint(log.Index),
		Timestamp:       h.Time,
		Outputs:         outputs,
	}, nil
}
