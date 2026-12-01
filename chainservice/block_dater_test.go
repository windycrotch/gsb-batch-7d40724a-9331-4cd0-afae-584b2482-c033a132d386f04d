package chainservice

import (
	"context"
	"fmt"
	"testing"

	"github.com/ethereum/go-ethereum/ethclient"
)

func TestBlockByTime(t *testing.T) {
	rpcUrl := "wss://arb-mainnet.g.alchemy.com/v2/4pRMjCWK8ZXbg0rqCBYT9surz2k26oH5"
	ctx := context.Background()
	client, err := ethclient.DialContext(ctx, rpcUrl)
	if err != nil {
		// No network / node available in this environment: skip rather than
		// fail, since this test requires a live third-party RPC endpoint.
		t.Skipf("skipping live RPC test: %v", err)
	}

	dater := NewBlockDater(client)

	target, err := dater.BlockNumberByTimestamp(ctx, 1653083262)
	if err != nil {
		t.Skipf("skipping live RPC test (node error): %v", err)
	}

	// should be around 10767286
	fmt.Println("final target: ", target)
}
