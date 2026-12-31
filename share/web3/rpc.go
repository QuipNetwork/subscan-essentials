package web3

import (
	"context"
	"github.com/go-kratos/kratos/v2/log"
	"github.com/itering/subscan/pkg/go-web3"
	"github.com/itering/subscan/pkg/go-web3/providers"
	"github.com/itering/subscan/util"
	"os"
	"strings"
	"sync"
)

var (
	RPC         *web3.Web3
	CHAIN_ID    int64
	chainIDOnce sync.Once
)

// assethub westend https://westend-asset-hub-eth-rpc.polkadot.io
func init() {
	if EthRpc := os.Getenv("ETH_RPC"); EthRpc != "" {
		RPC = web3.NewWeb3(providers.NewHTTPProvider(EthRpc, 60, false))
	} else {
		// This provider takes one node; it does not fail over to the others.
		endpoint, _, _ := strings.Cut(util.WSEndPoint, ",")
		RPC = web3.NewWeb3(providers.NewWebSocketProvider(strings.TrimSpace(endpoint)))
	}
}

// InitChainID performs network I/O only after the EVM plugin has passed its
// runtime capability gate. Importing this package only constructs a provider.
func InitChainID(ctx context.Context) {
	chainIDOnce.Do(func() {
		chainId, err := RPC.Eth.GetChainId(ctx)
		if err != nil {
			log.Debugf("get chain id error: %v, maybe not a evm chain", err)
		} else {
			CHAIN_ID = chainId.Int64()
		}
	})
}
