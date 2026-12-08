package subscriber

import (
	"context"

	"github.com/ava-labs/libevm/core/types"
	"go.uber.org/zap"

	"github.com/ava-labs/avalanche-indexer/pkg/slidingwindow"

	subnetClient "github.com/ava-labs/avalanchego/graft/subnet-evm/ethclient"
)

type Coreth struct {
	log    *zap.SugaredLogger
	client subnetClient.Client
}

func NewCoreth(log *zap.SugaredLogger, client subnetClient.Client) *Coreth {
	return &Coreth{
		log:    log,
		client: client,
	}
}

// Subscribe is BLOCKING. It subscribes to new heads and submits them to the
// manager, reconnecting with backoff on failure; it returns only when ctx is done.
func (s *Coreth) Subscribe(ctx context.Context, capacity int, manager *slidingwindow.Manager) error {
	return runWithReconnect(ctx, s.log, capacity, manager,
		func(ctx context.Context, ch chan<- *types.Header) (subscription, error) {
			return s.client.SubscribeNewHead(ctx, ch)
		})
}
