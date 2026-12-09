package worker

import (
	"encoding/json"
	"errors"
	"fmt"

	"github.com/ava-labs/libevm/common"
	"github.com/ava-labs/libevm/core/types"

	subnetClient "github.com/ava-labs/avalanchego/graft/subnet-evm/ethclient"
)

var _ subnetClient.BlockHook = (*blockHashHook)(nil)

var ErrBlockHashMissing = errors.New("block response has no hash")

// blockHashHook captures the node's hash from the raw eth_getBlockByNumber response
type blockHashHook struct {
	hash common.Hash
}

func (h *blockHashHook) OnBlockDecoded(raw json.RawMessage, _ *types.Block) error {
	var body struct {
		Hash *common.Hash `json:"hash"`
	}
	if err := json.Unmarshal(raw, &body); err != nil {
		return fmt.Errorf("decode block response: %w", err)
	}
	if body.Hash == nil {
		return ErrBlockHashMissing
	}
	h.hash = *body.Hash
	return nil
}
