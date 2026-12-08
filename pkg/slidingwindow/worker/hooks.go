package worker

import (
	"encoding/json"
	"errors"
	"fmt"

	"github.com/ava-labs/coreth/ethclient"
	"github.com/ava-labs/libevm/common"
	"github.com/ava-labs/libevm/common/hexutil"
	"github.com/ava-labs/libevm/core/types"

	corethCustomtypes "github.com/ava-labs/coreth/plugin/evm/customtypes"
	subnetClient "github.com/ava-labs/subnet-evm/ethclient"
)

var (
	_ ethclient.BlockHook    = (*blockHashHook)(nil)
	_ subnetClient.BlockHook = (*blockHashHook)(nil)
)

var ErrBlockHashMissing = errors.New("block response has no hash")

// blockHashHook captures the node's hash from the raw eth_getBlockByNumber response
type blockHashHook struct {
	setCorethExtras bool
	hash            common.Hash
}

func (h *blockHashHook) OnBlockDecoded(raw json.RawMessage, block *types.Block) error {
	var body struct {
		Hash           *common.Hash   `json:"hash"`
		Version        uint32         `json:"version"`
		BlockExtraData *hexutil.Bytes `json:"blockExtraData"`
	}
	if err := json.Unmarshal(raw, &body); err != nil {
		return fmt.Errorf("decode block response: %w", err)
	}
	if body.Hash == nil {
		return ErrBlockHashMissing
	}
	if h.setCorethExtras {
		corethCustomtypes.SetBlockExtra(block, &corethCustomtypes.BlockBodyExtra{
			Version: body.Version,
			ExtData: (*[]byte)(body.BlockExtraData),
		})
	}
	h.hash = *body.Hash
	return nil
}
