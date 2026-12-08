package worker

import (
	"encoding/json"
	"fmt"
	"math/big"
	"os"
	"testing"

	"github.com/ava-labs/avalanchego/graft/evm/rpc"
	"github.com/ava-labs/libevm/common"
	"github.com/ava-labs/libevm/common/hexutil"
	"github.com/ava-labs/libevm/core/types"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap"

	corethCustomtypes "github.com/ava-labs/avalanchego/graft/coreth/plugin/evm/customtypes"
	subnetevmrpc "github.com/ava-labs/avalanchego/graft/evm/rpc"
	subnetClient "github.com/ava-labs/avalanchego/graft/subnet-evm/ethclient"
)

const heliconNodeHash = "0xc9dd64ed82edbf1b041024a75bf1f3dc0c563917192b8857e71ccfb5af82fd24"

func heliconBlock() map[string]interface{} {
	return map[string]interface{}{
		"baseFeePerGas":         "0x1bf08eb00",
		"blobGasUsed":           "0x0",
		"blockExtraData":        "0x",
		"blockGasCost":          "0x0",
		"difficulty":            "0x1",
		"excessBlobGas":         "0x0",
		"extDataGasUsed":        "0x0",
		"extDataHash":           "0x56e81f171bcc55a6ff8345e692c0f86e5b48e01b996cadc001622fb5e363b421",
		"extraData":             "0x000000000000",
		"gasLimit":              "0x4c4b400",
		"gasUsed":               "0x10a60a",
		"hash":                  heliconNodeHash,
		"logsBloom":             "0x" + fmt.Sprintf("%0512x", 0),
		"minDelayExcess":        "0x68d13a",
		"minPriceExponent":      "0x83378b98482090ea",
		"miner":                 "0x0100000000000000000000000000000000000000",
		"mixHash":               "0x0000000000000000000000000000000000000000000000000000000000000000",
		"nonce":                 "0x0000000000000000",
		"number":                "0x60a3fe1",
		"parentBeaconBlockRoot": "0x0000000000000000000000000000000000000000000000000000000000000000",
		"parentHash":            "0x8a0ce608470cc5c130bd26058a25562aa8b9cf27d4df63802984c32071ae6638",
		"receiptsRoot":          "0xd1227aabb989d6041631bee3dd28ee385cb971df4288895e6d3dd1aecb9da118",
		"settledExcess":         "0x1d7a9bfaf",
		"settledGasNumerator":   "0x3fadcb",
		"settledGasUnix":        "0x6b06a285",
		"settledHeight":         "0x60a3fd9",
		"sha3Uncles":            "0x1dcc4de8dec75d7aab85b567b6ccd41ad312451b948a7413f0a142fd40d49347",
		"size":                  "0x37b",
		"stateRoot":             "0x227cfa8f199af0d429b6941ee8948c0fd720c484443e2c35b47d3627c563579d",
		"targetExponent":        "0x2c5c860",
		"timestamp":             "0x6b06a28b",
		"timestampMilliseconds": "0x1a211eaef8d",
		"totalDifficulty":       "0x0",
		"transactions":          []interface{}{},
		"transactionsRoot":      types.EmptyTxsHash.Hex(),
		"uncles":                []interface{}{},
	}
}

func withoutHash(block map[string]interface{}) map[string]interface{} {
	delete(block, "hash")
	return block
}

func newCorethHashTestWorker(t *testing.T, serverURL string) *CorethWorker {
	t.Helper()
	c, err := rpc.Dial(serverURL)
	require.NoError(t, err)
	t.Cleanup(c.Close)
	w, err := NewCorethWorker(c, nil, "", 43114, "C", zap.NewNop().Sugar(), nil, 0)
	require.NoError(t, err)
	return w
}

func newSubnetEVMHashTestWorker(t *testing.T, serverURL string) *SubnetEVMWorker {
	t.Helper()
	c, err := subnetevmrpc.Dial(serverURL)
	require.NoError(t, err)
	t.Cleanup(c.Close)
	w, err := NewSubnetEVMWorker(c, nil, "", 43114, "C", zap.NewNop().Sugar(), nil, 0)
	require.NoError(t, err)
	return w
}

func TestCorethGetBlock_PublishesNodeHash(t *testing.T) {
	server := testRPCServerWithBlock(t, heliconBlock(), nil)
	defer server.Close()
	w := newCorethHashTestWorker(t, server.URL)

	got, err := w.GetBlock(t.Context(), 101_335_009)
	require.NoError(t, err)
	assert.Equal(t, heliconNodeHash, got.Hash)

	computed, err := plainClientBlock(t, server.URL)
	require.NoError(t, err)
	assert.NotEqual(t, heliconNodeHash, computed.Hash().Hex())
}

func TestCorethGetBlock_MissingHashFails(t *testing.T) {
	server := testRPCServerWithBlock(t, withoutHash(heliconBlock()), nil)
	defer server.Close()
	w := newCorethHashTestWorker(t, server.URL)

	_, err := w.GetBlock(t.Context(), 101_335_009)
	require.ErrorIs(t, err, ErrBlockHashMissing)
}

func TestSubnetEVMClient_RecordsNodeHash(t *testing.T) {
	server := testSubnetEVMRPCServerWithBlock(t, heliconBlock(), nil)
	defer server.Close()
	w := newSubnetEVMHashTestWorker(t, server.URL)

	_, got, err := w.blockByNumber(t.Context(), big.NewInt(101_335_009))
	require.NoError(t, err)
	assert.Equal(t, common.HexToHash(heliconNodeHash), got)
}

func TestSubnetEVMGetBlock_MissingHashFails(t *testing.T) {
	server := testSubnetEVMRPCServerWithBlock(t, withoutHash(heliconBlock()), nil)
	defer server.Close()
	w := newSubnetEVMHashTestWorker(t, server.URL)

	_, err := w.GetBlock(t.Context(), 101_335_009)
	require.ErrorIs(t, err, ErrBlockHashMissing)
}

func TestCorethBlockHook_SetsBlockExtras(t *testing.T) {
	block := heliconBlock()
	block["version"] = 1
	block["blockExtraData"] = "0xdeadbeef"
	server := testRPCServerWithBlock(t, block, nil)
	defer server.Close()
	w := newCorethHashTestWorker(t, server.URL)

	got, _, err := w.blockByNumber(t.Context(), big.NewInt(101_335_009))
	require.NoError(t, err)

	assert.Equal(t, hexutil.Bytes{0xde, 0xad, 0xbe, 0xef}, hexutil.Bytes(corethCustomtypes.BlockExtData(got)))
	assert.Equal(t, uint32(1), corethCustomtypes.BlockVersion(got))
}

// TestCorethHeader_RecomputedHashMatchesNode guards against the pinned coreth
// types dropping header fields: a real post-Helicon mainnet header must
// recompute to the hash the node reported.
func TestCorethHeader_RecomputedHashMatchesNode(t *testing.T) {
	RegisterCustomTypesOnce.Do(func() {
		corethCustomtypes.Register()
	})
	raw, err := os.ReadFile("testdata/helicon_mainnet_header.json")
	require.NoError(t, err)
	var nodeHash struct {
		Hash common.Hash `json:"hash"`
	}
	require.NoError(t, json.Unmarshal(raw, &nodeHash))
	var header types.Header
	require.NoError(t, json.Unmarshal(raw, &header))

	assert.Equal(t, nodeHash.Hash, header.Hash())
}

func plainClientBlock(t *testing.T, serverURL string) (*types.Block, error) {
	t.Helper()
	c, err := rpc.Dial(serverURL)
	require.NoError(t, err)
	defer c.Close()
	return subnetClient.NewClient(c).BlockByNumber(t.Context(), big.NewInt(101_335_009))
}
