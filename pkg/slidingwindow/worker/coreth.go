package worker

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math/big"
	"time"

	"github.com/ava-labs/avalanchego/graft/coreth/plugin/evm/customtypes"
	"github.com/ava-labs/avalanchego/graft/evm/rpc"
	"github.com/ava-labs/libevm/common"
	"github.com/ava-labs/libevm/core/types"
	"go.uber.org/zap"

	"github.com/ava-labs/avalanche-indexer/pkg/kafka"
	"github.com/ava-labs/avalanche-indexer/pkg/kafka/messages"
	"github.com/ava-labs/avalanche-indexer/pkg/metrics"

	subnetClient "github.com/ava-labs/avalanchego/graft/subnet-evm/ethclient"
)

type CorethWorker struct {
	rpc            *rpc.Client
	client         subnetClient.Client
	producer       *kafka.Producer
	topic          string
	evmChainID     *big.Int
	blockchainID   *string
	log            *zap.SugaredLogger
	metrics        *metrics.Metrics
	receiptTimeout time.Duration // Timeout for fetching block receipts
}

func NewCorethWorker(
	rpcClient *rpc.Client,
	producer *kafka.Producer,
	topic string,
	evmChainID uint64,
	blockchainID string,
	log *zap.SugaredLogger,
	m *metrics.Metrics,
	receiptTimeout time.Duration,
) (*CorethWorker, error) {
	if m == nil {
		m = metrics.NewNoOp()
	}
	RegisterCustomTypesOnce.Do(func() {
		customtypes.Register()
	})

	return &CorethWorker{
		rpc:            rpcClient,
		client:         subnetClient.NewClient(rpcClient),
		producer:       producer,
		topic:          topic,
		evmChainID:     new(big.Int).SetUint64(evmChainID),
		blockchainID:   &blockchainID,
		log:            log,
		metrics:        m,
		receiptTimeout: receiptTimeout,
	}, nil
}

func (cw *CorethWorker) Process(ctx context.Context, height uint64) error {
	cw.log.Debugw("worker starting block processing", "height", height)
	processStart := time.Now()

	evmBlock, err := cw.GetBlock(ctx, height)
	if err != nil {
		return fmt.Errorf("fetch block failed %d: %w", height, err)
	}

	cw.log.Debugw("block fetched, serializing", "height", height, "txs", len(evmBlock.Transactions))
	bytes, err := json.Marshal(evmBlock)
	if err != nil {
		return fmt.Errorf("serialize block failed %d: %w", height, err)
	}

	cw.log.Debugw("block serialized, producing to kafka", "height", height, "bytes", len(bytes))
	observeProducedMessageSize(cw.metrics, len(bytes))
	produceStart := time.Now()
	err = cw.producer.Produce(ctx, kafka.Msg{
		Topic: cw.topic,
		Value: bytes,
		Key:   []byte(evmBlock.Number.String()),
	})
	produceDuration := time.Since(produceStart)
	cw.metrics.RecordProducerResult(err, produceDuration.Seconds())
	if err != nil {
		return fmt.Errorf("produce block failed %d: %w", height, err)
	}
	cw.metrics.ObserveBlockToPublishDuration(time.Since(processStart).Seconds())
	cw.log.Debugw("kafka produce completed", "height", height, "duration_ms", produceDuration.Milliseconds())

	cw.log.Debugw("processed block",
		"height", evmBlock.Number.Uint64(),
		"hash", evmBlock.Hash,
		"txs", len(evmBlock.Transactions),
	)

	return nil
}

// GetBlock fetches the block and transaction receipts from the Coreth RPC
// and converts it to a messages.EVMBlock.
func (cw *CorethWorker) GetBlock(ctx context.Context, height uint64) (*messages.EVMBlock, error) {
	const method = "eth_getBlockByNumber"
	start := time.Now()

	cw.metrics.IncRPCInFlight()
	defer cw.metrics.DecRPCInFlight()

	h := new(big.Int).SetUint64(height)
	cw.log.Debugw("calling eth_getBlockByNumber", "height", height)
	block, hash, err := cw.blockByNumber(ctx, h)
	rpcDuration := time.Since(start)

	cw.metrics.RecordRPCCall(method, err, rpcDuration.Seconds())

	if err != nil {
		if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
			cw.log.Debugw("eth_getBlockByNumber canceled due to context cancellation or deadline exceeded", "height", height, "error", err)
		} else {
			cw.log.Warnw("eth_getBlockByNumber failed", "height", height, "error", err, "duration_ms", rpcDuration.Milliseconds())
		}
		return nil, fmt.Errorf("fetch block failed %d: %w", height, err)
	}

	cw.log.Debugw("eth_getBlockByNumber succeeded", "height", height, "duration_ms", rpcDuration.Milliseconds(), "txs", len(block.Transactions()))

	corethBlock, err := messages.EVMBlockFromLibevmCoreth(block, hash, cw.evmChainID, cw.blockchainID)
	if err != nil {
		return nil, fmt.Errorf("convert block failed %d: %w", height, err)
	}

	if len(corethBlock.Transactions) > 0 {
		cw.log.Debugw("fetching receipts", "height", height, "tx_count", len(corethBlock.Transactions), "receipt_timeout", cw.receiptTimeout)
		err = cw.FetchBlockReceipts(ctx, corethBlock.Transactions, block.Number().Int64())
		if err != nil {
			return nil, err
		}
	} else {
		cw.log.Debugw("no transactions, skipping receipt fetch", "height", height)
	}
	return corethBlock, nil
}

// blockByNumber fetches a block together with its hash.
func (cw *CorethWorker) blockByNumber(ctx context.Context, number *big.Int) (*types.Block, common.Hash, error) {
	hook := &blockHashHook{setCorethExtras: true}
	block, err := subnetClient.NewClientWithHook(cw.rpc, hook).BlockByNumber(ctx, number)
	return block, hook.hash, err
}

// FetchBlockReceipts fetches the receipts for the given transactions and block number.
func (cw *CorethWorker) FetchBlockReceipts(ctx context.Context, transactions []*messages.EVMTransaction, blockNumber int64) error {
	start := time.Now()
	cw.metrics.IncReceiptFetchInFlight()
	defer cw.metrics.DecReceiptFetchInFlight()

	cw.log.Debugw("calling BlockReceipts", "block", blockNumber, "timeout", cw.receiptTimeout)
	ctxTimeout, cancel := context.WithTimeout(ctx, cw.receiptTimeout)
	defer cancel()
	bn := rpc.BlockNumber(blockNumber)
	r, err := cw.client.BlockReceipts(ctxTimeout, rpc.BlockNumberOrHash{
		BlockNumber: &bn,
	})
	receiptDuration := time.Since(start)

	if err != nil {
		if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
			cw.log.Debugw("BlockReceipts canceled due to context cancellation or deadline exceeded", "block", blockNumber, "error", err)
		} else {
			cw.log.Warnw("BlockReceipts failed", "block", blockNumber, "error", err, "duration_ms", receiptDuration.Milliseconds())
		}
		cw.metrics.RecordReceiptFetch(err, receiptDuration.Seconds(), 0)
		return fmt.Errorf("%w for block %d: %w", ErrReceiptFetchFailed, blockNumber, err)
	}

	cw.log.Debugw("BlockReceipts succeeded", "block", blockNumber, "receipt_count", len(r), "duration_ms", receiptDuration.Milliseconds())

	if len(r) != len(transactions) {
		err := fmt.Errorf("%w for block %d: got %d receipts, expected %d transactions",
			ErrReceiptCountMismatch, blockNumber, len(r), len(transactions))
		cw.log.Warnw("receipt count mismatch", "block", blockNumber, "receipts", len(r), "transactions", len(transactions))
		cw.metrics.RecordReceiptFetch(err, receiptDuration.Seconds(), 0)
		return err
	}

	logCount := 0
	for i, receipt := range r {
		transactions[i].Receipt = messages.EVMTxReceiptFromLibevm(receipt)
		logCount += len(receipt.Logs)
	}

	cw.metrics.RecordReceiptFetch(nil, time.Since(start).Seconds(), logCount)
	return nil
}
