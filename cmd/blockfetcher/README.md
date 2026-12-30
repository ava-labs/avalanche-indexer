# blockfetcher

Fetches blocks or debug traces from an RPC endpoint, processes them concurrently using a sliding window scheduler, and publishes them to Kafka.

## Features

- **Dual mode operation**: Fetch blocks (default) or debug traces (`--mode` flag)
- **Realtime subscription** for new heads via WebSocket
- **Backfill** of historical gaps within a bounded window
- **Concurrency control** and backfill prioritization
- **Automatic topic creation** with configurable partitions and replication
- **Checkpoint persistence** to ClickHouse or DynamoDB for recovery (mode-specific to allow parallel execution)
- **Gap watchdog** that warns if the gap grows beyond the threshold
- **Prometheus metrics** for monitoring
- **Graceful shutdown** with proper resource cleanup

## Clients

Block fetcher currently supports two types of clients: coreth (c-chain) and subnet-evm (L1s)

## Architecture

```
RPC Endpoint (WebSocket)
    ↓
Sliding Window Scheduler
    ├── Realtime Subscriber (new blocks)
    └── Backfill Workers (historical blocks)
    ↓
Kafka Producer
    ↓
Kafka Topic (blocks)
```

## Usage

### Prerequisites

1. **Start infrastructure services** (Kafka and your checkpoint backend: ClickHouse or DynamoDB):

   ```bash
   docker compose up -d
   ```

2. **Optionally set environment variables**:

   ```bash
   export CHECKPOINT_BACKEND="clickhouse" # or dynamodb
   export CLICKHOUSE_HOSTS="localhost:9000"
   export CLICKHOUSE_USERNAME="default"
   export CLICKHOUSE_PASSWORD=""
   export DYNAMODB_REGION="us-west-2"
   ...
   ```

3. **Build the application**:
   ```bash
   make build-all
   ```

### Run Locally (Development)

**Note:** The example below uses minimal Kafka configuration (1 partition, replication factor 1) suitable for **local development and testing** with a single-broker setup. Local Kafka (docker-compose) doesn't require SASL authentication.

#### Fetch Blocks (default mode)

```bash
bin/blockfetcher run \
  --evm-chain-id 43114 \
  --bc-id "11111111111111111111111111111111LpoYY" \
  --rpc-url wss://api.avax-test.network/ext/bc/C/ws \
  --client-type coreth \
  --start-height 0 \
  --concurrency 16 \
  --backfill-priority 4 \
  --blocks-ch-capacity 200 \
  --max-failures 5 \
  --kafka-brokers localhost:9092 \
  --kafka-topic blocks \
  --checkpoint-backend clickhouse \
  --kafka-topic-num-partitions 1 \
  --kafka-topic-replication-factor 1 \
  --clickhouse-cluster default \
  --clickhouse-database default \
  --verbose
```

#### Fetch Debug Traces

To fetch debug traces instead of blocks, use `--mode traces`:

```bash
bin/blockfetcher run \
  --mode traces \
  --evm-chain-id 43114 \
  --bc-id "11111111111111111111111111111111LpoYY" \
  --rpc-url wss://api.avax-test.network/ext/bc/C/ws \
  --client-type coreth \
  --start-height 0 \
  --concurrency 16 \
  --backfill-priority 4 \
  --blocks-ch-capacity 200 \
  --max-failures 5 \
  --kafka-brokers localhost:9092 \
  --kafka-topic traces \
  --kafka-topic-num-partitions 1 \
  --kafka-topic-replication-factor 1 \
  --clickhouse-cluster default \
  --clickhouse-database default \
  --trace-timeout 30s \
  --verbose
```

**Note:** When fetching traces, consider:

- Using a separate Kafka topic (e.g., `traces` instead of `blocks`)
- Increasing `--trace-timeout` as trace calls can be slower than block fetches
- Trace data can be significantly larger than block data

### Run with SASL Authentication (OCI Kafka, etc.)

For authenticated Kafka clusters (e.g., Oracle Cloud Infrastructure Kafka):

```bash
bin/blockfetcher run \
  --evm-chain-id 43114 \
  --bc-id "11111111111111111111111111111111LpoYY" \
  --rpc-url wss://api.avax-test.network/ext/bc/C/ws \
  --client-type coreth \
  --start-height 0 \
  --concurrency 16 \
  --backfill-priority 4 \
  --blocks-ch-capacity 200 \
  --max-failures 5 \
  --kafka-brokers "your-kafka-broker.example.com:9092" \
  --kafka-topic blocks \
  --kafka-sasl-username "YOUR_SASL_USERNAME" \
  --kafka-sasl-password "YOUR_SASL_PASSWORD" \
  --kafka-sasl-mechanism "SCRAM-SHA-512" \
  --kafka-security-protocol "SASL_SSL" \
  --kafka-topic-num-partitions 3 \
  --kafka-topic-replication-factor 3 \
  --checkpoint-backend clickhouse \
  --clickhouse-cluster default \
  --clickhouse-database default \
  --verbose
```

### Run with DynamoDB checkpoints

```bash
bin/blockfetcher run \
  --evm-chain-id 43114 \
  --bc-id "11111111111111111111111111111111LpoYY" \
  --rpc-url wss://api.avax-test.network/ext/bc/C/ws \
  --client-type coreth \
  --concurrency 16 \
  --backfill-priority 4 \
  --kafka-brokers localhost:9092 \
  --kafka-topic blocks \
  --checkpoint-backend dynamodb \
  --dynamodb-region us-west-2 \
  --checkpoint-table-name checkpoints \
```

Or using environment variables:

```bash
export KAFKA_SASL_USERNAME="YOUR_SASL_USERNAME"
export KAFKA_SASL_PASSWORD="YOUR_SASL_PASSWORD"
export KAFKA_SASL_MECHANISM="SCRAM-SHA-512"
export KAFKA_SECURITY_PROTOCOL="SASL_SSL"

bin/blockfetcher run \
  --kafka-brokers "your-kafka-broker.example.com:9092" \
  # ... other flags
```

### Run with Docker (Development)

Build the multi-binary image:

```bash
docker build -t indexer:latest .
```

Run with environment variables:

```bash
docker run --rm \
  --network avalanche-indexer_app-network \
  -e APP=blockfetcher \
  -e EVM_CHAIN_ID=43114 \
  -e BLOCKCHAIN_ID=11111111111111111111111111111111LpoYY \
  -e RPC_URL=wss://api.avax-test.network/ext/bc/C/ws \
  -e CLIENT_TYPE=coreth \
  -e START_HEIGHT=0 \
  -e CONCURRENCY=16 \
  -e BACKFILL_PRIORITY=4 \
  -e BLOCKS_CH_CAPACITY=200 \
  -e MAX_FAILURES=5 \
  -e KAFKA_BROKERS=kafka:9093 \
  -e KAFKA_TOPIC=blocks \
  -e KAFKA_TOPIC_NUM_PARTITIONS=1 \
  -e KAFKA_TOPIC_REPLICATION_FACTOR=1 \
  -e CLICKHOUSE_HOSTS=clickhouse:9000 \
  -e CLICKHOUSE_CLUSTER=default \
  -e CLICKHOUSE_DATABASE=default \
  -e CLICKHOUSE_USERNAME=default \
  -e CLICKHOUSE_PASSWORD= \
  -e METRICS_PORT=9090 \
  -e ENVIRONMENT=production \
  -e REGION=us-east-1 \
  -e CLOUD_PROVIDER=aws \
  indexer:latest run --verbose
```

Notes:

- Use the WebSocket path `/ws` with the `wss` scheme for Coreth (e.g., `wss://.../ws`).
- If you prefer building a single-service image for faster builds:

```bash
docker build -t indexer:blockfetcher --build-arg APP=blockfetcher .
```

### Flags

All flags have environment variable equivalents:

**Required flags:**

- `--evm-chain-id` / `-C` → `EVM_CHAIN_ID` (EVM chain ID)
- `--bc-id` → `BLOCKCHAIN_ID` (blockchain ID)
- `--rpc-url` / `-r` → `RPC_URL` (WebSocket RPC URL)
- `--concurrency` / `-c` → `CONCURRENCY` (number of concurrent workers)
- `--backfill-priority` / `-b` → `BACKFILL_PRIORITY` (backfill worker priority, must be < concurrency)
- `--kafka-brokers` → `KAFKA_BROKERS` (Kafka brokers, comma-separated, default: localhost:9092)
- `--kafka-topic` / `-t` → `KAFKA_TOPIC` (Kafka topic for blocks)

**Optional flags:**

- `--mode` → `MODE` (default: blocks, operation mode: "blocks" or "traces")
- `--client-type` / `-ct` → `CLIENT_TYPE` (default: coreth, client type: "coreth" or "subnet-evm")
- `--start-height` / `-s` → `START_HEIGHT` (default: 0, fetches from mode-specific checkpoint if 0)
- `--end-height` / `-e` → `END_HEIGHT` (optional; if unset the latest is used)
- `--receipt-timeout` / `-rt` → `RECEIPT_TIMEOUT` (default: 10s, timeout for transaction receipt fetches)
- `--trace-timeout` / `-tt` → `TRACE_TIMEOUT` (default: 360s, timeout for debug trace fetches)
- `--blocks-ch-capacity` / `-B` → `BLOCKS_CH_CAPACITY` (default: 100, subscription channel capacity)
- `--max-failures` / `-f` → `MAX_FAILURES` (default: 3, max failures before stopping)
- `--kafka-enable-logs` / `-l` → `KAFKA_ENABLE_LOGS` (default: false, enable Kafka client logs)
- `--kafka-client-id` → `KAFKA_CLIENT_ID` (default: blockfetcher)
- `--kafka-topic-num-partitions` → `KAFKA_TOPIC_NUM_PARTITIONS` (default: 1, automatically creates/validates topic with this partition count)
- `--kafka-topic-replication-factor` → `KAFKA_TOPIC_REPLICATION_FACTOR` (default: 1, automatically creates/validates topic with this replication factor)
- `--kafka-topic-retention-ms` → `KAFKA_TOPIC_RETENTION_MS` (default: 604800000 / 7 days, topic retention time in milliseconds)
- `--kafka-topic-retention-bytes` → `KAFKA_TOPIC_RETENTION_BYTES` (default: 161061273600 / 150GB, topic retention size in bytes)
- `--kafka-sasl-username` → `KAFKA_SASL_USERNAME` (optional, SASL username for authenticated Kafka)
- `--kafka-sasl-password` → `KAFKA_SASL_PASSWORD` (optional, SASL password for authenticated Kafka)
- `--kafka-sasl-mechanism` → `KAFKA_SASL_MECHANISM` (default: SCRAM-SHA-512, SASL mechanism: SCRAM-SHA-256, SCRAM-SHA-512, or PLAIN)
- `--kafka-security-protocol` → `KAFKA_SECURITY_PROTOCOL` (default: SASL_SSL, security protocol: SASL_SSL or SASL_PLAINTEXT)
- `--checkpoint-table-name` / `-T` → `CHECKPOINT_TABLE_NAME` (default: checkpoints, ClickHouse table for checkpoints)
- `--checkpoint-backend` → `CHECKPOINT_BACKEND` (default: clickhouse, options: clickhouse or dynamodb)
- `--dynamodb-region` → `DYNAMODB_REGION` (default: us-west-2)
- `--dynamodb-endpoint-url` → `DYNAMODB_ENDPOINT_URL` (optional; useful with LocalStack)
- `--dynamodb-``
- `--checkpoint-interval` / `-i` → `CHECKPOINT_INTERVAL` (default: 1m, checkpoint write interval)
- `--gap-watchdog-interval` / `-g` → `GAP_WATCHDOG_INTERVAL` (default: 15m, gap check interval)
- `--gap-watchdog-max-gap` / `-G` → `GAP_WATCHDOG_MAX_GAP` (default: 100, max gap before warning)
- `--metrics-host` → `METRICS_HOST` (default: empty, metrics server host)
- `--metrics-port` / `-m` → `METRICS_PORT` (default: 9090, metrics server port)
- `--verbose` / `-v` → none (enable verbose logging)

**ClickHouse flags:**

- `--clickhouse-hosts` → `CLICKHOUSE_HOSTS` (default: "localhost:9000", comma-separated)
- `--clickhouse-cluster` → `CLICKHOUSE_CLUSTER` (default: "default")
- `--clickhouse-database` → `CLICKHOUSE_DATABASE` (default: "default")
- `--clickhouse-username` → `CLICKHOUSE_USERNAME` (default: "default")
- `--clickhouse-password` → `CLICKHOUSE_PASSWORD` (default: "")
- `--clickhouse-debug` → `CLICKHOUSE_DEBUG` (default: false)
- `--clickhouse-insecure-skip-verify` → `CLICKHOUSE_INSECURE_SKIP_VERIFY` (default: true)
- `--raw-blocks-table-name` → `CLICKHOUSE_RAW_BLOCKS_TABLE_NAME` (default: "default.raw_blocks")
- `--raw-transactions-table-name` → `CLICKHOUSE_RAW_TRANSACTIONS_TABLE_NAME` (default: "default.raw_transactions")

### Configuration tips

- `BACKFILL_PRIORITY` must be less than `CONCURRENCY`.
- For heavy realtime load, tune `BLOCKS_CH_CAPACITY` to absorb bursts.
- Ensure `RPC_URL` is reachable from within your container environment.
- `KAFKA_BROKERS` can be a comma-separated list (e.g., `broker1:9092,broker2:9092`).
- Enable `KAFKA_ENABLE_LOGS=true` for debugging Kafka connectivity issues.
- **Topic management**: The blockfetcher automatically ensures the Kafka topic exists with the specified `--kafka-topic-num-partitions` and `--kafka-topic-replication-factor`. It will create the topic if it doesn't exist, or increase partitions if needed. Note: partitions cannot be decreased and replication factor cannot be changed after creation. A topic whose replication factor differs from the config is logged as an error and left as is.
- **Retention settings**: Configure `--kafka-topic-retention-ms` (default: 604800000 / 7 days) and `--kafka-topic-retention-bytes` (default: 161061273600 / 150GB) to control how long data is retained in the topic. The blockfetcher automatically applies these settings when creating or updating the topic. Use `-1` for infinite retention.
- **SASL Authentication**: For authenticated Kafka clusters (e.g., OCI Kafka), provide `--kafka-sasl-username` and `--kafka-sasl-password`. SASL is automatically applied to producer, consumer, and admin clients. Local Kafka (docker-compose) typically doesn't require SASL unless explicitly configured.

### Exit behavior

- Returns a non-zero exit code on unrecoverable errors (e.g., RPC dial failure, failure threshold exceeded, Kafka fatal errors).
- Gracefully exits on `SIGTERM`/`SIGINT`.

### Delete Resources (checkpoints)

As a clean up it might be needed to delete checkpoints for a specific chain from the selected backend. Use `remove` in this case:

```bash
./bin/blockfetcher remove --evm-chain-id 43114

# remove from DynamoDB table
./bin/blockfetcher remove \
  --checkpoint-backend dynamodb \
  --dynamodb-region us-west-2 \
  --checkpoint-table-name checkpoints \
  --evm-chain-id 43114
```

**Note:** Checkpoints are mode-specific, meaning blocks and traces modes maintain separate checkpoints for the same chain. This allows you to run both modes in parallel without checkpoint conflicts. Each mode tracks its own progress independently.
