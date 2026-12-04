-- Rendered by `make schema` into clickhouse/init/ (one file per database); edit this file, not those.
-- Database default, topics base.usdc.transfers and base.blocks.
-- Reads from transfers and blocks always use FINAL. No PARTITION BY on block time.

CREATE DATABASE IF NOT EXISTS default;

-- transfers: the version is the finality step (safe 1, deleted 2, finalized 3); the highest wins
CREATE TABLE IF NOT EXISTS default.transfers
(
    block_number UInt64,
    log_index    UInt32,
    block_hash   String,
    block_time   DateTime('UTC'),
    tx_hash      String,
    from_addr    String,
    to_addr      String,
    value        UInt256,
    kind         LowCardinality(String),
    state        LowCardinality(String),
    version      UInt8,
    is_deleted   UInt8,
    observed_at  DateTime64(3, 'UTC'),
    inserted_at  DateTime64(3, 'UTC') DEFAULT now64(3)
)
ENGINE = ReplacingMergeTree(version, is_deleted)
ORDER BY (block_number, log_index);

-- blocks: safe 1, orphaned 2, finalized 3
CREATE TABLE IF NOT EXISTS default.blocks
(
    block_number UInt64,
    block_hash   String,
    status       LowCardinality(String),
    version      UInt8,
    observed_at  DateTime64(3, 'UTC'),
    inserted_at  DateTime64(3, 'UTC') DEFAULT now64(3)
)
ENGINE = ReplacingMergeTree(version)
ORDER BY (block_number, block_hash);

-- events: every message as it arrived, never replaced (latency, corrections, the finalize gate)
CREATE TABLE IF NOT EXISTS default.events
(
    kind         LowCardinality(String),
    state        LowCardinality(String),
    block_number UInt64,
    log_index    UInt32,
    block_hash   String,
    observed_at  DateTime64(3, 'UTC'),
    inserted_at  DateTime64(3, 'UTC') DEFAULT now64(3)
)
ENGINE = MergeTree
ORDER BY (kind, state, block_number);

CREATE TABLE IF NOT EXISTS default.watermark
(
    name       LowCardinality(String),
    block      UInt64,
    updated_at DateTime64(3, 'UTC') DEFAULT now64(3)
)
ENGINE = ReplacingMergeTree(updated_at)
ORDER BY name;

CREATE TABLE IF NOT EXISTS default.coverage
(
    from_block UInt64,
    to_block   UInt64,
    source     LowCardinality(String),
    created_at DateTime64(3, 'UTC') DEFAULT now64(3)
)
ENGINE = MergeTree
ORDER BY from_block;

-- fetch_stats: HyperSync traffic per page, written directly (telemetry, not data, so not via Kafka)
CREATE TABLE IF NOT EXISTS default.fetch_stats
(
    ts            DateTime64(3, 'UTC') DEFAULT now64(3),
    kind          LowCardinality(String),
    from_block    UInt64,
    to_block_excl UInt64,
    wire_bytes    UInt64,
    logs          UInt32
)
ENGINE = MergeTree
ORDER BY ts;

-- Kafka consumers: value arrives as a decimal string, toUInt256 keeps it exact
CREATE TABLE IF NOT EXISTS default.kafka_transfers
(
    block_number UInt64,
    log_index    UInt32,
    block_hash   String,
    block_time   UInt32,
    tx_hash      String,
    from_addr    String,
    to_addr      String,
    value        String,
    kind         String,
    state        String,
    version      UInt8,
    is_deleted   UInt8,
    observed_at  UInt64
)
ENGINE = Kafka
SETTINGS kafka_broker_list = 'kafka:29092',
         kafka_topic_list = 'base.usdc.transfers',
         kafka_group_name = 'clickhouse-default-transfers',
         kafka_format = 'JSONEachRow',
         kafka_num_consumers = 1,
         kafka_flush_interval_ms = 1000;

CREATE TABLE IF NOT EXISTS default.kafka_blocks
(
    block_number UInt64,
    block_hash   String,
    status       String,
    version      UInt8,
    observed_at  UInt64
)
ENGINE = Kafka
SETTINGS kafka_broker_list = 'kafka:29092',
         kafka_topic_list = 'base.blocks',
         kafka_group_name = 'clickhouse-default-blocks',
         kafka_format = 'JSONEachRow',
         kafka_num_consumers = 1,
         kafka_flush_interval_ms = 1000;

CREATE MATERIALIZED VIEW IF NOT EXISTS default.mv_transfers TO default.transfers AS
SELECT block_number, log_index, block_hash, toDateTime(block_time, 'UTC') AS block_time, tx_hash,
       from_addr, to_addr, toUInt256(value) AS value, kind, state, version, is_deleted,
       fromUnixTimestamp64Milli(toInt64(observed_at), 'UTC') AS observed_at
FROM default.kafka_transfers;

CREATE MATERIALIZED VIEW IF NOT EXISTS default.mv_transfer_events TO default.events AS
SELECT 'transfer' AS kind, state, block_number, log_index, block_hash,
       fromUnixTimestamp64Milli(toInt64(observed_at), 'UTC') AS observed_at
FROM default.kafka_transfers;

CREATE MATERIALIZED VIEW IF NOT EXISTS default.mv_blocks TO default.blocks AS
SELECT block_number, block_hash, status, version,
       fromUnixTimestamp64Milli(toInt64(observed_at), 'UTC') AS observed_at
FROM default.kafka_blocks;

CREATE MATERIALIZED VIEW IF NOT EXISTS default.mv_block_events TO default.events AS
SELECT 'block' AS kind, status AS state, block_number, 0 AS log_index, block_hash,
       fromUnixTimestamp64Milli(toInt64(observed_at), 'UTC') AS observed_at
FROM default.kafka_blocks;
