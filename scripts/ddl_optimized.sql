CREATE DATABASE IF NOT EXISTS transactions;

CREATE TABLE IF NOT EXISTS transactions.transactions_kafka
(
    transaction_time String,
    merch String,
    cat_id String,
    amount Float64,
    name_1 String,
    name_2 String,
    gender String,
    street String,
    one_city String,
    us_state String,
    post_code String,
    lat Float64,
    lon Float64,
    population_city Int32,
    jobs String,
    merchant_lat Float64,
    merchant_lon Float64,
    target Int8
) ENGINE = Kafka()
SETTINGS
    kafka_broker_list = 'kafka:29092',
    kafka_topic_list = 'transactions',
    kafka_group_name = 'clickhouse_consumer',
    kafka_format = 'JSONEachRow',
    kafka_num_consumers = 2,
    kafka_max_block_size = 65536;

CREATE TABLE IF NOT EXISTS transactions.transactions
(
    transaction_time DateTime CODEC(DoubleDelta, LZ4),
    merch String CODEC(ZSTD(1)),
    cat_id LowCardinality(String),
    amount Float64 CODEC(Gorilla, LZ4),
    name_1 String CODEC(ZSTD(1)),
    name_2 String CODEC(ZSTD(1)),
    gender LowCardinality(String),
    street String CODEC(ZSTD(1)),
    one_city String CODEC(ZSTD(1)),
    us_state LowCardinality(String),
    post_code String CODEC(ZSTD(1)),
    lat Float64 CODEC(Gorilla, LZ4),
    lon Float64 CODEC(Gorilla, LZ4),
    population_city Int32 CODEC(Delta, LZ4),
    jobs String CODEC(ZSTD(1)),
    merchant_lat Float64 CODEC(Gorilla, LZ4),
    merchant_lon Float64 CODEC(Gorilla, LZ4),
    target Int8 CODEC(T64, LZ4),
    INDEX idx_amount amount TYPE minmax GRANULARITY 4,
    INDEX idx_cat_id cat_id TYPE bloom_filter GRANULARITY 4
) ENGINE = MergeTree()
ORDER BY (us_state, cat_id, transaction_time)
PARTITION BY toYYYYMM(transaction_time)
SETTINGS 
    index_granularity = 8192,
    min_bytes_for_wide_part = 10485760;

CREATE MATERIALIZED VIEW IF NOT EXISTS transactions.transactions_mv
TO transactions.transactions AS
SELECT
    parseDateTimeBestEffort(transaction_time) AS transaction_time,
    merch,
    cat_id,
    amount,
    name_1,
    name_2,
    gender,
    street,
    one_city,
    us_state,
    post_code,
    lat,
    lon,
    population_city,
    jobs,
    merchant_lat,
    merchant_lon,
    target
FROM transactions.transactions_kafka;

ALTER TABLE transactions.transactions
ADD PROJECTION proj_max_by_state
(
    SELECT
        us_state,
        cat_id,
        max(amount) as max_amount
    GROUP BY us_state, cat_id
);
