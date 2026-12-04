-- Kafka consumer lag of this database's ClickHouse consumers, per partition, from librdkafka
-- statistics (clickhouse/config.d/kafka.xml reports them every 10 s; NULL before the first one).
SELECT
    table,
    topic,
    partition,
    if(stats = '', NULL, JSONExtractInt(stats, 'committed_offset')) AS committed,
    if(stats = '', NULL, JSONExtractInt(stats, 'hi_offset')) AS end_offset,
    if(stats = '', NULL, JSONExtractInt(stats, 'consumer_lag')) AS lag,
    read_since_start,
    dateDiff('second', last_poll_time, now()) AS last_poll_s_ago
FROM
(
    SELECT
        table,
        assignments.topic AS topic,
        assignments.partition_id AS partition,
        JSONExtractRaw(rdkafka_stat, 'topics', topic, 'partitions', toString(partition)) AS stats,
        num_messages_read AS read_since_start,
        last_poll_time
    FROM system.kafka_consumers
    ARRAY JOIN assignments
    WHERE database = currentDatabase()
)
ORDER BY table, topic, partition;
